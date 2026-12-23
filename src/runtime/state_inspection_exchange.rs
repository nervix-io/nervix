//! Native Arrow page carriage between state inspection coordinators and unit owners.
//!
//! Layer: control plane.
//! - **Owns.** Bounded page stream framing, the memory a page's bodies take on both nodes, and their
//!   encoding and decoding.
//! - **Depends on.** Bulk admission and the native Arrow snapshot codec.
//! - **Must not know.** Plexus, Row cells, text formats or graph mutation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

mod table;

use arch_into::ArchInto as _;
use arrow_array::RecordBatch;
use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    AdmissionError, BudgetedBuffer, ChargedBytes, CpuSemaphore, Executor, MemoryClass, Reservation,
};
use nervix_interconnect::{
    PoolClass, RkyvMessage, StatePageBody, StreamHandlerError, StreamingResponse,
};
use nervix_models::StateInspectionRejection;
use nervix_primitives::{sync::StdArc, time::Instant};
pub(crate) use table::{receive_state_table_page, stream_state_table_page};

use super::state_table_read::RemoteStateTableReply;
use crate::runtime_schema::{ArrowBodyError, RuntimeRecordBatch, batch_payload_bytes};

/// The semaphore every encoding and decoding of a page exchange waits behind once it is larger than
/// an inline job, on the owner and on the reader. An inspection answers a statement, so its work is
/// heavy control-plane work: it never waits behind the data work whose state it reads.
const INSPECTION_SEMAPHORE: CpuSemaphore = CpuSemaphore::Control;

#[derive(Debug, thiserror::Error)]
pub(crate) enum StatePageExchangeError {
    #[error("the state page stream exceeds its declared bound or has an invalid header")]
    Framing,
    #[error("the state page stream could not be received")]
    Receive,
    #[error("the state page descriptor could not be decoded")]
    Descriptor,
    #[error("the state page Arrow container could not be decoded")]
    Columns,
    #[error("state page memory admission was refused")]
    Admission,
}

/// A body, the identity a page stream names it by, and the charge of the job that computed it.
struct IdentifiedBody {
    identity: StatePageBody,
    body: ChargedBytes,
    job: Reservation,
}

/// The SHA-256 of `bytes`, computed on the calling task in cooperative units, yielding between
/// them, so a large body never keeps the async worker from its other tasks.
async fn sha256_in_units(bytes: &[u8]) -> [u8; 32] {
    let unit: usize = nervix_execution::COOPERATIVE_UNIT_BYTES.arch_into();
    let mut digest = nervix_crypto::digest::Sha256::new();
    for chunk in bytes.chunks(unit) {
        digest.update(chunk);
        nervix_execution::yield_unit().await;
    }
    digest.finish()
}

/// The identity of `body`, computed on the calling task beside the body it names, holding `job`,
/// memory the owner admitted for it ([`RemoteStateTableReply::DIGEST_JOB_BYTES`]), and giving it
/// back. The caller's reset of the page stream ends the digest between two of its units.
async fn identified_body(
    body: ChargedBytes,
    job: Reservation,
) -> Result<IdentifiedBody, Report<StreamHandlerError>> {
    let identity = StatePageBody {
        bytes: u64::try_from(body.len()).assured("a bounded body fits u64"),
        digest: sha256_in_units(&body).await,
    };
    Ok(IdentifiedBody {
        identity,
        body,
        job,
    })
}

/// Frames one encoded reply and the bodies it names as a page stream: an eight-byte little-endian
/// reply length, held in `prefix_charge`, the bounded rkyv reply, then every body in order. Its
/// chunks share the admitted allocations without copying.
fn page_stream(
    executor: &Executor,
    header: Vec<u8>,
    header_charge: Reservation,
    prefix_charge: Reservation,
    bodies: Vec<ChargedBytes>,
) -> Result<StreamingResponse, Report<StreamHandlerError>> {
    let prefix = ChargedBytes::from_owned(
        u64::try_from(header.len())
            .assured("a resident descriptor fits u64")
            .to_le_bytes()
            .to_vec(),
        prefix_charge,
    );
    let header = ChargedBytes::from_owned(header, header_charge);
    let mut total = prefix
        .len()
        .checked_add(header.len())
        .assured("a bounded descriptor and its prefix fit usize");
    for body in &bodies {
        total = total
            .checked_add(body.len())
            .assured("resident page allocations fit usize");
    }
    let chunk_bytes = usize::try_from(executor.limits().bulk_chunk_bytes.as_u64())
        .assured("the executor validates addressable chunks");
    // The length prefix and the descriptor precede the bodies.
    let part_count = bodies
        .len()
        .checked_add(2)
        .assured("a page carries far fewer bodies than usize::MAX");
    let mut parts = Vec::with_capacity(part_count);
    parts.push(prefix);
    parts.push(header);
    parts.extend(bodies);
    let chunks = stream::iter(parts).flat_map(move |bytes| {
        stream::unfold((bytes, 0), move |(bytes, offset)| async move {
            if offset == bytes.len() {
                return None;
            }
            let remaining = bytes
                .len()
                .checked_sub(offset)
                .verified("the offset never passes the allocation's end");
            let end = offset
                .checked_add(chunk_bytes.min(remaining))
                .verified("a chunk ends within its allocation");
            let chunk = bytes
                .slice(offset, end)
                .verified("the chunk is within its immutable allocation");
            Some((Ok::<_, Report<StreamHandlerError>>(chunk), (bytes, end)))
        })
    });
    Ok(StreamingResponse::new(
        u64::try_from(total).assured("a bounded page fits u64"),
        chunks,
    ))
}

/// The page stream of a `reply` without bodies, such as an owner's typed refusal. It holds nothing
/// else while it waits for the room its descriptor and the descriptor's length take. The reply is
/// the owner's answer to a read it already served, so a full bulk queue holds its encoding back;
/// the caller's reset of the page stream ends the wait.
async fn stream_without_bodies<R: RkyvMessage>(
    executor: &Executor,
    reply: R,
) -> Result<StreamingResponse, Report<StreamHandlerError>> {
    let limit = PoolClass::Bulk.payload_limit(executor);
    let framed = limit
        .checked_add(RemoteStateTableReply::DESCRIPTOR_LENGTH_BYTES)
        .assured("the bulk payload bound leaves room for its length");
    let share = executor
        .reserve(MemoryClass::Bulk, framed)
        .await
        .map_err(StreamHandlerError::with_cause)?;
    let (prefix, charge) = share
        .split(RemoteStateTableReply::DESCRIPTOR_LENGTH_BYTES)
        .map_err(StreamHandlerError::with_cause)?;
    let (header, charge) = reply
        .encode_rkyv_within(executor.clone(), INSPECTION_SEMAPHORE, limit, charge)
        .await
        .map_err(StreamHandlerError::with_cause)?;
    page_stream(executor, header, charge, prefix, Vec::new())
}

/// Where a page's Arrow bodies take their memory: what the page set aside for them when it admitted
/// their rows, and what that lacks as a charge the reply requires. Each body takes its rows' bytes
/// and `framing`. A body never waits for room it holds: the reply draws through the page's
/// allowance, where a share without room for a body runs the read again within a larger share.
struct BodyCharges {
    /// What is left of the memory the page set aside; absent once it is spent.
    remaining: Option<Reservation>,
    framing: u64,
}

/// What encoding one part of a section's rows came to.
enum PartBody {
    /// The part's body, within the section bound.
    Encoded(ChargedBytes),
    /// The part's body would pass the section bound.
    PastLimit,
}

impl BodyCharges {
    /// Encodes `part`, whose columns take `payload` bytes, as one body within `limit`.
    async fn encode(
        &mut self,
        executor: &Executor,
        part: RuntimeRecordBatch,
        payload: u64,
        limit: u64,
    ) -> Result<PartBody, Report<StreamHandlerError>> {
        let wanted = body_charge(payload, self.framing, limit);
        let charge = take_body_charge(executor, &mut self.remaining, wanted).await?;
        // The part holds rows the owner already read, so a full bulk queue holds its encoding
        // back; the caller's reset of the page stream ends the wait.
        let encoded = part
            .encode_arrow_snapshot_section_within(executor, INSPECTION_SEMAPHORE, charge)
            .await;
        match encoded {
            Ok(body) => Ok(PartBody::Encoded(body)),
            Err(error) => {
                if let ArrowBodyError::EncodedPastLimit { .. } = error.current_context() {
                    return Ok(PartBody::PastLimit);
                }
                Err(StreamHandlerError::with_cause(error))
            }
        }
    }
}

/// The memory one body of rows taking `payload` bytes is encoded into: its rows' bytes and its
/// `framing`, at most the section bound `limit`.
fn body_charge(payload: u64, framing: u64, limit: u64) -> u64 {
    match payload.checked_add(framing) {
        Some(wanted) => wanted.min(limit),
        None => limit,
    }
}

/// Takes `wanted` bytes for one body from what the page set aside, and what the set-aside memory
/// lacks as a charge the reply requires, through the page's allowance.
async fn take_body_charge(
    executor: &Executor,
    remaining: &mut Option<Reservation>,
    wanted: u64,
) -> Result<Reservation, Report<StreamHandlerError>> {
    let Some(held) = remaining.take() else {
        // Nothing is left of what the page set aside: all of the body is required now.
        return executor
            .reserve(MemoryClass::Bulk, wanted)
            .await
            .map_err(StreamHandlerError::with_cause);
    };
    let available = held.bytes();
    if available >= wanted {
        let (charge, rest) = held.split(wanted).map_err(StreamHandlerError::with_cause)?;
        *remaining = Some(rest);
        return Ok(charge);
    }
    let lacking = wanted
        .checked_sub(available)
        .verified("the set-aside memory falls short of the body");
    let extra = executor
        .reserve(MemoryClass::Bulk, lacking)
        .await
        .map_err(StreamHandlerError::with_cause)?;
    held.merge(extra).map_err(StreamHandlerError::with_cause)
}

/// A page's rows as the native Arrow snapshot sections the page carries them in, in row order, each
/// within the node's section bound. Rows whose body would pass the bound travel
/// in halves until each part fits. The page goes without them as too large when a single row's
/// body passes the bound.
async fn section_bodies(
    executor: &Executor,
    batches: Vec<RecordBatch>,
    charges: &mut BodyCharges,
) -> Result<Result<Vec<ChargedBytes>, StateInspectionRejection>, Report<StreamHandlerError>> {
    let limit = executor.limits().snapshot_section_bytes.as_u64();
    let mut bodies = Vec::with_capacity(batches.len());
    for batch in batches {
        // The row ranges still to carry, the next one last, so the bodies keep the rows' order.
        let mut pending = Vec::<std::ops::Range<usize>>::new();
        pending.push(0..batch.num_rows());
        while let Some(rows) = pending.pop() {
            nervix_primitives::task::consume_budget().await;
            if rows.is_empty() {
                continue;
            }
            let part = batch.slice(rows.start, rows.len());
            let payload = batch_payload_bytes(&part);
            // Rows whose columns alone pass the bound cannot fit one body, so they are halved
            // without being encoded first.
            let encoded = if payload <= limit {
                let part = RuntimeRecordBatch::from_record_batch(part.schema(), part)
                    .map_err(StreamHandlerError::with_cause)?;
                charges.encode(executor, part, payload, limit).await?
            } else {
                PartBody::PastLimit
            };
            match encoded {
                PartBody::Encoded(body) => bodies.push(body),
                PartBody::PastLimit => {
                    if rows.len() == 1 {
                        return Ok(Err(StateInspectionRejection::ReplyTooLarge));
                    }
                    let middle = rows
                        .start
                        .checked_add(rows.len().div_ceil(2))
                        .assured("half of a range ends inside it");
                    pending.push(middle..rows.end);
                    pending.push(rows.start..middle);
                }
            }
        }
    }
    Ok(Ok(bodies))
}

/// Checks `body` against the digest its descriptor names, on the calling task in cooperative units
/// before anything decodes it, holding `charge`, memory the caller already holds for the check, and
/// gives that charge back with the body. The caller's own read deadline ends the check between two
/// of its units.
async fn verified_body_within(
    body: ChargedBytes,
    identity: StatePageBody,
    charge: Reservation,
) -> Result<(ChargedBytes, Reservation), Report<StatePageExchangeError>> {
    if sha256_in_units(&body).await != identity.digest {
        return Err(Report::new(StatePageExchangeError::Framing));
    }
    Ok((body, charge))
}

/// What a page reader reads its stream from: the length the stream declares before any of its
/// bytes, then exact reads straight into buffers whose room the reader already admitted.
pub(crate) trait PageStream: Send {
    /// The exact length the stream declares.
    fn content_length(&self) -> u64;
    /// Copies exactly the next `length` bytes into `buffer`, taking no memory of its own.
    fn read_into(
        &mut self,
        buffer: &mut BudgetedBuffer,
        length: usize,
    ) -> impl Future<Output = Result<(), Report<StatePageExchangeError>>> + Send;
    /// Whether the stream ends where the reader is.
    fn ends(&mut self)
    -> impl Future<Output = Result<bool, Report<StatePageExchangeError>>> + Send;
}

impl PageStream for nervix_interconnect::IncomingByteStream {
    fn content_length(&self) -> u64 {
        nervix_interconnect::IncomingByteStream::content_length(self)
    }

    async fn read_into(
        &mut self,
        buffer: &mut BudgetedBuffer,
        length: usize,
    ) -> Result<(), Report<StatePageExchangeError>> {
        nervix_interconnect::IncomingByteStream::read_into(self, buffer, length)
            .await
            .change_context(StatePageExchangeError::Receive)
    }

    async fn ends(&mut self) -> Result<bool, Report<StatePageExchangeError>> {
        nervix_interconnect::IncomingByteStream::ends(self)
            .await
            .change_context(StatePageExchangeError::Receive)
    }
}

/// Requires `stream` to end where its reader is.
async fn read_to_end(stream: &mut impl PageStream) -> Result<(), Report<StatePageExchangeError>> {
    if stream.ends().await? {
        return Ok(());
    }
    Err(Report::new(StatePageExchangeError::Framing))
}

/// Reads the next `length` bytes of `stream` into memory admitted for them: `charge` holds their
/// room.
async fn read_admitted(
    stream: &mut impl PageStream,
    charge: Reservation,
    length: u64,
) -> Result<ChargedBytes, Report<StatePageExchangeError>> {
    let bytes =
        usize::try_from(length).map_err(|_| Report::new(StatePageExchangeError::Framing))?;
    let mut buffer = BudgetedBuffer::with_limit(charge, length);
    stream.read_into(&mut buffer, bytes).await?;
    Ok(ChargedBytes::from_buffer(buffer))
}

/// What admitting a received page's memory came to.
enum ReadAdmission {
    Admitted(Reservation),
    /// The read goes without its page, with this typed refusal.
    Refused(StateInspectionRejection),
}

/// Takes `bytes` of the bulk class for a read that holds nothing yet, so it may wait for room: the
/// room it waits for can free whatever the read does. It waits until `deadline`, and a size even
/// the whole class could never hold is refused at once rather than waited for.
async fn admit_read(
    executor: &Executor,
    bytes: u64,
    deadline: Instant,
) -> Result<ReadAdmission, Report<StatePageExchangeError>> {
    let admitted = nervix_primitives::declare_timer!(
        deadline,
        "Bounds the wait by the operation's deadline",
        nervix_primitives::time::timeout_at(deadline, executor.reserve(MemoryClass::Bulk, bytes))
    )
    .await;
    let Ok(admitted) = admitted else {
        return Ok(ReadAdmission::Refused(StateInspectionRejection::Deadline));
    };
    match admitted {
        Ok(reservation) => Ok(ReadAdmission::Admitted(reservation)),
        Err(refusal) => {
            if let AdmissionError::ExceedsBudget { .. } = refusal.current_context() {
                return Ok(ReadAdmission::Refused(
                    StateInspectionRejection::ReplyTooLarge,
                ));
            }
            Err(refusal.change_context(StatePageExchangeError::Admission))
        }
    }
}

/// A page stream's decoded reply, and how many bytes follow it: the bodies the reply names.
struct PageDescriptor<R> {
    reply: R,
    bodies: u64,
}

/// Reads the descriptor that opens a page stream whose bodies hold at most `max_bytes`, taking
/// its memory one step ahead of what spends it. It reads the descriptor's length under an
/// admission of its own eight bytes, then admits what the descriptor's bytes and its decoded value
/// take, as many bytes again by the decoder's rule. Each admission holds nothing charged while it
/// waits for room until `deadline`; a descriptor the whole class could never hold is refused at
/// once as `reply_too_large`, and one that finds no room before the deadline as `deadline`. As
/// every decoded reply, the descriptor goes on without its charge: its own contract bounds it, and
/// the read holds nothing charged while it admits the bodies.
async fn read_descriptor<R: RkyvMessage>(
    executor: &Executor,
    stream: &mut impl PageStream,
    max_bytes: u64,
    deadline: Instant,
) -> Result<Result<PageDescriptor<R>, StateInspectionRejection>, Report<StatePageExchangeError>> {
    let framing = || Report::new(StatePageExchangeError::Framing);
    let header_bound = PoolClass::Bulk.payload_limit(executor);
    let length = stream.content_length();
    let with_header = max_bytes.checked_add(header_bound).ok_or_else(framing)?;
    let bound = with_header.checked_add(8).ok_or_else(framing)?;
    if length > bound || length < 8 {
        return Err(framing());
    }
    // The descriptor's length, under an admission of its own eight bytes.
    let prefix_charge = match admit_read(executor, 8, deadline).await? {
        ReadAdmission::Admitted(charge) => charge,
        ReadAdmission::Refused(reason) => return Ok(Err(reason)),
    };
    let prefix = read_admitted(stream, prefix_charge, 8).await?;
    let prefix: [u8; 8] = prefix[..]
        .try_into()
        .verified("the prefix read is exactly eight bytes");
    let header_length = u64::from_le_bytes(prefix);
    let after_header = header_length.checked_add(8).ok_or_else(framing)?;
    if header_length > header_bound || after_header > length {
        return Err(framing());
    }
    // The descriptor's bytes, and its decoded value, which the decoder charges as many bytes again.
    let descriptor_need = header_length
        .checked_add(header_length)
        .ok_or_else(framing)?;
    let descriptor_charge = match admit_read(executor, descriptor_need, deadline).await? {
        ReadAdmission::Admitted(charge) => charge,
        ReadAdmission::Refused(reason) => return Ok(Err(reason)),
    };
    let (bytes_charge, decoded_charge) = descriptor_charge
        .split(header_length)
        .change_context(StatePageExchangeError::Admission)?;
    let header = read_admitted(stream, bytes_charge, header_length).await?;
    // The reply is the owner's answer to a read it already served, so a full bulk queue holds its
    // decoding back rather than discarding that answer; the caller's own read deadline bounds the
    // wait.
    let (reply, decoded_charge) = R::decode_rkyv_charged_within(
        executor.clone(),
        INSPECTION_SEMAPHORE,
        header,
        decoded_charge,
    )
    .await
    .change_context(StatePageExchangeError::Descriptor)?;
    drop(decoded_charge);
    let bodies = length
        .checked_sub(after_header)
        .verified("the descriptor ends within the stream");
    Ok(Ok(PageDescriptor { reply, bodies }))
}

/// What a page's bodies take on the reading node.
struct BodyNeed {
    /// The bytes of every body the descriptor names.
    bytes: u64,
    /// Those bytes and what decoding each body takes.
    total: u64,
}

/// The bodies of a received page, decoded one by one from the bytes the reader received, each into
/// the share of the admitted memory its decoding takes.
struct ReceivedBodies<'a> {
    bytes: &'a ChargedBytes,
    /// Where the next body starts.
    offset: usize,
    /// What is left of the memory admitted for decoding.
    decoding: Option<Reservation>,
    /// The memory the decoded rows hold so far.
    held: Option<Reservation>,
}

impl ReceivedBodies<'_> {
    /// The page's `rows` rows, in the batches its `identities` name. Each body is the next in the
    /// stream, verified against its digest and decoded with exactly the fields of `schema`; each
    /// holds at least one row, and together they hold exactly those rows.
    async fn decoded(
        &mut self,
        executor: &Executor,
        schema: &StdArc<arrow_schema::Schema>,
        identities: &[StatePageBody],
        rows: u64,
    ) -> Result<Vec<RecordBatch>, Report<StatePageExchangeError>> {
        let framing = || Report::new(StatePageExchangeError::Framing);
        let mut batches = Vec::with_capacity(identities.len());
        let mut carried = 0_u64;
        for identity in identities {
            let length = usize::try_from(identity.bytes).map_err(|_| framing())?;
            let end = self.offset.checked_add(length).ok_or_else(framing)?;
            let body = self.bytes.slice(self.offset, end).ok_or_else(framing)?;
            self.offset = end;
            let charge = self.decoding_charge(schema, identity.bytes)?;
            let (body, charge) = verified_body_within(body, identity.clone(), charge).await?;
            // The body holds rows the owner already read, so a full bulk queue holds its decoding
            // back; the caller's own read deadline bounds the wait.
            let (decoded, charge) = RuntimeRecordBatch::decode_arrow_snapshot_section_within(
                executor,
                INSPECTION_SEMAPHORE,
                StdArc::clone(schema),
                body,
                charge,
            )
            .await
            .change_context(StatePageExchangeError::Columns)?;
            self.hold(charge)?;
            let decoded_rows =
                u64::try_from(decoded.batch().num_rows()).assured("a decoded row count fits u64");
            if decoded_rows == 0 {
                return Err(framing());
            }
            carried = carried.checked_add(decoded_rows).ok_or_else(framing)?;
            batches.push(decoded.batch().clone());
        }
        if carried != rows {
            return Err(framing());
        }
        Ok(batches)
    }

    /// The share of the admitted memory decoding a body of `encoded` bytes into a batch of
    /// `schema` takes.
    fn decoding_charge(
        &mut self,
        schema: &arrow_schema::Schema,
        encoded: u64,
    ) -> Result<Reservation, Report<StatePageExchangeError>> {
        let framing = || Report::new(StatePageExchangeError::Framing);
        let Some(decoding) = RuntimeRecordBatch::snapshot_section_decoding(schema, encoded) else {
            return Err(framing());
        };
        let wanted = decoding.total().ok_or_else(framing)?;
        let left = self
            .decoding
            .take()
            .ok_or_else(|| Report::new(StatePageExchangeError::Admission))?;
        let (charge, rest) = left
            .split(wanted)
            .change_context(StatePageExchangeError::Admission)?;
        self.decoding = Some(rest);
        Ok(charge)
    }

    /// Keeps `charge` with the decoded rows it covers.
    fn hold(&mut self, charge: Reservation) -> Result<(), Report<StatePageExchangeError>> {
        let held = match self.held.take() {
            Some(held) => held
                .merge(charge)
                .change_context(StatePageExchangeError::Admission)?,
            None => charge,
        };
        self.held = Some(held);
        Ok(())
    }
}

#[cfg(test)]
#[path = "state_inspection_exchange_tests.rs"]
mod tests;
