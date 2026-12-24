//! The exchange of one page of a state table between its unit's owner and the node a read asked.
//!
//! Layer: control plane.
//! - **Owns.** Carrying a page as one descriptor and its Arrow bodies within the memory the page
//!   set aside, and checking a received page against its request before any of its rows is used.
//! - **Depends on.** The page stream framing, the body codec and its admission, and the remote form
//!   of branch keys.
//! - **Must not know.** How a unit finds its rows, which units a read asks and in which order, or
//!   Row cells.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use arrow_schema::Schema;
use nervix_interconnect::{
    ReadStateTablePage, StateTablePageAnswer, StateTablePageDescriptor, StateTablePageRefusal,
    StateTablePageReply, StateTableRunTransfer,
};
use nervix_models::StateTableReach;

use super::*;
use crate::runtime::{
    BranchKey,
    state_table_read::{
        RemoteStateTableReply, ReplyMemory, StateTablePage, StateTablePageMemory, StateTableRun,
    },
};

/// A page as its stream carries it.
struct EncodedPage {
    descriptor: StateTablePageDescriptor,
    /// The bodies the descriptor names, in order.
    bodies: Vec<ChargedBytes>,
    /// What the page set aside for its descriptor.
    share: Reservation,
}

/// The page stream a unit's owner answers with.
///
/// The bodies and the descriptor take their memory from what the page set aside while it took its
/// rows, so the caller runs the page and its stream within one allowance. A page whose bodies are
/// longer than `max_bytes`, or that holds a row longer than one snapshot section, is refused as too
/// large.
pub(crate) async fn stream_state_table_page(
    executor: &Executor,
    answer: Result<StateTablePage, StateTablePageRefusal>,
    max_bytes: u64,
) -> Result<StreamingResponse, Report<StreamHandlerError>> {
    let page = match answer {
        Ok(page) => page,
        Err(refusal) => return stream_refusal(executor, refusal).await,
    };
    let Some(reached) = page.reached.clone() else {
        // The page holds nothing, so its answer may wait for the room it takes.
        drop(page);
        let reply: StateTablePageReply = Ok(StateTablePageAnswer::Unexamined);
        return stream_without_bodies(executor, reply).await;
    };
    let EncodedPage {
        descriptor,
        bodies,
        share,
    } = match encoded_page(executor, page, reached, max_bytes).await? {
        Ok(encoded) => encoded,
        // A refused page has given all of its memory back by now, so its refusal may wait too.
        Err(reason) => return stream_refusal(executor, reason.into()).await,
    };
    let reply: StateTablePageReply = Ok(StateTablePageAnswer::Examined(descriptor));
    let (prefix, charge) = share
        .split(RemoteStateTableReply::DESCRIPTOR_LENGTH_BYTES)
        .map_err(StreamHandlerError::with_cause)?;
    // The reply is the owner's answer to a read it already served, so a busy semaphore holds its
    // encoding back. The caller's reset of the page stream ends the wait.
    let limit = PoolClass::Bulk.payload_limit(executor);
    let (header, charge) = reply
        .encode_rkyv_within(executor.clone(), INSPECTION_SEMAPHORE, limit, charge)
        .await
        .map_err(StreamHandlerError::with_cause)?;
    page_stream(executor, header, charge, prefix, bodies)
}

/// The page stream of a refusal, which names nothing beside its reason.
async fn stream_refusal(
    executor: &Executor,
    refusal: StateTablePageRefusal,
) -> Result<StreamingResponse, Report<StreamHandlerError>> {
    let reply: StateTablePageReply = Err(refusal);
    stream_without_bodies(executor, reply).await
}

/// Encodes the rows of `page`, which came as far as `reached`, and names each body by its digest.
/// Whatever a refused page held is free again once this returns.
async fn encoded_page(
    executor: &Executor,
    page: StateTablePage,
    reached: StateTableReach,
    max_bytes: u64,
) -> Result<Result<EncodedPage, StateInspectionRejection>, Report<StreamHandlerError>> {
    let StateTablePage {
        runs,
        positions,
        batches,
        mut memory,
        ..
    } = page;
    let mut transfers = Vec::with_capacity(runs.len());
    for StateTableRun { branch, rows } in runs {
        transfers.push(StateTableRunTransfer {
            branch: BranchKey::to_remote_key(&branch),
            rows: u64::try_from(rows).assured("a count of rows in memory fits u64"),
        });
    }
    let mut descriptor = StateTablePageDescriptor {
        runs: transfers,
        positions,
        reached,
        bodies: Vec::new(),
    };
    let set_aside = match &mut memory {
        Some(memory) => memory.take_reply(),
        None => None,
    };
    let Some(ReplyMemory {
        descriptor: share,
        bodies: remaining,
        framing,
    }) = set_aside
    else {
        return Err(StreamHandlerError::with_cause(Report::new(
            StatePageExchangeError::Framing,
        )));
    };
    let (mut job, share) = share
        .split(RemoteStateTableReply::DIGEST_JOB_BYTES)
        .map_err(StreamHandlerError::with_cause)?;
    let mut charges = BodyCharges {
        remaining: Some(remaining),
        framing,
    };
    let encoded = match section_bodies(executor, batches, &mut charges).await? {
        Ok(encoded) => encoded,
        Err(reason) => return Ok(Err(reason)),
    };
    // The bodies hold the rows now.
    drop(memory);
    let mut bodies = Vec::with_capacity(encoded.len());
    let mut bytes = 0_u64;
    for body in encoded {
        bytes = bytes
            .checked_add(u64::try_from(body.len()).assured("resident allocations fit u64"))
            .assured("resident page allocations fit u64");
        if bytes > max_bytes {
            return Ok(Err(StateInspectionRejection::ReplyTooLarge));
        }
        let identified = identified_body(body, job).await?;
        job = identified.job;
        descriptor.bodies.push(identified.identity);
        bodies.push(identified.body);
    }
    Ok(Ok(EncodedPage {
        descriptor,
        bodies,
        share,
    }))
}

/// Receives the page `request` asked for, whose rows have the Arrow fields of `schema`.
///
/// The reader takes its memory one step ahead of what spends it: first the descriptor's, as
/// [`read_descriptor`] does, then everything the bodies take on this node, from the exact length of
/// each. It holds nothing charged while it waits for either, each time as long as `waits_for` and
/// no longer. That time begins with the wait, since the owner may have looked for rows until the
/// reader's own time was over. A page the whole class could never hold is refused at once as
/// `reply_too_large`, and one that finds no room in time as `deadline`. Receiving, checking and
/// decoding then draw only on what was admitted, and the decoded rows keep their charge until they
/// are presented.
///
/// `schema` holds the fields the reader's own committed schedule gives the table. Every body is
/// verified against its digest and decoded with exactly those fields.
pub(crate) async fn receive_state_table_page(
    executor: &Executor,
    mut stream: impl PageStream,
    request: &ReadStateTablePage,
    schema: &StdArc<Schema>,
    waits_for: Duration,
) -> Result<Result<StateTablePage, StateTablePageRefusal>, Report<StatePageExchangeError>> {
    let framing = || Report::new(StatePageExchangeError::Framing);
    let read = read_descriptor::<StateTablePageReply>(
        executor,
        &mut stream,
        u64::from(request.max_bytes),
        waits_for,
    )
    .await?;
    let PageDescriptor {
        reply,
        bodies: following,
    } = match read {
        Ok(read) => read,
        Err(reason) => return Ok(Err(reason.into())),
    };
    let descriptor = match reply {
        Ok(StateTablePageAnswer::Examined(descriptor)) => descriptor,
        Ok(StateTablePageAnswer::Unexamined) => {
            read_to_end(&mut stream).await?;
            return Ok(Ok(StateTablePage::unexamined()));
        }
        Err(refusal) => {
            // Planning again by a state the read was planned by already would not end.
            if let StateTablePageRefusal::Superseded { revision } = refusal
                && revision <= request.control_revision
            {
                return Err(framing());
            }
            // A refusal carries nothing after its descriptor.
            read_to_end(&mut stream).await?;
            return Ok(Err(refusal));
        }
    };
    let rows = checked_rows(&descriptor, request)?;
    let need = body_need(&descriptor.bodies, rows, schema)?;
    if need.bytes > u64::from(request.max_bytes) || need.bytes != following {
        return Err(framing());
    }
    let StateTablePageDescriptor {
        runs: transfers,
        positions,
        reached,
        bodies: identities,
    } = descriptor;
    let mut runs = Vec::with_capacity(transfers.len());
    for StateTableRunTransfer { branch, rows } in transfers {
        runs.push(StateTableRun {
            branch: BranchKey::from_remote_key(branch)
                .change_context(StatePageExchangeError::Framing)?,
            rows: usize::try_from(rows).map_err(|_| framing())?,
        });
    }
    if need.bytes == 0 {
        read_to_end(&mut stream).await?;
        return Ok(Ok(StateTablePage {
            runs,
            positions,
            reached: Some(reached),
            batches: Vec::new(),
            memory: None,
        }));
    }
    let charge = match admit_read(executor, need.total, waits_for).await? {
        ReadAdmission::Admitted(charge) => charge,
        ReadAdmission::Refused(reason) => return Ok(Err(reason.into())),
    };
    let (receive_charge, decoding) = charge
        .split(need.bytes)
        .change_context(StatePageExchangeError::Admission)?;
    let received = read_admitted(&mut stream, receive_charge, need.bytes).await?;
    read_to_end(&mut stream).await?;
    let mut bodies = ReceivedBodies {
        bytes: &received,
        offset: 0,
        decoding: Some(decoding),
        held: None,
    };
    let batches = bodies.decoded(executor, schema, &identities, rows).await?;
    let held = bodies.held.take();
    drop(bodies);
    // Every body is decoded, so the received bytes go back to the pool. The decoded rows keep the
    // charge their decoding took.
    drop(received);
    Ok(Ok(StateTablePage {
        runs,
        positions,
        reached: Some(reached),
        batches,
        memory: held.map(StateTablePageMemory::received),
    }))
}

/// How many rows a received page holds, once its branches, its row positions and how far it came
/// agree with one another and with the read. The order of its branches is checked by whoever writes
/// the rows, who has the order of their keys.
fn checked_rows(
    descriptor: &StateTablePageDescriptor,
    request: &ReadStateTablePage,
) -> Result<u64, Report<StatePageExchangeError>> {
    let framing = || Report::new(StatePageExchangeError::Framing);
    let StateTablePageDescriptor {
        runs,
        positions,
        reached,
        ..
    } = descriptor;
    if !positions.are_of(request.table.table()) {
        return Err(framing());
    }
    let mut rows = 0_usize;
    for run in runs {
        if run.rows == 0 && !request.names_every_branch {
            return Err(framing());
        }
        let count = usize::try_from(run.rows).map_err(|_| framing())?;
        let end = rows.checked_add(count).ok_or_else(framing)?;
        if !positions.ascend(rows..end) {
            return Err(framing());
        }
        rows = end;
    }
    if positions.rows().is_some_and(|positions| positions != rows) {
        return Err(framing());
    }
    let rows = u64::try_from(rows).assured("a count that fits usize fits u64");
    if rows > request.max_rows.get() {
        return Err(framing());
    }
    match reached {
        // Asking for the next page at a position the read has already come to would not end.
        StateTableReach::Branch(position) if !request.moves_on_to(position) => Err(framing()),
        StateTableReach::Branch(_) | StateTableReach::End => Ok(rows),
    }
}

/// What the bodies of a page of `rows` rows take on the reading node: their exact length, and the
/// decoder's charge for each. A page names no body exactly when it has no row, and no more bodies
/// than rows.
fn body_need(
    bodies: &[StatePageBody],
    rows: u64,
    schema: &Schema,
) -> Result<BodyNeed, Report<StatePageExchangeError>> {
    let framing = || Report::new(StatePageExchangeError::Framing);
    let named = u64::try_from(bodies.len()).assured("a resident list fits u64");
    if named > rows || (named == 0) != (rows == 0) {
        return Err(framing());
    }
    let mut need = BodyNeed { bytes: 0, total: 0 };
    for identity in bodies {
        let decoding = RuntimeRecordBatch::snapshot_section_decoding(schema, identity.bytes)
            .ok_or_else(framing)?;
        let decoding = decoding.total().ok_or_else(framing)?;
        need.bytes = need.bytes.checked_add(identity.bytes).ok_or_else(framing)?;
        need.total = need.total.checked_add(identity.bytes).ok_or_else(framing)?;
        need.total = need.total.checked_add(decoding).ok_or_else(framing)?;
    }
    Ok(need)
}
