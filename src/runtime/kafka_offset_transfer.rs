//! Bounded exchange of one native Kafka offset checkpoint.
//!
//! Layer: data plane.
//! - **Owns.** Capturing a revision, encoding it into a staged file or in memory, transferring
//!   bounded chunks, waiting for the room a received checkpoint lands in, verifying it, and
//!   installing it through the replica's assignment token.
//! - **Depends on.** Kafka offset state, admitted execution, the staging area and interconnect.
//! - **Must not know.** Brokers, consumer groups, Plexus, or scheduling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "assigned replica polling and bulk checkpoint frames retain exact installed \
                  state handles"
    )
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use futures_util::{
    StreamExt as _,
    stream::{self, BoxStream},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{ChargedBytes, CpuForm, CpuSemaphore, DataKind};
use nervix_interconnect::{
    DescribeKafkaOffsets, IncomingByteStream, KafkaOffsetRevision, RemoteOperationFailure,
    RemoteOperationSubject, StreamHandlerError, StreamingResponse, SyncKafkaOffsets,
};
use nervix_models::{CheckpointLineage, CheckpointRevision, ClusterNodeName, ConnectorKind};
use nervix_primitives::sync::Arc;
use thiserror::Error;

use super::{
    KafkaOffsetSnapshotInstaller, RESTORE_STATE_CHUNK_BYTES, ReplicatedKafkaOffsetState, Runtime,
    RuntimePersistenceError, RuntimeStatePlacement, RuntimeStateStore, SnapshotStagingError,
    StagedSnapshotWriter, StagingAttempt, StagingReservation,
    kafka_offset_state::{CapturedKafkaOffsets, KafkaOffsetBounds},
    remote_dispatch::RemoteDispatcher,
    state_checkpoint_transfer::CheckpointSource,
    state_replication::{StateReplicationError, routing::ReplicatedState},
};

// A current replica receives an empty stream. A checkpoint starts with its little-endian owner
// lineage and local revision, followed by its BLAKE3 digest. The HTTP content length declares the
// remaining native payload's exact length.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the offset checkpoint header contains two u64 values and a BLAKE3 digest"
    )
)]
const HEADER_BYTES: usize = 48;

#[derive(Debug, PartialEq, Eq, Error)]
enum KafkaOffsetTransferError {
    #[error(
        "{connector} offset stream declares {declared} bytes; a checkpoint requires at least \
         {minimum}",
        connector = ConnectorKind::Kafka
    )]
    StreamLength { declared: u64, minimum: u64 },
    #[error(
        "{connector} offset header has {actual} bytes; exactly {expected} are required",
        connector = ConnectorKind::Kafka
    )]
    HeaderLength { actual: usize, expected: usize },
    #[error(
        "{connector} offset checkpoint {received:?} does not advance {after:?} and retain \
         described checkpoint {described:?}",
        connector = ConnectorKind::Kafka
    )]
    Revision {
        received: CheckpointRevision,
        after: CheckpointRevision,
        described: CheckpointRevision,
    },
    #[error(
        "{connector} offset checkpoint of {length} bytes exceeds addressable admission",
        connector = ConnectorKind::Kafka
    )]
    AdmissionSize { length: u64 },
}

/// One encoded checkpoint, as its stream carries it behind the header.
struct EncodedOffsets {
    revision: CheckpointRevision,
    length: u64,
    digest: [u8; 32],
    payload: BoxStream<'static, Result<ChargedBytes, Report<StreamHandlerError>>>,
}

/// The owner's open checkpoint stream, and the room its payload lands in.
struct OpenedOffsets {
    body: IncomingByteStream,
    /// How many bytes the payload declares.
    length: u64,
    room: StagingReservation,
}

/// The fixed header at the front of a received checkpoint stream, gathered from however many
/// chunks carry it. Every byte a chunk holds after the header's last one is checkpoint payload.
struct ReceivedHeader {
    bytes: [u8; HEADER_BYTES],
    /// How many of the header's bytes arrived, never more than `HEADER_BYTES`.
    arrived: usize,
}

impl ReceivedHeader {
    fn new() -> Self {
        Self {
            bytes: [0; HEADER_BYTES],
            arrived: 0,
        }
    }

    /// Takes the bytes `chunk` opens with that the header still lacks, and returns how many it
    /// took. The rest of `chunk` is payload.
    fn take(&mut self, chunk: &[u8]) -> usize {
        let missing = HEADER_BYTES
            .checked_sub(self.arrived)
            .assured("the header takes only the bytes it lacks, so it never exceeds its length");
        let taken = missing.min(chunk.len());
        let end = self
            .arrived
            .checked_add(taken)
            .verified("taken is at most what the header lacks, keeping the end within its length");
        self.bytes[self.arrived..end].copy_from_slice(&chunk[..taken]);
        self.arrived = end;
        taken
    }

    /// The revision and digest of the complete header, when its revision advances `after` and
    /// retains the `described` revision.
    fn checkpoint(
        &self,
        after: CheckpointRevision,
        described: CheckpointRevision,
    ) -> error_stack::Result<(CheckpointRevision, [u8; 32]), KafkaOffsetTransferError> {
        if self.arrived != HEADER_BYTES {
            return Err(Report::new(KafkaOffsetTransferError::HeaderLength {
                actual: self.arrived,
                expected: HEADER_BYTES,
            }));
        }
        let lineage = u64::from_le_bytes(
            self.bytes[..8]
                .try_into()
                .assured("the lineage occupies eight header bytes"),
        );
        let lsm = u64::from_le_bytes(
            self.bytes[8..16]
                .try_into()
                .assured("the local revision occupies eight header bytes"),
        );
        let received = CheckpointRevision::new(CheckpointLineage::new(lineage), lsm);
        if received <= after || received < described {
            return Err(Report::new(KafkaOffsetTransferError::Revision {
                received,
                after,
                described,
            }));
        }
        Ok((
            received,
            self.bytes[16..]
                .try_into()
                .assured("the digest occupies thirty-two header bytes"),
        ))
    }
}

impl Runtime {
    pub(crate) fn describe_kafka_offsets(
        &self,
        request: DescribeKafkaOffsets,
    ) -> Result<KafkaOffsetRevision, RemoteOperationFailure> {
        let subject = RemoteOperationSubject::state(&request.placement);
        let placement = RuntimeStatePlacement::from_remote(request.placement)
            .map_err(|error| RemoteOperationFailure::failed(subject.clone(), error.to_string()))?;
        let admitted = self
            .resolve_state_replication_request(&placement)
            .ok_or_else(|| RemoteOperationFailure::rejected(subject.clone()))?;
        let state = admitted
            .state
            .ok_or_else(|| RemoteOperationFailure::unavailable(subject.clone()))?;
        let ReplicatedState::KafkaOffset(state) = state.as_ref() else {
            return Err(RemoteOperationFailure::rejected(subject));
        };
        let read = ReplicatedKafkaOffsetState::read(state);
        let revision = if admitted.owner {
            CheckpointRevision::new(
                read.placement().checkpoint_lineage.current(),
                read.current_lsm(),
            )
        } else {
            read.current_revision()
        };
        Ok(if revision <= request.after {
            KafkaOffsetRevision::Current
        } else {
            KafkaOffsetRevision::Advanced(revision)
        })
    }

    pub(crate) async fn stream_kafka_offsets(
        &self,
        request: SyncKafkaOffsets,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let placement = RuntimeStatePlacement::from_remote(request.placement)
            .map_err(StreamHandlerError::with_cause)?;
        let admitted = self
            .resolve_state_replication_request(&placement)
            .ok_or_else(|| {
                Report::new(StreamHandlerError::new(format!(
                    "this node is not assigned {placement}"
                )))
            })?;
        let Some(state) = admitted.state else {
            return Err(Report::new(StreamHandlerError::new(format!(
                "this node has no {placement}"
            ))));
        };
        let ReplicatedState::KafkaOffset(state) = state.as_ref() else {
            return Err(Report::new(StreamHandlerError::new(format!(
                "{placement} is not Kafka offset state"
            ))));
        };
        let read = ReplicatedKafkaOffsetState::read(state);
        let captured = if admitted.owner {
            read.capture_after(request.after)
        } else {
            read.capture_after_installed(request.after)
        };
        let Some(captured) = captured else {
            return Ok(StreamingResponse::new(0, stream::empty()));
        };
        let lsm = captured.lsm;
        tracing::debug!(%placement, lsm, "encoding native Kafka offset checkpoint");
        let bounds = captured.bounds().map_err(StreamHandlerError::with_cause)?;
        // A node that serves a peer never waits for staging room of its own: the peer already holds
        // the room this copy lands in, so two nodes copying from each other could wait for each
        // other forever. A full staging area sends the bounded checkpoint save through the store.
        let encoded = match self.inner.snapshot_staging.spare(bounds.encoded) {
            Some(room) => self.stage_offsets(captured, bounds, room).await?,
            None => self.store_offsets(&placement, captured, bounds).await?,
        };
        let length = encoded
            .length
            .checked_add(HEADER_BYTES.arch_into())
            .ok_or_else(|| {
                Report::new(StreamHandlerError::new(
                    "Kafka offset stream length exceeds address space",
                ))
            })?;
        tracing::debug!(%placement, lsm, length, "encoded native Kafka offset checkpoint");
        let mut header = encoded.revision.lineage.raft_index().to_le_bytes().to_vec();
        header.extend_from_slice(&encoded.revision.lsm.to_le_bytes());
        header.extend_from_slice(&encoded.digest);
        let header = self
            .inner
            .executor
            .charge_owned(DataKind::Transfer, header)
            .await
            .map_err(StreamHandlerError::with_cause)?;
        let chunks = stream::once(async move { Ok(header) }).chain(encoded.payload);
        Ok(StreamingResponse::new(length, chunks))
    }

    /// Encodes `captured` into a file in `room`, which is read back in bounded chunks as the stream
    /// takes them.
    async fn stage_offsets(
        &self,
        captured: CapturedKafkaOffsets,
        bounds: KafkaOffsetBounds,
        room: StagingReservation,
    ) -> Result<EncodedOffsets, Report<StreamHandlerError>> {
        let revision = CheckpointRevision::new(captured.lineage, captured.lsm);
        let executor = &self.inner.executor;
        let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64();
        let needed = bounds.scratch.checked_add(chunk_bytes).ok_or_else(|| {
            StreamHandlerError::new("Kafka offset capture size exceeds address space")
        })?;
        let working = executor
            .reserve(DataKind::Quiesce, needed)
            .await
            .map_err(StreamHandlerError::with_cause)?;
        let writer = room.open().await.map_err(StreamHandlerError::with_cause)?;
        let artifact = Arc::new(
            writer
                .encode_artifact(working, move |output, cancellation| {
                    captured
                        .write(output, cancellation)
                        .change_context(SnapshotStagingError::Encode)
                })
                .await
                .map_err(StreamHandlerError::with_cause)?,
        );
        let reader = artifact
            .open_reader()
            .await
            .map_err(StreamHandlerError::with_cause)?;
        let length = artifact.length();
        let digest = artifact.digest();
        let payload = stream::try_unfold(
            (artifact, reader),
            move |(artifact, mut reader)| async move {
                let chunk = reader
                    .next_chunk_for(chunk_bytes, DataKind::Transfer)
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok::<_, Report<StreamHandlerError>>(chunk.map(|chunk| (chunk, (artifact, reader))))
            },
        );
        Ok(EncodedOffsets {
            revision,
            length,
            digest,
            payload: payload.boxed(),
        })
    }

    /// Saves offsets in bounded database chunks when a staged file cannot be taken now.
    async fn store_offsets(
        &self,
        placement: &RuntimeStatePlacement,
        captured: CapturedKafkaOffsets,
        bounds: KafkaOffsetBounds,
    ) -> Result<EncodedOffsets, Report<StreamHandlerError>> {
        let store = self.inner.state_store.as_ref().ok_or_else(|| {
            StreamHandlerError::new("this node has no state store for its offset checkpoint")
        })?;
        let executor = &self.inner.executor;
        let too_large = || StreamHandlerError::new("Kafka offset checkpoint exceeds address space");
        let stable_bytes = captured.frozen_positions_bytes().ok_or_else(too_large)?;
        let encoding = bounds
            .scratch
            .checked_add(StagedSnapshotWriter::encoding_buffer_bytes(executor))
            .ok_or_else(too_large)?;
        let chunk: u64 = RESTORE_STATE_CHUNK_BYTES.arch_into();
        let capture = stable_bytes.checked_add(encoding).ok_or_else(too_large)?;
        let peak = capture.checked_add(chunk).ok_or_else(too_large)?;
        let share = executor
            .reserve_allowance(DataKind::Quiesce, peak)
            .await
            .map_err(StreamHandlerError::with_cause)?;
        let stable = share
            .reserve(DataKind::Quiesce, stable_bytes)
            .await
            .map_err(StreamHandlerError::with_cause)?;
        let revision = CheckpointRevision::new(captured.lineage, captured.lsm);
        let (captured, positions, stable) = share
            .run(
                CpuForm::BySize(CpuSemaphore::DataPath),
                stable,
                move |stable, cancellation| {
                    let positions = captured.frozen_positions(stable_bytes, cancellation)?;
                    Ok::<_, Report<RuntimePersistenceError>>((
                        Arc::new(captured),
                        Arc::new(positions),
                        Arc::new(stable),
                    ))
                },
            )
            .await
            .map_err(StreamHandlerError::with_cause)?
            .map_err(StreamHandlerError::with_cause)?;
        RuntimeStateStore::save_encoded_in_chunks(
            store,
            placement,
            revision,
            &share,
            encoding,
            bounds.encoded,
            move |writer, cancellation| {
                let _stable = &stable;
                captured
                    .write_frozen(&positions, writer, cancellation)
                    .change_context(SnapshotStagingError::Encode)
            },
        )
        .await
        .map_err(StreamHandlerError::with_cause)?;
        drop(share);
        let store = store.clone();
        let placement = placement.clone();
        let selected = executor
            .run_blocking(executor.charge_nothing(DataKind::Transfer), move |_, _| {
                store.selected_copy(&placement)
            })
            .await
            .map_err(StreamHandlerError::with_cause)?
            .map_err(StreamHandlerError::with_cause)?;
        let copy = match selected {
            Some(copy) if copy.metadata.revision() >= revision => copy,
            _ => return Err(Report::new(StreamHandlerError::PreconditionChanged)),
        };
        let metadata = copy.metadata;
        Ok(EncodedOffsets {
            revision: metadata.revision(),
            length: metadata.length,
            digest: metadata.digest,
            payload: self
                .checkpoint_chunks(CheckpointSource::stored(copy))
                .boxed(),
        })
    }

    /// Opens `target`'s stream of the offsets after `after`, together with the room its checkpoint
    /// lands in, or nothing when the owner has no newer ones.
    ///
    /// The owner tells the checkpoint's length only at the head of the stream. When this node has no
    /// room for it now, it gives the stream back before it waits, because the stream takes the one
    /// place this peer has for state copies, and asks again once it holds the room.
    async fn open_kafka_offsets(
        &self,
        dispatcher: &RemoteDispatcher,
        target: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        after: CheckpointRevision,
    ) -> error_stack::Result<Option<OpenedOffsets>, StateReplicationError> {
        let failure = || StateReplicationError::Request {
            target: target.clone(),
            placement: placement.clone(),
        };
        let staging = &self.inner.snapshot_staging;
        let mut held: Option<StagingReservation> = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut body = dispatcher
                .request_stream(
                    target,
                    SyncKafkaOffsets {
                        placement: placement.to_remote(),
                        after: Some(after),
                    },
                )
                .await
                .change_context_lazy(failure)?;
            if body.content_length() == 0 {
                // Read EOF too: an empty declaration does not excuse unexpected response bytes.
                body.next_received().await.change_context_lazy(failure)?;
                return Ok(None);
            }
            let length = match body.content_length().checked_sub(HEADER_BYTES.arch_into()) {
                Some(length) if length > 0 => length,
                _ => {
                    return Err(Report::new(KafkaOffsetTransferError::StreamLength {
                        declared: body.content_length(),
                        minimum: u64::try_from(HEADER_BYTES)
                            .assured("the fixed header fits a stream length")
                            + 1,
                    })
                    .change_context(failure()));
                }
            };
            let room = staging
                .room_now(held.take(), length)
                .change_context_lazy(failure)?;
            match room {
                StagingAttempt::Finished(room) => {
                    return Ok(Some(OpenedOffsets { body, length, room }));
                }
                StagingAttempt::Short { needed } => {
                    drop(body);
                    held = Some(staging.reserve(needed).await.change_context_lazy(failure)?);
                }
            }
        }
    }

    pub(in crate::runtime) async fn sync_kafka_offsets_from(
        &self,
        target: &ClusterNodeName,
        installer: &KafkaOffsetSnapshotInstaller,
        after: CheckpointRevision,
    ) -> error_stack::Result<CheckpointRevision, StateReplicationError> {
        let placement = installer.read().placement();
        let failure = || StateReplicationError::Request {
            target: target.clone(),
            placement: placement.clone(),
        };
        let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            Report::new(StateReplicationError::DispatcherUnavailable {
                target: target.clone(),
                placement: placement.clone(),
            })
        })?;
        let described = dispatcher
            .request(
                target,
                DescribeKafkaOffsets {
                    placement: placement.to_remote(),
                    after,
                },
            )
            .await
            .change_context_lazy(failure)?
            .map_err(|failure| {
                Report::new(StateReplicationError::RemoteFailure {
                    target: target.clone(),
                    placement: placement.clone(),
                    failure,
                })
            })?;
        let KafkaOffsetRevision::Advanced(described_revision) = described else {
            // The owner may still be waiting for an acknowledgement this replica already sent.
            // Report held progress again without encoding or transferring another checkpoint.
            return installer.acknowledged_revision();
        };
        let opened = self
            .open_kafka_offsets(&dispatcher, target, placement, after)
            .await?;
        let Some(OpenedOffsets {
            mut body,
            length,
            room,
        }) = opened
        else {
            return installer.acknowledged_revision();
        };
        let mut writer = room.open().await.change_context_lazy(failure)?;
        tracing::debug!(%placement, ?after, ?described_revision, length, "receiving native Kafka offset checkpoint");
        let mut header = ReceivedHeader::new();
        while let Some(chunk) = body.next_received().await.change_context_lazy(failure)? {
            nervix_primitives::task::consume_budget().await;
            let taken = header.take(chunk.as_ref());
            let payload = chunk
                .behind(taken)
                .assured("the header takes no more than the chunk holds");
            writer
                .write_chunk(payload)
                .await
                .change_context_lazy(failure)?;
        }
        drop(body);
        let (revision, digest) = header
            .checkpoint(after, described_revision)
            .change_context_lazy(failure)?;
        tracing::debug!(%placement, ?revision, length, "received native Kafka offset checkpoint");
        let mut staged = writer.finish(digest).await.change_context_lazy(failure)?;
        // Native conversion retains the encoded checkpoint beside decoded positions and the new
        // table. Its charge is separate from the bounded transport and file I/O working set.
        let admission_size = || {
            Report::new(KafkaOffsetTransferError::AdmissionSize { length })
                .change_context(failure())
        };
        let working = length.checked_mul(12).ok_or_else(admission_size)?;
        let working = working
            .checked_add(self.inner.executor.limits().bulk_chunk_bytes.as_u64())
            .ok_or_else(admission_size)?;
        let charge = self
            .inner
            .executor
            .reserve(DataKind::Source, working)
            .await
            .change_context_lazy(failure)?;
        let (read_charge, decode_charge) = charge
            .split(length + self.inner.executor.limits().bulk_chunk_bytes.as_u64())
            .change_context_lazy(failure)?;
        let payload = staged
            .read_admitted(length, read_charge)
            .await
            .change_context_lazy(failure)?;
        let installer = installer.clone();
        self.inner
            .executor
            .run(
                CpuForm::Behind(CpuSemaphore::DataPath),
                decode_charge,
                move |_charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(StateReplicationError::Capture {
                            placement: installer.read().placement().clone(),
                        })?;
                    installer
                        .install_cancellable_snapshot(revision, payload.as_ref(), cancellation)
                        .change_context(StateReplicationError::Capture {
                            placement: installer.read().placement().clone(),
                        })
                },
            )
            .await
            .change_context_lazy(failure)?
            .change_context_lazy(failure)?;
        tracing::debug!(%placement, ?revision, "installed native Kafka offset checkpoint");
        Ok(revision)
    }
}

#[cfg(test)]
#[path = "kafka_offset_transfer_tests.rs"]
mod staging_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroUsize;

    use nervix_arbitrary::{Arbitrary, Domain};

    use super::*;

    fn revision(lineage: u64, lsm: u64) -> CheckpointRevision {
        CheckpointRevision::new(CheckpointLineage::new(lineage), lsm)
    }

    #[test]
    fn connector_diagnostics_name_the_kafka_offset_transfer() {
        for (error, expected) in [
            (
                KafkaOffsetTransferError::StreamLength {
                    declared: 16,
                    minimum: 48,
                },
                "KAFKA offset stream declares 16 bytes; a checkpoint requires at least 48",
            ),
            (
                KafkaOffsetTransferError::HeaderLength {
                    actual: 16,
                    expected: 48,
                },
                "KAFKA offset header has 16 bytes; exactly 48 are required",
            ),
            (
                KafkaOffsetTransferError::Revision {
                    received: revision(1, 7),
                    after: revision(1, 6),
                    described: revision(1, 8),
                },
                "KAFKA offset checkpoint CheckpointRevision { lineage: CheckpointLineage(1), lsm: \
                 7 } does not advance CheckpointRevision { lineage: CheckpointLineage(1), lsm: 6 \
                 } and retain described checkpoint CheckpointRevision { lineage: \
                 CheckpointLineage(1), lsm: 8 }",
            ),
            (
                KafkaOffsetTransferError::AdmissionSize { length: 120 },
                "KAFKA offset checkpoint of 120 bytes exceeds addressable admission",
            ),
        ] {
            assert_eq!(error.to_string(), expected);
        }
    }

    /// The header a receiver gathers from `stream` delivered in one chunk.
    fn received(stream: &[u8]) -> ReceivedHeader {
        let mut header = ReceivedHeader::new();
        header.take(stream);
        header
    }

    /// What a receiver makes of a stream delivered in chunks: the verdict on its header, and
    /// every byte it forwarded as payload, in order.
    struct Reassembled {
        checkpoint: error_stack::Result<(CheckpointRevision, [u8; 32]), KafkaOffsetTransferError>,
        payload: Vec<u8>,
    }

    /// Feeds `chunks` through the receiver's header the way the transfer loop does, forwarding
    /// what each chunk holds after the header's last byte.
    fn reassemble<'stream>(
        chunks: impl IntoIterator<Item = &'stream [u8]>,
        after: CheckpointRevision,
        described: CheckpointRevision,
    ) -> Reassembled {
        let mut header = ReceivedHeader::new();
        let mut payload = Vec::new();
        for chunk in chunks {
            let taken = header.take(chunk);
            payload.extend_from_slice(&chunk[taken..]);
        }
        Reassembled {
            checkpoint: header.checkpoint(after, described),
            payload,
        }
    }

    /// `stream` cut into chunks of generated lengths, with empty chunks between them, as a
    /// transport may deliver it.
    fn generated_chunks<'stream>(
        arbitrary: &mut Arbitrary<'_>,
        stream: &'stream [u8],
    ) -> Vec<&'stream [u8]> {
        let mut chunks = Vec::new();
        let mut rest = stream;
        while let Some(remaining) = NonZeroUsize::new(rest.len()) {
            if arbitrary.entropy().flag() {
                chunks.push(&rest[..0]);
            }
            let length = arbitrary.entropy().positive_count(remaining);
            let (chunk, tail) = rest.split_at(length);
            chunks.push(chunk);
            rest = tail;
        }
        chunks
    }

    /// Asserts that `reassembled` reached the `expected` verdict, a refusal compared by its typed
    /// context, and forwarded exactly `payload`.
    fn assert_reassembled(
        reassembled: Reassembled,
        expected: &Result<(CheckpointRevision, [u8; 32]), KafkaOffsetTransferError>,
        payload: &[u8],
    ) {
        match (reassembled.checkpoint, expected) {
            (Ok(actual), Ok(expected)) => assert_eq!(actual, *expected),
            (Err(report), Err(expected)) => assert_eq!(report.current_context(), expected),
            (actual, expected) => panic!("the receiver reached {actual:?} instead of {expected:?}"),
        }
        assert_eq!(reassembled.payload, payload);
    }

    /// Asserts that `stream` reaches the `expected` verdict and forwards exactly `payload` when it
    /// is cut at every position, and when it is cut into generated chunks.
    fn assert_every_split_reassembles(
        arbitrary: &mut Arbitrary<'_>,
        stream: &[u8],
        after: CheckpointRevision,
        described: CheckpointRevision,
        expected: &Result<(CheckpointRevision, [u8; 32]), KafkaOffsetTransferError>,
        payload: &[u8],
    ) {
        for split in 0..=stream.len() {
            let (first, second) = stream.split_at(split);
            let reassembled = reassemble([first, second], after, described);
            assert_reassembled(reassembled, expected, payload);
        }
        let chunks = generated_chunks(arbitrary, stream);
        let reassembled = reassemble(chunks, after, described);
        assert_reassembled(reassembled, expected, payload);
    }

    /// The verdict the header's layout gives `stream`: a stream that ends inside the 48-byte
    /// header is too short, a revision its first 16 bytes spell that does not advance `after`
    /// or precedes `described` is stale, and any other header names that revision and the digest
    /// in its remaining thirty-two bytes.
    fn header_verdict(
        stream: &[u8],
        after: CheckpointRevision,
        described: CheckpointRevision,
    ) -> Result<(CheckpointRevision, [u8; 32]), KafkaOffsetTransferError> {
        let Some(header) = stream.get(..HEADER_BYTES) else {
            return Err(KafkaOffsetTransferError::HeaderLength {
                actual: stream.len(),
                expected: HEADER_BYTES,
            });
        };
        let mut lineage = [0; 8];
        lineage.copy_from_slice(&header[..8]);
        let mut lsm = [0; 8];
        lsm.copy_from_slice(&header[8..16]);
        let received = revision(u64::from_le_bytes(lineage), u64::from_le_bytes(lsm));
        if received <= after || received < described {
            return Err(KafkaOffsetTransferError::Revision {
                received,
                after,
                described,
            });
        }
        let mut digest = [0; 32];
        digest.copy_from_slice(&header[16..]);
        Ok((received, digest))
    }

    /// A revision one below `revision`, `revision` itself or one above it where those exist, or any
    /// revision, so both sides of every comparison a header's revision meets are reached.
    fn beside(arbitrary: &mut Arbitrary<'_>, revision: u64) -> u64 {
        match arbitrary.entropy().byte() % 4 {
            0 => revision.checked_sub(1).unwrap_or(revision),
            1 => revision,
            2 => revision.checked_add(1).unwrap_or(revision),
            _ => arbitrary.entropy().any_u64(),
        }
    }

    fn beside_revision(
        arbitrary: &mut Arbitrary<'_>,
        checkpoint: CheckpointRevision,
    ) -> CheckpointRevision {
        if arbitrary.entropy().flag() {
            revision(
                beside(arbitrary, checkpoint.lineage.raft_index()),
                arbitrary.entropy().any_u64(),
            )
        } else {
            revision(
                checkpoint.lineage.raft_index(),
                beside(arbitrary, checkpoint.lsm),
            )
        }
    }

    /// A checkpoint's header and payload, cut at every position and into generated chunks with
    /// empty ones between them, reassemble into the revision and digest the header carries and
    /// exactly the payload behind it.
    #[test]
    fn bolero_checkpoint_headers_reassemble_at_every_split() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                // A transferred checkpoint advances the revision the replica holds and retains the
                // one its owner described, so its revision is never zero.
                let lsm = arbitrary.entropy().boundary_biased(1..=u64::MAX);
                let lineage = arbitrary.entropy().any_u64();
                let held = lsm
                    .checked_sub(1)
                    .verified("the revision was drawn from one upwards");
                let after = revision(lineage, arbitrary.entropy().boundary_biased(0..=held));
                let described = revision(lineage, arbitrary.entropy().boundary_biased(0..=lsm));
                let checkpoint = revision(lineage, lsm);
                let digest = arbitrary.digest();
                let mut payload = Vec::new();
                for _ in 0..arbitrary.entropy().count(128) {
                    payload.push(arbitrary.entropy().byte());
                }
                let mut stream = lineage.to_le_bytes().to_vec();
                stream.extend_from_slice(&lsm.to_le_bytes());
                stream.extend_from_slice(&digest);
                stream.extend_from_slice(&payload);
                assert_every_split_reassembles(
                    &mut arbitrary,
                    &stream,
                    after,
                    described,
                    &Ok((checkpoint, digest)),
                    &payload,
                );
            });
    }

    /// Streams of any bytes, cut at every position and into generated chunks, are refused with the
    /// typed length refusal when they end inside the header and with the typed revision refusal
    /// when the revision they spell does not advance the held one or precedes the described one.
    /// Any other stream yields the revision and digest its header spells, and every stream
    /// forwards exactly the bytes behind its header.
    #[test]
    fn bolero_short_and_stale_checkpoint_headers_are_refused_at_every_split() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                // Half the streams end inside the header.
                let length = if arbitrary.entropy().flag() {
                    arbitrary.entropy().count(HEADER_BYTES - 1)
                } else {
                    HEADER_BYTES + arbitrary.entropy().count(64)
                };
                let mut stream = Vec::with_capacity(length);
                for _ in 0..length {
                    stream.push(arbitrary.entropy().byte());
                }
                let spelled = match stream.get(..16) {
                    Some(header) => revision(
                        u64::from_le_bytes(header[..8].try_into().assured("eight lineage bytes")),
                        u64::from_le_bytes(
                            header[8..16]
                                .try_into()
                                .assured("eight local revision bytes"),
                        ),
                    ),
                    None => revision(arbitrary.entropy().any_u64(), arbitrary.entropy().any_u64()),
                };
                let after = beside_revision(&mut arbitrary, spelled);
                let described = beside_revision(&mut arbitrary, spelled);
                let expected = header_verdict(&stream, after, described);
                let forwarded = &stream[HEADER_BYTES.min(stream.len())..];
                assert_every_split_reassembles(
                    &mut arbitrary,
                    &stream,
                    after,
                    described,
                    &expected,
                    forwarded,
                );
            });
    }

    #[test]
    fn kafka_offset_header_requires_a_complete_advancing_described_checkpoint() {
        let mut header = 5_u64.to_le_bytes().to_vec();
        header.extend_from_slice(&11_u64.to_le_bytes());
        let digest = [71; 32];
        header.extend_from_slice(&digest);
        assert_eq!(
            received(&header)
                .checkpoint(revision(5, 9), revision(5, 10))
                .assured("the captured checkpoint advanced"),
            (revision(5, 11), digest)
        );
        let incomplete = received(&header[..47])
            .checkpoint(revision(5, 9), revision(5, 10))
            .err()
            .assured("a partial header is refused");
        assert!(matches!(
            incomplete.current_context(),
            KafkaOffsetTransferError::HeaderLength {
                actual: 47,
                expected: 48
            }
        ));
        let unchanged = received(&header)
            .checkpoint(revision(5, 11), revision(5, 11))
            .err()
            .assured("an unchanged checkpoint is refused");
        assert!(matches!(
            unchanged.current_context(),
            KafkaOffsetTransferError::Revision {
                received, after, described
            } if *received == revision(5, 11) && *after == revision(5, 11) && *described == revision(5, 11)
        ));
        let superseded = received(&header)
            .checkpoint(revision(5, 9), revision(5, 12))
            .err()
            .assured("a checkpoint preceding its description is refused");
        assert!(matches!(
            superseded.current_context(),
            KafkaOffsetTransferError::Revision {
                received, after, described
            } if *received == revision(5, 11) && *after == revision(5, 9) && *described == revision(5, 12)
        ));
    }

    #[test]
    fn kafka_offset_header_prefers_a_new_owner_run_over_a_higher_old_number() {
        let digest = [19; 32];
        let mut newer = 6_u64.to_le_bytes().to_vec();
        newer.extend_from_slice(&2_u64.to_le_bytes());
        newer.extend_from_slice(&digest);
        assert_eq!(
            received(&newer)
                .checkpoint(revision(5, 50), revision(6, 2))
                .assured("the newer owner run advances despite its lower local number"),
            (revision(6, 2), digest),
        );

        let mut former = 5_u64.to_le_bytes().to_vec();
        former.extend_from_slice(&50_u64.to_le_bytes());
        former.extend_from_slice(&digest);
        assert!(
            received(&former)
                .checkpoint(revision(6, 2), revision(6, 2))
                .is_err()
        );
    }
}
