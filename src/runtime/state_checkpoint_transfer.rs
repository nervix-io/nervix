//! Transfer one selected runtime checkpoint through the interconnect bulk pool.
//!
//! Layer: data plane.
//! - **Owns.** Describing an exact checkpoint from what already holds it, sending it one bounded
//!   chunk at a time, and receiving it one chunk at a time into this node's store, or into memory
//!   for a node that decodes it at once, before a replica or handoff destination may install it.
//! - **Depends on.** Assigned state handles, the runtime state store, the execution memory budget
//!   and bulk streams.
//! - **Must not know.** Placement policy, Plexus, or how a state kind decodes its checkpoint.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "assigned checkpoint requests retain exact state handles and bounded bulk bytes"
    )
)]

use std::io::Read as _;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use futures_util::{Stream, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_checkpoint_replication::taken_over_revision;
use nervix_execution::{ChargedBytes, DataKind, Executor, Reservation};
use nervix_interconnect::{
    FetchStateCheckpoint, RemoteOperationFailure, RemoteOperationSubject, StateCheckpointRead,
    StateSnapshotEnvelope, StreamHandlerError, StreamingResponse,
};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::Arc;
use thiserror::Error;

use super::{
    PersistedRuntimeStateEntry, Runtime, RuntimePersistenceError, RuntimeStatePlacement,
    RuntimeStateStore, StdArc,
    branch_lifecycle_state::BranchLifecycleCheckpoint,
    state_replication::{
        StateReplicationError,
        routing::{ReplicatedState, StateReplicationRequest},
    },
    state_store::{
        checkpoint_reader::SelectedCopy,
        copies::{CopyReceiveError, CopyReceiver, HeldCopy, ReceivedCopy},
        generation::CheckpointMetadata,
    },
};

#[derive(Debug, Error)]
pub(super) enum CheckpointTransferError {
    #[error("checkpoint length {length} does not fit the receiving address space")]
    AddressSpace { length: u64 },
    #[error(
        "checkpoint revision {lsm} described {described} bytes but opened a {opened}-byte stream"
    )]
    StreamLength {
        lsm: u64,
        described: u64,
        opened: u64,
    },
    #[error("checkpoint revision {lsm} received more than its declared {described} bytes")]
    ExcessBytes { lsm: u64, described: u64 },
    #[error("checkpoint revision {lsm} received {received} of its declared {described} bytes")]
    Truncated {
        lsm: u64,
        described: u64,
        received: u64,
    },
    #[error("checkpoint revision {lsm} failed digest verification")]
    DigestMismatch { lsm: u64 },
    #[error("this node has no state store to receive checkpoint revision {lsm} into")]
    NoStore { lsm: u64 },
    #[error("checkpoint revision {lsm} could not be read where it is held")]
    Read { lsm: u64 },
    #[error("checkpoint revision {lsm} could not be filed after what this node has stored since")]
    File { lsm: u64 },
    #[error("checkpoint revision {lsm} is no longer available on the holder")]
    PreconditionChanged { lsm: u64 },
}

/// The checkpoint this node describes or sends. Neither form is a copy made for the transfer: the
/// store and the unit's lifecycle state already hold the bytes.
pub(crate) struct CheckpointSource(Held);

enum Held {
    /// A copy this node's store selects or holds, read through one database view that keeps it
    /// readable whatever is selected later. Boxed: its reader holds that view, its chunk cursor and
    /// the store's failure report, far more than the lifecycle beside it.
    Stored(Box<SelectedCopy>),
    /// The lifecycle a unit's replicas are told of, which its node holds in memory for them while
    /// the store keeps a later one that the unit saved for this node alone.
    Offered(StdArc<BranchLifecycleCheckpoint>),
}

impl CheckpointSource {
    pub(super) fn stored(copy: SelectedCopy) -> Self {
        Self(Held::Stored(Box::new(copy)))
    }

    pub(super) fn offered(lifecycle: StdArc<BranchLifecycleCheckpoint>) -> Self {
        Self(Held::Offered(lifecycle))
    }

    fn revision(&self) -> nervix_models::CheckpointRevision {
        match &self.0 {
            Held::Stored(copy) => copy.metadata.revision(),
            Held::Offered(lifecycle) => lifecycle.revision(),
        }
    }

    pub(crate) fn length(&self) -> u64 {
        match &self.0 {
            Held::Stored(copy) => copy.metadata.length,
            Held::Offered(lifecycle) => u64::try_from(lifecycle.snapshot().payload.len())
                .verified("the length of a lifecycle held in memory fits u64"),
        }
    }

    /// What a receiver checks the copy against: its revision, length and digest. The store keeps
    /// them beside a copy. A lifecycle held in memory is hashed in place in cooperative units, so a
    /// large one never holds an async worker from its other tasks. Nothing is reserved: the bytes
    /// are already held.
    ///
    /// Non-security BLAKE3: describes checkpoint consistency; the interconnect authenticates peers.
    pub(crate) async fn describe(&self) -> StateSnapshotEnvelope {
        let lifecycle = match &self.0 {
            Held::Stored(copy) => return envelope_of(copy.metadata),
            Held::Offered(lifecycle) => lifecycle,
        };
        let unit: usize = nervix_execution::COOPERATIVE_UNIT_BYTES.arch_into();
        let mut hasher = blake3::Hasher::new();
        for chunk in lifecycle.snapshot().payload.chunks(unit) {
            hasher.update(chunk);
            nervix_execution::yield_unit().await;
        }
        let revision = self.revision();
        StateSnapshotEnvelope {
            lineage: revision.lineage,
            lsm: revision.lsm,
            length: self.length(),
            digest: *hasher.finalize().as_bytes(),
        }
    }

    /// Append the `size` bytes at `offset` to `buffer`, keeping its charge with the buffer even
    /// if the reader is cancelled during a blocking read. `offset` is where the previous read ended.
    async fn read_appending(
        self,
        executor: &Executor,
        offset: u64,
        size: usize,
        mut buffer: Vec<u8>,
        charge: Reservation,
    ) -> error_stack::Result<(Vec<u8>, Self, Reservation), RuntimePersistenceError> {
        match self.0 {
            Held::Stored(mut copy) => {
                let (buffer, copy, charge) = executor
                    .run_blocking(charge, move |charge, cancellation| {
                        cancellation
                            .check()
                            .change_context(RuntimePersistenceError::Cancelled)?;
                        let start = buffer.len();
                        let end = start
                            .checked_add(size)
                            .verified("a read ends within the copy it reads");
                        buffer.resize(end, 0);
                        let tail = buffer
                            .get_mut(start..end)
                            .verified("the buffer was just extended to the read's end");
                        copy.reader
                            .read_exact(tail)
                            .change_context(RuntimePersistenceError::InvalidCheckpointChunks)?;
                        Ok::<_, Report<RuntimePersistenceError>>((buffer, copy, charge))
                    })
                    .await
                    .change_context(RuntimePersistenceError::StorageExecution)??;
                Ok((buffer, Self(Held::Stored(copy)), charge))
            }
            Held::Offered(lifecycle) => {
                append_range(&mut buffer, &lifecycle.snapshot().payload, offset, size);
                Ok((buffer, Self::offered(lifecycle), charge))
            }
        }
    }

    /// Every byte this source sends, for a test that checks what a fetch receives.
    #[cfg(test)]
    pub(super) async fn read_whole(
        self,
        executor: &Executor,
    ) -> error_stack::Result<Vec<u8>, RuntimePersistenceError> {
        let length = usize::try_from(self.length()).assured("a test's copy fits the address space");
        let (bytes, _, _) = self
            .read_appending(
                executor,
                0,
                length,
                Vec::new(),
                executor.charge_nothing(DataKind::Source),
            )
            .await?;
        Ok(bytes)
    }

    /// Read the `size` bytes at `offset` into one chunk that `charge` covers.
    async fn read_chunk(
        self,
        executor: &Executor,
        offset: u64,
        size: usize,
        charge: Reservation,
    ) -> error_stack::Result<(ChargedBytes, Self), RuntimePersistenceError> {
        let (chunk, source, charge) = self
            .read_appending(executor, offset, size, Vec::with_capacity(size), charge)
            .await?;
        Ok((ChargedBytes::from_owned(chunk, charge), source))
    }
}

/// Appends the `size` bytes at `offset` of `held`, a checkpoint this node holds in memory, to
/// `buffer`.
fn append_range(buffer: &mut Vec<u8>, held: &[u8], offset: u64, size: usize) {
    let start = usize::try_from(offset).verified("an offset into bytes held in memory fits usize");
    let end = start
        .checked_add(size)
        .verified("a read ends within the checkpoint it reads");
    let bytes = held
        .get(start..end)
        .verified("a read lies within the checkpoint it reads");
    buffer.extend_from_slice(bytes);
}

/// A source read from its start one chunk at a time, each into the same buffer.
struct ChunkedSource {
    source: CheckpointSource,
    length: u64,
    chunk_bytes: u64,
    /// Where the next chunk starts.
    offset: u64,
    /// The chunk read last.
    buffer: Vec<u8>,
    charge: Reservation,
}

impl ChunkedSource {
    /// What the buffer holds at most, which its reader charges before the first chunk.
    fn charge(&self) -> u64 {
        self.length.min(self.chunk_bytes).max(1)
    }

    /// Read the next chunk into the buffer, or answer `None` once every byte was read.
    async fn advance(
        self,
        executor: &Executor,
    ) -> error_stack::Result<Option<Self>, RuntimePersistenceError> {
        let Self {
            source,
            length,
            chunk_bytes,
            offset,
            mut buffer,
            charge,
        } = self;
        let size = length
            .checked_sub(offset)
            .verified("every chunk ends within the copy it reads")
            .min(chunk_bytes);
        if size == 0 {
            return Ok(None);
        }
        let size_in_memory = usize::try_from(size).verified("one chunk fits the address space");
        buffer.clear();
        buffer.reserve_exact(size_in_memory);
        let (buffer, source, charge) = source
            .read_appending(executor, offset, size_in_memory, buffer, charge)
            .await?;
        Ok(Some(Self {
            source,
            length,
            chunk_bytes,
            offset: offset.checked_add(size).assured("chunks end within u64"),
            buffer,
            charge,
        }))
    }
}

/// The description of a stored or held copy.
pub(crate) fn envelope_of(metadata: CheckpointMetadata) -> StateSnapshotEnvelope {
    StateSnapshotEnvelope {
        lineage: metadata.lineage,
        lsm: metadata.lsm,
        length: metadata.length,
        digest: metadata.digest,
    }
}

/// The refusal of a checkpoint whose placement this node does not serve.
fn not_assigned(placement: &RuntimeStatePlacement) -> Report<RemoteOperationFailure> {
    let subject = RemoteOperationSubject::state(&placement.to_remote());
    Report::new(RemoteOperationFailure::unavailable(subject))
}

fn metadata_of(descriptor: &StateSnapshotEnvelope) -> CheckpointMetadata {
    CheckpointMetadata {
        lineage: descriptor.lineage,
        lsm: descriptor.lsm,
        length: descriptor.length,
        digest: descriptor.digest,
    }
}

/// How this node's store files a copy it receives.
struct ReceivedAs<'a> {
    /// The placement the copy belongs to on this node.
    placement: &'a RuntimeStatePlacement,
    /// What the copy holds, and as which revision of the placement.
    metadata: CheckpointMetadata,
}

impl Runtime {
    /// The store this node keeps checkpoints in, asked for because of the one with revision `lsm`.
    fn checkpoint_store(
        &self,
        lsm: u64,
    ) -> error_stack::Result<&Arc<RuntimeStateStore>, CheckpointTransferError> {
        self.inner
            .state_store
            .as_ref()
            .ok_or_else(|| Report::new(CheckpointTransferError::NoStore { lsm }))
    }

    /// The source of a copy this node holds for `placement`.
    pub(super) fn held_copy_source(
        &self,
        placement: &RuntimeStatePlacement,
        copy: &HeldCopy,
    ) -> error_stack::Result<CheckpointSource, StateReplicationError> {
        let failure = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        let store = self
            .checkpoint_store(copy.lsm())
            .change_context_lazy(failure)?;
        let reader = store
            .held_copy_reader(placement, copy)
            .change_context_lazy(failure)?;
        Ok(CheckpointSource::stored(SelectedCopy {
            metadata: copy.metadata(),
            reader,
        }))
    }

    /// Stream what `request` reads to `node`, the node that sent it. The state handle is selected
    /// at admission. Only the exact revision requested satisfies the stream: no request may
    /// silently receive a different one. A placement this node no longer serves, such as one a
    /// WASM state reset replaced, refuses the stream as a changed precondition, so its requester
    /// can ask for what replaced it.
    pub(crate) async fn stream_state_checkpoint(
        &self,
        node: &ClusterNodeName,
        request: FetchStateCheckpoint,
    ) -> Result<StreamingResponse, Report<StreamHandlerError>> {
        let placement = RuntimeStatePlacement::from_remote(request.placement)
            .map_err(StreamHandlerError::with_cause)?;
        let Some(admitted) = self.resolve_state_replication_request(&placement) else {
            return Err(
                not_assigned(&placement).change_context(StreamHandlerError::PreconditionChanged)
            );
        };
        let admitted = admitted.asked_by(node);
        let source = self
            .owned_checkpoint_source(
                &self.inner.executor,
                admitted,
                request.read,
                nervix_models::CheckpointRevision::new(request.lineage, request.lsm),
            )
            .await
            .map_err(StreamHandlerError::with_cause)?;
        let Some(source) = source else {
            return Err(
                Report::new(StreamHandlerError::PreconditionChanged).attach_printable(format!(
                    "{placement} no longer holds checkpoint revision {}",
                    request.lsm
                )),
            );
        };
        if source.revision().lineage != request.lineage {
            return Err(
                Report::new(StreamHandlerError::PreconditionChanged).attach_printable(format!(
                    "{placement} no longer holds the requested checkpoint history"
                )),
            );
        }
        tracing::debug!(%placement, lsm = request.lsm, length = source.length(), "streaming runtime checkpoint");
        Ok(self.stream_checkpoint_source(source))
    }

    /// What `request` reads of the placement it admitted at revision `lsm`, or `None` when this
    /// node no longer holds that revision. A Kafka start seed captured for the read is charged
    /// through `executor`, which may draw from its caller's allowance.
    pub(super) async fn owned_checkpoint_source(
        &self,
        executor: &Executor,
        admitted: StateReplicationRequest,
        read: StateCheckpointRead,
        revision: nervix_models::CheckpointRevision,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        let placement = admitted.placement.clone();
        let lsm = revision.lsm;
        match read {
            StateCheckpointRead::KafkaStartOffer => {
                let offer = self.offered_kafka_start_copy(&placement, lsm)?;
                return self.held_copy_source(&placement, &offer).map(Some);
            }
            StateCheckpointRead::KafkaStartSeed {
                generation,
                selection,
            } => {
                let seed = self
                    .kafka_start_seed_copy(executor, &placement, generation, selection)
                    .await?;
                return if seed.lsm() >= lsm {
                    self.held_copy_source(&placement, &seed).map(Some)
                } else {
                    Ok(None)
                };
            }
            StateCheckpointRead::IngestorUnits(selection) => {
                let projected = self.projected_ingestor_unit_copy(&placement, selection, lsm)?;
                return self.held_copy_source(&placement, &projected).map(Some);
            }
            StateCheckpointRead::Published | StateCheckpointRead::HandoffCapture => {}
        }
        if read == StateCheckpointRead::Published
            && admitted.owner
            && let Some(store) = self.inner.state_store.as_ref()
            && let Some(state) = admitted.state.as_ref()
            && let ReplicatedState::Inferencer(state) = state.as_ref()
        {
            // An inferencer goes on after each batch, so a newer copy may have replaced the one the
            // node was told of, which the state then still keeps for it.
            let copy = state
                .open_described(admitted.asked_by.as_ref(), revision, store)
                .change_context(StateReplicationError::Capture { placement })?;
            return Ok(copy.map(CheckpointSource::stored));
        }
        // The description stored the revision it described, so a fetch of it reads the store
        // without encoding the live state again; the receiver still checks the digest.
        if let Some(store) = self.inner.state_store.as_ref()
            && let Some(copy) =
                store
                    .selected_copy(&placement)
                    .change_context(StateReplicationError::Capture {
                        placement: placement.clone(),
                    })?
            && copy.metadata.revision() == revision
        {
            return Ok(Some(CheckpointSource::stored(copy)));
        }
        let request = match read {
            StateCheckpointRead::HandoffCapture => StateReplicationRequest {
                placement: admitted.placement,
                state: None,
                owner: false,
                asked_by: None,
            },
            _ => admitted,
        };
        let source = self
            .answer_state_sync_request(
                request,
                lsm.checked_sub(1)
                    .map(|before| nervix_models::CheckpointRevision::new(revision.lineage, before)),
            )
            .await?;
        Ok(source.filter(|source| source.revision() == revision))
    }

    /// Send `source` in chunks of the bulk chunk size. Each chunk is read where it is held only as
    /// the transport asks for it. Its Transfer charge follows it through the send.
    pub(crate) fn stream_checkpoint_source(&self, source: CheckpointSource) -> StreamingResponse {
        StreamingResponse::new(source.length(), self.checkpoint_chunks(source))
    }

    /// A checkpoint body also used by streams that place their own header before it.
    pub(super) fn checkpoint_chunks(
        &self,
        source: CheckpointSource,
    ) -> impl Stream<Item = Result<ChargedBytes, Report<StreamHandlerError>>> + Send + 'static {
        let length = source.length();
        let executor = self.inner.executor.clone();
        let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64().max(1);
        stream::unfold(Some((source, 0_u64)), move |state| {
            let executor = executor.clone();
            async move {
                let (source, offset) = state?;
                if offset >= length {
                    return None;
                }
                let size = length
                    .checked_sub(offset)
                    .verified("the stream reads only while its offset is below its length")
                    .min(chunk_bytes);
                let charge = match executor.reserve(DataKind::Transfer, size).await {
                    Ok(charge) => charge,
                    Err(error) => return Some((Err(StreamHandlerError::with_cause(error)), None)),
                };
                let read = source
                    .read_chunk(
                        &executor,
                        offset,
                        usize::try_from(size).verified("one chunk fits the address space"),
                        charge,
                    )
                    .await;
                match read {
                    Ok((chunk, source)) => Some((
                        Ok(chunk),
                        Some((
                            source,
                            offset.checked_add(size).assured("chunks end within u64"),
                        )),
                    )),
                    Err(error) => Some((Err(StreamHandlerError::with_cause(error)), None)),
                }
            }
        })
    }

    /// The source of the revision `descriptor` names when this node reads it from itself, checked
    /// against the description. What the read captures is charged through `executor`, which may
    /// draw from its caller's allowance.
    async fn local_checkpoint_source(
        &self,
        executor: &Executor,
        placement: &RuntimeStatePlacement,
        descriptor: &StateSnapshotEnvelope,
        read: StateCheckpointRead,
    ) -> error_stack::Result<CheckpointSource, StateReplicationError> {
        let failure = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        let admitted = self
            .resolve_state_replication_request(placement)
            .unwrap_or_else(|| StateReplicationRequest {
                placement: placement.clone(),
                state: None,
                owner: false,
                asked_by: None,
            });
        let source = self
            .owned_checkpoint_source(executor, admitted, read, descriptor.revision())
            .await?
            .ok_or_else(|| {
                Report::new(CheckpointTransferError::Truncated {
                    lsm: descriptor.lsm,
                    described: descriptor.length,
                    received: 0,
                })
                .change_context(failure())
            })?;
        let described = source.describe().await;
        if described.revision() != descriptor.revision()
            || described.length != descriptor.length
            || described.digest != descriptor.digest
        {
            return Err(Report::new(CheckpointTransferError::DigestMismatch {
                lsm: descriptor.lsm,
            })
            .change_context(failure()));
        }
        Ok(source)
    }

    /// Receive the revision `descriptor` names into this node's store, holding about one chunk of
    /// it in memory at a time. A partial, extra or corrupted body never becomes a complete copy,
    /// and its chunks are reclaimed.
    ///
    /// Non-security BLAKE3: checks received checkpoint bytes; peer/placement admission is separate.
    pub(super) async fn receive_state_checkpoint(
        &self,
        target: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        descriptor: &StateSnapshotEnvelope,
        read: StateCheckpointRead,
    ) -> error_stack::Result<ReceivedCopy, StateReplicationError> {
        let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            Report::new(StateReplicationError::DispatcherUnavailable {
                target: target.clone(),
                placement: placement.clone(),
            })
        })?;
        let local = if target == dispatcher.local_node_id()
            && !matches!(read, StateCheckpointRead::Published)
        {
            Some(
                self.local_checkpoint_source(&self.inner.executor, placement, descriptor, read)
                    .await?,
            )
        } else {
            None
        };
        let into = ReceivedAs {
            placement,
            metadata: metadata_of(descriptor),
        };
        self.receive_checkpoint_from(target, placement, into, descriptor, read, local)
            .await
    }

    /// Receive the released revision `descriptor` names of a partition key's `placement` from
    /// `holder` into this node's store, as a copy of `into`. A holder on this node that still holds
    /// the revision copies it from itself, and one that no longer serves `placement` refuses it;
    /// any other holder serves it over the interconnect.
    ///
    /// The copy leaves the holder's history for the one in which this node forms the state of
    /// `into`, under the revision [`taken_over_revision`] gives it.
    pub(super) async fn receive_released_checkpoint_into(
        &self,
        holder: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        into: &RuntimeStatePlacement,
        descriptor: &StateSnapshotEnvelope,
    ) -> error_stack::Result<ReceivedCopy, StateReplicationError> {
        let failure = || StateReplicationError::Request {
            target: holder.clone(),
            placement: placement.clone(),
        };
        let local = match self.inner.remote_dispatcher.load().as_deref() {
            Some(dispatcher) => dispatcher.local_node_id() == holder,
            None => true,
        };
        let mut local_source = None;
        if local {
            let Some(admitted) = self.resolve_state_replication_request(placement) else {
                return Err(not_assigned(placement)
                    .change_context(CheckpointTransferError::PreconditionChanged {
                        lsm: descriptor.lsm,
                    })
                    .change_context(failure()));
            };
            let source = self
                .owned_checkpoint_source(
                    &self.inner.executor,
                    admitted,
                    StateCheckpointRead::Published,
                    descriptor.revision(),
                )
                .await?;
            let Some(source) = source else {
                return Err(Report::new(CheckpointTransferError::PreconditionChanged {
                    lsm: descriptor.lsm,
                })
                .attach_printable(format!(
                    "{placement} no longer holds checkpoint revision {}",
                    descriptor.lsm
                ))
                .change_context(failure()));
            };
            if source.revision().lineage != descriptor.lineage {
                return Err(Report::new(CheckpointTransferError::PreconditionChanged {
                    lsm: descriptor.lsm,
                })
                .attach_printable(format!(
                    "{placement} no longer holds the requested checkpoint history"
                ))
                .change_context(failure()));
            }
            local_source = Some(source);
        }
        let kept = self
            .checkpoint_store(descriptor.lsm)
            .change_context_lazy(failure)?
            .latest_checkpoint_revision(into)
            .change_context_lazy(failure)?;
        let history = into.checkpoint_lineage.current();
        let revision = taken_over_revision(descriptor.revision(), history, kept);
        let into = ReceivedAs {
            placement: into,
            metadata: CheckpointMetadata {
                lineage: revision.lineage,
                lsm: revision.lsm,
                ..metadata_of(descriptor)
            },
        };
        self.receive_checkpoint_from(
            holder,
            placement,
            into,
            descriptor,
            StateCheckpointRead::Published,
            local_source,
        )
        .await
    }

    /// `received`, a released copy, filed after everything this node has stored of the same
    /// placement by now. An outdated branch of the key that ran here until the copy had arrived can
    /// have saved its state since the copy got its number, and stores once more as it ends.
    ///
    /// The copy changes its number on this node alone, because the holder it came from can be lost
    /// by now.
    pub(super) async fn file_after_stored(
        &self,
        received: ReceivedCopy,
    ) -> error_stack::Result<ReceivedCopy, CheckpointTransferError> {
        let metadata = received.metadata();
        let filing = || CheckpointTransferError::File { lsm: metadata.lsm };
        let store = self.checkpoint_store(metadata.lsm)?;
        let stored = store
            .latest_checkpoint_revision(received.placement())
            .change_context_lazy(filing)?;
        let revision = taken_over_revision(metadata.revision(), metadata.lineage, stored);
        if revision == metadata.revision() {
            return Ok(received);
        }
        let placement = received.placement().clone();
        let held = received.into_held().await.change_context_lazy(filing)?;
        let source = self
            .held_copy_source(&placement, &held)
            .change_context_lazy(filing)?;
        let metadata = CheckpointMetadata {
            lsm: revision.lsm,
            ..metadata
        };
        self.copy_held_source(store, source, &placement, metadata)
            .await
            .change_context_lazy(filing)?
            .finish()
            .await
            .change_context_lazy(filing)
    }
    /// Receive the revision `descriptor` names into this node's store as `into` says, from `local`
    /// when this node holds it, and otherwise from `target` over the interconnect.
    async fn receive_checkpoint_from(
        &self,
        target: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        into: ReceivedAs<'_>,
        descriptor: &StateSnapshotEnvelope,
        read: StateCheckpointRead,
        local: Option<CheckpointSource>,
    ) -> error_stack::Result<ReceivedCopy, StateReplicationError> {
        let failure = || StateReplicationError::Request {
            target: target.clone(),
            placement: placement.clone(),
        };
        let store = self
            .checkpoint_store(descriptor.lsm)
            .change_context_lazy(failure)?;
        let receiver = if let Some(source) = local {
            self.copy_held_source(store, source, into.placement, into.metadata)
                .await
                .change_context_lazy(failure)?
        } else {
            let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
                Report::new(StateReplicationError::DispatcherUnavailable {
                    target: target.clone(),
                    placement: placement.clone(),
                })
            })?;
            let (mut body, buffer) = dispatcher
                .request_stream_with_buffer(
                    target,
                    FetchStateCheckpoint {
                        lineage: descriptor.lineage,
                        placement: placement.to_remote(),
                        lsm: descriptor.lsm,
                        read,
                    },
                    CopyReceiver::chunk_charge(&into.metadata),
                )
                .await
                .change_context_lazy(failure)?;
            if body.content_length() != descriptor.length {
                return Err(Report::new(CheckpointTransferError::StreamLength {
                    lsm: descriptor.lsm,
                    described: descriptor.length,
                    opened: body.content_length(),
                })
                .change_context(failure()));
            }
            let mut receiver = RuntimeStateStore::receive_copy_within(
                store,
                into.placement,
                into.metadata,
                buffer,
            )
            .await
            .change_context_lazy(failure)?;
            let mut started = false;
            while let Some(chunk) = body.next_chunk().await.change_context_lazy(failure)? {
                nervix_primitives::task::consume_budget().await;
                if u64::try_from(chunk.len()).verified("a received chunk fits u64")
                    > receiver.remaining()
                {
                    return Err(Report::new(CheckpointTransferError::ExcessBytes {
                        lsm: descriptor.lsm,
                        described: descriptor.length,
                    })
                    .change_context(failure()));
                }
                receiver
                    .write(chunk.as_ref())
                    .await
                    .change_context_lazy(failure)?;
                if !started {
                    started = true;
                    self.inner
                        .fault_injection
                        .interrupt_started_state_transfer_if_armed(
                            dispatcher.local_node_id(),
                            target,
                            placement.unit,
                            into.placement.unit,
                            &body,
                        )
                        .await;
                }
            }
            receiver
        };
        let error = match receiver.finish().await {
            Ok(received) => {
                tracing::debug!(%placement, target = %target, lsm = descriptor.lsm, length = descriptor.length, "received runtime checkpoint into the state store");
                return Ok(received);
            }
            Err(error) => error,
        };
        let transfer = match error.current_context() {
            CopyReceiveError::Truncated { received } => CheckpointTransferError::Truncated {
                lsm: descriptor.lsm,
                described: descriptor.length,
                received: *received,
            },
            CopyReceiveError::DigestMismatch => CheckpointTransferError::DigestMismatch {
                lsm: descriptor.lsm,
            },
            CopyReceiveError::Storage => CheckpointTransferError::Read {
                lsm: descriptor.lsm,
            },
        };
        Err(error.change_context(transfer).change_context(failure()))
    }

    /// Copy `source`, a copy this node holds, into `store` as a copy of `into` that `metadata`
    /// describes, returning the receiver to finish. The receiver's chunk and the chunk it reads at a
    /// time come from one charge taken while the copy holds nothing, so it never waits for memory
    /// while it holds some.
    pub(super) async fn copy_held_source(
        &self,
        store: &Arc<RuntimeStateStore>,
        source: CheckpointSource,
        into: &RuntimeStatePlacement,
        metadata: CheckpointMetadata,
    ) -> error_stack::Result<CopyReceiver, RuntimePersistenceError> {
        let chunks = self.chunks_of(source);
        let read_bytes = chunks.charge();
        let receiver_bytes = CopyReceiver::chunk_charge(&metadata);
        let charge = self
            .inner
            .executor
            .reserve(
                DataKind::Quiesce,
                receiver_bytes
                    .checked_add(read_bytes)
                    .assured("two chunks of bounded size fit u64"),
            )
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let (receiver_charge, read_charge) = charge
            .split(receiver_bytes)
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let mut receiver =
            RuntimeStateStore::receive_copy_within(store, into, metadata, receiver_charge).await?;
        let mut unread = ChunkedSource {
            charge: read_charge,
            ..chunks
        };
        while let Some(read) = unread.advance(&self.inner.executor).await? {
            nervix_primitives::task::consume_budget().await;
            receiver.write(&read.buffer).await?;
            unread = read;
        }
        Ok(receiver)
    }

    /// Read the first `length` bytes of `source`, a copy this node holds that is at least as long,
    /// one chunk at a time, and keep none.
    pub(super) async fn read_held_source(
        &self,
        source: CheckpointSource,
        length: u64,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let mut unread = ChunkedSource {
            length,
            ..self.chunks_of(source)
        };
        unread.charge = self
            .inner
            .executor
            .reserve(DataKind::Quiesce, unread.charge())
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        while let Some(read) = unread.advance(&self.inner.executor).await? {
            nervix_primitives::task::consume_budget().await;
            unread = read;
        }
        Ok(())
    }

    /// `source` from its start, in chunks of this node's bulk chunk size.
    fn chunks_of(&self, source: CheckpointSource) -> ChunkedSource {
        let chunk_bytes = self
            .inner
            .executor
            .limits()
            .bulk_chunk_bytes
            .as_u64()
            .max(1);
        ChunkedSource {
            length: source.length(),
            source,
            chunk_bytes,
            offset: 0,
            buffer: Vec::new(),
            charge: self.inner.executor.charge_nothing(DataKind::Quiesce),
        }
    }

    /// Receive `source`, what another runtime of this process holds of `placement`, into this
    /// node's store as the interconnect would, for owner tests and benchmarks.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) async fn receive_in_process(
        &self,
        placement: &RuntimeStatePlacement,
        source: CheckpointSource,
    ) -> error_stack::Result<ReceivedCopy, StateReplicationError> {
        let failure = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        let descriptor = source.describe().await;
        let store = self
            .inner
            .state_store
            .as_ref()
            .ok_or_else(|| Report::new(failure()))?;
        let receiver = self
            .copy_held_source(store, source, placement, metadata_of(&descriptor))
            .await
            .change_context_lazy(failure)?;
        receiver.finish().await.change_context_lazy(failure)
    }

    /// Every byte of `source` in one buffer, for owner tests and benchmarks that answer a request
    /// a replica decodes at once.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) async fn read_in_process(
        &self,
        source: CheckpointSource,
    ) -> error_stack::Result<
        (PersistedRuntimeStateEntry, nervix_execution::Reservation),
        RuntimePersistenceError,
    > {
        let revision = source.revision();
        let length = source.length();
        let mut source = source;
        let mut payload = Vec::new();
        let mut offset = 0_u64;
        let mut admission = self.inner.executor.charge_nothing(DataKind::Source);
        let chunk_bytes = self
            .inner
            .executor
            .limits()
            .bulk_chunk_bytes
            .as_u64()
            .max(1);
        while offset < length {
            let size = length
                .checked_sub(offset)
                .verified("the read runs only while its offset is below its length")
                .min(chunk_bytes);
            let (read, next, charge) = source
                .read_appending(
                    &self.inner.executor,
                    offset,
                    usize::try_from(size).verified("one chunk fits the address space"),
                    payload,
                    admission,
                )
                .await?;
            payload = read;
            source = next;
            admission = charge;
            offset = offset.checked_add(size).assured("chunks end within u64");
        }
        Ok((
            PersistedRuntimeStateEntry {
                lineage: revision.lineage,
                lsm: revision.lsm,
                payload,
            },
            admission,
        ))
    }

    /// Receive the revision `descriptor` names into one buffer, for a node that decodes it at once.
    /// A remote checkpoint first streams to disk and releases its Transfer buffers. The native
    /// decoder admits its exact length through `executor` before it materializes the payload.
    ///
    /// Non-security BLAKE3: checks selected checkpoint bytes; peer/placement admission is separate.
    pub(super) async fn fetch_state_checkpoint_charged(
        &self,
        executor: &Executor,
        target: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        descriptor: &StateSnapshotEnvelope,
        read: StateCheckpointRead,
    ) -> error_stack::Result<
        (PersistedRuntimeStateEntry, nervix_execution::Reservation),
        StateReplicationError,
    > {
        let failure = || StateReplicationError::Request {
            target: target.clone(),
            placement: placement.clone(),
        };
        let capacity = usize::try_from(descriptor.length).map_err(|_| {
            Report::new(CheckpointTransferError::AddressSpace {
                length: descriptor.length,
            })
            .change_context(failure())
        })?;
        let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            Report::new(StateReplicationError::DispatcherUnavailable {
                target: target.clone(),
                placement: placement.clone(),
            })
        })?;
        let admission_kind = executor.working_data_kind(DataKind::Source);
        if target != dispatcher.local_node_id() || matches!(read, StateCheckpointRead::Published) {
            // A known length lets us take disk room before leasing a transfer window.
            let room = self
                .inner
                .snapshot_staging
                .reserve(descriptor.length)
                .await
                .change_context_lazy(failure)?;
            let mut staged = room.open().await.change_context_lazy(failure)?;
            let mut body = dispatcher
                .request_stream(
                    target,
                    FetchStateCheckpoint {
                        lineage: descriptor.lineage,
                        placement: placement.to_remote(),
                        lsm: descriptor.lsm,
                        read,
                    },
                )
                .await
                .change_context_lazy(failure)?;
            if body.content_length() != descriptor.length {
                return Err(Report::new(CheckpointTransferError::StreamLength {
                    lsm: descriptor.lsm,
                    described: descriptor.length,
                    opened: body.content_length(),
                })
                .change_context(failure()));
            }
            while let Some(chunk) = body.next_received().await.change_context_lazy(failure)? {
                nervix_primitives::task::consume_budget().await;
                staged
                    .write_chunk(chunk)
                    .await
                    .change_context_lazy(failure)?;
            }
            drop(body);
            let mut staged = match staged.finish(descriptor.digest).await {
                Ok(staged) => staged,
                Err(error)
                    if matches!(
                        error.current_context(),
                        super::SnapshotStagingError::DigestMismatch
                    ) =>
                {
                    return Err(error
                        .change_context(CheckpointTransferError::DigestMismatch {
                            lsm: descriptor.lsm,
                        })
                        .change_context(failure()));
                }
                Err(error) => return Err(error.change_context(failure())),
            };
            let admission = executor
                .reserve(admission_kind, descriptor.length.max(1))
                .await
                .change_context_lazy(failure)?;
            let bytes = staged
                .read_admitted(descriptor.length, admission)
                .await
                .change_context_lazy(failure)?;
            let (payload, admission) = bytes
                .try_into_parts()
                .verified("reading the staged checkpoint returns one owned allocation");
            return Ok((
                PersistedRuntimeStateEntry {
                    lineage: descriptor.lineage,
                    lsm: descriptor.lsm,
                    payload,
                },
                admission,
            ));
        }

        let mut source = self
            .local_checkpoint_source(executor, placement, descriptor, read)
            .await?;
        let mut admission = executor
            .reserve(admission_kind, descriptor.length.max(1))
            .await
            .change_context_lazy(failure)?;
        let mut payload = Vec::with_capacity(capacity);
        let mut hasher = blake3::Hasher::new();
        let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64();
        let mut offset = 0_u64;
        while offset < descriptor.length {
            nervix_primitives::task::consume_budget().await;
            let size = descriptor
                .length
                .checked_sub(offset)
                .verified("the read runs only while its offset is below its length")
                .min(chunk_bytes);
            let start = payload.len();
            let (read, next, charge) = source
                .read_appending(
                    executor,
                    offset,
                    usize::try_from(size).verified("one chunk fits the address space"),
                    payload,
                    admission,
                )
                .await
                .change_context_lazy(failure)?;
            payload = read;
            hasher.update(
                payload
                    .get(start..)
                    .verified("the chunk was appended after the bytes read before it"),
            );
            source = next;
            admission = charge;
            offset = offset.checked_add(size).assured("chunks end within u64");
        }
        if payload.len() != capacity {
            return Err(Report::new(CheckpointTransferError::Truncated {
                lsm: descriptor.lsm,
                described: descriptor.length,
                received: u64::try_from(payload.len()).assured("received bytes fit u64"),
            })
            .change_context(failure()));
        }
        if hasher.finalize().as_bytes() != &descriptor.digest {
            return Err(Report::new(CheckpointTransferError::DigestMismatch {
                lsm: descriptor.lsm,
            })
            .change_context(failure()));
        }
        tracing::debug!(%placement, target = %target, lsm = descriptor.lsm, length = descriptor.length, "verified runtime checkpoint stream");
        Ok((
            PersistedRuntimeStateEntry {
                lineage: descriptor.lineage,
                lsm: descriptor.lsm,
                payload,
            },
            admission,
        ))
    }
}

#[cfg(test)]
#[path = "state_checkpoint_transfer_tests.rs"]
mod tests;
