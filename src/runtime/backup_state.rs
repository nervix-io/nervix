//! Capturing the runtime checkpoint kinds and fresh materialized generations at a domain cut.
//!
//! Layer: data plane.
//! - **Owns.** For the entities the node is the scheduled primary of, forcing Kafka and
//!   branch-lifecycle publications, then listing one database snapshot and reading only the
//!   checkpoints the cut archives, reattaching typed branch keys
//!   from lifecycle checkpoints for the branches that need them, handing Kafka offset and
//!   lifecycle checkpoints on in that snapshot and reading each one whole under its own admitted
//!   charge, taking each WASM guest's newest save after those offsets, from memory where the store
//!   does not hold it yet and from its checkpoint otherwise, retaining it until its scheduled
//!   generation is checked and streaming selected saves one at a time, selecting stored
//!   materialized readers for stopped domains or fresh shared Arrow rows
//!   under the assignment barrier for running and paused domains, and taking each active
//!   deduplicator, window and inferencer branch from the generation its branch task published or, without
//!   one, from its checkpoint.
//! - **Depends on.** Branch-local state, the runtime state store, the bounded executor's memory
//!   classes, and typed placement envelopes.
//! - **Must not know.** Archive records, backup command execution, or restore planning.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "backup capture and stopped-domain restore inspect or install one domain state \
                  generation; checkpoint publishers override this lifecycle default"
    )
)]

use std::io::{Read, Write};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{Cancellation, Executor, Reservation};
use nervix_interconnect::StatePlacementEnvelope;
use nervix_models::{
    BranchKeyFingerprint, ConnectorKind, DomainName, DomainNodeRef, DomainStatus, ModelKind,
    ModelName, NodeRef, NodeUnitRef, OwnershipStateComponent, Timestamp,
};
use nervix_recovery::Reported as _;
use strum::IntoEnumIterator as _;
use thiserror::Error;

pub(in crate::runtime) mod stored_branch;
use stored_branch::StoredBranchCheckpoint;

use super::{
    BranchKey, BranchSnapshotEntry, CapturedDeduplicatorKeyspace, CapturedWindow,
    MaterializedGeneration, OwnershipHandoffError, OwnershipHandoffResult,
    ReplicatedKafkaOffsetState, ReplicatedMaterializedRelayState, ReplicatedWasmProcessorState,
    Runtime, RuntimeStateKind, RuntimeStatePlacement, RuntimeStateStore, ScheduledNodeTask,
    UnitCheckpointPurpose,
    backup_capture_fence::{BackupCaptureFence, BackupPublication},
    branch_lru_state::{LifecycleBranches, NativeBranchLifecycle, write_branch_lru_snapshot},
    kafka_offset_state::{KafkaOffsetPositions, NativeKafkaOffsets, write_offset_payload},
    processor_branch_events::CheckpointsWithoutLiveState,
    state_store::{
        RuntimePersistenceError, StoredPlacement,
        checkpoint_reader::{AlignedCheckpoint, ListedCheckpoint},
        generation::CheckpointMetadata,
        restored_uploads::{RestoredUploadIdentity, UploadStart},
    },
    wasm_state::GuestSave,
};

/// One WASM branch's newest guest save, retained by the cut until selected for its staged section.
/// The payload is opened only after the scheduled generation is checked.
pub(crate) struct CapturedGuestSave {
    pub(crate) placement: StatePlacementEnvelope,
    pub(crate) branch_fingerprint: Option<BranchKeyFingerprint>,
    source: GuestSaveSource,
}

/// Where a cut found one branch's newest guest save.
enum GuestSaveSource {
    /// In the store the cut listed. The bytes stay in the cut's database view. Boxed: a listed
    /// checkpoint holds that view and what it was listed as, far more than the shared save beside it.
    Stored {
        checkpoint: Box<ListedCheckpoint>,
        stored_bytes: u64,
    },
    /// In the branch's memory alone. The cut shares the save with the branch until its section is
    /// staged.
    Memory(GuestSave),
}

/// A guest whose newest save this node keeps in memory, as a cut read it.
struct ResidentGuest {
    branch: super::Arc<ReplicatedWasmProcessorState>,
    /// The newest save, or `None` when this node's store holds it as well.
    unstored: Option<GuestSave>,
}

/// What a cut read from this node's store before it read any guest's newest save.
struct StoredCut {
    /// Every checkpoint the cut archives except the guests' own.
    checkpoints: Vec<ListedCheckpoint>,
}

/// Everything a cut reads before it selects what it archives. Only [`StoredCut::read_guests`]
/// makes one, so no guest's save is read before the offsets beside it.
struct ReadCut {
    /// Every checkpoint the cut archives except the guests' own.
    checkpoints: Vec<ListedCheckpoint>,
    guests: Vec<ResidentGuest>,
    /// The guests' checkpoints, listed after their memory was read.
    stored_guests: Vec<ListedCheckpoint>,
}

/// What a cut archives of the checkpoints it listed, except the guests' own.
#[derive(Default)]
struct CapturedCheckpoints {
    native_metadata: Vec<CapturedNativeMetadata>,
    branch_states: Vec<CapturedBranchState>,
    materialized: Vec<CapturedStoredMaterializedRelay>,
}

impl CapturedGuestSave {
    /// An upper bound of the save's size, which its staged section must have room for.
    pub(crate) fn staged_bytes(&self) -> u64 {
        match &self.source {
            GuestSaveSource::Stored { stored_bytes, .. } => *stored_bytes,
            GuestSaveSource::Memory(save) => save.stored().len().arch_into(),
        }
    }

    /// The memory reading a stored save takes: the Fjall value and its decoded inline copy with
    /// room for conversion. `None` for a save in memory, which is read where it lies. Transfer
    /// buffers are charged separately to the bulk staging reservation.
    pub(crate) fn conversion_bytes(
        &self,
    ) -> error_stack::Result<Option<u64>, BackupStateCaptureError> {
        let GuestSaveSource::Stored { stored_bytes, .. } = &self.source else {
            return Ok(None);
        };
        let conversion = stored_bytes.checked_mul(3).ok_or_else(|| {
            Report::new(BackupStateCaptureError::Admission {
                entity: self.placement.identifier.clone(),
            })
        })?;
        Ok(Some(conversion))
    }

    /// The save's revision and a reader of its bytes, both from one read.
    fn open(&self) -> error_stack::Result<(u64, Box<dyn Read + '_>), BackupStateCaptureError> {
        match &self.source {
            GuestSaveSource::Stored { checkpoint, .. } => {
                let (revision, reader) = checkpoint
                    .open_with_revision()
                    .change_context(BackupStateCaptureError::Storage)?;
                Ok((revision, Box::new(reader)))
            }
            GuestSaveSource::Memory(save) => Ok((save.revision().get(), Box::new(save.stored()))),
        }
    }

    /// Read this one save from the cut and stream it to a quota-owned section. The returned
    /// revision comes from the same read as its bytes. An armed interruption stops between chunks.
    pub(crate) fn write(
        &self,
        output: &mut dyn Write,
        cancellation: &Cancellation,
        interrupt_after_chunks: Option<u64>,
    ) -> error_stack::Result<u64, BackupStateCaptureError> {
        cancellation
            .check()
            .change_context(BackupStateCaptureError::Cancelled)?;
        let (revision, mut reader) = self.open()?;
        let mut block = [0_u8; RESTORE_STATE_CHUNK_BYTES];
        let mut chunks = 0_u64;
        loop {
            cancellation
                .check()
                .change_context(BackupStateCaptureError::Cancelled)?;
            if interrupt_after_chunks.is_some_and(|limit| chunks >= limit) {
                return Err(Report::new(BackupStateCaptureError::GuestSaveInterrupted {
                    entity: self.placement.identifier.clone(),
                }));
            }
            let count = reader
                .read(&mut block)
                .map_err(Report::new)
                .change_context(BackupStateCaptureError::Storage)?;
            if count == 0 {
                break;
            }
            output
                .write_all(&block[..count])
                .map_err(Report::new)
                .change_context(BackupStateCaptureError::Storage)?;
            chunks += 1;
        }
        Ok(revision)
    }
}

/// One domain cut, including the materialized source selected by the domain's lifecycle.
/// One node's share of a backup cut: the domain, whether it is quiesced, its status, and the
/// entities the cut's schedule names this node the primary of.
#[derive(Clone, Copy)]
pub(crate) struct BackupCut<'a> {
    pub(crate) domain: &'a DomainName,
    pub(crate) quiesced: bool,
    pub(crate) status: &'a DomainStatus,
    pub(crate) primaries: &'a ahash::HashSet<NodeUnitRef>,
}

pub(crate) struct CapturedDomainState {
    pub(crate) guest_saves: Vec<CapturedGuestSave>,
    /// The Kafka offset and branch lifecycle checkpoints, still in the cut's database snapshot.
    pub(crate) native_metadata: Vec<CapturedNativeMetadata>,
    pub(crate) materialized: CapturedMaterializedState,
    /// The deduplicator keyspaces and windows of the branches the captured lifecycles hold.
    pub(crate) branch_states: Vec<CapturedBranchState>,
}

/// A Kafka offset or branch lifecycle checkpoint of the cut. It stays in the cut's database
/// snapshot until its section is written, and is then read whole under an admitted charge, one
/// checkpoint at a time, rather than with the rest of the cut.
pub(crate) struct CapturedNativeMetadata {
    pub(crate) placement: StatePlacementEnvelope,
    checkpoint: ListedCheckpoint,
    stored_bytes: u64,
}

impl CapturedNativeMetadata {
    /// The memory reading this checkpoint and converting it takes, which its reader's
    /// Data charge must cover.
    pub(crate) fn conversion_bytes(&self) -> error_stack::Result<u64, BackupStateCaptureError> {
        native_conversion_bytes(self.stored_bytes).ok_or_else(|| {
            Report::new(BackupStateCaptureError::Admission {
                entity: self.checkpoint.placement.identifier.clone(),
            })
        })
    }

    /// After conversion, the read buffers are gone. The aligned payload stays live, and Kafka's
    /// partition ordering can take up to another payload's worth of memory.
    pub(crate) fn retain_conversion(
        &self,
        conversion: Reservation,
    ) -> error_stack::Result<Reservation, BackupStateCaptureError> {
        let admission = || BackupStateCaptureError::Admission {
            entity: self.checkpoint.placement.identifier.clone(),
        };
        let retained = if self.checkpoint.placement.state.kind() == RuntimeStateKind::KafkaOffset {
            self.stored_bytes
                .checked_mul(2)
                .ok_or_else(|| Report::new(admission()))?
        } else {
            self.stored_bytes
        };
        let (retained, read_buffers) = conversion.split(retained).change_context_lazy(admission)?;
        drop(read_buffers);
        Ok(retained)
    }

    /// Reads and validates a branch lifecycle checkpoint. The caller holds its conversion charge.
    pub(crate) fn read_branch_lifecycle(
        &self,
        cancellation: &Cancellation,
    ) -> error_stack::Result<NativeLifecycleCheckpoint, BackupStateCaptureError> {
        read_native_lifecycle(&self.checkpoint, cancellation)
    }

    /// Reads and validates a Kafka offset checkpoint and orders its partitions. The caller holds
    /// its conversion charge.
    pub(crate) fn read_kafka_offsets(
        &self,
        cancellation: &Cancellation,
    ) -> error_stack::Result<NativeKafkaCheckpoint, BackupStateCaptureError> {
        let entity = &self.checkpoint.placement.identifier;
        let aligned = self
            .checkpoint
            .read_aligned(|| {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)
            })
            .change_context_lazy(|| BackupStateCaptureError::KafkaOffsets {
                entity: entity.clone(),
            })?;
        NativeKafkaCheckpoint::validate(aligned, entity, cancellation)
    }
}

/// A stored branch lifecycle checkpoint read for one section: its revision and its validated
/// branches.
pub(crate) struct NativeLifecycleCheckpoint {
    pub(crate) revision: u64,
    lifecycle: NativeBranchLifecycle,
}

impl NativeLifecycleCheckpoint {
    /// Validates the lifecycle checkpoint of `entity` read into alignment.
    pub(in crate::runtime) fn validate(
        checkpoint: AlignedCheckpoint,
        entity: &ModelName,
        cancellation: &Cancellation,
    ) -> error_stack::Result<Self, BackupStateCaptureError> {
        let lifecycle = NativeBranchLifecycle::validate(checkpoint.payload, cancellation)
            .change_context_lazy(|| BackupStateCaptureError::Lifecycle {
                entity: entity.clone(),
            })?;
        Ok(Self {
            revision: checkpoint.lsm,
            lifecycle,
        })
    }

    /// Hands `visit` the branches in LRU order, through an iterator it may clone and walk again.
    pub(crate) fn with_branches<R>(
        &self,
        visit: impl FnOnce(BackupLifecycleBranches<'_>) -> R,
    ) -> R {
        self.lifecycle
            .with_branches(|branches| visit(BackupLifecycleBranches(branches)))
    }
}

/// The branches of a captured lifecycle in LRU order, each converted when it is reached.
#[derive(Clone)]
pub(crate) struct BackupLifecycleBranches<'a>(LifecycleBranches<'a>);

impl Iterator for BackupLifecycleBranches<'_> {
    type Item = BackupBranchLifecycleEntry;

    fn next(&mut self) -> Option<Self::Item> {
        let branch = self.0.next()?;
        Some(branch.stored())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for BackupLifecycleBranches<'_> {
    fn len(&self) -> usize {
        self.0.len()
    }
}

/// A stored Kafka offset checkpoint read for one section: its revision and its validated
/// partitions in topic and partition order.
pub(crate) struct NativeKafkaCheckpoint {
    pub(crate) revision: u64,
    offsets: NativeKafkaOffsets,
}

impl NativeKafkaCheckpoint {
    pub(crate) fn applied_start_generation(&self) -> Option<u64> {
        self.offsets.applied_start_generation()
    }

    /// Validates the Kafka offset checkpoint of `entity` read into alignment, and orders its
    /// partitions.
    pub(in crate::runtime) fn validate(
        checkpoint: AlignedCheckpoint,
        entity: &ModelName,
        cancellation: &Cancellation,
    ) -> error_stack::Result<Self, BackupStateCaptureError> {
        let offsets = NativeKafkaOffsets::validate(checkpoint.payload, || {
            cancellation
                .check()
                .change_context(RuntimePersistenceError::Cancelled)
        })
        .change_context_lazy(|| BackupStateCaptureError::KafkaOffsets {
            entity: entity.clone(),
        })?;
        Ok(Self {
            revision: checkpoint.lsm,
            offsets,
        })
    }

    /// Hands `visit` every partition's position in topic and partition order, through an
    /// iterator it may clone and walk again.
    pub(crate) fn with_positions<R>(&self, visit: impl FnOnce(KafkaOffsetPositions<'_>) -> R) -> R {
        self.offsets.with_positions(visit)
    }
}

/// One active branch's deduplicator keyspace, window or inference tensors at the cut.
pub(crate) struct CapturedBranchState {
    pub(crate) placement: StatePlacementEnvelope,
    pub(crate) branch_fingerprint: Option<BranchKeyFingerprint>,
    pub(crate) state: CapturedBranchStateKind,
}

pub(crate) enum CapturedBranchStateKind {
    Deduplicator(CapturedDeduplicatorKeyspace),
    Window(CapturedWindow),
    Inferencer(super::CapturedInferencer),
    StoredDeduplicator(StoredBranchCheckpoint),
    StoredWindow(StoredBranchCheckpoint),
    StoredInferencer(StoredBranchCheckpoint),
}

/// A branch-local state's entity and branch, which names it once in a cut.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BranchStateIdentity {
    node: NodeUnitRef,
    branch: Option<BranchKeyFingerprint>,
}

impl BranchStateIdentity {
    fn of_stored(stored: &StoredPlacement) -> Self {
        Self {
            node: NodeUnitRef::new(
                NodeRef::new(stored.kind, stored.identifier.clone()),
                stored.unit,
            ),
            branch: stored.branch,
        }
    }

    fn of_placement(placement: &RuntimeStatePlacement) -> Self {
        Self {
            node: NodeUnitRef::new(
                NodeRef::new(placement.kind, placement.identifier.clone()),
                placement.unit,
            ),
            branch: placement.branch_key.as_ref().map(BranchKey::fingerprint),
        }
    }
}

pub(crate) enum CapturedMaterializedState {
    Current(Vec<CapturedMaterializedRelay>),
    Stored(Vec<CapturedStoredMaterializedRelay>),
}

pub(crate) struct CapturedStoredMaterializedRelay {
    pub(crate) placement: StatePlacementEnvelope,
    pub(crate) checkpoint: super::materialized_snapshot::CapturedMaterializedCheckpoint,
}

#[derive(Debug, Clone)]
pub(crate) struct CapturedMaterializedRelay {
    pub(crate) placement: StatePlacementEnvelope,
    pub(crate) generation: MaterializedGeneration,
    pub(crate) charge: super::Arc<nervix_execution::Reservation>,
}

/// A checkpoint's identity and byte contract, independent of how its bytes are delivered.
#[derive(Debug, Clone)]
pub(crate) struct RestoredRuntimeState {
    pub(crate) placement: StatePlacementEnvelope,
    pub(crate) branch_fingerprint: Option<BranchKeyFingerprint>,
    pub(crate) revision: u64,
    pub(crate) length: u64,
    pub(crate) digest: [u8; 32],
}

pub(crate) use super::state_store::generation::{
    RESTORE_STATE_CHUNK_BYTES, RESTORE_STATE_WORKING_BYTES,
};

#[derive(Debug, Clone)]
pub struct BackupBranchLifecycleEntry {
    pub key: nervix_models::RemoteBranchKey,
    pub last_ingestion: Timestamp,
    pub incarnation: u64,
}

impl From<BranchSnapshotEntry<Option<BranchKey>>> for BackupBranchLifecycleEntry {
    fn from(branch: BranchSnapshotEntry<Option<BranchKey>>) -> Self {
        Self {
            key: BranchKey::to_remote_key(&branch.key),
            last_ingestion: branch.last_ingestion,
            incarnation: branch.incarnation,
        }
    }
}

/// One Kafka ingestor partition's next offset in a captured checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BackupKafkaPartitionOffset {
    pub(crate) topic: String,
    pub(crate) partition: i32,
    pub(crate) next_offset: i64,
}

#[derive(Debug, Error)]
pub enum BackupStateCaptureError {
    #[error("runtime state storage is unavailable")]
    Unavailable,
    #[error("runtime state could not be read or published")]
    Storage,
    #[error("branch lifecycle of processor '{entity}' could not be decoded")]
    Lifecycle { entity: ModelName },
    #[error("restored guest state branch fingerprint does not match its typed branch key")]
    BranchFingerprint,
    #[error("a restored state placement is invalid")]
    Placement,
    #[error("the deduplicator keyspace of '{entity}' could not be read")]
    Keyspace { entity: ModelName },
    #[error("the window checkpoint of '{entity}' could not be read")]
    Window { entity: ModelName },
    #[error(
        "the {connector} domain offsets of ingestor '{entity}' could not be read",
        connector = ConnectorKind::Kafka
    )]
    KafkaOffsets { entity: ModelName },
    #[error("reading the state of '{entity}' could not be admitted")]
    Admission { entity: ModelName },
    #[error("the stored state size of '{entity}' could not be inspected")]
    StateSize { entity: ModelName },
    #[error("guest save capture of '{entity}' was interrupted")]
    GuestSaveInterrupted { entity: ModelName },
    #[error("the cut was cancelled between bounded units")]
    Cancelled,
}

impl Runtime {
    /// Ask selected locally owned branch supervisors for their current state and lifecycle before
    /// a backup reads the state store. A branch may have appeared since its periodic snapshot, so
    /// reading the published map alone can omit it from an otherwise complete cut.
    pub(crate) async fn checkpoint_backup_branch_lifecycles(
        &self,
        domain: &DomainName,
        quiesced: bool,
        primaries: &ahash::HashSet<NodeUnitRef>,
        mut checkpointing: impl FnMut(Option<&NodeUnitRef>) + Send,
    ) -> OwnershipHandoffResult<()> {
        let local_node_id = {
            let dispatcher = self.inner.remote_dispatcher.load();
            let Some(dispatcher) = dispatcher.as_deref() else {
                return Err(OwnershipHandoffError::checkpoint(
                    "local node identity is unavailable for backup checkpoint",
                ));
            };
            dispatcher.local_node_id().clone()
        };
        let Some(execution) = self.inner.executions.get(domain) else {
            // A stopped domain has no tasks to checkpoint; its stored state is the cut.
            return Ok(());
        };
        if execution.passive_only {
            return Ok(());
        }
        let entities = execution
            .revision
            .nodes
            .iter()
            .filter(|(_, node)| node.keeps(OwnershipStateComponent::BranchLifecycle))
            .flat_map(|(entity, node)| {
                node.units_executing_on(&local_node_id)
                    .into_iter()
                    .map(|unit| NodeUnitRef::new(entity.clone(), unit))
            })
            .filter(|member| primaries.contains(member))
            .collect::<Vec<_>>();
        drop(execution);

        for member in entities {
            nervix_primitives::task::consume_budget().await;
            checkpointing(Some(&member));
            self.checkpoint_backup_branch_lifecycle(domain, quiesced, &member)
                .await
                .change_context_lazy(|| OwnershipHandoffError::BackupCheckpoint {
                    domain: domain.clone(),
                    member,
                })?;
        }
        checkpointing(None);
        Ok(())
    }

    async fn checkpoint_backup_branch_lifecycle(
        &self,
        domain: &DomainName,
        quiesced: bool,
        member: &NodeUnitRef,
    ) -> OwnershipHandoffResult<()> {
        let entity = &member.node;
        let snapshot = if entity.kind == ModelKind::Parametrizer {
            self.checkpoint_parametrizer_partition(
                &DomainNodeRef::node_in(domain.clone(), entity.kind, entity.identifier.clone()),
                member.unit,
            )
            .await
            .change_context_lazy(|| {
                OwnershipHandoffError::Checkpoint(
                    "parametrizer registry could not be checkpointed".to_string(),
                )
            })?
        } else if entity.kind.is_processor() {
            let (commands, reads) = {
                let execution = self.inner.executions.get(domain).ok_or_else(|| {
                    OwnershipHandoffError::checkpoint(format!(
                        "domain '{}' has no execution during backup checkpoint",
                        domain.as_str()
                    ))
                })?;
                let task = execution.node_tasks.get(member).ok_or_else(|| {
                    OwnershipHandoffError::checkpoint(format!(
                        "{} '{}' has no local task during backup checkpoint",
                        entity.kind.as_str(),
                        entity.identifier.as_str()
                    ))
                })?;
                (task.commands.clone(), task.reads.clone())
            };
            if quiesced && CheckpointsWithoutLiveState::of(entity.kind).backup_cut {
                ScheduledNodeTask::backup_lifecycle_via(&reads).await?
            } else {
                ScheduledNodeTask::checkpoint_via(&commands, UnitCheckpointPurpose::BackupCut)
                    .await?
            }
        } else {
            self.checkpoint_entrypoint_branch_lifecycle(domain, entity, member.unit)
                .await?
                .ok_or_else(|| {
                    OwnershipHandoffError::checkpoint(format!(
                        "{} '{}' has no branch lifecycle during backup checkpoint",
                        entity.kind.as_str(),
                        entity.identifier.as_str()
                    ))
                })?
        };
        let placement = self
            .run_state_placement_for_unit(
                domain,
                RuntimeStateKind::BranchLru,
                entity.kind,
                entity.identifier.clone(),
                member.unit,
                None,
            )
            .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                kind: entity.kind,
                identifier: entity.identifier.clone(),
            })?;
        self.persist_branch_lru_snapshot(placement, snapshot)
            .change_context(OwnershipHandoffError::Persistence)?;
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "checkpoint callbacks register before publishing their retained state"
        )
    )]
    pub(super) fn backup_publication(&self, domain: &DomainName) -> BackupPublication {
        BackupCaptureFence::publication(&self.backup_capture_fence(domain))
    }

    /// Registers a publication that must not enter a cut of `domain` that asked for its instant
    /// before it. The caller waits until that cut has ended.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a guest registers each save before it hands its state over"
        )
    )]
    pub(super) async fn backup_publication_after_cuts(
        &self,
        domain: &DomainName,
    ) -> BackupPublication {
        let fence = self.backup_capture_fence(domain);
        BackupCaptureFence::publication_after_cuts(&fence).await
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "checkpoint callbacks register before publishing their retained state"
        )
    )]
    fn backup_capture_fence(&self, domain: &DomainName) -> super::Arc<BackupCaptureFence> {
        if let Some(fence) = self.inner.backup_capture_fences.load().get(domain) {
            return fence.clone();
        }
        let candidate = super::Arc::new(BackupCaptureFence::default());
        loop {
            let current = self.inner.backup_capture_fences.load();
            if let Some(fence) = current.get(domain) {
                return fence.clone();
            }
            drop(current);
            // First use is rare. Publish one immutable registry revision so concurrent first
            // publishers and a capture resolve the same fence without a data-plane map lock.
            self.inner.backup_capture_fences.rcu(|current| {
                let mut next = (**current).clone();
                if !next.contains_key(domain) {
                    next.insert(domain.clone(), candidate.clone());
                }
                next
            });
        }
    }

    /// Validates one archive checkpoint and starts its upload into the state store, whose chunks
    /// follow. Published runtime state stays unchanged.
    pub(crate) fn begin_restored_checkpoint(
        &self,
        upload: nervix_models::CoordinationIdentity,
        authority: &nervix_models::RestoreStateAuthority,
        checkpoint: RestoredRuntimeState,
        cancellation: &Cancellation,
    ) -> error_stack::Result<UploadStart, BackupStateCaptureError> {
        #[cfg(feature = "testing")]
        {
            use crate::fault_injection::RestoreStagingKind;

            let staging = match checkpoint.placement.state.kind() {
                RuntimeStateKind::WasmProcessor => Some(RestoreStagingKind::Guest),
                RuntimeStateKind::MaterializedRelay => Some(RestoreStagingKind::Materialized),
                RuntimeStateKind::Deduplicator
                | RuntimeStateKind::WindowProcessor
                | RuntimeStateKind::Inferencer => Some(RestoreStagingKind::BranchState),
                RuntimeStateKind::BranchAggregated
                | RuntimeStateKind::Correlator
                | RuntimeStateKind::Reorderer
                | RuntimeStateKind::KafkaOffset
                | RuntimeStateKind::BranchLru => None,
            };
            if let Some(kind) = staging
                && self
                    .inner
                    .fault_injection
                    .restore_checkpoint_staging_fails(&checkpoint.placement.domain, kind)
            {
                return Err(Report::new(BackupStateCaptureError::Storage));
            }
        }
        let store = self.restore_store()?;
        let placement = RuntimeStatePlacement::from_remote(checkpoint.placement)
            .change_context(BackupStateCaptureError::Placement)?;
        if placement.branch_key.as_ref().map(BranchKey::fingerprint)
            != checkpoint.branch_fingerprint
        {
            return Err(Report::new(BackupStateCaptureError::BranchFingerprint));
        }
        store
            .begin_restored_checkpoint(
                upload,
                authority,
                &placement,
                CheckpointMetadata {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm: checkpoint.revision,
                    length: checkpoint.length,
                    digest: checkpoint.digest,
                },
                || {
                    cancellation
                        .check()
                        .change_context(RuntimePersistenceError::Cancelled)
                },
            )
            .change_context(BackupStateCaptureError::Storage)
    }

    /// Writes `chunk`, the bytes of `upload`'s checkpoint from `offset` on, into the state store.
    pub(crate) fn append_restored_chunk(
        &self,
        upload: &RestoredUploadIdentity,
        offset: u64,
        chunk: &[u8],
    ) -> error_stack::Result<(), BackupStateCaptureError> {
        self.restore_store()?
            .append_restored_chunk(upload, offset, chunk)
            .change_context(BackupStateCaptureError::Storage)
    }

    /// Completes `upload`, whose checkpoint then waits in the state store for the publication of its
    /// installation.
    pub(crate) fn finish_restored_checkpoint(
        &self,
        upload: &RestoredUploadIdentity,
    ) -> error_stack::Result<(), BackupStateCaptureError> {
        self.restore_store()?
            .finish_restored_checkpoint(upload)
            .change_context(BackupStateCaptureError::Storage)
    }

    fn restore_store(
        &self,
    ) -> error_stack::Result<&super::Arc<RuntimeStateStore>, BackupStateCaptureError> {
        self.inner
            .state_store
            .as_ref()
            .ok_or_else(|| Report::new(BackupStateCaptureError::Unavailable))
    }

    /// The restored checkpoints the state store takes in now.
    pub(crate) fn restored_uploads_in_progress(&self) -> Vec<RestoredUploadIdentity> {
        match self.inner.state_store.as_ref() {
            Some(store) => store.restored_uploads_in_progress(),
            None => Vec::new(),
        }
    }

    /// Ends `upload`, which nothing can continue, if it is still in progress.
    pub(crate) fn end_restored_upload(&self, upload: &RestoredUploadIdentity) {
        if let Some(store) = self.inner.state_store.as_ref() {
            store.end_restored_upload(upload);
        }
    }

    /// The caller holds the applied installation authority across this synchronous publication.
    pub(crate) fn publish_restored_domain_state(
        &self,
        domain: &DomainName,
        authority: &nervix_models::RestoreStateAuthority,
        inventory: nervix_interconnect::backup::RestoreStateInventory,
        cancellation: &Cancellation,
    ) -> error_stack::Result<(), BackupStateCaptureError> {
        self.restore_store()?
            .publish_restored_state(domain, authority, inventory, || {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)
            })
            .change_context(BackupStateCaptureError::Storage)?;
        #[cfg(feature = "testing")]
        if self
            .inner
            .fault_injection
            .restore_state_publication_fails(domain)
        {
            return Err(Report::new(BackupStateCaptureError::Storage));
        }
        self.clear_runtime_state_for_domain(domain);
        Ok(())
    }

    /// Changes after the state store recorded work for restore staging maintenance, or `None`
    /// when this runtime keeps no state store.
    pub(crate) fn subscribe_restore_staging_signals(
        &self,
    ) -> Option<nervix_primitives::sync::watch::Receiver<u64>> {
        let store = self.inner.state_store.as_ref()?;
        Some(store.staging_signals().subscribe())
    }

    /// The work the state store recorded for restore staging maintenance since it was last taken.
    pub(crate) fn take_restore_staging_work(&self) -> super::RestoreStagingWork {
        match self.inner.state_store.as_ref() {
            Some(store) => store.staging_signals().take(),
            None => super::RestoreStagingWork::default(),
        }
    }

    /// The bytes of the chunk sets header switches replaced since they were last taken.
    pub(crate) fn take_replaced_chunk_bytes(&self) -> u64 {
        match self.inner.state_store.as_ref() {
            Some(store) => store.take_replaced_chunk_bytes(),
            None => 0,
        }
    }

    /// Reclaims the chunk sets whose last hold was released or whose header a purge removed, where
    /// nothing selects them, as [`super::RuntimeStateStore::reclaim_released_copies`] does, and
    /// returns the bytes removed.
    pub(crate) fn reclaim_released_copies(
        &self,
        addresses: &std::collections::BTreeSet<Vec<u8>>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<u64, BackupStateCaptureError> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(0);
        };
        store
            .reclaim_released_copies(addresses, || {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)
            })
            .change_context(BackupStateCaptureError::Storage)
    }

    pub(crate) fn reclaim_restore_checkpoint_staging(
        &self,
        retains: impl Fn(&DomainName, u64) -> bool,
        cancellation: &Cancellation,
    ) -> error_stack::Result<crate::metrics::RestoreStagingObservation, BackupStateCaptureError>
    {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(crate::metrics::RestoreStagingObservation::default());
        };
        store
            .reclaim_restore_staging(retains, || {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)
            })
            .change_context(BackupStateCaptureError::Storage)
    }

    /// [`Self::capture_backup_state`], charging the node's executor directly.
    #[cfg(test)]
    pub(crate) fn capture_backup_state_on_node(
        &self,
        domain: &DomainName,
        quiesced: bool,
        status: DomainStatus,
        primaries: &ahash::HashSet<NodeUnitRef>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<CapturedDomainState, BackupStateCaptureError> {
        self.capture_backup_state(
            self.executor(),
            BackupCut {
                domain,
                quiesced,
                status: &status,
                primaries,
            },
            cancellation,
        )
    }

    /// The runtime state kinds a backup cut lists before it reads the guests' saves: those every
    /// state the declaration archives is stored as, except the guests' own, which
    /// [`StoredCut::read_guests`] lists. A running domain's materialized relays are read from
    /// their running state instead, so only a stopped domain's come from the store.
    fn backup_stored_kinds(status: &DomainStatus) -> Vec<RuntimeStateKind> {
        let mut kinds = Vec::new();
        for component in OwnershipStateComponent::iter() {
            if !component.is_archived() {
                continue;
            }
            let Some(state) = RuntimeStateKind::of_component(component) else {
                continue;
            };
            if state == RuntimeStateKind::WasmProcessor {
                continue;
            }
            let read_live = match status {
                DomainStatus::Stopped => false,
                // A stopping domain still runs its graph until its stop ends.
                DomainStatus::Running | DomainStatus::Paused | DomainStatus::Stopping => {
                    state == RuntimeStateKind::MaterializedRelay
                }
            };
            if !read_live {
                kinds.push(state);
            }
        }
        kinds
    }

    /// Publishes volatile state, reads it with the stored checkpoints from one database snapshot,
    /// and then reads every guest's newest save, from memory or the store. The caller holds the
    /// domain cut or accepts a live checkpoint. Only the placements of the cut's `primaries`, the
    /// entities its schedule names this node the primary of, are sealed, listed, read and charged:
    /// a replica's copy is never archived, so it is never touched.
    ///
    /// Everything the cut holds is charged through `executor`, which draws from the capture's
    /// allowances: a share without room for the cut fails with the share it needs, and the
    /// capture is made again within it.
    pub(crate) fn capture_backup_state(
        &self,
        executor: &Executor,
        cut: BackupCut<'_>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<CapturedDomainState, BackupStateCaptureError> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Err(Report::new(BackupStateCaptureError::Unavailable));
        };
        // The fence closes once every publisher registered before it has left. The forced Kafka and
        // lifecycle snapshots therefore include all of their completed changes, and publishers
        // admitted into the next generation cannot alter what this cut reads.
        let _cut = if cut.quiesced {
            let fence = self.backup_capture_fence(cut.domain);
            let closed = BackupCaptureFence::close(&fence, cancellation)
                .change_context(BackupStateCaptureError::Cancelled)?;
            Some(closed)
        } else {
            None
        };
        let read = self
            .read_stored_cut(store, cut)?
            .read_guests(self, store, cut, cancellation)?;
        self.captured_state(executor, cut, read, cancellation)
    }

    /// Publishes the Kafka offsets and branch lifecycles of `cut` to the store, and lists them
    /// with every other checkpoint it archives except the guests' own.
    fn read_stored_cut(
        &self,
        store: &RuntimeStateStore,
        cut: BackupCut<'_>,
    ) -> error_stack::Result<StoredCut, BackupStateCaptureError> {
        for state in self.inner.replicated_kafka_offset_states.iter() {
            let placement = state.key();
            if !self.owns_state_of_cut(cut, placement) {
                continue;
            }
            let read = ReplicatedKafkaOffsetState::read(state.value());
            let snapshot = read
                .latest_snapshot()
                .change_context(BackupStateCaptureError::Storage)?;
            store
                .publish_captured_snapshot(placement, &snapshot)
                .change_context(BackupStateCaptureError::Storage)?;
        }
        for state in self.inner.replicated_branch_lifecycles.iter() {
            let placement = state.key();
            if !self.owns_state_of_cut(cut, placement) {
                continue;
            }
            let Some(checkpoint) = state.value().latest() else {
                continue;
            };
            let snapshot = checkpoint.snapshot();
            store
                .publish_captured_snapshot(placement, snapshot)
                .change_context(BackupStateCaptureError::Storage)?;
        }
        let kinds = Self::backup_stored_kinds(cut.status);
        let checkpoints = self.list_current_checkpoints(store, cut, &kinds)?;
        Ok(StoredCut { checkpoints })
    }

    /// Whether `placement` is state of the cut's domain that this node owns for one of the cut's
    /// `primaries`.
    fn owns_state_of_cut(&self, cut: BackupCut<'_>, placement: &RuntimeStatePlacement) -> bool {
        let entity = NodeUnitRef::new(
            NodeRef::new(placement.kind, placement.identifier.clone()),
            placement.unit,
        );
        &placement.domain == cut.domain
            && cut.primaries.contains(&entity)
            && self.runtime_state_placement_is_assigned_locally(placement)
    }

    /// The checkpoints of `kinds` that one database snapshot holds for the cut's `primaries` and
    /// that their entities' current identities name.
    fn list_current_checkpoints(
        &self,
        store: &RuntimeStateStore,
        cut: BackupCut<'_>,
        kinds: &[RuntimeStateKind],
    ) -> error_stack::Result<Vec<ListedCheckpoint>, BackupStateCaptureError> {
        let listed = store
            .snapshot_backup_domain(cut.domain, kinds)
            .change_context(BackupStateCaptureError::Storage)?;
        let mut current = Vec::new();
        for checkpoint in listed.checkpoints {
            let stored = &checkpoint.placement;
            let entity = NodeUnitRef::new(
                NodeRef::new(stored.kind, stored.identifier.clone()),
                stored.unit,
            );
            if cut.primaries.contains(&entity) && self.names_stored_state(cut.domain, stored) {
                current.push(checkpoint);
            }
        }
        Ok(current)
    }

    /// Selects from what the cut read, and from what the branch tasks published, the state the
    /// archive takes, each branch's under its typed key.
    fn captured_state(
        &self,
        executor: &Executor,
        cut: BackupCut<'_>,
        read: ReadCut,
        cancellation: &Cancellation,
    ) -> error_stack::Result<CapturedDomainState, BackupStateCaptureError> {
        let ReadCut {
            checkpoints,
            guests,
            stored_guests,
        } = read;
        let BackupCut {
            domain,
            status,
            primaries,
            ..
        } = cut;
        // A branch-local checkpoint takes its typed key from its entity's captured lifecycle. Only
        // the branches with such a checkpoint, or with a published generation, are looked up.
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut needed = ahash::HashSet::default();
        for checkpoint in checkpoints.iter().chain(&stored_guests) {
            if checkpoint.placement.state.kind().is_branch_local() {
                needed.insert(BranchStateIdentity::of_stored(&checkpoint.placement));
            }
        }
        for identity in self.published_branch_state_identities(domain, primaries) {
            needed.insert(identity);
        }
        for guest in &guests {
            needed.insert(BranchStateIdentity::of_placement(guest.branch.placement()));
        }
        let mut keys = self.lifecycle_keys(executor, &checkpoints, &needed, cancellation)?;
        // The offsets can cover the first input of a branch before a lifecycle names the branch,
        // because a unit offers its new branches at most once every publication interval. The
        // branch's guest is in memory then, and names the branch itself. Where a lifecycle names
        // it too, that key wins, because it also carries where the branch came from.
        for guest in &guests {
            let placement = guest.branch.placement();
            keys.entry(BranchStateIdentity::of_placement(placement))
                .or_insert_with(|| placement.branch_key.clone());
        }
        let mut branch_states = match status {
            DomainStatus::Stopped => Vec::new(),
            // A stopping domain still runs its graph until its stop ends.
            DomainStatus::Running | DomainStatus::Paused | DomainStatus::Stopping => {
                self.capture_published_branch_states(domain, primaries, &keys)
            }
        };
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut published = ahash::HashSet::default();
        for captured in &branch_states {
            published.insert(BranchStateIdentity {
                node: NodeUnitRef::new(
                    NodeRef::new(
                        captured.placement.kind,
                        captured.placement.identifier.clone(),
                    ),
                    captured.placement.unit,
                ),
                branch: captured.branch_fingerprint,
            });
        }
        let guest_saves =
            self.captured_guest_saves(domain, guests, stored_guests, &keys, &mut published)?;
        let captured = captured_checkpoints(
            executor,
            domain,
            checkpoints,
            &keys,
            &published,
            cancellation,
        )?;
        branch_states.extend(captured.branch_states);
        let materialized = match status {
            DomainStatus::Stopped => CapturedMaterializedState::Stored(captured.materialized),
            // A stopping domain still runs its graph until its stop ends.
            DomainStatus::Running | DomainStatus::Paused | DomainStatus::Stopping => {
                CapturedMaterializedState::Current(self.captured_materialized(executor, cut)?)
            }
        };
        Ok(CapturedDomainState {
            guest_saves,
            native_metadata: captured.native_metadata,
            materialized,
            branch_states,
        })
    }

    /// The newest save of every guest the cut archives: the one in memory where this node's store
    /// did not hold it, and the stored one otherwise. The branches taken from memory join
    /// `published`.
    fn captured_guest_saves(
        &self,
        domain: &DomainName,
        guests: Vec<ResidentGuest>,
        stored: Vec<ListedCheckpoint>,
        keys: &ahash::HashMap<BranchStateIdentity, Option<BranchKey>>,
        published: &mut ahash::HashSet<BranchStateIdentity>,
    ) -> error_stack::Result<Vec<CapturedGuestSave>, BackupStateCaptureError> {
        let mut saves = Vec::with_capacity(stored.len());
        for guest in guests {
            let Some(save) = guest.unstored else {
                continue;
            };
            let placement = guest.branch.placement();
            let identity = BranchStateIdentity::of_placement(placement);
            saves.push(CapturedGuestSave {
                placement: self.captured_branch_placement(domain, placement, keys),
                branch_fingerprint: identity.branch,
                source: GuestSaveSource::Memory(save),
            });
            published.insert(identity);
        }
        for checkpoint in stored {
            // The save in memory is newer than the stored one, or a write stored it since.
            if published.contains(&BranchStateIdentity::of_stored(&checkpoint.placement)) {
                continue;
            }
            let Some(placement) = restored_placement(domain, &checkpoint.placement, keys) else {
                continue;
            };
            let stored_bytes = checkpoint.stored_bytes().change_context_lazy(|| {
                BackupStateCaptureError::StateSize {
                    entity: placement.identifier.clone(),
                }
            })?;
            saves.push(CapturedGuestSave {
                placement: placement.to_remote(),
                branch_fingerprint: placement.branch_key.as_ref().map(BranchKey::fingerprint),
                source: GuestSaveSource::Stored {
                    checkpoint: Box::new(checkpoint),
                    stored_bytes,
                },
            });
        }
        Ok(saves)
    }

    /// The generation each materialized relay of the cut's `primaries` publishes now.
    fn captured_materialized(
        &self,
        executor: &Executor,
        cut: BackupCut<'_>,
    ) -> error_stack::Result<Vec<CapturedMaterializedRelay>, BackupStateCaptureError> {
        let mut materialized = Vec::new();
        for state in self.inner.replicated_materialized_stream_states.iter() {
            let placement = state.key();
            if !self.owns_state_of_cut(cut, placement) {
                continue;
            }
            let (generation, charge) = ReplicatedMaterializedRelayState::read(state.value())
                .capture_for_backup(executor)
                .change_context(BackupStateCaptureError::Storage)?;
            materialized.push(CapturedMaterializedRelay {
                placement: placement.to_remote(),
                generation,
                charge: super::Arc::new(charge),
            });
        }
        Ok(materialized)
    }

    /// The initial reservation for a backup's conversion metadata. Native checkpoints convert one
    /// at a time, so only the largest known conversion is needed initially. The actual cut checks
    /// its own descriptors and retries with the measured shortfall if a publication changed or
    /// another reader needs more.
    pub(crate) async fn backup_capture_metadata_bytes(
        &self,
        domain: &DomainName,
        primaries: &ahash::HashSet<NodeUnitRef>,
    ) -> error_stack::Result<u64, BackupStateCaptureError> {
        let metadata_units = primaries
            .iter()
            .filter(|primary| primary.node.kind.keeps_branch_lifecycle())
            .cloned()
            .collect::<Vec<_>>();
        if metadata_units.is_empty() {
            return Ok(0);
        }
        let store = self
            .inner
            .state_store
            .clone()
            .ok_or_else(|| Report::new(BackupStateCaptureError::Unavailable))?;
        let runtime = self.clone();
        let domain = domain.clone();
        let executor = self.executor();
        let charge = executor.charge_nothing(nervix_execution::DataKind::Quiesce);
        let estimate = executor
            .run_blocking(charge, move |_, cancellation| {
                let placements =
                    runtime.backup_native_metadata_placements(&domain, &metadata_units);
                store.largest_backup_checkpoint_bytes(&domain, placements, cancellation)
            })
            .await
            .change_context(BackupStateCaptureError::Storage)?;
        let largest = match estimate {
            Ok(largest) => largest,
            Err(error) => {
                // The actual cut checks its own view and reports any read failure there.
                Err::<(), _>(error).reported("size the first backup metadata share");
                None
            }
        };
        let Some(stored_bytes) = largest else {
            return Ok(0);
        };
        let capacity = executor.budget_capacity(nervix_execution::DataKind::Quiesce);
        let bytes = match native_conversion_bytes(stored_bytes) {
            Some(bytes) if bytes <= capacity => bytes,
            _ => 0,
        };
        Ok(bytes)
    }

    /// The runtime state kinds a branch-keyed graph node of `kind` keeps as native metadata,
    /// which a backup converts one at a time: its branch lifecycle, and the Kafka positions a kind
    /// that can read `OFFSET BY DOMAIN` keeps. A placement its node does not keep is not current.
    fn native_metadata_kinds(kind: ModelKind) -> Vec<RuntimeStateKind> {
        let mut kinds = Vec::new();
        for component in kind.kept_states() {
            let Some(state) = RuntimeStateKind::of_component(*component) else {
                continue;
            };
            if matches!(
                state,
                RuntimeStateKind::BranchLru | RuntimeStateKind::KafkaOffset
            ) {
                kinds.push(state);
            }
        }
        kinds
    }

    fn backup_native_metadata_placements<'a>(
        &'a self,
        domain: &'a DomainName,
        metadata_units: &'a [NodeUnitRef],
    ) -> impl Iterator<Item = RuntimeStatePlacement> + 'a {
        metadata_units.iter().flat_map(move |primary| {
            let kind = primary.node.kind;
            Self::native_metadata_kinds(kind)
                .into_iter()
                .filter_map(move |state| {
                    let Ok(placement) = self.owner_state_placement_for_unit(
                        domain,
                        state,
                        kind,
                        primary.node.identifier.clone(),
                        primary.unit,
                        None,
                    ) else {
                        return None;
                    };
                    if self.runtime_state_placement_is_current(&placement) {
                        Some(placement)
                    } else {
                        None
                    }
                })
        })
    }

    /// The initial reservation for the live materialized generations the cut of `primaries` holds
    /// and its staging working set, up to the node's memory ceiling for the capture. A capture
    /// that needs more is cut again within a larger reservation.
    pub(crate) fn backup_capture_bulk_bytes(
        &self,
        domain: &DomainName,
        primaries: &ahash::HashSet<NodeUnitRef>,
    ) -> u64 {
        let mut bytes =
            crate::runtime::StagedSnapshotWriter::encoding_buffer_bytes(self.executor())
                .max(4 * nervix_backup::MATERIALIZED_IDENTITIES_BYTES);
        for state in self.inner.replicated_materialized_stream_states.iter() {
            let placement = state.key();
            let entity = NodeUnitRef::new(
                NodeRef::new(placement.kind, placement.identifier.clone()),
                placement.unit,
            );
            if &placement.domain != domain || !primaries.contains(&entity) {
                continue;
            }
            let held = ReplicatedMaterializedRelayState::read(state.value())
                .backup_capture_bytes()
                .unwrap_or(u64::MAX);
            bytes = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "a first share beyond u64 bytes is capped at the class below",
                bytes.saturating_add(held.max(1))
            );
        }
        bytes.min(
            self.executor()
                .budget_capacity(nervix_execution::DataKind::Quiesce),
        )
    }

    /// Whether a stored checkpoint of `domain` is state its entity's current identity names.
    fn names_stored_state(&self, domain: &DomainName, stored: &StoredPlacement) -> bool {
        let node = NodeRef::new(stored.kind, stored.identifier.clone()).in_domain(domain);
        let Some(slot) = self
            .inner
            .state_identities
            .get(&nervix_models::DomainNodeUnitRef::new(node, stored.unit))
        else {
            return false;
        };
        let Some(assignment) = slot.load_full() else {
            return false;
        };
        assignment.identity.names(stored.state)
    }

    /// The typed keys of the `needed` branches, read from the captured lifecycles of `current`.
    /// A lifecycle is read only when one of its branches is needed, one lifecycle at a time and
    /// under its own conversion charge, and only the needed keys are kept. A branch its lifecycle
    /// no longer holds was evicted and has no key.
    fn lifecycle_keys(
        &self,
        executor: &Executor,
        current: &[ListedCheckpoint],
        needed: &ahash::HashSet<BranchStateIdentity>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<
        ahash::HashMap<BranchStateIdentity, Option<BranchKey>>,
        BackupStateCaptureError,
    > {
        let mut nodes = ahash::HashSet::default();
        for identity in needed {
            nodes.insert(&identity.node);
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut keys = ahash::HashMap::default();
        for checkpoint in current {
            let stored = &checkpoint.placement;
            let node = NodeUnitRef::new(
                NodeRef::new(stored.kind, stored.identifier.clone()),
                stored.unit,
            );
            if stored.state.kind() != RuntimeStateKind::BranchLru || !nodes.contains(&node) {
                continue;
            }
            let entity = || BackupStateCaptureError::Lifecycle {
                entity: stored.identifier.clone(),
            };
            let stored_bytes = checkpoint
                .stored_bytes()
                .change_context(BackupStateCaptureError::Storage)?;
            let Some(conversion) = native_conversion_bytes(stored_bytes) else {
                return Err(Report::new(entity()));
            };
            // The cut runs in a blocking call, which cannot wait: the charge is drawn from the
            // capture's share, and a share without room for it fails with the share it needs.
            let _charge = executor
                .try_reserve(nervix_execution::DataKind::Quiesce, conversion)
                .change_context_lazy(|| BackupStateCaptureError::Admission {
                    entity: stored.identifier.clone(),
                })?;
            let lifecycle = read_native_lifecycle(checkpoint, cancellation)?;
            lifecycle.lifecycle.with_branches(|branches| {
                for branch in branches {
                    cancellation
                        .check()
                        .change_context(BackupStateCaptureError::Cancelled)?;
                    let branch = branch.typed();
                    let identity = BranchStateIdentity {
                        node: node.clone(),
                        branch: branch.key.as_ref().map(BranchKey::fingerprint),
                    };
                    if needed.contains(&identity) {
                        keys.insert(identity, branch.key);
                    }
                }
                Ok::<_, Report<BackupStateCaptureError>>(())
            })?;
        }
        Ok(keys)
    }

    /// The guests of the cut's `primaries` whose newest save this node keeps in memory, whichever
    /// branches the cut's lifecycles hold. A branch that left its unit keeps no save in memory, so
    /// only its stored one can be part of the cut.
    fn resident_guests(
        &self,
        store: &RuntimeStateStore,
        cut: BackupCut<'_>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<Vec<ResidentGuest>, BackupStateCaptureError> {
        let mut branches = Vec::new();
        for state in self.inner.replicated_wasm_processor_states.iter() {
            if self
                .names_published_branch_state(cut.domain, cut.primaries, state.key())
                .is_some()
            {
                branches.push(state.value().clone());
            }
        }
        let mut guests = Vec::with_capacity(branches.len());
        for branch in branches {
            cancellation
                .check()
                .change_context(BackupStateCaptureError::Cancelled)?;
            let stored = store
                .latest_checkpoint_revision(branch.placement())
                .change_context(BackupStateCaptureError::Storage)?;
            let unstored = branch.held_beyond(stored);
            if unstored.is_none() && branch.held_revision().is_none() {
                continue;
            }
            guests.push(ResidentGuest { branch, unstored });
        }
        Ok(guests)
    }

    /// The identities of the deduplicator, window and inferencer generations this node's branch
    /// tasks of `domain` published for `primaries`, whichever branches the cut's lifecycles hold.
    fn published_branch_state_identities(
        &self,
        domain: &DomainName,
        primaries: &ahash::HashSet<NodeUnitRef>,
    ) -> Vec<BranchStateIdentity> {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut identities = Vec::new();
        for state in self.inner.replicated_deduplicator_states.iter() {
            if let Some(identity) =
                self.names_published_branch_state(domain, primaries, state.key())
            {
                identities.push(identity);
            }
        }
        for state in self.inner.replicated_window_processor_states.iter() {
            if let Some(identity) =
                self.names_published_branch_state(domain, primaries, state.key())
            {
                identities.push(identity);
            }
        }
        for state in self.inner.state_replication_routing.inferencers() {
            if let Some(identity) =
                self.names_published_branch_state(domain, primaries, &state.placement)
            {
                identities.push(identity);
            }
        }
        identities
    }

    /// The generation each deduplicator, window and inferencer branch task of `domain` on this node published
    /// last, for every branch the captured lifecycles in `keys` hold. A quiesced cut asked those
    /// tasks to publish before it closed, so each generation holds every change before the cut.
    fn capture_published_branch_states(
        &self,
        domain: &DomainName,
        primaries: &ahash::HashSet<NodeUnitRef>,
        keys: &ahash::HashMap<BranchStateIdentity, Option<BranchKey>>,
    ) -> Vec<CapturedBranchState> {
        let mut deduplicators = Vec::new();
        for state in self.inner.replicated_deduplicator_states.iter() {
            if self.captures_published_branch_state(domain, primaries, state.key(), keys) {
                deduplicators.push(state.value().clone());
            }
        }
        let mut windows = Vec::new();
        for state in self.inner.replicated_window_processor_states.iter() {
            if self.captures_published_branch_state(domain, primaries, state.key(), keys) {
                windows.push(state.value().clone());
            }
        }
        let mut captured = Vec::with_capacity(deduplicators.len() + windows.len());
        for state in deduplicators {
            captured.push(CapturedBranchState {
                placement: self.captured_branch_placement(domain, &state.placement, keys),
                branch_fingerprint: state
                    .placement
                    .branch_key
                    .as_ref()
                    .map(BranchKey::fingerprint),
                state: CapturedBranchStateKind::Deduplicator(
                    CapturedDeduplicatorKeyspace::published(&state),
                ),
            });
        }
        for state in windows {
            let generation = state.generations.load();
            let Some(window) = CapturedWindow::published(&generation) else {
                continue;
            };
            captured.push(CapturedBranchState {
                placement: self.captured_branch_placement(domain, &state.placement, keys),
                branch_fingerprint: state
                    .placement
                    .branch_key
                    .as_ref()
                    .map(BranchKey::fingerprint),
                state: CapturedBranchStateKind::Window(window),
            });
        }
        for state in self.inner.state_replication_routing.inferencers() {
            if !self.captures_published_branch_state(domain, primaries, &state.placement, keys) {
                continue;
            }
            let Some(inferencer) = super::CapturedInferencer::published(&state) else {
                continue;
            };
            captured.push(CapturedBranchState {
                placement: self.captured_branch_placement(domain, &state.placement, keys),
                branch_fingerprint: state
                    .placement
                    .branch_key
                    .as_ref()
                    .map(BranchKey::fingerprint),
                state: CapturedBranchStateKind::Inferencer(inferencer),
            });
        }
        captured
    }

    fn captured_branch_placement(
        &self,
        domain: &DomainName,
        placement: &RuntimeStatePlacement,
        keys: &ahash::HashMap<BranchStateIdentity, Option<BranchKey>>,
    ) -> nervix_interconnect::StatePlacementEnvelope {
        let identity = BranchStateIdentity::of_placement(placement);
        let key = keys
            .get(&identity)
            .verified("only published states held by the captured lifecycle reach this projection");
        let mut envelope = placement.to_remote();
        envelope.branch_key = BranchKey::to_remote_key(key);
        envelope.domain = domain.clone();
        envelope
    }

    /// Whether a published branch state belongs to this cut: it is this node's state of `domain`
    /// for one of `primaries`, named by its entity's current identity, for a branch a captured
    /// lifecycle holds.
    fn captures_published_branch_state(
        &self,
        domain: &DomainName,
        primaries: &ahash::HashSet<NodeUnitRef>,
        placement: &RuntimeStatePlacement,
        keys: &ahash::HashMap<BranchStateIdentity, Option<BranchKey>>,
    ) -> bool {
        let Some(identity) = self.names_published_branch_state(domain, primaries, placement) else {
            return false;
        };
        keys.contains_key(&identity)
    }

    /// The identity of a published branch state that is this node's state of `domain` for one of
    /// `primaries`, named by its entity's current identity.
    fn names_published_branch_state(
        &self,
        domain: &DomainName,
        primaries: &ahash::HashSet<NodeUnitRef>,
        placement: &RuntimeStatePlacement,
    ) -> Option<BranchStateIdentity> {
        let identity = BranchStateIdentity::of_placement(placement);
        if &placement.domain != domain
            || !primaries.contains(&identity.node)
            || !self.runtime_state_placement_is_assigned_locally(placement)
        {
            return None;
        }
        let slot = self
            .inner
            .state_identities
            .get(&nervix_models::DomainNodeUnitRef::new(
                identity.node.node.clone().in_domain(domain),
                placement.unit,
            ))?;
        let assignment = slot.load_full()?;
        if !assignment.identity.names(placement.state) {
            return None;
        }
        Some(identity)
    }
}

impl StoredCut {
    /// Reads the newest save of every guest the cut archives, after everything else it reads from
    /// this node's store.
    ///
    /// No guest's save in the archive is older than an offset beside it. An input's offset moves
    /// only after the save that holds the input, so the saves read here hold every input the
    /// offsets cover. A save leaves memory only once the store holds it, so one that left before
    /// its branch was read here is in the listing that follows. A save can hold inputs the offsets
    /// do not cover yet, which the source then sends again, as after a crash.
    fn read_guests(
        self,
        runtime: &Runtime,
        store: &RuntimeStateStore,
        cut: BackupCut<'_>,
        cancellation: &Cancellation,
    ) -> error_stack::Result<ReadCut, BackupStateCaptureError> {
        let guests = runtime.resident_guests(store, cut, cancellation)?;
        let stored_guests =
            runtime.list_current_checkpoints(store, cut, &[RuntimeStateKind::WasmProcessor])?;
        Ok(ReadCut {
            checkpoints: self.checkpoints,
            guests,
            stored_guests,
        })
    }
}

/// What the archive takes of the listed `checkpoints`, each branch's under its typed key in
/// `keys`. A checkpoint is left unread when its branch is one of `published`, whose newer state the
/// cut took already, or when its branch has no key, because it is not live.
fn captured_checkpoints(
    executor: &Executor,
    domain: &DomainName,
    checkpoints: Vec<ListedCheckpoint>,
    keys: &ahash::HashMap<BranchStateIdentity, Option<BranchKey>>,
    published: &ahash::HashSet<BranchStateIdentity>,
    cancellation: &Cancellation,
) -> error_stack::Result<CapturedCheckpoints, BackupStateCaptureError> {
    let mut captured = CapturedCheckpoints::default();
    for checkpoint in checkpoints {
        cancellation
            .check()
            .change_context(BackupStateCaptureError::Cancelled)?;
        let kind = checkpoint.placement.state.kind();
        let publishes = matches!(
            kind,
            RuntimeStateKind::Deduplicator
                | RuntimeStateKind::WindowProcessor
                | RuntimeStateKind::Inferencer
        );
        // A stored checkpoint that a published generation supersedes is never read.
        if publishes && published.contains(&BranchStateIdentity::of_stored(&checkpoint.placement)) {
            continue;
        }
        let Some(placement) = restored_placement(domain, &checkpoint.placement, keys) else {
            continue;
        };
        let branch_fingerprint = placement.branch_key.as_ref().map(BranchKey::fingerprint);
        match kind {
            RuntimeStateKind::Inferencer => {
                captured.branch_states.push(CapturedBranchState {
                    placement: placement.to_remote(),
                    branch_fingerprint,
                    state: CapturedBranchStateKind::StoredInferencer(StoredBranchCheckpoint::new(
                        checkpoint,
                    )?),
                });
            }
            RuntimeStateKind::KafkaOffset | RuntimeStateKind::BranchLru => {
                let stored_bytes = checkpoint.stored_bytes().change_context_lazy(|| {
                    BackupStateCaptureError::StateSize {
                        entity: placement.identifier.clone(),
                    }
                })?;
                captured.native_metadata.push(CapturedNativeMetadata {
                    placement: placement.to_remote(),
                    checkpoint,
                    stored_bytes,
                });
            }
            RuntimeStateKind::Deduplicator => {
                captured.branch_states.push(CapturedBranchState {
                    placement: placement.to_remote(),
                    branch_fingerprint,
                    state: CapturedBranchStateKind::StoredDeduplicator(
                        StoredBranchCheckpoint::new(checkpoint)?,
                    ),
                });
            }
            RuntimeStateKind::WindowProcessor => {
                captured.branch_states.push(CapturedBranchState {
                    placement: placement.to_remote(),
                    branch_fingerprint,
                    state: CapturedBranchStateKind::StoredWindow(StoredBranchCheckpoint::new(
                        checkpoint,
                    )?),
                });
            }
            RuntimeStateKind::MaterializedRelay => {
                let reader = checkpoint
                    .open()
                    .change_context(BackupStateCaptureError::Storage)?;
                captured.materialized.push(CapturedStoredMaterializedRelay {
                    placement: placement.to_remote(),
                    checkpoint: super::materialized_snapshot::CapturedMaterializedCheckpoint::new(
                        executor.clone(),
                        reader,
                    ),
                });
            }
            // A guest's checkpoint is listed and captured apart from these, and a backup leaves out
            // the rows a reorderer holds and the records a correlator keeps waiting, as the
            // declarations of their states say.
            RuntimeStateKind::WasmProcessor
            | RuntimeStateKind::BranchAggregated
            | RuntimeStateKind::Correlator
            | RuntimeStateKind::Reorderer => {}
        }
    }
    Ok(captured)
}

/// The memory reading one native checkpoint into alignment and converting it takes: an inline
/// payload and its aligned copy at once, or a segmented payload beside the stored chunk being
/// copied, and afterwards the payload with the order of a Kafka checkpoint's partitions, which is
/// never larger than the payload. Absent when that is not addressable.
fn native_conversion_bytes(stored_bytes: u64) -> Option<u64> {
    let chunk: u64 = RESTORE_STATE_CHUNK_BYTES.arch_into();
    stored_bytes.checked_mul(2)?.checked_add(chunk)
}

fn read_native_lifecycle(
    checkpoint: &ListedCheckpoint,
    cancellation: &Cancellation,
) -> error_stack::Result<NativeLifecycleCheckpoint, BackupStateCaptureError> {
    let entity = &checkpoint.placement.identifier;
    let aligned = checkpoint
        .read_aligned(|| {
            cancellation
                .check()
                .change_context(RuntimePersistenceError::Cancelled)
        })
        .change_context_lazy(|| BackupStateCaptureError::Lifecycle {
            entity: entity.clone(),
        })?;
    NativeLifecycleCheckpoint::validate(aligned, entity, cancellation)
}

/// A stored Kafka offset checkpoint's positions decoded whole, for inspection and properties that
/// compare complete values.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn decode_backup_kafka_offsets(
    payload: &[u8],
) -> error_stack::Result<Vec<(String, i32, i64)>, BackupStateCaptureError> {
    super::kafka_offset_state::backup_offset_positions(payload)
        .change_context(BackupStateCaptureError::Storage)
}

pub(crate) fn write_restored_kafka_offsets(
    applied_start_generation: Option<u64>,
    offsets: impl ExactSizeIterator<Item = (String, i32, i64)> + Clone,
    writer: &mut dyn Write,
    cancellation: &Cancellation,
) -> error_stack::Result<(), BackupStateCaptureError> {
    write_offset_payload(applied_start_generation, offsets, writer, cancellation)
        .change_context(BackupStateCaptureError::Storage)
}

/// A stored lifecycle checkpoint's branches decoded whole, for inspection and properties that
/// compare complete values.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn decode_backup_branch_lifecycle(
    payload: &[u8],
    entity: &ModelName,
) -> error_stack::Result<Vec<BackupBranchLifecycleEntry>, BackupStateCaptureError> {
    let entries = super::decode_branch_lru_snapshot(payload).change_context(
        BackupStateCaptureError::Lifecycle {
            entity: entity.clone(),
        },
    )?;
    Ok(entries
        .into_iter()
        .map(BackupBranchLifecycleEntry::from)
        .collect())
}

pub(crate) fn write_restored_branch_lifecycle(
    entries: impl ExactSizeIterator<Item = BackupBranchLifecycleEntry> + Clone,
    entity: &ModelName,
    writer: &mut dyn Write,
    cancellation: &Cancellation,
) -> error_stack::Result<(), BackupStateCaptureError> {
    write_branch_lru_snapshot(entries, writer, cancellation).change_context(
        BackupStateCaptureError::Lifecycle {
            entity: entity.clone(),
        },
    )
}

fn restored_placement(
    domain: &DomainName,
    stored: &StoredPlacement,
    keys: &ahash::HashMap<BranchStateIdentity, Option<BranchKey>>,
) -> Option<RuntimeStatePlacement> {
    let branch_key = if stored.state.kind().is_branch_local() {
        // Eviction removes the lifecycle entry, while a branch's durable checkpoint may remain.
        // Only a currently active execution has a typed key worth reconstructing for this cut.
        keys.get(&BranchStateIdentity::of_stored(stored))?.clone()
    } else {
        None
    };
    Some(RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain.clone(),
        state: stored.state,
        kind: stored.kind,
        identifier: stored.identifier.clone(),
        unit: stored.unit,
        branch_key,
    })
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "branch_state_capture_shuttle_tests.rs"]
mod branch_state_shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_interconnect::RuntimeState;
    use nervix_models::{ClusterNodeName, ModelKind, SchemaFingerprint, WasmStateGeneration};

    use super::*;
    use crate::runtime::{backup_capture_fence, encode_branch_lru_snapshot};

    mod guest_saves;
    mod stored_inferencers;

    impl Runtime {
        /// Takes the instant of a quiesced cut of `domain` and keeps it, so that a test sees what
        /// waits for the cut to end.
        pub(in crate::runtime) fn hold_backup_cut(
            &self,
            domain: &DomainName,
        ) -> backup_capture_fence::BackupCut {
            let fence = self.backup_capture_fence(domain);
            BackupCaptureFence::close(&fence, &Cancellation::cooperative())
                .assured("a cooperative cut is never cancelled")
        }
    }

    #[test]
    fn connector_diagnostics_name_the_kafka_backup_offsets() {
        let error = BackupStateCaptureError::KafkaOffsets {
            entity: crate::runtime::test_fixtures::named("source"),
        };
        assert_eq!(
            error.to_string(),
            "the KAFKA domain offsets of ingestor 'source' could not be read"
        );
    }

    /// Runs `work` as one admitted storage job, as the owner's capture runs it.
    async fn in_storage_job<T: Send + 'static>(
        runtime: &Runtime,
        work: impl FnOnce(&Cancellation) -> T + Send + 'static,
    ) -> T {
        let executor = runtime.executor().clone();
        let reservation = executor.charge_nothing(nervix_execution::DataKind::Source);
        executor
            .run_blocking(reservation, move |_charge, cancellation| work(cancellation))
            .await
            .assured("the storage job runs to completion")
    }

    /// The entities a cut names this node the primary of.
    fn primaries(entities: impl IntoIterator<Item = NodeRef>) -> ahash::HashSet<NodeUnitRef> {
        let mut primaries = ahash::HashSet::default();
        primaries.extend(
            entities
                .into_iter()
                .map(|node| NodeUnitRef::new(node, nervix_models::Unit::SINGLE)),
        );
        primaries
    }

    async fn capture(
        runtime: &Runtime,
        domain: &DomainName,
        primaries: ahash::HashSet<NodeUnitRef>,
    ) -> error_stack::Result<CapturedDomainState, BackupStateCaptureError> {
        let capturing = runtime.clone();
        let domain = domain.clone();
        in_storage_job(runtime, move |cancellation| {
            capturing.capture_backup_state_on_node(
                &domain,
                true,
                DomainStatus::Stopped,
                &primaries,
                cancellation,
            )
        })
        .await
    }

    fn schedule(runtime: &Runtime, domain: &DomainName, kind: ModelKind, entity: &ModelName) {
        assign(runtime, domain, kind, entity, None);
    }

    /// Joins `runtime` to a cluster of its one node and schedules `entities` onto it, which makes
    /// the state they keep in memory this node's own to a cut. Returns the node's name.
    async fn schedule_onto_this_node(
        runtime: &Runtime,
        domain: &DomainName,
        entities: impl IntoIterator<Item = NodeRef>,
    ) -> ClusterNodeName {
        let local = ClusterNodeName::parse("capture-node").assured("the node name is valid");
        super::super::attach_loopback_cluster(runtime, &local).await;
        for entity in entities {
            let owners = super::super::state_assignment::CheckpointOwners {
                primary: Some(local.clone()),
                executors: [local.clone()].into_iter().collect(),
                replicas: Default::default(),
            };
            assign(
                runtime,
                domain,
                entity.kind,
                &entity.identifier,
                Some(owners),
            );
        }
        local
    }

    fn store_of(runtime: &Runtime) -> &RuntimeStateStore {
        runtime
            .inner
            .state_store
            .as_ref()
            .assured("state store is configured")
    }

    fn assign(
        runtime: &Runtime,
        domain: &DomainName,
        kind: ModelKind,
        entity: &ModelName,
        checkpoint_owners: Option<super::super::state_assignment::CheckpointOwners>,
    ) {
        runtime.publish_state_assignment(
            nervix_models::DomainNodeRef::node_in(domain.clone(), kind, entity.clone()),
            super::super::ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: super::super::ScheduledStateIdentity {
                    inferencer_model: match kind {
                        ModelKind::Inferencer => Some(
                            nervix_models::InferencerModelFingerprint::from_digest([5; 32]),
                        ),
                        _ => None,
                    },
                    schema_fingerprint: SchemaFingerprint::from_digest([4; 32]),
                    wasm_state_generations: Some(nervix_models::WasmStateGenerations::first()),
                },
                checkpoint_owners,
            },
        );
    }

    fn persisted_runtime(dir: &std::path::Path) -> Runtime {
        let db = fjall::Database::builder(dir)
            .open()
            .assured("database opens");
        Runtime::with_persistence(Some(db), std::time::Duration::from_secs(60))
            .assured("runtime opens")
    }

    fn lifecycle_of(
        domain: &DomainName,
        kind: ModelKind,
        entity: &ModelName,
    ) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            kind,
            identifier: entity.clone(),
            state: RuntimeState::BranchLru {
                schema: SchemaFingerprint::from_digest([4; 32]),
            },
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        }
    }

    fn guest_of(lifecycle: &RuntimeStatePlacement, tenant: &str) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            state: RuntimeState::WasmProcessor {
                schema: SchemaFingerprint::from_digest([4; 32]),
                generation: WasmStateGeneration::FIRST,
            },
            unit: nervix_models::Unit::SINGLE,
            branch_key: super::super::string_branch_key("tenant", tenant),
            ..lifecycle.clone()
        }
    }

    fn branch(tenant: &str, incarnation: u64) -> BranchSnapshotEntry<Option<BranchKey>> {
        BranchSnapshotEntry {
            key: super::super::string_branch_key("tenant", tenant),
            last_ingestion: Timestamp::from_unix_nanos(
                1_000 + i64::try_from(incarnation).assured("a small incarnation fits"),
            ),
            incarnation,
            wasm: nervix_models::BranchWasmStates::none(),
            claimed_in: None,
        }
    }

    #[nervix_primitives::test]
    async fn a_cut_keeps_stored_branch_payloads_unopened_until_archive_conversion() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let runtime = persisted_runtime(dir.path());
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .assured("state store is configured");
        let domain = DomainName::parse("orders").assured("domain is valid");
        let schema = SchemaFingerprint::from_digest([4; 32]);
        struct BranchCheckpoint {
            kind: ModelKind,
            state: RuntimeState,
            name: &'static str,
        }
        for checkpoint in [
            BranchCheckpoint {
                kind: ModelKind::Deduplicator,
                state: RuntimeState::Deduplicator { schema },
                name: "keys",
            },
            BranchCheckpoint {
                kind: ModelKind::WindowProcessor,
                state: RuntimeState::WindowProcessor { schema },
                name: "window",
            },
        ] {
            let entity = ModelName::parse(checkpoint.name).assured("processor is valid");
            schedule(&runtime, &domain, checkpoint.kind, &entity);
            let lifecycle = lifecycle_of(&domain, checkpoint.kind, &entity);
            store
                .publish_sealed_snapshot(
                    &lifecycle,
                    9,
                    &encode_branch_lru_snapshot(&[branch("alpha", 3)], None)
                        .assured("lifecycle encodes"),
                )
                .assured("lifecycle persists");
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                state: checkpoint.state,
                unit: nervix_models::Unit::SINGLE,
                branch_key: super::super::string_branch_key("tenant", "alpha"),
                ..lifecycle
            };
            // A malformed current payload is diagnosed only by the admitted reader of its
            // selected archive section. Listing a cut must not decode any branch payload.
            store
                .publish_sealed_snapshot(&placement, 8, b"invalid checkpoint payload")
                .assured("the checkpoint envelope persists");
        }
        let processors = primaries([
            NodeRef::new(
                ModelKind::Deduplicator,
                ModelName::parse("keys").assured("processor is valid"),
            ),
            NodeRef::new(
                ModelKind::WindowProcessor,
                ModelName::parse("window").assured("processor is valid"),
            ),
        ]);
        let captured = capture(&runtime, &domain, processors)
            .await
            .assured("the cut retains unopened branch checkpoints");
        assert_eq!(captured.branch_states.len(), 2);
        assert_eq!(captured.native_metadata.len(), 2);
        // A capture opens its stored checkpoints within its share of restore metadata: a share
        // without room for one fails at once with the share the capture needs, and never waits.
        let share = runtime
            .executor()
            .reserve_allowance(nervix_execution::DataKind::Quiesce, 1)
            .await
            .assured("the untouched class grants a one-byte share");
        let alpha = super::super::string_branch_key("tenant", "alpha");
        for state in captured.branch_states {
            assert_eq!(state.placement.branch_key, BranchKey::to_remote_key(&alpha));
            assert_eq!(
                state.branch_fingerprint,
                alpha.as_ref().map(BranchKey::fingerprint)
            );
            let checkpoint = match state.state {
                CapturedBranchStateKind::StoredDeduplicator(checkpoint)
                | CapturedBranchStateKind::StoredWindow(checkpoint) => checkpoint,
                _ => panic!("the stopped cut retains its unopened stored checkpoint"),
            };
            let room = runtime
                .snapshot_staging()
                .reserve(checkpoint.stored_bytes())
                .await
                .assured("the untouched staging area has room for a small checkpoint");
            let refusal = {
                let mut opening = std::pin::pin!(checkpoint.open(room, &share));
                let polled = std::future::poll_fn(|context| {
                    std::task::Poll::Ready(std::future::Future::poll(opening.as_mut(), context))
                })
                .await;
                match polled {
                    std::task::Poll::Ready(Ok(_)) => {
                        panic!(
                            "a share without room for the conversion refuses before opening bytes"
                        )
                    }
                    std::task::Poll::Ready(Err(refusal)) => refusal,
                    std::task::Poll::Pending => {
                        panic!("a checkpoint opened within its capture's share never waits")
                    }
                }
            };
            assert!(matches!(refusal.current_context(),
                BackupStateCaptureError::Admission { entity }
                    if entity == &state.placement.identifier
            ));
            assert!(
                nervix_execution::Shortfall::of(&refusal).is_some(),
                "the refusal names the share the capture needs"
            );
            assert_eq!(
                runtime.executor().data_memory().total_bytes,
                1,
                "only the share is held"
            );
        }
        drop(share);
        assert_eq!(runtime.executor().data_memory().total_bytes, 0);
    }

    #[nervix_primitives::test]
    async fn a_cut_reads_only_the_placements_this_node_is_the_primary_of() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let runtime = persisted_runtime(dir.path());
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .assured("state store is configured");
        let domain = DomainName::parse("orders").assured("domain is valid");
        let schema = SchemaFingerprint::from_digest([4; 32]);
        let owned = ModelName::parse("owned_keys").assured("processor is valid");
        let replicated = ModelName::parse("replicated_keys").assured("processor is valid");
        for entity in [&owned, &replicated] {
            schedule(&runtime, &domain, ModelKind::Deduplicator, entity);
            let lifecycle = lifecycle_of(&domain, ModelKind::Deduplicator, entity);
            let branches = if entity == &owned {
                vec![branch("alpha", 3)]
            } else {
                vec![branch("alpha", 3), branch("beta", 4)]
            };
            store
                .publish_sealed_snapshot(
                    &lifecycle,
                    9,
                    &encode_branch_lru_snapshot(&branches, None).assured("lifecycle encodes"),
                )
                .assured("lifecycle persists");
            let placement = RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                state: RuntimeState::Deduplicator { schema },
                unit: nervix_models::Unit::SINGLE,
                branch_key: super::super::string_branch_key("tenant", "alpha"),
                ..lifecycle
            };
            store
                .publish_sealed_snapshot(&placement, 8, b"invalid checkpoint payload")
                .assured("the checkpoint envelope persists");
        }
        let owned_only = primaries([NodeRef::new(ModelKind::Deduplicator, owned.clone())]);

        // While conversion admission is full, reading a lifecycle for its typed branch keys is
        // refused. The replica's copy is never read, so it cannot refuse a cut.
        let budget = runtime
            .executor()
            .budget_capacity(nervix_execution::DataKind::Quiesce);
        let occupied = runtime
            .executor()
            .try_reserve(nervix_execution::DataKind::Quiesce, budget)
            .assured("the test occupies conversion admission");
        let no_primaries = primaries([]);
        assert_eq!(
            runtime
                .backup_capture_metadata_bytes(&domain, &no_primaries)
                .await
                .assured("a node with no primaries starts with no metadata charge"),
            0
        );
        let first_share = runtime
            .backup_capture_metadata_bytes(&domain, &owned_only)
            .await
            .assured("reading the size descriptor does not need conversion memory");
        let replica_only = capture(&runtime, &domain, no_primaries)
            .await
            .assured("a node that is no placement's primary reads no lifecycle");
        assert!(replica_only.native_metadata.is_empty());
        assert!(replica_only.branch_states.is_empty());
        assert!(replica_only.guest_saves.is_empty());
        let refusal = match capture(&runtime, &domain, owned_only.clone()).await {
            Ok(_) => panic!("the primary's lifecycle read waits for no conversion admission"),
            Err(refusal) => refusal,
        };
        assert!(matches!(refusal.current_context(),
            BackupStateCaptureError::Admission { entity } if entity == &owned
        ));
        drop(occupied);

        let captured = capture(&runtime, &domain, owned_only)
            .await
            .assured("the primary's placements are captured");
        assert_eq!(
            first_share,
            captured.native_metadata[0]
                .conversion_bytes()
                .assured("the primary's checkpoint conversion has a bounded size"),
            "the larger replica's checkpoint contributes nothing to the first share"
        );
        let metadata = captured
            .native_metadata
            .iter()
            .map(|captured| &captured.placement.identifier)
            .collect::<Vec<_>>();
        assert_eq!(metadata, vec![&owned]);
        let branch_states = captured
            .branch_states
            .iter()
            .map(|captured| &captured.placement.identifier)
            .collect::<Vec<_>>();
        assert_eq!(branch_states, vec![&owned]);
    }

    #[nervix_primitives::test]
    async fn a_running_cut_selects_an_inactive_windows_checkpoint_then_its_live_publication() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let runtime = persisted_runtime(dir.path());
        let domain = DomainName::parse("orders").assured("domain is valid");
        let entity = ModelName::parse("window").assured("processor is valid");
        let kind = ModelKind::WindowProcessor;
        schedule_onto_this_node(&runtime, &domain, [NodeRef::new(kind, entity.clone())]).await;
        let lifecycle = lifecycle_of(&domain, kind, &entity);
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            state: RuntimeState::WindowProcessor {
                schema: SchemaFingerprint::from_digest([4; 32]),
            },
            unit: nervix_models::Unit::SINGLE,
            branch_key: super::super::string_branch_key("tenant", "alpha"),
            ..lifecycle.clone()
        };
        let loading = runtime.clone();
        let state = in_storage_job(&runtime, move |_| {
            let store = loading
                .inner
                .state_store
                .as_ref()
                .assured("store is configured");
            store
                .publish_sealed_snapshot(
                    &lifecycle,
                    9,
                    &encode_branch_lru_snapshot(&[branch("alpha", 3)], None)
                        .assured("current lifecycle encodes"),
                )
                .assured("lifecycle persists");
            store
                .publish_sealed_snapshot(&placement, 8, b"invalid checkpoint payload")
                .assured("the current checkpoint envelope persists");
            loading
                .replicated_window_processor_state(placement)
                .assured("the inactive branch retains its sealed publication")
        })
        .await;
        let scheduled = primaries([NodeRef::new(kind, entity.clone())]);
        let capture_running = || {
            let capturing = runtime.clone();
            let domain = domain.clone();
            let scheduled = scheduled.clone();
            in_storage_job(&runtime, move |cancellation| {
                capturing.capture_backup_state_on_node(
                    &domain,
                    true,
                    DomainStatus::Running,
                    &scheduled,
                    cancellation,
                )
            })
        };
        let inactive = capture_running()
            .await
            .assured("an inactive branch is listed lazily");
        assert_eq!(inactive.branch_states.len(), 1);
        assert!(matches!(
            inactive.branch_states[0].state,
            CapturedBranchStateKind::StoredWindow(_)
        ));
        let revision = state.generations.publish(Some(
            super::super::window_state::WindowPublishedSnapshot::Live(
                super::super::WindowProcessorStateSnapshot {
                    live_private_bytes: 0,
                    charge: None,
                    retained: None,
                    private: None,
                    entries: Vec::new(),
                    next_sequence: 0,
                    incarnation: Some(3),
                    accumulators: Vec::new(),
                    copy: crate::runtime::WindowCopy::Final,
                    pace: crate::runtime::window_state::WindowSavePace::Interval,
                },
            ),
        ));
        let live = capture_running()
            .await
            .assured("the live publication supersedes unread stored bytes");
        assert_eq!(live.branch_states.len(), 1);
        let CapturedBranchStateKind::Window(window) = live
            .branch_states
            .into_iter()
            .next()
            .assured("one live publication was captured")
            .state
        else {
            panic!("the running cut shares the live window");
        };
        let opened = window
            .open()
            .assured("the live window carries its branch lifetime");
        assert_eq!(opened.revision(), revision);
        assert_eq!(opened.incarnation(), 3);
        assert!(opened.groups(1024).is_empty());
        let stopped = capture(&runtime, &domain, scheduled)
            .await
            .assured("a stopped cut lists stored bytes even while a live handle is retained");
        assert_eq!(stopped.branch_states.len(), 1);
        assert!(matches!(
            stopped.branch_states[0].state,
            CapturedBranchStateKind::StoredWindow(_)
        ));
        runtime.shutdown().await;
    }

    #[nervix_primitives::test]
    async fn backup_omits_a_guest_checkpoint_after_its_branch_leaves_the_lifecycle() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let runtime = persisted_runtime(dir.path());
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .assured("state store is configured");
        let domain = DomainName::parse("orders").assured("domain is valid");
        let entity = ModelName::parse("accumulator").assured("processor is valid");
        schedule(&runtime, &domain, ModelKind::WasmProcessor, &entity);
        let scheduled = primaries([NodeRef::new(ModelKind::WasmProcessor, entity.clone())]);
        let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &entity);
        store
            .publish_sealed_snapshot(&guest_of(&lifecycle, "alpha"), 8, b"saved-alpha")
            .assured("guest persists");
        store
            .publish_sealed_snapshot(
                &lifecycle,
                9,
                &encode_branch_lru_snapshot(&[], None).assured("empty current lifecycle encodes"),
            )
            .assured("eviction persists");
        let captured = capture(&runtime, &domain, scheduled.clone())
            .await
            .assured("a retained inactive guest does not fail the cut");
        assert!(
            captured.guest_saves.is_empty(),
            "the evicted branch's guest save is not archived"
        );
        assert_eq!(
            captured.native_metadata.len(),
            1,
            "the scheduled current lifecycle is retained"
        );
        assert_eq!(
            captured.native_metadata[0].placement.state.kind(),
            RuntimeStateKind::BranchLru
        );
        runtime.clear_state_identities(&domain);
        let captured = capture(&runtime, &domain, scheduled)
            .await
            .assured("removed entities do not contribute retained checkpoints");
        assert!(captured.guest_saves.is_empty());
        assert!(captured.native_metadata.is_empty());
    }

    #[nervix_primitives::test]
    async fn a_cut_reattaches_only_the_keys_its_branch_local_checkpoints_need() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let runtime = persisted_runtime(dir.path());
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .assured("state store is configured");
        let domain = DomainName::parse("orders").assured("domain is valid");
        let processor = ModelName::parse("accumulator").assured("processor is valid");
        let ingestor = ModelName::parse("source").assured("ingestor is valid");
        schedule(&runtime, &domain, ModelKind::WasmProcessor, &processor);
        schedule(&runtime, &domain, ModelKind::Ingestor, &ingestor);
        let scheduled = primaries([
            NodeRef::new(ModelKind::WasmProcessor, processor.clone()),
            NodeRef::new(ModelKind::Ingestor, ingestor.clone()),
        ]);
        let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &processor);
        let branches = [branch("alpha", 3), branch("beta", 5), branch("gamma", 7)];
        store
            .publish_sealed_snapshot(
                &lifecycle,
                9,
                &encode_branch_lru_snapshot(&branches, None).assured("the lifecycle encodes"),
            )
            .assured("the lifecycle persists");
        store
            .publish_sealed_snapshot(&guest_of(&lifecycle, "beta"), 8, b"saved-beta")
            .assured("the guest persists");
        // No branch-local state of the ingestor needs its lifecycle, so the cut never reads it.
        store
            .publish_sealed_snapshot(
                &lifecycle_of(&domain, ModelKind::Ingestor, &ingestor),
                4,
                b"not a lifecycle snapshot",
            )
            .assured("the ingestor lifecycle persists");
        let captured = capture(&runtime, &domain, scheduled)
            .await
            .assured("an unread lifecycle does not fail the cut");
        let Ok([guest]) = <[CapturedGuestSave; 1]>::try_from(captured.guest_saves) else {
            panic!("exactly the saved guest is archived");
        };
        struct ReadGuest {
            payload: Vec<u8>,
            revision: u64,
            placement: StatePlacementEnvelope,
            branch_fingerprint: Option<BranchKeyFingerprint>,
        }
        let read = in_storage_job(&runtime, move |cancellation| {
            let mut payload = Vec::new();
            let revision = guest
                .write(&mut payload, cancellation, None)
                .assured("the selected guest streams from the cut");
            ReadGuest {
                payload,
                revision,
                placement: guest.placement,
                branch_fingerprint: guest.branch_fingerprint,
            }
        })
        .await;
        assert_eq!(read.payload, b"saved-beta");
        assert_eq!(read.revision, 8);
        let beta = super::super::string_branch_key("tenant", "beta");
        assert_eq!(
            read.placement.branch_key,
            BranchKey::to_remote_key(&beta),
            "the guest takes its typed key from the lifecycle"
        );
        assert_eq!(
            read.branch_fingerprint,
            beta.as_ref().map(BranchKey::fingerprint)
        );
        let mut native = captured.native_metadata;
        native.sort_by_key(|metadata| metadata.placement.kind == ModelKind::Ingestor);
        let Ok([processor_lifecycle, ingestor_lifecycle]) =
            <[CapturedNativeMetadata; 2]>::try_from(native)
        else {
            panic!("both lifecycles are captured for their sections");
        };
        /// What reading both captured lifecycles produced.
        struct ReadLifecycles {
            revision: u64,
            branches: Vec<BackupBranchLifecycleEntry>,
            ingestor: error_stack::Result<NativeLifecycleCheckpoint, BackupStateCaptureError>,
        }
        let read = in_storage_job(&runtime, move |cancellation| {
            let read = processor_lifecycle
                .read_branch_lifecycle(cancellation)
                .assured("the processor lifecycle reads");
            ReadLifecycles {
                revision: read.revision,
                branches: read.with_branches(|branches| branches.collect()),
                ingestor: ingestor_lifecycle.read_branch_lifecycle(cancellation),
            }
        })
        .await;
        assert_eq!(read.revision, 9);
        assert_eq!(read.branches.len(), branches.len());
        for (actual, expected) in read.branches.iter().zip(&branches) {
            assert_eq!(actual.key, BranchKey::to_remote_key(&expected.key));
            assert_eq!(actual.last_ingestion, expected.last_ingestion);
            assert_eq!(actual.incarnation, expected.incarnation);
        }
        let failure = read
            .ingestor
            .err()
            .assured("an invalid lifecycle fails when its section reads it");
        assert!(matches!(
            failure.current_context(),
            BackupStateCaptureError::Lifecycle { entity } if *entity == ingestor
        ));
    }

    #[nervix_primitives::test]
    async fn a_guest_save_streams_from_its_cut_and_an_interrupted_read_can_retry() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let runtime = persisted_runtime(dir.path());
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .assured("state store is configured");
        let domain = DomainName::parse("orders").assured("domain is valid");
        let processor = ModelName::parse("accumulator").assured("processor is valid");
        schedule(&runtime, &domain, ModelKind::WasmProcessor, &processor);
        let scheduled = primaries([NodeRef::new(ModelKind::WasmProcessor, processor.clone())]);
        let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &processor);
        store
            .publish_sealed_snapshot(
                &lifecycle,
                9,
                &encode_branch_lru_snapshot(&[branch("alpha", 3)], None)
                    .assured("lifecycle encodes"),
            )
            .assured("lifecycle persists");
        let payload = vec![17_u8; 2 * RESTORE_STATE_CHUNK_BYTES + 19];
        store
            .publish_sealed_snapshot(&guest_of(&lifecycle, "alpha"), 8, &payload)
            .assured("guest persists");
        let captured = capture(&runtime, &domain, scheduled.clone())
            .await
            .assured("the cut lists its guest");
        let Ok([guest]) = <[CapturedGuestSave; 1]>::try_from(captured.guest_saves) else {
            panic!("one guest is selected");
        };
        let (partial, failure) = in_storage_job(&runtime, move |cancellation| {
            let mut partial = Vec::new();
            let failure = guest
                .write(&mut partial, cancellation, Some(2))
                .err()
                .assured("the test interrupts after two chunks");
            (partial, failure)
        })
        .await;
        assert_eq!(partial, payload[..2 * RESTORE_STATE_CHUNK_BYTES]);
        assert!(matches!(
            failure.current_context(),
            BackupStateCaptureError::GuestSaveInterrupted { entity } if *entity == processor
        ));
        let captured = capture(&runtime, &domain, scheduled)
            .await
            .assured("the same checkpoint remains retryable");
        let Ok([guest]) = <[CapturedGuestSave; 1]>::try_from(captured.guest_saves) else {
            panic!("one guest is selected on retry");
        };
        let (restored, revision) = in_storage_job(&runtime, move |cancellation| {
            let mut restored = Vec::new();
            let revision = guest
                .write(&mut restored, cancellation, None)
                .assured("the retry streams the complete guest");
            (restored, revision)
        })
        .await;
        assert_eq!(restored, payload);
        assert_eq!(revision, 8);
    }

    #[nervix_primitives::test]
    async fn a_lifecycle_without_admitted_room_reports_the_cut_shortfall() {
        let dir = tempfile::tempdir().assured("state directory opens");
        let runtime = persisted_runtime(dir.path());
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .assured("state store is configured");
        let domain = DomainName::parse("orders").assured("domain is valid");
        let processor = ModelName::parse("accumulator").assured("processor is valid");
        schedule(&runtime, &domain, ModelKind::WasmProcessor, &processor);
        let scheduled = primaries([NodeRef::new(ModelKind::WasmProcessor, processor.clone())]);
        let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &processor);
        store
            .publish_sealed_snapshot(
                &lifecycle,
                9,
                &encode_branch_lru_snapshot(&[branch("alpha", 3)], None)
                    .assured("the lifecycle encodes"),
            )
            .assured("the lifecycle persists");
        store
            .publish_sealed_snapshot(&guest_of(&lifecycle, "alpha"), 8, b"saved-alpha")
            .assured("the guest persists");
        let capacity = runtime
            .executor()
            .budget_capacity(nervix_execution::DataKind::Quiesce);
        let held = runtime
            .executor()
            .try_reserve(nervix_execution::DataKind::Quiesce, capacity)
            .assured("the test holds the whole class");
        let failure = capture(&runtime, &domain, scheduled.clone())
            .await
            .err()
            .assured("a lifecycle read is refused rather than read uncharged");
        assert!(matches!(
            failure.current_context(),
            BackupStateCaptureError::Admission { entity } if *entity == processor
        ));
        drop(held);
        let captured = capture(&runtime, &domain, scheduled)
            .await
            .assured("the same cut is admitted once the class has room");
        assert_eq!(captured.guest_saves.len(), 1);
        assert_eq!(
            runtime.executor().data_memory().total_bytes,
            0,
            "the lifecycle charge ends with its read"
        );
    }

    /// A deduplicator placement of `domain`, as one of its branch tasks registers it.
    fn deduplicator_of(domain: &DomainName) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            kind: ModelKind::Deduplicator,
            identifier: ModelName::parse("unique_orders").assured("deduplicator is valid"),
            state: RuntimeState::Deduplicator {
                schema: SchemaFingerprint::from_digest([4; 32]),
            },
            unit: nervix_models::Unit::SINGLE,
            branch_key: super::super::string_branch_key("tenant", "alpha"),
        }
    }

    /// A window placement of `domain`, as one of its branch tasks registers it.
    fn window_of(domain: &DomainName) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            kind: ModelKind::WindowProcessor,
            identifier: ModelName::parse("order_totals").assured("window is valid"),
            state: RuntimeState::WindowProcessor {
                schema: SchemaFingerprint::from_digest([4; 32]),
            },
            unit: nervix_models::Unit::SINGLE,
            branch_key: super::super::string_branch_key("tenant", "alpha"),
        }
    }

    /// Publishing a restored generation clears the runtime handles of the domain it restored: the
    /// first deduplicator and window branch tasks after activation build new handles from the
    /// published checkpoints instead of reusing one created before the restore, and another
    /// domain keeps its handles.
    #[test]
    fn a_restored_domain_drops_its_deduplicator_and_window_handles() {
        const BUILT: &str = "a runtime without a state store returns a held handle or builds one \
                             from no checkpoint";
        let runtime = Runtime::default();
        let restored = DomainName::parse("orders").assured("domain is valid");
        let other = DomainName::parse("payments").assured("domain is valid");
        let restored_deduplicator = runtime
            .replicated_deduplicator_state(deduplicator_of(&restored))
            .assured(BUILT);
        let restored_window = runtime
            .replicated_window_processor_state(window_of(&restored))
            .assured(BUILT);
        let other_deduplicator = runtime
            .replicated_deduplicator_state(deduplicator_of(&other))
            .assured(BUILT);
        let other_window = runtime
            .replicated_window_processor_state(window_of(&other))
            .assured(BUILT);

        runtime.clear_runtime_state_for_domain(&restored);

        let started_deduplicator = runtime
            .replicated_deduplicator_state(deduplicator_of(&restored))
            .assured(BUILT);
        let started_window = runtime
            .replicated_window_processor_state(window_of(&restored))
            .assured(BUILT);
        assert!(
            !nervix_primitives::sync::Arc::ptr_eq(&started_deduplicator, &restored_deduplicator),
            "a deduplicator branch task started after the restore reused a handle created before \
             it"
        );
        assert!(
            !nervix_primitives::sync::Arc::ptr_eq(&started_window, &restored_window),
            "a window branch task started after the restore reused a handle created before it"
        );
        let kept_deduplicator = runtime
            .replicated_deduplicator_state(deduplicator_of(&other))
            .assured(BUILT);
        let kept_window = runtime
            .replicated_window_processor_state(window_of(&other))
            .assured(BUILT);
        assert!(
            nervix_primitives::sync::Arc::ptr_eq(&kept_deduplicator, &other_deduplicator),
            "the restore cleared another domain's deduplicator handle"
        );
        assert!(
            nervix_primitives::sync::Arc::ptr_eq(&kept_window, &other_window),
            "the restore cleared another domain's window handle"
        );
    }
}
