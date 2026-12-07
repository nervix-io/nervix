//! Branch-local runtime-state replication and ownership handoff.
//!
//! Layer: data plane.
//! - **Owns.** In-memory checkpoints, transfer activation and branch-state restoration.
//! - **Depends on.** Typed runtime snapshots, interconnect transfer and node schedules.
//! - **Must not know.** Plexus parsing, graph validation or external connector configuration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "state assignment and recovery install a placement generation; recurring frame \
                  and catch-up operations override this default"
    )
)]

use error_stack::ResultExt as _;
use nervix_execution::MemoryClass;
use nervix_interconnect::{BranchCheckpointCursor, StateSnapshotEnvelope};

use super::{
    branch_checkpoint_catalog::BranchCheckpointCatalog,
    branch_lifecycle_state::AnnouncedCheckpoint, materialized_snapshot::MaterializedSnapshotError,
    state_checkpoint_transfer::CheckpointSource,
    state_store::copies::{HeldCopy, ReceivedCopy},
    *,
};

mod error;
pub(crate) use self::error::StateReplicationError;

#[derive(Debug)]
pub(crate) struct StateSyncAck {
    pub(crate) placement: RuntimeStatePlacement,
    pub(crate) lsm: u64,
}

/// A branch lifecycle checkpoint a task restores its branches from, read and not yet released.
#[derive(Debug)]
pub(in crate::runtime) struct RestorableBranchLifecycle {
    snapshot: PersistedRuntimeStateEntry,
    /// The placement of the prepared checkpoint this is, when a transfer left it for the owner to
    /// install once. The lifecycle this node holds or stores is not consumed by a restore.
    transferred: Option<RuntimeStatePlacement>,
}

impl RestorableBranchLifecycle {
    pub(in crate::runtime) fn lsm(&self) -> u64 {
        self.snapshot.lsm
    }

    /// The branches the lifecycle names, least recently active first.
    pub(in crate::runtime) fn branches(
        &self,
    ) -> error_stack::Result<Vec<BranchSnapshotEntry<Option<BranchKey>>>, BranchLruSnapshotError>
    {
        decode_branch_lru_snapshot(&self.snapshot.payload)
    }
}

mod handoff;
mod handoff_capture;
mod ingestor_unit_layout;
mod preparation;
mod published_branch_state;

pub(in crate::runtime) use checkpoint_announcement::CheckpointAnnouncementTasks;
pub(in crate::runtime) use ingestor_unit_layout::ProjectedIngestorUnitSlice;
pub(in crate::runtime) use checkpoint_listing::OwnerCheckpointListing;
use handoff::OwnershipHandoffTransitionRef;
pub(in crate::runtime) use handoff::{
    ActivatedRuntimeStateHandoff, OwnershipHandoffActivation,
    OwnershipHandoffActivationAuthorization, PreparedRuntimeStateHandoff,
};
use preparation::{ForcedRecoveryCheckpoint, RecoveryCandidate, RuntimeStatePreparationIdentity};
pub(in crate::runtime) use preparation::{
    PreparedForcedRuntimeStateRecovery, PreparedRuntimeStateSnapshot,
};
pub(in crate::runtime) use published_branch_state::PublishedBranchState;
use replica_branch_checkpoints::{BranchStep, Held, ReplicaBranchCheckpoints, StepOutcome};
use replica_catch_up::RemoteStateOwner;
use routing::ReplicatedState;
pub(crate) use routing::StateReplicationRequest;
pub(in crate::runtime) use tasks::{CheckpointWriter, StateSnapshotTasks};

/// The unit a forced ownership recovery prepares on this node: its scheduled node, and the replicas
/// the recovery reads the unit's state from.
struct ForcedRecoveryTarget {
    scheduled: ExecutionNode,
    recovery_sources: Vec<ClusterNodeName>,
}

impl Runtime {
    /// One process-local lifetime per constructed state, without changing record publication.
    fn next_materialized_inspection_instance(&self) -> u64 {
        let instances = &self.inner.inspection_instances;
        let mut current = instances.load(Ordering::Relaxed);
        loop {
            let next = current
                .checked_add(1)
                .assured("one node process cannot construct 2^64 materialized state lifetimes");
            match instances.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(previous) => return previous,
                Err(observed) => current = observed,
            }
        }
    }

    /// Persist the branch lifecycle an owner formed, hold it as the lifecycle replicas
    /// synchronize, and offer it to them.
    pub(super) fn persist_branch_lru_snapshot(
        &self,
        placement: RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let lsm = snapshot.lsm;
        if let Some(store) = self.inner.state_store.as_ref() {
            store.persist_latest_snapshot(&placement, lsm, &snapshot.payload)?;
        }
        let lifecycle = self.replicated_branch_lifecycle(&placement);
        lifecycle.publish(snapshot);
        self.announce_checkpoint(&placement, lifecycle.replication(), lsm);
        Ok(())
    }

    /// Offer a branch lifecycle to this node's replicas at once, without writing it to storage:
    /// the periodic lifecycle snapshot persists it.
    pub(super) fn publish_branch_lru_snapshot(
        &self,
        placement: RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) {
        let lsm = snapshot.lsm;
        let lifecycle = self.replicated_branch_lifecycle(&placement);
        lifecycle.publish(snapshot);
        self.announce_checkpoint(&placement, lifecycle.replication(), lsm);
    }

    /// The branch lifecycle a task restoring `placement` installs: the checkpoint an ownership
    /// transfer left for this node, else the lifecycle this node holds, else the one its storage
    /// keeps. Reading it releases nothing, so a restore that fails reads it again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each attempt to restore an entity's branches reads its lifecycle once"
        )
    )]
    pub(super) fn restorable_branch_lru_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Result<Option<RestorableBranchLifecycle>, Report<RuntimePersistenceError>> {
        // A transfer leaves a branch lifecycle as a prepared checkpoint when its owner starts at
        // once, and publishes it as the lifecycle this node holds otherwise.
        if self
            .inner
            .prepared_runtime_state_snapshots
            .contains_key(placement)
            && let Some(snapshot) = self.stored_runtime_state_snapshot(placement)?
        {
            return Ok(Some(RestorableBranchLifecycle {
                snapshot,
                transferred: Some(placement.clone()),
            }));
        }
        if let Some(held) = self.held_branch_lifecycle(placement) {
            return Ok(Some(RestorableBranchLifecycle {
                snapshot: held.snapshot().clone(),
                transferred: None,
            }));
        }
        let Some(stored) = self.stored_runtime_state_snapshot(placement)? else {
            return Ok(None);
        };
        Ok(Some(RestorableBranchLifecycle {
            snapshot: stored,
            transferred: None,
        }))
    }

    /// Release `restored` once its task has installed every branch it names. A checkpoint a
    /// transfer left is consumed then, unless a later transfer replaced it since it was read.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a restore releases its entity's lifecycle once, after installing its \
                      branches"
        )
    )]
    pub(super) fn release_restored_branch_lru_snapshot(&self, restored: RestorableBranchLifecycle) {
        let Some(placement) = restored.transferred else {
            return;
        };
        self.inner
            .prepared_runtime_state_snapshots
            .remove_if(&placement, |_, prepared| {
                prepared.copy.lsm == restored.snapshot.lsm
            });
    }

    /// The branch lifecycle this node holds for `placement`, created empty the first time an owner
    /// publishes one, catalogues a branch state of the entity, or a replica task starts keeping
    /// the entity current.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an owner installs the entity's lifecycle handle when it first publishes a \
                      lifecycle or creates a branch state, and a replica task when it starts"
        )
    )]
    pub(super) fn replicated_branch_lifecycle(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Arc<ReplicatedBranchLifecycle> {
        if let Some(lifecycle) = self.inner.replicated_branch_lifecycles.get(placement) {
            return lifecycle.clone();
        }
        let assignment = self.state_assignment_for_unit(&placement.unit_ref());
        let lifecycle = self
            .inner
            .replicated_branch_lifecycles
            .entry(placement.clone())
            .or_insert_with(|| {
                Arc::new(ReplicatedBranchLifecycle::assigned(
                    assignment,
                    self.inner.data_plane.retained_removals().arch_into(),
                ))
            })
            .clone();
        self.publish_state_replication_route(
            placement,
            ReplicatedState::BranchLru(lifecycle.clone()),
        );
        lifecycle
    }

    /// The branch lifecycle this node holds for `placement`, when it holds one. Nothing is
    /// created.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "replica frames, synchronization requests and catalog listing requests \
                      resolve the entity's lifecycle handle"
        )
    )]
    pub(super) fn branch_lifecycle(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<Arc<ReplicatedBranchLifecycle>> {
        let route = self.inner.state_replication_routing.resolve(placement)?;
        let state = route.state()?;
        let ReplicatedState::BranchLru(lifecycle) = state.as_ref() else {
            return None;
        };
        Some(lifecycle.clone())
    }

    /// The newest branch lifecycle checkpoint this node holds in memory for `placement`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    fn held_branch_lifecycle(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<StdArc<BranchLifecycleCheckpoint>> {
        self.branch_lifecycle(placement)?.latest()
    }

    /// The catalog the branch state `placement` places records the revisions it publishes in: the
    /// catalog of its entity's branch lifecycle.
    fn branch_checkpoint_catalog(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> BranchCheckpointCatalog {
        let lifecycle = placement
            .branch_lifecycle()
            .assured("only the state of one branch of a branch-keyed entity is catalogued");
        self.replicated_branch_lifecycle(&lifecycle)
            .catalog()
            .clone()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    fn state_replica_assignment_is_current(
        &self,
        placement: &RuntimeStatePlacement,
        source: &ClusterNodeName,
    ) -> bool {
        let Some(slot) = self.inner.state_replication_routing.assignment(placement) else {
            return false;
        };
        let assignment = slot.load();
        let Some(assignment) = assignment.as_deref() else {
            return false;
        };
        if !assignment.names(placement) {
            return false;
        }
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            return false;
        };
        assignment.replicates_from(dispatcher.local_node_id(), source)
    }

    /// What this replica holds of the branch state `placement` places: its copy in memory, or else
    /// what its storage holds. A replica task reads this once for each branch it looks at and
    /// keeps it current itself from then on.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a replica task reads what this node holds of a branch once, when it first \
                      looks at the branch, and keeps that record itself from then on"
        )
    )]
    fn held_branch_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> Result<Held, Report<RuntimePersistenceError>> {
        if let Some(lsm) = lifecycle.passive_checkpoint(placement) {
            return Ok(Held::Revision(lsm));
        }
        self.stored_replica_checkpoint(placement)
    }

    /// What this node's storage holds of `placement`.
    fn stored_replica_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Result<Held, Report<RuntimePersistenceError>> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(Held::Nothing);
        };
        Ok(match store.latest_revision(placement)? {
            Some(lsm) => Held::Revision(lsm),
            None => Held::Nothing,
        })
    }

    /// Hold in `lifecycle` the branch lifecycle this node's storage keeps for `placement`, when
    /// `lifecycle` holds none yet, as a replica task that starts keeping the entity current does.
    fn restore_replica_branch_lifecycle(
        &self,
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        if lifecycle.latest().is_some() {
            return Ok(());
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(());
        };
        let Some(snapshot) = store.latest_snapshot(placement)? else {
            return Ok(());
        };
        lifecycle.install(StdArc::new(BranchLifecycleCheckpoint::new(snapshot)));
        Ok(())
    }

    /// Check the retained assignment again after storage work, before publishing a replica copy.
    fn require_replica_assignment(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> RuntimeStateResult<()> {
        let dispatcher = self.inner.remote_dispatcher.load();
        let current = match dispatcher.as_deref() {
            Some(dispatcher) => {
                lifecycle.replicates_from(placement, dispatcher.local_node_id(), owner)
            }
            None => false,
        };
        if !current {
            return Err(RuntimeStateOperationError::replication(
                "runtime state replica assignment changed during synchronization",
            ));
        }
        Ok(())
    }

    /// Refuse a checkpoint `owner` sent of `placement` unless this node still replicates the
    /// placement from that owner and the checkpoint is one of the placement.
    /// Check that this node still replicates `placement` from `owner` before it installs a copy
    /// the owner sent.
    fn verify_replica_copy(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> RuntimeStateResult<()> {
        self.require_replica_assignment(owner, placement, lifecycle)?;
        if self
            .inner
            .fault_injection
            .state_replica_installation_fails()
        {
            return Err(RuntimeStateOperationError::replication(
                "runtime state replica installation failed",
            ));
        }
        if placement.state.kind() == RuntimeStateKind::Correlator {
            return Err(RuntimeStateOperationError::replication(
                "correlator buffers are not transferable runtime state",
            ));
        }
        Ok(())
    }

    fn verify_replica_checkpoint(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        snapshot: &PersistedRuntimeStateEntry,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> RuntimeStateResult<()> {
        self.require_replica_assignment(owner, placement, lifecycle)?;
        if self
            .inner
            .fault_injection
            .state_replica_installation_fails()
        {
            return Err(RuntimeStateOperationError::replication(
                "runtime state replica installation failed",
            ));
        }
        self.validate_ownership_handoff_snapshot(placement, snapshot)
            .map_err(|error| RuntimeStateOperationError::replication(error.to_string()))
    }

    /// Install `snapshot`, the owner's checkpoint of the branch state `placement` places, as this
    /// replica's copy, when it is newer than `held`, what this replica holds of the branch, and
    /// `lifecycle`, the branch lifecycle this replica keeps for the entity, names the branch.
    /// Returns what this replica holds of the branch afterwards.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a replica task installs the checkpoints it fetches in every catch-up round"
        )
    )]
    async fn install_replica_branch_checkpoint(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        received: ReceivedCopy,
        lifecycle: &ReplicatedBranchLifecycle,
        held: Held,
    ) -> RuntimeStateResult<Held> {
        // The copy's length and digest matched the owner's description as it arrived, so it holds
        // the owner's exact bytes. It is decoded once, when its unit starts on this node, which is
        // the only time this node holds all of it.
        self.verify_replica_copy(owner, placement, lifecycle)?;
        if placement.branch_key.is_some() {
            let named = lifecycle
                .names(placement.branch_key.as_ref())
                .map_err(|error| RuntimeStateOperationError::replication(error.to_string()))?;
            if !named {
                return Err(RuntimeStateOperationError::replication(
                    "runtime state checkpoint belongs to an evicted branch",
                ));
            }
        }
        let lsm = received.metadata().lsm;
        if let Held::Revision(held_lsm) = held
            && held_lsm >= lsm
        {
            // This node already holds the checkpoint, or a newer one, and its earlier
            // acknowledgement may have been lost: the owner keeps announcing a checkpoint until
            // this node acknowledges it.
            self.acknowledge_durable_state_replica(owner, placement, held_lsm)
                .await?;
            return Ok(held);
        }
        let installed = received
            .install_if_newer()
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        let Some(lsm) = installed else {
            // The storage already holds this revision or a newer one.
            let stored = self
                .stored_replica_checkpoint(placement)
                .change_context(RuntimeStateOperationError::Persistence)?;
            if let Held::Revision(stored_lsm) = stored {
                self.acknowledge_durable_state_replica(owner, placement, stored_lsm)
                    .await?;
            }
            return Ok(stored);
        };
        self.require_replica_assignment(owner, placement, lifecycle)?;
        lifecycle.hold_passive_checkpoint(placement, lsm);
        self.acknowledge_state_replica_install(owner, placement, lsm);
        Ok(Held::Revision(lsm))
    }

    /// Install `snapshot`, the owner's branch lifecycle checkpoint of `placement`, into
    /// `lifecycle`, the lifecycle this replica keeps for the entity, when it is newer than the one
    /// held there.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a replica task installs the checkpoints it fetches in every catch-up round"
        )
    )]
    async fn install_replica_branch_lifecycle(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> RuntimeStateResult<()> {
        self.verify_replica_checkpoint(owner, placement, &snapshot, lifecycle)?;
        if let Some(held) = lifecycle.latest()
            && held.lsm() >= snapshot.lsm
        {
            return self
                .acknowledge_durable_state_replica(owner, placement, held.lsm())
                .await;
        }
        let snapshot = match self.inner.state_store.as_ref() {
            Some(store) => {
                let installed = store
                    .persist_replica_snapshot_if_newer(placement, snapshot)
                    .await
                    .change_context(RuntimeStateOperationError::Persistence)?;
                let Some(installed) = installed else {
                    // The storage already holds this revision or a newer one.
                    let stored = store
                        .latest_snapshot(placement)
                        .change_context(RuntimeStateOperationError::Persistence)?;
                    let Some(stored) = stored else {
                        return Ok(());
                    };
                    self.require_replica_assignment(owner, placement, lifecycle)?;
                    let stored_lsm = stored.lsm;
                    self.install_replica_branch_lru_snapshot(placement, lifecycle, stored)?;
                    return self
                        .acknowledge_durable_state_replica(owner, placement, stored_lsm)
                        .await;
                };
                installed
            }
            None => snapshot,
        };
        self.require_replica_assignment(owner, placement, lifecycle)?;
        let lsm = snapshot.lsm;
        self.install_replica_branch_lru_snapshot(placement, lifecycle, snapshot)?;
        if self.inner.state_store.is_some() {
            self.acknowledge_state_replica_install(owner, placement, lsm);
        }
        Ok(())
    }

    /// Acknowledge revision `lsm` of `placement` to `source`, once this node's stable storage is
    /// known to hold what it stored for the placement.
    ///
    /// An acknowledgement promises that the checkpoint survives this node, so a node without stable
    /// storage, which only unit tests construct, acknowledges nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "assigned replica polling records durable progress and installs the selected \
                      revision"
        )
    )]
    async fn acknowledge_durable_state_replica(
        &self,
        source: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        lsm: u64,
    ) -> RuntimeStateResult<()> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(());
        };
        store
            .synchronize()
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        self.acknowledge_state_replica_install(source, placement, lsm);
        Ok(())
    }

    /// Hold `snapshot` as the branch lifecycle this replica keeps in `lifecycle` for the entity of
    /// `placement`, and drop the branch checkpoints this replica holds for branches the held
    /// lifecycle no longer names.
    ///
    /// The pruning follows the lifecycle held after the installation, which is newer than
    /// `snapshot` when a newer one was installed first: a branch that lifecycle does not name was
    /// evicted.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    fn install_replica_branch_lru_snapshot(
        &self,
        _placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
        snapshot: PersistedRuntimeStateEntry,
    ) -> RuntimeStateResult<()> {
        let checkpoint = StdArc::new(BranchLifecycleCheckpoint::new(snapshot));
        checkpoint
            .branches()
            .map_err(|error| RuntimeStateOperationError::replication(error.to_string()))?;
        let held = lifecycle.install(checkpoint);
        let branches = held
            .branches()
            .map_err(|error| RuntimeStateOperationError::replication(error.to_string()))?;
        lifecycle.prune_passive_checkpoints(branches);
        Ok(())
    }

    fn acknowledge_state_replica_install(
        &self,
        source: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        lsm: u64,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let source = source.clone();
        let placement = placement.to_remote();
        drop(nervix_primitives::task::spawn(async move {
            if let Err(error) = dispatcher
                .dispatch(
                    &source,
                    Envelope::Control(nervix_interconnect::ControlEnvelope::StateReplicationAck(
                        nervix_interconnect::StateReplicationAck { placement, lsm },
                    )),
                )
                .await
            {
                warn!(destination = %source, error = %format_args!("{error:#}"), "failed to acknowledge replicated runtime state checkpoint");
            }
        }));
    }

    /// Wait for what should make a replica task synchronize again: the owner announcing a newer
    /// checkpoint through `replication`, or the poll interval passing. Returns `false` once the
    /// task should stop.
    async fn wait_for_state_replica_sync_trigger(
        &self,
        shutdown_rx: &mut watch::Receiver<bool>,
        replication: &CheckpointReplication,
        poll_interval: Duration,
        initial_sync_pending: bool,
    ) -> bool {
        if initial_sync_pending && !self.inner.fault_injection.state_replica_polling_is_paused() {
            return true;
        }
        if self.inner.fault_injection.state_replica_polling_is_paused() {
            nervix_primitives::select! {
                changed = shutdown_rx.changed() => {
                    changed.is_ok() && !*shutdown_rx.borrow()
                }
                _ = replication.next_announcement() => true,
            }
        } else {
            nervix_primitives::select! {
                changed = shutdown_rx.changed() => {
                    changed.is_ok() && !*shutdown_rx.borrow()
                }
                _ = replication.next_announcement() => true,
                _ = sleep(poll_interval) => true,
            }
        }
    }

    fn empty_ownership_handoff_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        let payload = match placement.state.kind() {
            RuntimeStateKind::BranchAggregated => {
                encode_branch_aggregated_snapshot(&BranchAggregatedRuntimeStateSnapshot {
                    metrics: RuntimeMetricsSnapshot::default(),
                })
                .change_context(OwnershipHandoffError::Persistence)?
            }
            RuntimeStateKind::KafkaOffset => {
                let state = Arc::new(
                    ReplicatedKafkaOffsetState::new(placement.clone(), None)
                        .change_context(OwnershipHandoffError::Persistence)?,
                );
                ReplicatedKafkaOffsetState::read(&state)
                    .latest_snapshot()
                    .change_context(OwnershipHandoffError::Persistence)?
                    .payload
            }
            RuntimeStateKind::MaterializedRelay => empty_sealed_container()
                .map_err(|error| OwnershipHandoffError::state(error.to_string()))?,
            RuntimeStateKind::BranchLru => encode_branch_lru_snapshot(&[])
                .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?,
            RuntimeStateKind::Correlator
            | RuntimeStateKind::Deduplicator
            | RuntimeStateKind::WasmProcessor
            | RuntimeStateKind::WindowProcessor
            | RuntimeStateKind::Inferencer => {
                return Err(OwnershipHandoffError::state(format!(
                    "cannot synthesize empty branch-local {:?} state without a branch lifecycle \
                     checkpoint",
                    placement.state
                )));
            }
        };
        Ok(PersistedRuntimeStateEntry { lsm: 0, payload })
    }

    pub(crate) async fn prepare_forced_ownership_recovery(
        &self,
        request: nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        deadline: Instant,
    ) -> OwnershipHandoffResult<nervix_interconnect::ForcedOwnershipRecoveryPreparation> {
        let domain = &request.domain;
        let entity = &request.entity;
        let unit = request.unit;
        let ForcedRecoveryTarget {
            scheduled,
            recovery_sources,
        } = self.forced_recovery_target(&request, deadline).await?;
        let mut checkpoints = Vec::new();
        let mut resets = BTreeMap::new();

        let branch_entries = if Self::node_has_branch_lifecycle(scheduled.kind()) {
            let placement = self
                .state_placement_for_unit(
                    domain,
                    RuntimeStateKind::BranchLru,
                    scheduled.kind(),
                    scheduled.identifier.clone(),
                    unit,
                    None,
                )
                .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                    kind: scheduled.kind(),
                    identifier: scheduled.identifier.clone(),
                })?;
            let recovered = self
                .forced_recovery_checkpoint(&placement, &recovery_sources, deadline)
                .await?;
            match recovered.copy {
                Some(copy) => {
                    // The lifecycle names the branches to recover, so it is read back whole.
                    let (snapshot, _charge) = self
                        .read_prepared_copy(&placement, &copy)
                        .await
                        .change_context(OwnershipHandoffError::Persistence)?;
                    let entries = decode_branch_lru_snapshot(&snapshot.payload)
                        .map_err(|error| OwnershipHandoffError::state(error.to_string()))?;
                    checkpoints.push((placement, copy));
                    Some(entries)
                }
                None => {
                    resets.insert(
                        OwnershipStateComponent::BranchLifecycle,
                        recovered.reset_cause,
                    );
                    if let Some(component) = Self::branch_state_component(&scheduled) {
                        resets.insert(component, OwnershipStateResetCause::ExpiredBranchMetadata);
                    }
                    let empty = self.empty_ownership_handoff_snapshot(&placement)?;
                    checkpoints.push((
                        placement.clone(),
                        self.held_prepared_snapshot(&placement, empty).await?,
                    ));
                    None
                }
            }
        } else {
            None
        };

        for (component, state) in Self::global_recovery_state_components(&scheduled) {
            nervix_primitives::task::consume_budget().await;
            let placement = self
                .state_placement_for_unit(
                    domain,
                    state,
                    scheduled.kind(),
                    scheduled.identifier.clone(),
                    unit,
                    None,
                )
                .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                    kind: scheduled.kind(),
                    identifier: scheduled.identifier.clone(),
                })?;
            let recovered = self
                .forced_recovery_checkpoint(&placement, &recovery_sources, deadline)
                .await?;
            match recovered.copy {
                Some(copy) => checkpoints.push((placement, copy)),
                None => {
                    resets.insert(component, recovered.reset_cause);
                    let empty = self.empty_ownership_handoff_snapshot(&placement)?;
                    checkpoints.push((
                        placement.clone(),
                        self.held_prepared_snapshot(&placement, empty).await?,
                    ));
                }
            }
        }

        if let Some(entries) = branch_entries
            && let Some((component, state)) = Self::branch_recovery_state_component(&scheduled)
        {
            for entry in entries {
                nervix_primitives::task::consume_budget().await;
                let placement = self
                    .state_placement_for_unit(
                        domain,
                        state,
                        scheduled.kind(),
                        scheduled.identifier.clone(),
                        unit,
                        entry.key,
                    )
                    .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                        kind: scheduled.kind(),
                        identifier: scheduled.identifier.clone(),
                    })?;
                let recovered = self
                    .forced_recovery_checkpoint(&placement, &recovery_sources, deadline)
                    .await?;
                match recovered.copy {
                    Some(copy) => checkpoints.push((placement, copy)),
                    None => {
                        resets.entry(component).or_insert(recovered.reset_cause);
                        let empty = self.empty_forced_branch_state_snapshot(&placement).await?;
                        checkpoints.push((
                            placement.clone(),
                            self.held_prepared_snapshot(&placement, empty).await?,
                        ));
                    }
                }
            }
        }

        for (placement, copy) in &checkpoints {
            self.refuse_unrestorable_copy(placement, copy.length())?;
        }
        self.prepare_ownership_handoff_wasm_guests(domain, &scheduled, &checkpoints)
            .await?;
        checkpoints.sort_by(|(left, _), (right, _)| {
            u8::from(left.state.kind())
                .cmp(&u8::from(right.state.kind()))
                .then_with(|| {
                    left.branch_key
                        .as_ref()
                        .map(BranchKey::as_str)
                        .cmp(&right.branch_key.as_ref().map(BranchKey::as_str))
                })
        });
        let entity_ref = entity.in_domain(domain);
        let transition = ForcedRuntimeStateRecoveryTransition::from_request(&request, &entity_ref);
        self.stage_forced_recovery_preparation(&request.round, &transition, checkpoints)?;
        let resets = resets
            .into_iter()
            .map(|(component, cause)| OwnershipStateReset { component, cause })
            .collect::<Vec<_>>();
        Ok(nervix_interconnect::ForcedOwnershipRecoveryPreparation {
            state_recovery: if resets.is_empty() {
                OwnershipStateRecoveryOutcome::Unverified
            } else {
                OwnershipStateRecoveryOutcome::Reset
            },
            resets,
        })
    }

    /// Waits, within `deadline`, for the schedule `request` was made under, and confirms that it
    /// still assigns the request's unit to the lost owner and that the recovery reached its
    /// destination, this node. Returns the unit's scheduled node and the replicas, neither the
    /// lost owner nor this node, that the recovery reads the unit's state from.
    async fn forced_recovery_target(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        deadline: Instant,
    ) -> OwnershipHandoffResult<ForcedRecoveryTarget> {
        let source = &request.source;
        let destination = &request.destination;
        let entity = &request.entity;
        let unit = request.unit;
        let scheduled = self
            .forced_recovery_node_until(
                &request.domain,
                &NodeUnitRef::new(entity.clone(), unit),
                request.base_schedule_fingerprint,
                deadline,
            )
            .await?;
        if scheduled
            .units
            .get(&unit)
            .and_then(|placement| placement.primary_node.as_ref())
            != Some(source)
        {
            return Err(OwnershipHandoffError::participant(format!(
                "{} '{}' is no longer assigned to lost owner '{}'",
                entity.kind.as_str(),
                entity.identifier.as_str(),
                source
            )));
        }
        let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            OwnershipHandoffError::participant("local node identity is unavailable")
        })?;
        let local_node = dispatcher.local_node_id();
        if local_node != destination {
            return Err(OwnershipHandoffError::participant(format!(
                "forced ownership recovery targets node '{destination}' but reached '{local_node}'"
            )));
        }
        let recovery_sources = scheduled
            .units
            .get(&unit)
            .ok_or_else(|| OwnershipHandoffError::participant("scheduled unit is unavailable"))?
            .assigned_nodes
            .iter()
            .filter(|node| *node != source && *node != destination)
            .cloned()
            .collect::<Vec<_>>();
        Ok(ForcedRecoveryTarget {
            scheduled,
            recovery_sources,
        })
    }

    fn global_recovery_state_components(
        scheduled: &ExecutionNode,
    ) -> Vec<(OwnershipStateComponent, RuntimeStateKind)> {
        let mut components = Vec::new();
        for component in scheduled.ownership_state_components() {
            let state = match component {
                OwnershipStateComponent::BranchAggregated => RuntimeStateKind::BranchAggregated,
                OwnershipStateComponent::KafkaOffsets => RuntimeStateKind::KafkaOffset,
                OwnershipStateComponent::MaterializedRelay => RuntimeStateKind::MaterializedRelay,
                OwnershipStateComponent::BranchLifecycle
                | OwnershipStateComponent::Deduplicator
                | OwnershipStateComponent::WasmProcessor
                | OwnershipStateComponent::WindowProcessor
                | OwnershipStateComponent::Inferencer => continue,
            };
            components.push((component, state));
        }
        components
    }

    fn branch_state_component(scheduled: &ExecutionNode) -> Option<OwnershipStateComponent> {
        Self::branch_recovery_state_component(scheduled).map(|(component, _)| component)
    }

    fn branch_recovery_state_component(
        scheduled: &ExecutionNode,
    ) -> Option<(OwnershipStateComponent, RuntimeStateKind)> {
        if scheduled.inferencer_model.is_some() {
            return Some((
                OwnershipStateComponent::Inferencer,
                RuntimeStateKind::Inferencer,
            ));
        }
        Self::branch_recovery_state_component_kind(scheduled.kind())
    }

    fn branch_recovery_state_component_kind(
        kind: ModelKind,
    ) -> Option<(OwnershipStateComponent, RuntimeStateKind)> {
        match kind {
            ModelKind::Deduplicator => Some((
                OwnershipStateComponent::Deduplicator,
                RuntimeStateKind::Deduplicator,
            )),
            ModelKind::WasmProcessor => Some((
                OwnershipStateComponent::WasmProcessor,
                RuntimeStateKind::WasmProcessor,
            )),
            ModelKind::WindowProcessor => Some((
                OwnershipStateComponent::WindowProcessor,
                RuntimeStateKind::WindowProcessor,
            )),
            _ => None,
        }
    }

    async fn empty_forced_branch_state_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        match placement.state.kind() {
            RuntimeStateKind::Deduplicator => {
                ReplicatedDeduplicatorState::new(placement.clone(), None)
                    .change_context(OwnershipHandoffError::Persistence)?
                    .latest_snapshot()
                    .change_context(OwnershipHandoffError::Persistence)
            }
            RuntimeStateKind::WindowProcessor => {
                ReplicatedWindowProcessorState::new(placement.clone(), None)
                    .latest_snapshot(&self.inner.executor)
                    .await
                    .change_context(OwnershipHandoffError::Persistence)
            }
            RuntimeStateKind::Inferencer => {
                let entry = crate::inferencer_state_snapshot::Snapshot {
                    revision: 0,
                    branch: None,
                };
                let executor = &self.inner.executor;
                let limit = executor.limits().snapshot_section_bytes.as_u64();
                let charge = executor
                    .reserve(
                        nervix_execution::MemoryClass::Bulk,
                        crate::inferencer_state_snapshot::footprint([])
                            .change_context(OwnershipHandoffError::Persistence)?,
                    )
                    .await
                    .change_context(OwnershipHandoffError::Persistence)?;
                let payload = executor
                    .run_cpu(
                        nervix_execution::CpuClass::Bulk,
                        charge,
                        move |_charge, cancellation| entry.encode(limit, cancellation),
                    )
                    .await
                    .change_context(OwnershipHandoffError::Persistence)?
                    .change_context(OwnershipHandoffError::Persistence)?;
                Ok(PersistedRuntimeStateEntry { lsm: 0, payload })
            }
            RuntimeStateKind::WasmProcessor => Ok(PersistedRuntimeStateEntry {
                lsm: 0,
                payload: Vec::new(),
            }),
            _ => Err(OwnershipHandoffError::state(format!(
                "cannot synthesize branch-local {:?} state for forced recovery",
                placement.state
            ))),
        }
    }

    /// The newest checkpoint of `placement` this node or one of `recovery_sources` holds.
    ///
    /// A source that liveness ended is skipped. A live source that has not answered when
    /// `deadline`, the recovery's budget, passes fails the recovery instead: it may hold a newer
    /// checkpoint than any other, and the recovery never resets or skips state a live replica
    /// still holds.
    async fn forced_recovery_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        recovery_sources: &[ClusterNodeName],
        deadline: Instant,
    ) -> OwnershipHandoffResult<ForcedRecoveryCheckpoint> {
        // The surviving copies are compared by their descriptions; only the selected one is
        // received, into this node's store, one chunk at a time.
        let mut candidates = Vec::new();
        let mut reset_cause = OwnershipStateResetCause::MissingCheckpoint;
        match self.capture_state_checkpoint(placement, None).await {
            Ok(Some(source)) => match self.describe_checkpoint_source(placement, &source).await {
                Ok(descriptor) => candidates.push(RecoveryCandidate {
                    source: None,
                    descriptor,
                }),
                Err(_) => reset_cause = OwnershipStateResetCause::InvalidCheckpoint,
            },
            Ok(None) => {}
            Err(_) => reset_cause = OwnershipStateResetCause::InvalidCheckpoint,
        }
        let mut requests = FuturesUnordered::new();
        for source in recovery_sources {
            nervix_primitives::task::consume_budget().await;
            if Instant::now() >= deadline {
                return Err(Report::new(OwnershipHandoffError::BudgetPassed));
            }
            requests.push(async move {
                let description = self
                    .request_state_description_with_deadline(
                        source,
                        placement,
                        None,
                        Some(nervix_interconnect::ExchangeDeadline::OperationCeiling(
                            deadline,
                        )),
                    )
                    .await;
                (source, description)
            });
        }
        while let Some((source, response)) = requests.next().await {
            nervix_primitives::task::consume_budget().await;
            let descriptor = match response {
                Ok(Some(descriptor)) => descriptor,
                Ok(None) => continue,
                Err(error) => {
                    if let Some(nervix_interconnect::RequestError::DeadlinePassed { .. }) =
                        error.downcast_ref::<nervix_interconnect::RequestError>()
                    {
                        return Err(error.change_context(OwnershipHandoffError::BudgetPassed));
                    }
                    continue;
                }
            };
            candidates.push(RecoveryCandidate {
                source: Some(source.clone()),
                descriptor,
            });
        }
        drop(requests);
        // The newest revision comes first, and among the copies of one revision this node's own,
        // which needs no transfer.
        candidates.sort_by(|left, right| {
            let newer = right.descriptor.lsm.cmp(&left.descriptor.lsm);
            newer.then(left.source.is_some().cmp(&right.source.is_some()))
        });
        let mut remaining = candidates.as_slice();
        while let Some(newest) = remaining.first() {
            nervix_primitives::task::consume_budget().await;
            let revision = newest.descriptor.lsm;
            let length = newest.descriptor.length;
            let digest = newest.descriptor.digest;
            let copies = remaining
                .iter()
                .take_while(|candidate| candidate.descriptor.lsm == revision)
                .count();
            let (same_revision, older) = remaining.split_at(copies);
            remaining = older;
            let conflicting = same_revision.iter().any(|candidate| {
                candidate.descriptor.length != length || candidate.descriptor.digest != digest
            });
            if conflicting {
                return Ok(ForcedRecoveryCheckpoint {
                    copy: None,
                    reset_cause: OwnershipStateResetCause::ConflictingCheckpoint,
                });
            }
            // A copy that cannot be received is passed over, as a source that never answered is.
            for candidate in same_revision {
                nervix_primitives::task::consume_budget().await;
                let Some(copy) = self.forced_recovery_copy(placement, candidate).await else {
                    if candidate.source.is_none() {
                        reset_cause = OwnershipStateResetCause::InvalidCheckpoint;
                    }
                    continue;
                };
                debug!(
                    domain = placement.domain.as_str(),
                    kind = placement.kind.as_str(),
                    name = placement.identifier.as_str(),
                    state = ?placement.state,
                    lsm = revision,
                    "selected surviving checkpoint for forced ownership recovery"
                );
                return Ok(ForcedRecoveryCheckpoint {
                    copy: Some(copy),
                    reset_cause,
                });
            }
        }
        Ok(ForcedRecoveryCheckpoint {
            copy: None,
            reset_cause,
        })
    }

    /// Hold `candidate` for a forced recovery of `placement`: this node's own copy where its store
    /// keeps it, and another node's copy once it is received into this node's store. `None` when
    /// the copy is gone or its transfer failed.
    async fn forced_recovery_copy(
        &self,
        placement: &RuntimeStatePlacement,
        candidate: &RecoveryCandidate,
    ) -> Option<HeldCopy> {
        let descriptor = &candidate.descriptor;
        let held = match &candidate.source {
            None => self.hold_selected_copy(placement, descriptor).await,
            Some(source) => {
                let received = self
                    .receive_state_checkpoint(
                        source,
                        placement,
                        descriptor,
                        nervix_interconnect::StateCheckpointRead::Published,
                    )
                    .await;
                match received {
                    Ok(received) => {
                        received
                            .into_held()
                            .await
                            .change_context(StateReplicationError::Persist {
                                placement: placement.clone(),
                                lsm: descriptor.lsm,
                            })
                    }
                    Err(error) => Err(error),
                }
            }
        };
        match held {
            Ok(copy) => Some(copy),
            Err(error) => {
                debug!(
                    domain = placement.domain.as_str(),
                    kind = placement.kind.as_str(),
                    name = placement.identifier.as_str(),
                    lsm = descriptor.lsm,
                    error = %format_args!("{error:#}"),
                    "a surviving checkpoint could not be held for forced ownership recovery"
                );
                None
            }
        }
    }

    /// Hold the copy of `placement` this node's own store selects, which `descriptor` describes,
    /// for a preparation: a copy stored in pieces is held where it is, and one stored whole is
    /// written as the one chunk of a held copy.
    async fn hold_selected_copy(
        &self,
        placement: &RuntimeStatePlacement,
        descriptor: &StateSnapshotEnvelope,
    ) -> error_stack::Result<HeldCopy, StateReplicationError> {
        let failure = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        let store = self
            .inner
            .state_store
            .as_ref()
            .ok_or_else(|| Report::new(failure()))?;
        let metadata = CheckpointMetadata {
            lsm: descriptor.lsm,
            length: descriptor.length,
            digest: descriptor.digest,
        };
        if let Some(held) = store
            .hold_selected(placement, metadata)
            .change_context_lazy(failure)?
        {
            return Ok(held);
        }
        // A copy stored whole is copied into a held copy of its own, one chunk.
        let selected = store
            .selected_copy(placement)
            .change_context_lazy(failure)?;
        let Some(source) = selected else {
            return Err(Report::new(failure()));
        };
        if source.metadata.lsm != descriptor.lsm || source.metadata.digest != descriptor.digest {
            return Err(Report::new(failure()));
        }
        let receiver = self
            .copy_held_source(store, CheckpointSource::stored(source), placement, metadata)
            .await
            .change_context_lazy(failure)?;
        receiver
            .finish()
            .await
            .change_context_lazy(failure)?
            .into_held()
            .await
            .change_context_lazy(failure)
    }

    /// `snapshot`, a checkpoint this node builds for a preparation, written to its store as a
    /// held copy.
    async fn held_prepared_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> OwnershipHandoffResult<HeldCopy> {
        let store = self.inner.state_store.as_ref().ok_or_else(|| {
            OwnershipHandoffError::participant("this node has no state store to prepare into")
        })?;
        store
            .write_held_copy(
                placement,
                snapshot,
                self.inner.executor.charge_nothing(MemoryClass::Bulk),
            )
            .await
            .change_context(OwnershipHandoffError::Persistence)
    }

    #[cfg(test)]
    pub(crate) fn ownership_handoff_entity_is_frozen(&self, entity: &DomainNodeRef) -> bool {
        self.inner
            .frozen_ownership_handoff_entities
            .get(&DomainNodeUnitRef::single(entity.clone()))
            .is_some_and(|state| state.is_frozen())
    }

    #[cfg(test)]
    pub(crate) fn ownership_handoff_entity_is_frozen_by(
        &self,
        entity: &DomainNodeRef,
        coordination: &CoordinationIdentity,
    ) -> bool {
        self.ownership_handoff_unit_is_frozen_by(
            &DomainNodeUnitRef::single(entity.clone()),
            coordination,
        )
    }

    pub(crate) fn ownership_handoff_unit_is_frozen_by(
        &self,
        unit: &DomainNodeUnitRef,
        coordination: &CoordinationIdentity,
    ) -> bool {
        self.inner
            .frozen_ownership_handoff_entities
            .get(unit)
            .is_some_and(|owners| owners.contains(coordination))
    }

    pub(super) async fn checkpoint_entrypoint_branch_lifecycle(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        unit: Unit,
    ) -> OwnershipHandoffResult<Option<PersistedRuntimeStateEntry>> {
        if !matches!(entity.kind, ModelKind::Ingestor | ModelKind::Reingestor) {
            return Ok(None);
        }
        let runtimes = {
            let execution = self.inner.executions.get(domain).ok_or_else(|| {
                OwnershipHandoffError::checkpoint(format!(
                    "domain '{}' has no execution while checkpointing {} '{}'",
                    domain.as_str(),
                    entity.kind.as_str(),
                    entity.identifier.as_str()
                ))
            })?;
            if execution.passive_only {
                return Ok(None);
            }
            if entity.kind == ModelKind::Ingestor {
                drop(execution);
                let key = DomainNodeUnitRef::new(entity.in_domain(domain), unit);
                if let Some(ingestor) = self.inner.ingestors.get(&key) {
                    ingestor
                        .parametrized
                        .iter()
                        .map(|entrypoint| entrypoint.branch_runtime.clone())
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                }
            } else if let Some(entrypoints) =
                execution.parametrized_entrypoints.get(&entity.identifier)
            {
                entrypoints
                    .iter()
                    .map(|entrypoint| entrypoint.branch_runtime.clone())
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        };
        if runtimes.is_empty() {
            return Err(OwnershipHandoffError::checkpoint(format!(
                "{} '{}' has no branch lifecycle runtime while checkpointing ownership",
                entity.kind.as_str(),
                entity.identifier.as_str()
            )));
        }
        let mut snapshots = Vec::with_capacity(runtimes.len());
        for runtime in runtimes {
            nervix_primitives::task::consume_budget().await;
            snapshots.push(runtime.checkpoint().await?);
        }
        if snapshots.len() == 1 {
            return Ok(snapshots.pop());
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut entries =
            HashMap::<Option<BranchKey>, BranchSnapshotEntry<Option<BranchKey>>>::default();
        let mut lsm = 0_u64;
        for snapshot in snapshots {
            lsm = lsm.max(snapshot.lsm);
            for snapshot_entry in decode_branch_lru_snapshot(&snapshot.payload)
                .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?
            {
                match entries.entry(snapshot_entry.key.clone()) {
                    std::collections::hash_map::Entry::Occupied(mut entry) => {
                        if entry.get().last_ingestion < snapshot_entry.last_ingestion {
                            entry.insert(snapshot_entry);
                        }
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(snapshot_entry);
                    }
                }
            }
        }
        let mut entries = entries.into_values().collect::<Vec<_>>();
        entries.sort_by(|left, right| {
            left.key
                .as_ref()
                .map(BranchKey::as_str)
                .cmp(&right.key.as_ref().map(BranchKey::as_str))
        });
        Ok(Some(PersistedRuntimeStateEntry {
            lsm: lsm.checked_add(1).ok_or_else(|| {
                OwnershipHandoffError::checkpoint("branch lifecycle checkpoint revision overflowed")
            })?,
            payload: encode_branch_lru_snapshot(&entries)
                .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?,
        }))
    }

    fn ownership_handoff_scheduled_node(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
    ) -> OwnershipHandoffResult<ExecutionNode> {
        let Some(execution) = self.inner.executions.get(domain) else {
            return Err(OwnershipHandoffError::schedule(format!(
                "{} '{}' is absent from the local schedule for domain '{}'",
                entity.kind.as_str(),
                entity.identifier.as_str(),
                domain.as_str()
            )));
        };
        execution
            .revision
            .nodes
            .get(entity)
            .cloned()
            .ok_or_else(|| {
                OwnershipHandoffError::schedule(format!(
                    "{} '{}' is absent from the local schedule for domain '{}'",
                    entity.kind.as_str(),
                    entity.identifier.as_str(),
                    domain.as_str()
                ))
            })
    }

    /// Confirms that the local schedule still holds the domain's Models and `unit`, or every unit of
    /// its ingestor, exactly as the coordinator read them. A change of another unit leaves it be.
    fn verify_local_handoff_schedule(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        expected: [u8; 32],
    ) -> OwnershipHandoffResult<()> {
        let execution = self.inner.executions.get(domain).ok_or_else(|| {
            OwnershipHandoffError::schedule(format!(
                "domain '{}' has no local schedule for ownership handoff",
                domain.as_str()
            ))
        })?;
        if execution.revision.ownership_base(unit) != expected {
            return Err(OwnershipHandoffError::schedule(format!(
                "domain '{}' schedule changed during ownership handoff",
                domain.as_str()
            )));
        }
        Ok(())
    }

    pub(super) fn node_has_branch_lifecycle(kind: ModelKind) -> bool {
        kind.is_processor() || matches!(kind, ModelKind::Ingestor | ModelKind::Reingestor)
    }

    fn expected_ownership_handoff_placements(
        &self,
        domain: &DomainName,
        node: &ExecutionNode,
        unit: nervix_models::Unit,
        branch_lifecycle: Option<&PersistedRuntimeStateEntry>,
    ) -> OwnershipHandoffResult<HashSet<RuntimeStatePlacement>> {
        let unplaceable = || OwnershipHandoffError::StatePlacement {
            kind: node.kind(),
            identifier: node.identifier.clone(),
        };
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut expected = HashSet::default();
        for (_, state) in Self::global_recovery_state_components(node) {
            let placement = self
                .state_placement_for_unit(
                    domain,
                    state,
                    node.kind(),
                    node.identifier.clone(),
                    unit,
                    None,
                )
                .change_context_lazy(unplaceable)?;
            expected.insert(placement);
        }
        if !Self::node_has_branch_lifecycle(node.kind()) {
            return Ok(expected);
        }
        let branch_lru = self
            .state_placement_for_unit(
                domain,
                RuntimeStateKind::BranchLru,
                node.kind(),
                node.identifier.clone(),
                unit,
                None,
            )
            .change_context_lazy(unplaceable)?;
        let snapshot = branch_lifecycle.ok_or_else(|| {
                OwnershipHandoffError::checkpoint(format!(
                    "final branch lifecycle checkpoint is missing for {} '{}'",
                    node.kind().as_str(),
                    node.identifier.as_str()
                ))
            })?;
        expected.insert(branch_lru);
        let state_kind = match node.kind() {
            ModelKind::Inferencer if node.inferencer_model.is_some() => {
                Some(RuntimeStateKind::Inferencer)
            }
            ModelKind::Deduplicator => Some(RuntimeStateKind::Deduplicator),
            ModelKind::WasmProcessor => Some(RuntimeStateKind::WasmProcessor),
            ModelKind::WindowProcessor => Some(RuntimeStateKind::WindowProcessor),
            _ => None,
        };
        if let Some(state_kind) = state_kind {
            for entry in decode_branch_lru_snapshot(&snapshot.payload)
                .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?
            {
                let placement = self
                    .state_placement_for_unit(
                        domain,
                        state_kind,
                        node.kind(),
                        node.identifier.clone(),
                        unit,
                        entry.key,
                    )
                    .change_context_lazy(unplaceable)?;
                expected.insert(placement);
            }
        }
        Ok(expected)
    }

    pub(crate) async fn prepare_ownership_handoff_state(
        &self,
        request: nervix_interconnect::PrepareOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        let nervix_interconnect::PrepareOwnershipHandoffStateRequest {
            coordination,
            operation_id,
            source,
            destination,
            source_incarnation,
            destination_incarnation,
            domain,
            entity,
            unit,
            base_schedule_fingerprint,
            target_schedule_fingerprint,
            input,
        } = request;
        let domain = &domain;
        let entity = &entity;
        let member = NodeUnitRef::new(entity.clone(), unit);
        if !self.entity_gate_operation_owns_unit(
            &coordination,
            domain,
            &member,
            EntityGatePurpose::OwnershipHandoff,
        ) {
            return Err(OwnershipHandoffError::participant(format!(
                "coordination identity '{coordination}' does not hold the ownership gate for {} \
                 '{}'",
                entity.kind.as_str(),
                entity.identifier.as_str()
            )));
        }
        self.verify_local_handoff_schedule(domain, &member, base_schedule_fingerprint)?;
        let mut decoded = self
            .decode_ownership_handoff_input(domain, entity, unit, &source, input)
            .await?;
        let scheduled = self.ownership_handoff_scheduled_node(domain, entity)?;
        self.prepare_ownership_handoff_wasm_guests(domain, &scheduled, &decoded)
            .await?;
        decoded.sort_by(|(left, _), (right, _)| {
            u8::from(left.state.kind())
                .cmp(&u8::from(right.state.kind()))
                .then_with(|| {
                    left.branch_key
                        .as_ref()
                        .map(BranchKey::as_str)
                        .cmp(&right.branch_key.as_ref().map(BranchKey::as_str))
                })
        });
        let entity_ref = DomainNodeUnitRef::new(entity.in_domain(domain), unit);
        let (activation, _) = watch::channel(OwnershipHandoffActivation::Prepared);
        let replacement = PreparedRuntimeStateHandoff {
            coordination,
            operation_id,
            source,
            destination,
            source_incarnation,
            destination_incarnation,
            unit,
            base_schedule_fingerprint,
            target_schedule_fingerprint,
            activation_authorization:
                OwnershipHandoffActivationAuthorization::AuthorizedByPreparation,
            activation,
            checkpoints: decoded,
        };
        match self
            .inner
            .prepared_runtime_state_handoffs
            .entry(entity_ref.clone())
        {
            nervix_primitives::collections::dash_map::Entry::Occupied(mut entry) => {
                let existing = entry.get();
                let same_preparation = existing.coordination == replacement.coordination
                    && existing.operation_id == replacement.operation_id
                    && existing.source == replacement.source
                    && existing.destination == replacement.destination
                    && existing.source_incarnation == replacement.source_incarnation
                    && existing.destination_incarnation == replacement.destination_incarnation
                    && existing.unit == replacement.unit
                    && existing.base_schedule_fingerprint == replacement.base_schedule_fingerprint
                    && existing.target_schedule_fingerprint
                        == replacement.target_schedule_fingerprint
                    && existing.checkpoints == replacement.checkpoints;
                if same_preparation {
                    return Ok(());
                }

                let existing_gate_is_held = self.entity_gate_operation_owns_unit(
                    &existing.coordination,
                    domain,
                    &NodeUnitRef::new(entity.clone(), existing.unit),
                    EntityGatePurpose::OwnershipHandoff,
                );
                if existing_gate_is_held {
                    return Err(OwnershipHandoffError::participant(format!(
                        "{} '{}' already has a different ownership handoff preparation",
                        entity.kind.as_str(),
                        entity.identifier.as_str()
                    )));
                }

                if let Some(store) = self.inner.state_store.as_ref() {
                    let replaced_transition = RuntimeStateHandoffTransition {
                        coordination: &existing.coordination,
                        operation_id: &existing.operation_id,
                        source: &existing.source,
                        destination: &existing.destination,
                        source_incarnation: existing.source_incarnation,
                        destination_incarnation: existing.destination_incarnation,
                        entity: &entity_ref.entity,
                        unit: existing.unit,
                        base_schedule_fingerprint: existing.base_schedule_fingerprint,
                        target_schedule_fingerprint: existing.target_schedule_fingerprint,
                    };
                    let replacement_transition = RuntimeStateHandoffTransition {
                        coordination: &replacement.coordination,
                        operation_id: &replacement.operation_id,
                        source: &replacement.source,
                        destination: &replacement.destination,
                        source_incarnation: replacement.source_incarnation,
                        destination_incarnation: replacement.destination_incarnation,
                        entity: &entity_ref.entity,
                        unit,
                        base_schedule_fingerprint: replacement.base_schedule_fingerprint,
                        target_schedule_fingerprint: replacement.target_schedule_fingerprint,
                    };
                    store
                        .replace_handoff_preparation(
                            &replaced_transition,
                            &replacement_transition,
                            &replacement.checkpoints,
                        )
                        .change_context(OwnershipHandoffError::Persistence)?;
                }
                entry.insert(replacement);
            }
            nervix_primitives::collections::dash_map::Entry::Vacant(entry) => {
                if let Some(store) = self.inner.state_store.as_ref() {
                    let transition = RuntimeStateHandoffTransition {
                        coordination: &replacement.coordination,
                        operation_id: &replacement.operation_id,
                        source: &replacement.source,
                        destination: &replacement.destination,
                        source_incarnation: replacement.source_incarnation,
                        destination_incarnation: replacement.destination_incarnation,
                        entity: &entity_ref.entity,
                        unit,
                        base_schedule_fingerprint: replacement.base_schedule_fingerprint,
                        target_schedule_fingerprint: replacement.target_schedule_fingerprint,
                    };
                    store
                        .persist_handoff_preparation(&transition, &replacement.checkpoints)
                        .change_context(OwnershipHandoffError::Persistence)?;
                }
                entry.insert(replacement);
            }
        }
        Ok(())
    }

    fn validate_ownership_handoff_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: &PersistedRuntimeStateEntry,
    ) -> OwnershipHandoffResult<()> {
        match placement.state.kind() {
            RuntimeStateKind::BranchAggregated => {
                decode_branch_aggregated_snapshot(&snapshot.payload)
                    .map_err(|error| OwnershipHandoffError::state(format!("{error:#}")))?;
            }
            RuntimeStateKind::Correlator => {
                return Err(OwnershipHandoffError::state(
                    "correlator buffers are not transferable runtime state",
                ));
            }
            RuntimeStateKind::Deduplicator => {
                ReplicatedDeduplicatorState::new(placement.clone(), Some(snapshot.clone()))
                    .map_err(|error| OwnershipHandoffError::state(format!("{error:#}")))?;
            }
            RuntimeStateKind::KafkaOffset => {
                ReplicatedKafkaOffsetState::new(placement.clone(), Some(snapshot.clone()))
                    .map_err(|error| OwnershipHandoffError::state(format!("{error:#}")))?;
            }
            RuntimeStateKind::MaterializedRelay => {
                inspect_sealed_container(
                    &snapshot.payload,
                    self.inner.executor.limits().snapshot_header_bytes.as_u64(),
                )
                .map_err(|error| OwnershipHandoffError::state(error.to_string()))?;
            }
            // A sealed window snapshot is opened only when its branch restores the window.
            RuntimeStateKind::WasmProcessor | RuntimeStateKind::WindowProcessor => {}
            // Native frames travel opaquely after transport length/digest verification. Their
            // bounded decoder and exact tensor-plan check run when the branch restores.
            RuntimeStateKind::Inferencer => {}
            RuntimeStateKind::BranchLru => {
                decode_branch_lru_snapshot(&snapshot.payload)
                    .map_err(|error| OwnershipHandoffError::state(error.to_string()))?;
            }
        }
        Ok(())
    }

    pub(super) fn activate_prepared_ownership_handoff_state(
        &self,
        revision: &ExecutionRevision,
        node: &ExecutionNode,
        local_node_id: &ClusterNodeName,
        instantiate_now: bool,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        for (unit, placement) in &node.units {
            if placement.assigned_nodes.contains(local_node_id) {
                self.activate_prepared_ownership_handoff_unit(
                    revision,
                    node,
                    *unit,
                    local_node_id,
                    instantiate_now && placement.primary_node.as_ref() == Some(local_node_id),
                )?;
            }
        }
        Ok(())
    }

    fn activate_prepared_ownership_handoff_unit(
        &self,
        revision: &ExecutionRevision,
        node: &ExecutionNode,
        unit: nervix_models::Unit,
        local_node_id: &ClusterNodeName,
        instantiate_now: bool,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let entity = node.identity().in_domain(&revision.domain);
        let key = DomainNodeUnitRef::new(entity.clone(), unit);
        let Some(prepared) = self
            .inner
            .prepared_runtime_state_handoffs
            .get(&key)
            .map(|prepared| prepared.clone())
        else {
            return Ok(());
        };
        if !node
            .units
            .get(&unit)
            .is_some_and(|placement| placement.assigned_nodes.contains(local_node_id))
        {
            return Ok(());
        }
        let schedule_fingerprint =
            revision.ownership_target(&NodeUnitRef::new(node.identity(), unit));
        if prepared.target_schedule_fingerprint != schedule_fingerprint {
            return Ok(());
        }
        // Another operation can commit the same target, such as a failover that takes the unit to
        // the same node and recovers its state on its own.
        if let Some(transition) = &node.units[&unit].ownership_transition
            && transition.id != prepared.operation_id
        {
            return Ok(());
        }
        let committed_transition =
            prepared.belongs_to_committed_transition(node, schedule_fingerprint);
        if !prepared
            .activation_authorization
            .activates(committed_transition)
        {
            return Ok(());
        }
        if let Some(store) = self.inner.state_store.as_ref() {
            let transition = RuntimeStateHandoffTransition {
                coordination: &prepared.coordination,
                operation_id: &prepared.operation_id,
                source: &prepared.source,
                destination: &prepared.destination,
                source_incarnation: prepared.source_incarnation,
                destination_incarnation: prepared.destination_incarnation,
                entity: &entity,
                unit: prepared.unit,
                base_schedule_fingerprint: prepared.base_schedule_fingerprint,
                target_schedule_fingerprint: prepared.target_schedule_fingerprint,
            };
            store.activate_handoff_preparation(&transition, &prepared.checkpoints)?;
        }
        self.remove_runtime_state_for_unit(&key);
        // The activation selected every copy as this node's checkpoint of its placement. What
        // follows records which ones a transfer left, so the unit starting here reads each once
        // under a charge of its exact length; no payload is held in memory meanwhile.
        for (placement, copy) in &prepared.checkpoints {
            if instantiate_now {
                self.inner.prepared_runtime_state_snapshots.insert(
                    placement.clone(),
                    PreparedRuntimeStateSnapshot {
                        preparation: RuntimeStatePreparationIdentity::OwnershipHandoff {
                            coordination: prepared.coordination.clone(),
                            operation_id: prepared.operation_id.clone(),
                        },
                        copy: copy.metadata(),
                    },
                );
            } else if placement.state.kind() == RuntimeStateKind::BranchLru {
                // A lifecycle is decoded into the branches it names, so this node holds it.
                if let Some(snapshot) = self.stored_runtime_state_snapshot(placement)? {
                    self.replicated_branch_lifecycle(placement).publish(snapshot);
                }
            } else if let Some(entity) = placement.branch_lifecycle() {
                self.replicated_branch_lifecycle(&entity)
                    .hold_passive_checkpoint(placement, copy.lsm());
            } else {
                self.inner
                    .passive_runtime_state_snapshots
                    .insert(placement.clone(), copy.metadata());
            }
        }
        let remove = self
            .inner
            .prepared_runtime_state_handoffs
            .get(&key)
            .is_some_and(|current| {
                current.coordination == prepared.coordination
                    && current.operation_id == prepared.operation_id
            });
        if remove {
            self.inner.prepared_runtime_state_handoffs.remove(&key);
        }
        let activation = prepared.activation.clone();
        self.inner.activated_runtime_state_handoffs.insert(
            key,
            ActivatedRuntimeStateHandoff {
                coordination: prepared.coordination,
                operation_id: prepared.operation_id,
                source: prepared.source,
                destination: prepared.destination,
                source_incarnation: prepared.source_incarnation,
                destination_incarnation: prepared.destination_incarnation,
                unit: prepared.unit,
                base_schedule_fingerprint: prepared.base_schedule_fingerprint,
                target_schedule_fingerprint: prepared.target_schedule_fingerprint,
            },
        );
        activation.send_replace(OwnershipHandoffActivation::Activated);
        Ok(())
    }

    pub(super) fn activate_prepared_forced_ownership_recovery_state(
        &self,
        revision: &ExecutionRevision,
        node: &ExecutionNode,
        local_node_id: &ClusterNodeName,
        instantiate_now: bool,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        for (unit, placement) in &node.units {
            if placement.primary_node.as_ref() == Some(local_node_id) {
                self.activate_prepared_forced_ownership_recovery_unit(
                    revision,
                    node,
                    *unit,
                    local_node_id,
                    instantiate_now,
                )?;
            }
        }
        Ok(())
    }

    fn activate_prepared_forced_ownership_recovery_unit(
        &self,
        revision: &ExecutionRevision,
        node: &ExecutionNode,
        unit: nervix_models::Unit,
        local_node_id: &ClusterNodeName,
        instantiate_now: bool,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let scheduled = &node.units[&unit];
        let Some(transition) = scheduled.ownership_transition.as_ref() else {
            return Ok(());
        };
        if transition.destination != *local_node_id {
            return Ok(());
        }
        let Some(authorization) =
            ForcedRuntimeStateRecoveryAuthorization::for_scheduled_node(node, transition)?
        else {
            return Ok(());
        };
        let entity = node.identity().in_domain(&revision.domain);
        let key = DomainNodeUnitRef::new(entity.clone(), unit);
        let schedule_fingerprint =
            revision.ownership_target(&NodeUnitRef::new(node.identity(), unit));
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            return Err(Report::new(RuntimePersistenceError::MissingNodeIncarnation));
        };
        let local_incarnation = dispatcher.local_node_incarnation();
        let recovery = ForcedRuntimeStateRecoveryTransition {
            operation_id: &transition.id,
            source: &transition.source,
            destination: &transition.destination,
            destination_incarnation: local_incarnation,
            entity: &entity,
            unit,
            target_schedule_fingerprint: schedule_fingerprint,
        };
        let prepared = self
            .inner
            .prepared_forced_runtime_state_recoveries
            .get(&key)
            .map(|prepared| prepared.clone());
        let generations = scheduled.wasm_state_generations.as_ref();
        let checkpoints = if let Some(store) = self.inner.state_store.as_ref() {
            let Some(checkpoints) =
                store.activate_forced_recovery(&recovery, authorization, generations)?
            else {
                self.inner
                    .prepared_forced_runtime_state_recoveries
                    .remove_if(&key, |_, current| current.recovery.matches(&recovery));
                return Ok(());
            };
            checkpoints
        } else {
            match prepared.as_ref() {
                Some(prepared)
                    if prepared.recovery.matches(&recovery)
                        && prepared.destination_incarnation == local_incarnation
                        && prepared.target_schedule_fingerprint == schedule_fingerprint =>
                {
                    prepared
                        .checkpoints
                        .iter()
                        .map(|(placement, copy)| {
                            (
                                placement.clone().published_in(generations),
                                copy.metadata(),
                            )
                        })
                        .collect()
                }
                Some(_) if authorization.allows_empty_inventory() => Vec::new(),
                Some(_) => {
                    return Err(Report::new(
                        RuntimePersistenceError::ForcedRecoveryPreparationMismatch,
                    ));
                }
                None if authorization.allows_empty_inventory() => Vec::new(),
                None => {
                    return Err(Report::new(
                        RuntimePersistenceError::MissingForcedRecoveryPreparation,
                    ));
                }
            }
        };
        self.remove_runtime_state_for_unit(&key);
        // The activation selected every recovered copy as this node's checkpoint of the
        // placement it is published under; what follows records them for the unit starting here.
        for (placement, copy) in &checkpoints {
            if instantiate_now {
                self.inner.prepared_runtime_state_snapshots.insert(
                    placement.clone(),
                    PreparedRuntimeStateSnapshot {
                        preparation: RuntimeStatePreparationIdentity::ForcedRecovery,
                        copy: *copy,
                    },
                );
            } else if placement.state.kind() == RuntimeStateKind::BranchLru {
                // A lifecycle is decoded into the branches it names, so this node holds it.
                if let Some(snapshot) = self.stored_runtime_state_snapshot(placement)? {
                    self.replicated_branch_lifecycle(placement).publish(snapshot);
                }
            } else if let Some(entity) = placement.branch_lifecycle() {
                self.replicated_branch_lifecycle(&entity)
                    .hold_passive_checkpoint(placement, copy.lsm);
            } else {
                self.inner
                    .passive_runtime_state_snapshots
                    .insert(placement.clone(), *copy);
            }
        }
        self.inner
            .prepared_forced_runtime_state_recoveries
            .remove_if(&key, |_, current| current.recovery.matches(&recovery));
        Ok(())
    }

    pub(in crate::runtime) fn verify_ownership_handoff_activation(
        &self,
        request: &nervix_interconnect::ActivateOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        let transition = OwnershipHandoffTransitionRef::from(request);
        let key = DomainNodeUnitRef::new(
            transition.entity.in_domain(transition.domain),
            transition.unit,
        );
        let activated_in_memory = self
            .inner
            .activated_runtime_state_handoffs
            .get(&key)
            .is_some_and(|activated| activated.matches(transition));
        if activated_in_memory {
            return Ok(());
        }
        let activated_on_disk = match self.inner.state_store.as_ref() {
            Some(store) => store
                .handoff_activation(
                    transition.coordination,
                    transition.operation_id,
                    transition.domain,
                    transition.entity.kind,
                    &transition.entity.identifier,
                    transition.unit,
                )
                .change_context(OwnershipHandoffError::Persistence)?
                .is_some_and(|activated| {
                    activated.coordination == *transition.coordination
                        && activated.operation_id == transition.operation_id
                        && activated.source == *transition.source
                        && activated.destination == *transition.destination
                        && activated.source_incarnation == transition.source_incarnation
                        && activated.destination_incarnation == transition.destination_incarnation
                        && activated.domain == *transition.domain
                        && activated.kind == transition.entity.kind
                        && activated.identifier == transition.entity.identifier
                        && activated.unit == transition.unit
                        && activated.base_schedule_fingerprint
                            == transition.base_schedule_fingerprint
                        && activated.target_schedule_fingerprint
                            == transition.target_schedule_fingerprint
                }),
            None => false,
        };
        if !activated_on_disk {
            return Err(OwnershipHandoffError::participant(format!(
                "{} '{}' has not activated the requested ownership handoff transition",
                transition.entity.kind.as_str(),
                transition.entity.identifier.as_str()
            )));
        }
        Ok(())
    }

    pub(crate) fn verify_ownership_handoff_preparation(
        &self,
        request: &nervix_interconnect::ConfirmOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        self.verify_ownership_handoff_preparation_transition(request.into())
    }

    fn verify_ownership_handoff_preparation_transition(
        &self,
        transition: OwnershipHandoffTransitionRef<'_>,
    ) -> OwnershipHandoffResult<()> {
        if !self.entity_gate_operation_owns_unit(
            transition.coordination,
            transition.domain,
            &NodeUnitRef::new(transition.entity.clone(), transition.unit),
            EntityGatePurpose::OwnershipHandoff,
        ) {
            return Err(OwnershipHandoffError::participant(format!(
                "coordination identity '{}' does not hold the ownership gate for {} '{}'",
                transition.coordination,
                transition.entity.kind.as_str(),
                transition.entity.identifier.as_str()
            )));
        }
        let key = DomainNodeUnitRef::new(
            transition.entity.in_domain(transition.domain),
            transition.unit,
        );
        let Some(prepared) = self.inner.prepared_runtime_state_handoffs.get(&key) else {
            return Err(OwnershipHandoffError::participant(format!(
                "prepared ownership handoff state for {} '{}' is unavailable",
                transition.entity.kind.as_str(),
                transition.entity.identifier.as_str()
            )));
        };
        if !prepared.matches(transition) {
            return Err(OwnershipHandoffError::participant(format!(
                "prepared state for {} '{}' belongs to a different ownership handoff transition",
                transition.entity.kind.as_str(),
                transition.entity.identifier.as_str()
            )));
        }
        Ok(())
    }

    /// Waits until this node activates the prepared state of the move `request` names.
    ///
    /// The node's application of the committed schedule activates every prepared move and
    /// publishes `Activated`, installing only the moved unit while the domain's other entities
    /// keep running. A request therefore changes nothing on the node: it checks the preparation
    /// and waits. Taking the schedule lock before subscribing makes that check and the
    /// subscription atomic with respect to schedule application.
    pub(crate) async fn wait_for_ownership_handoff_activation(
        &self,
        request: &nervix_interconnect::ActivateOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        let mut activation = {
            let _apply = self.inner.schedule_application.lock().await;
            if self.verify_ownership_handoff_activation(request).is_ok() {
                return Ok(());
            }
            let transition = OwnershipHandoffTransitionRef::from(request);
            self.verify_ownership_handoff_preparation_transition(transition)?;
            let key = DomainNodeUnitRef::new(
                transition.entity.in_domain(transition.domain),
                transition.unit,
            );
            let prepared = self
                .inner
                .prepared_runtime_state_handoffs
                .get(&key)
                .verified("the preparation was found and checked directly above");
            prepared.activation.subscribe()
        };
        activation
            .wait_for(|state| *state == OwnershipHandoffActivation::Activated)
            .await
            .map_err(|_| {
                OwnershipHandoffError::participant(format!(
                    "prepared state for {} '{}' was discarded before activation",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str()
                ))
            })?;
        self.verify_ownership_handoff_activation(request)
    }

    fn remove_runtime_state_for_unit(&self, unit: &DomainNodeUnitRef) {
        self.inner.state_replication_routing.retire_unit(unit);
        let matches_entity = |placement: &RuntimeStatePlacement| placement.unit_ref() == *unit;
        if unit.entity.kind() == ModelKind::Ingestor {
            self.withdraw_ingestor_unit_metrics(
                &unit.entity.domain,
                &IngestorName::from(&unit.entity.node.identifier),
                unit.unit,
            );
        }
        self.inner
            .replicated_deduplicator_states
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .replicated_kafka_offset_states
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .replicated_materialized_stream_states
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .restored_materialized_stream_states
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .replicated_window_processor_states
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .replicated_wasm_processor_states
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .replicated_branch_aggregated_states
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .replicated_branch_lifecycles
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .passive_runtime_state_snapshots
            .retain(|placement, _| !matches_entity(placement));
        self.inner
            .projected_ingestor_unit_copies
            .retain(|slice, _| !slice.is_of(unit));
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state installation consumes its one prepared checkpoint"
        )
    )]
    pub(super) fn take_prepared_runtime_state_copy(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<CheckpointMetadata> {
        self.inner
            .prepared_runtime_state_snapshots
            .remove(placement)
            .map(|(_, prepared)| prepared.copy)
    }

    /// Whether a transfer left this node the copy of `placement` it now selects, for the unit
    /// starting here to resume from once. Taking it consumes the record; the copy stays in the
    /// store.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state installation consumes its one transferred checkpoint"
        )
    )]
    fn take_transferred_runtime_state_copy(&self, placement: &RuntimeStatePlacement) -> bool {
        if self.take_prepared_runtime_state_copy(placement).is_some() {
            return true;
        }
        if let Some(entity) = placement.branch_lifecycle()
            && let Some(lifecycle) = self.branch_lifecycle(&entity)
            && lifecycle.take_passive_checkpoint(placement).is_some()
        {
            return true;
        }
        self.inner
            .passive_runtime_state_snapshots
            .remove(placement)
            .is_some()
    }

    /// The copy a transfer left for `placement`, read whole from this node's store for a unit that
    /// decodes it from one buffer, or `None` when no transfer left one. A caller that can wait
    /// holds [`Self::transferred_copy_charge`] around this read.
    fn take_transferred_runtime_state_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Result<Option<PersistedRuntimeStateEntry>, Report<RuntimePersistenceError>> {
        if !self.take_transferred_runtime_state_copy(placement) {
            return Ok(None);
        }
        self.stored_runtime_state_snapshot(placement)
    }

    /// One `restore_metadata` charge of the exact length of the copy a transfer left for
    /// `placement`, which the unit starting on this node holds while it reads and decodes that
    /// copy. It waits for room while holding nothing of the class. `None` when no transfer left a
    /// copy: the unit then resumes from what the store holds, as a restart does.
    pub(in crate::runtime) async fn transferred_copy_charge(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<nervix_execution::Reservation>, RuntimePersistenceError> {
        let length = if let Some(prepared) = self.inner.prepared_runtime_state_snapshots.get(placement)
        {
            Some(prepared.copy.length)
        } else if let Some(passive) = self.inner.passive_runtime_state_snapshots.get(placement) {
            Some(passive.length)
        } else if let Some(entity) = placement.branch_lifecycle()
            && let Some(lifecycle) = self.branch_lifecycle(&entity)
            && lifecycle.passive_checkpoint(placement).is_some()
            && let Some(store) = self.inner.state_store.as_ref()
        {
            store
                .selected_copy(placement)?
                .map(|copy| copy.metadata.length)
        } else {
            None
        };
        let Some(length) = length else {
            return Ok(None);
        };
        self.inner
            .executor
            .reserve(MemoryClass::RestoreMetadata, length.max(1))
            .await
            .map(Some)
            .change_context(RuntimePersistenceError::StorageAdmission)
    }

    /// Refuse to prepare `length` bytes of `placement` for this node to take over when its whole
    /// `restore_metadata` pool is smaller: the unit decodes its copy whole when it starts here, so
    /// it could never run. The refusal names this node and both sizes and comes before the move
    /// commits. A materialized relay restores from its sealed pieces and needs no such room.
    pub(super) fn refuse_unrestorable_copy(
        &self,
        placement: &RuntimeStatePlacement,
        length: u64,
    ) -> OwnershipHandoffResult<()> {
        if placement.state.kind() == RuntimeStateKind::MaterializedRelay {
            return Ok(());
        }
        let capacity = self
            .inner
            .executor
            .snapshot()
            .restore_metadata_memory
            .capacity_bytes;
        if length <= capacity {
            return Ok(());
        }
        let node = self
            .inner
            .remote_dispatcher
            .load()
            .as_deref()
            .map(|dispatcher| dispatcher.local_node_id().clone())
            .ok_or_else(|| OwnershipHandoffError::participant("local node identity is unavailable"))?;
        Err(Report::new(OwnershipHandoffError::Unrestorable {
            placement: placement.to_string(),
            node,
            length,
            capacity,
        }))
    }

    /// Read all of `copy`, a copy of `placement` this node's store holds, into one buffer under
    /// one `restore_metadata` charge of its exact length, waiting for room while holding nothing
    /// of the class.
    pub(super) async fn read_prepared_copy(
        &self,
        placement: &RuntimeStatePlacement,
        copy: &HeldCopy,
    ) -> error_stack::Result<
        (PersistedRuntimeStateEntry, nervix_execution::Reservation),
        RuntimePersistenceError,
    > {
        let store = self
            .inner
            .state_store
            .as_ref()
            .ok_or_else(|| Report::new(RuntimePersistenceError::MissingHandoffPreparation))?;
        let charge = self
            .inner
            .executor
            .reserve(MemoryClass::RestoreMetadata, copy.length().max(1))
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        store.read_held_copy(placement, copy, charge).await
    }

    pub(super) fn stored_runtime_state_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Result<Option<PersistedRuntimeStateEntry>, Report<RuntimePersistenceError>> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        store.latest_snapshot(placement)
    }

    pub(crate) fn discard_prepared_ownership_handoff_state(
        &self,
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        entity: &NodeRef,
        unit: nervix_models::Unit,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), entity.kind, entity.identifier.clone()),
            unit,
        );
        self.inner
            .prepared_runtime_state_handoffs
            .remove_if(&key, |_, prepared| {
                &prepared.coordination == coordination && prepared.operation_id == operation_id
            });
        self.inner
            .activated_runtime_state_handoffs
            .remove_if(&key, |_, activated| {
                &activated.coordination == coordination && activated.operation_id == operation_id
            });
        self.inner
            .prepared_runtime_state_snapshots
            .retain(|_, prepared| {
                !prepared
                    .preparation
                    .is_ownership_handoff(coordination, operation_id)
            });
        if let Some(store) = self.inner.state_store.as_ref() {
            store.discard_handoff_preparation(
                coordination,
                operation_id,
                domain,
                entity.kind,
                &entity.identifier,
                unit,
            )?;
        }
        Ok(())
    }

    pub(crate) fn has_state_store(&self) -> bool {
        self.inner.state_store.is_some()
    }

    pub(crate) fn state_snapshot_interval(&self) -> Duration {
        self.cluster_parameters().state_snapshot_interval()
    }

    /// The checkpoint of `placement` this node holds when it is newer than `after_lsm`, as a
    /// replica synchronizing the placement or a forced recovery asks for it.
    ///
    /// The checkpoint comes from the state handle published at installation. Only a
    /// placement this node holds no state for is answered from its storage.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    pub(crate) async fn capture_state_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        after_lsm: Option<u64>,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        let state = match self.inner.state_replication_routing.resolve(placement) {
            Some(route) => route.state(),
            None => None,
        };
        self.answer_state_sync_request(
            StateReplicationRequest {
                placement: placement.clone(),
                state,
            },
            after_lsm,
        )
        .await
    }

    /// Complete the request through the exact handle selected at admission: with the newest
    /// checkpoint after `after_lsm` that this node holds, read from where it is already held.
    ///
    /// A guest save is the save the WASM state holds, which is on stable storage before it is
    /// published. Every other kind is answered from this node's store: when the live state the
    /// handle publishes is newer than what the store holds, that revision is stored first, so no
    /// revision is offered to another node before it is stored.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "state synchronization frames capture through their admitted state handle"
        )
    )]
    pub(crate) async fn answer_state_sync_request(
        &self,
        request: StateReplicationRequest,
        after_lsm: Option<u64>,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        let placement = &request.placement;
        let capture = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        if let Some(state) = request.state.as_ref()
            && let ReplicatedState::WasmProcessor(state) = state.as_ref()
        {
            return Ok(state.published_save_after(after_lsm).map(CheckpointSource::saved));
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        // A placement with live state is answered with that state's revision only, never with
        // another revision the store happens to hold; the revision is stored first when the store
        // does not hold it yet.
        if let Some(state) = request.state.as_ref()
            && !matches!(state.as_ref(), ReplicatedState::MaterializedRelay(_))
        {
            let Some(live) = self.live_state_snapshot(placement, state, after_lsm).await? else {
                return Ok(None);
            };
            let lsm = live.lsm;
            if store.latest_revision(placement).change_context_lazy(capture)? != Some(lsm) {
                store
                    .persist_latest_snapshot(placement, lsm, &live.payload)
                    .change_context_lazy(capture)?;
            }
            drop(live);
            return Ok(store
                .selected_copy(placement)
                .change_context_lazy(capture)?
                .filter(|copy| copy.metadata.lsm == lsm)
                .map(CheckpointSource::stored));
        }
        Ok(store
            .selected_copy(placement)
            .change_context_lazy(capture)?
            .filter(|copy| after_lsm.is_none_or(|after| copy.metadata.lsm > after))
            .map(CheckpointSource::stored))
    }

    /// What the live state `state` publishes for `placement` when its revision is after
    /// `after_lsm`, encoded from its current generation. Materialized state travels as a sealed
    /// stream and guest saves are already held, so neither has one.
    async fn live_state_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        state: &ReplicatedState,
        after_lsm: Option<u64>,
    ) -> error_stack::Result<Option<PersistedRuntimeStateEntry>, StateReplicationError> {
        let capture = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        match state {
            ReplicatedState::Deduplicator(state) => {
                state.snapshot_after(after_lsm).change_context_lazy(capture)
            }
            ReplicatedState::KafkaOffset(state) => {
                let snapshot = ReplicatedKafkaOffsetState::read(state)
                    .latest_snapshot()
                    .change_context_lazy(capture)?;
                Ok(snapshot.after(after_lsm))
            }
            ReplicatedState::Inferencer(state) => state
                .snapshot_after(after_lsm, &self.inner.executor)
                .await
                .change_context_lazy(capture),
            ReplicatedState::WindowProcessor(state) => state
                .snapshot_after(after_lsm, &self.inner.executor)
                .await
                .change_context_lazy(capture),
            ReplicatedState::BranchAggregated(state) => {
                let snapshot = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the explicit state-snapshot response captures one retained metrics \
                     placement revision outside record execution",
                    state.latest_snapshot(&self.inner.metrics)
                )
                .change_context_lazy(capture)?;
                Ok(snapshot.after(after_lsm))
            }
            ReplicatedState::BranchLru(lifecycle) => Ok(lifecycle
                .latest()
                .map(|held| held.snapshot().clone())
                .and_then(|snapshot| snapshot.after(after_lsm))),
            ReplicatedState::WasmProcessor(_) | ReplicatedState::MaterializedRelay(_) => Ok(None),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "catalog frames read the lifecycle retained at admission"
        )
    )]
    pub(crate) fn answer_branch_checkpoint_listing(
        &self,
        request: StateReplicationRequest,
        after: Option<BranchCheckpointCursor>,
    ) -> nervix_interconnect::BranchCheckpointListing {
        let Some(state) = request.state else {
            return OwnerCheckpointListing::Absent.to_remote();
        };
        let ReplicatedState::BranchLru(lifecycle) = state.as_ref() else {
            return OwnerCheckpointListing::Absent.to_remote();
        };
        OwnerCheckpointListing::Listed(lifecycle.catalog().changes_within(
            after,
            self.executor().limits().replication_batch_bytes.as_u64(),
        ))
        .to_remote()
    }

    /// The first changes after `after` in the catalog of branch checkpoints this node owns for the
    /// entity whose branch lifecycle `placement` places.
    #[cfg(any(test, feature = "benchmarks"))]
    fn branch_checkpoint_listing(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<BranchCheckpointCursor>,
    ) -> OwnerCheckpointListing {
        let Some(lifecycle) = self.branch_lifecycle(placement) else {
            return OwnerCheckpointListing::Absent;
        };
        OwnerCheckpointListing::Listed(lifecycle.catalog().changes_within(
            after,
            self.executor().limits().replication_batch_bytes.as_u64(),
        ))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    pub(crate) fn resolve_state_replication_request(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<StateReplicationRequest> {
        let dispatcher = self.inner.remote_dispatcher.load();
        let dispatcher = dispatcher.as_deref()?;
        self.inner
            .state_replication_routing
            .assigned_request(placement, dispatcher.local_node_id())
    }

    /// Backup capture checks placement ownership through the same published assignment admission.
    pub(crate) fn runtime_state_placement_is_assigned_locally(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> bool {
        self.resolve_state_replication_request(placement).is_some()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "assigned replica polling records durable progress and installs the selected \
                      revision"
        )
    )]
    /// Ask `target_node_id` for its state of `placement` after `after_lsm`. The owner reads, admits
    /// and hashes what it holds before it answers, and the request waits for it for as long as it
    /// lives; only `ceiling`, when the caller's operation has one, ends it sooner.
    pub(super) async fn request_state_sync_with_deadline(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        after_lsm: Option<u64>,
        ceiling: Option<nervix_interconnect::ExchangeDeadline>,
    ) -> error_stack::Result<Option<ReceivedCopy>, StateReplicationError> {
        let Some(descriptor) = self
            .request_state_description_with_deadline(target_node_id, placement, after_lsm, ceiling)
            .await?
        else {
            return Ok(None);
        };
        self.receive_state_checkpoint(
            target_node_id,
            placement,
            &descriptor,
            nervix_interconnect::StateCheckpointRead::Published,
        )
        .await
        .map(Some)
    }

    /// [`Self::request_state_sync_with_deadline`] for a node that decodes the checkpoint at once,
    /// receiving it into one buffer charged to its exact length.
    pub(super) async fn request_state_snapshot_with_deadline(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        after_lsm: Option<u64>,
        ceiling: Option<nervix_interconnect::ExchangeDeadline>,
    ) -> error_stack::Result<
        Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
        StateReplicationError,
    > {
        let Some(descriptor) = self
            .request_state_description_with_deadline(target_node_id, placement, after_lsm, ceiling)
            .await?
        else {
            return Ok(None);
        };
        self.fetch_state_checkpoint_charged(
            &self.inner.executor,
            target_node_id,
            placement,
            &descriptor,
            nervix_interconnect::StateCheckpointRead::Published,
        )
        .await
        .map(Some)
    }

    /// The description of the newest checkpoint of `placement` after `after_lsm` that
    /// `target_node_id` holds, or `None` when it holds none.
    pub(super) async fn request_state_description_with_deadline(
        &self,
        target_node_id: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        after_lsm: Option<u64>,
        ceiling: Option<nervix_interconnect::ExchangeDeadline>,
    ) -> error_stack::Result<Option<StateSnapshotEnvelope>, StateReplicationError> {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return Err(Report::new(StateReplicationError::DispatcherUnavailable {
                target: target_node_id.clone(),
                placement: placement.clone(),
            }));
        };
        let request = nervix_interconnect::StateSyncRequest {
            placement: placement.to_remote(),
            after_lsm,
        };
        let response = match ceiling {
            Some(ceiling) => {
                dispatcher
                    .request_by(target_node_id, request, ceiling)
                    .await
            }
            None => dispatcher.request(target_node_id, request).await,
        };
        let response = response.change_context_lazy(|| StateReplicationError::Request {
            target: target_node_id.clone(),
            placement: placement.clone(),
        })?;
        response.result.map_err(|failure| {
            Report::new(StateReplicationError::RemoteFailure {
                target: target_node_id.clone(),
                placement: placement.clone(),
                failure,
            })
        })
    }

    pub(in crate::runtime) async fn persist_kafka_offset_snapshot(
        &self,
        state: &KafkaOffsetStatePersistence,
        lsm: u64,
        payload: &[u8],
    ) -> error_stack::Result<(), StateReplicationError> {
        let offsets = state.read();
        if let Some(store) = &self.inner.state_store {
            store
                .persist_latest_snapshot(offsets.placement(), lsm, payload)
                .change_context(StateReplicationError::Persist {
                    placement: offsets.placement().clone(),
                    lsm,
                })?;
            state.record_persisted(lsm);
            self.announce_checkpoint(offsets.placement(), offsets.replication(), lsm);
        }
        offsets.wait_for_replica_quorum(lsm).await;
        Ok(())
    }

    /// Record an offset the running `unit` committed and wait until the offset state's replicas
    /// hold it.
    ///
    /// The commit only moves the partition's offset in memory. The offset state's snapshot task
    /// persists it on the snapshot interval and when the domain's execution stops, so a crash
    /// resumes from the last persisted or replicated offsets.
    pub(in crate::runtime) async fn commit_domain_kafka_offset(
        &self,
        unit: &UnitOffsetOriginator,
        position: DomainOffsetPosition,
    ) -> error_stack::Result<(), StateReplicationError> {
        let placement = unit.placement();
        let publication = self.backup_publication(&placement.domain);
        let CommittedUnitOffset { originator, lsm } = unit
            .apply_committed_offset(&position)
            .change_context_lazy(|| StateReplicationError::CommitKafkaOffset {
                placement: placement.clone(),
                topic: position.topic.clone(),
                partition: position.partition,
                next_offset: position.offset,
            })?;
        drop(publication);
        let offsets = originator.read();
        if offsets.required_replica_acks() == 0 {
            return Ok(());
        }
        self.announce_checkpoint(offsets.placement(), offsets.replication(), lsm);
        offsets.wait_for_replica_quorum(lsm).await;
        Ok(())
    }

    pub(in crate::runtime) async fn reset_domain_kafka_offsets(
        &self,
        state: &KafkaOffsetStateOriginator,
        generation: u64,
        offsets: Vec<DomainOffsetPosition>,
        application: super::kafka_offset_state::KafkaStartApplication,
    ) -> error_stack::Result<(), StateReplicationError> {
        let _publication = self.backup_publication(&state.placement().domain);
        let applied = match application {
            super::kafka_offset_state::KafkaStartApplication::Canonical => {
                state.apply_canonical_start(generation, offsets)
            }
            super::kafka_offset_state::KafkaStartApplication::Unit => {
                state.apply_start(generation, offsets)
            }
        };
        let (lsm, payload) =
            applied.change_context_lazy(|| StateReplicationError::ReplaceKafkaOffsets {
                placement: state.placement().clone(),
            })?;
        self.persist_kafka_offset_snapshot(&state.persistence(), lsm, &payload)
            .await
    }

    /// Apply one branch's records to materialized relay state, keeping that branch's latest record
    /// by timestamp, and wake the readers waiting on materialized state once for all of them.
    ///
    /// The records applied before an assignment refusal still wake those readers.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the decoded checkpoint supplies iteration over the records \
                                   admitted for one retained placement")
    )]
    pub(in crate::runtime) async fn apply_materialized_stream_records(
        &self,
        state: &mut MaterializedRelayStateOriginator,
        key: &Option<BranchKey>,
        records: impl IntoIterator<Item = RuntimeRow>,
    ) -> Result<(), error_stack::Report<StateAuthorityError>> {
        let mut changed = false;
        let mut outcome = Ok(());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            match state.update_last_by_timestamp(key, record) {
                Ok(Some(_)) => changed = true,
                Ok(None) => {}
                Err(error) => {
                    outcome = Err(error);
                    break;
                }
            }
        }
        if changed {
            self.inner.materialized_state_changed.notify_waiters();
        }
        outcome
    }

    pub(in crate::runtime) fn delete_materialized_stream_key(
        &self,
        state: &mut MaterializedRelayStateOriginator,
        key: &Option<BranchKey>,
    ) -> Result<(), error_stack::Report<StateAuthorityError>> {
        if state.remove_key(key)?.is_some() {
            self.inner.materialized_state_changed.notify_waiters();
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(in crate::runtime) fn replicated_deduplicator_state(
        &self,
        placement: RuntimeStatePlacement,
    ) -> error_stack::Result<Arc<ReplicatedDeduplicatorState>, RuntimePersistenceError> {
        let transferred = self.take_transferred_runtime_state_snapshot(&placement)?;
        if transferred.is_none()
            && let Some(existing) = self.inner.replicated_deduplicator_states.get(&placement)
        {
            return Ok(existing.clone());
        }
        let initial = match transferred {
            Some(snapshot) => Some(snapshot),
            None => self.stored_runtime_state_snapshot(&placement)?,
        };
        let catalog = self.branch_checkpoint_catalog(&placement);
        let state = Arc::new(
            ReplicatedDeduplicatorState::new(placement.clone(), initial)?.cataloged(&catalog),
        );
        self.inner
            .replicated_deduplicator_states
            .insert(placement.clone(), state.clone());
        self.publish_state_replication_route(
            &placement,
            ReplicatedState::Deduplicator(state.clone()),
        );
        Ok(state)
    }

    pub(in crate::runtime) fn replicated_kafka_offset_state(
        &self,
        placement: RuntimeStatePlacement,
        primary_node: Option<ClusterNodeName>,
        replica_nodes: Vec<ClusterNodeName>,
        required_replica_acks: usize,
        local_node: Option<&ClusterNodeName>,
    ) -> error_stack::Result<KafkaOffsetStateAssignment, RuntimePersistenceError> {
        let roles = StateReplicationRoles::new(primary_node, replica_nodes, required_replica_acks);
        let transferred = self.take_transferred_runtime_state_snapshot(&placement)?;
        let state = if transferred.is_none()
            && let Some(existing) = self.inner.replicated_kafka_offset_states.get(&placement)
        {
            existing.clone()
        } else {
            let initial = match transferred {
                Some(snapshot) => Some(snapshot),
                None => self.stored_runtime_state_snapshot(&placement)?,
            };
            let state = Arc::new(ReplicatedKafkaOffsetState::new(placement.clone(), initial)?);
            self.inner
                .replicated_kafka_offset_states
                .insert(placement.clone(), state.clone());
            self.publish_state_replication_route(
                &placement,
                ReplicatedState::KafkaOffset(state.clone()),
            );
            state
        };
        let parallelism = self.executor().snapshot().data_cpu.workers;
        let assignment = match self.running_offset_originator(&placement) {
            Some(unit) => ReplicatedKafkaOffsetState::bind_running(
                &state,
                roles,
                local_node,
                parallelism,
                &unit,
            ),
            None => ReplicatedKafkaOffsetState::bind(&state, roles, local_node, parallelism),
        };
        Ok(assignment)
    }

    /// Build whatever this placement's materialized state should start from, before the placement
    /// itself is built and publishes it.
    ///
    /// Opening a sealed snapshot is bulk work that has to be admitted and charged, so it happens
    /// here, on a path that can wait, rather than inside the synchronous construction that
    /// publishes the state into the runtime. The rows give back the memory they were opened in once
    /// they are the state's, so nothing a placement prepares holds room another one waits for. A
    /// snapshot moved here replaces whatever the placement prepared before it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(in crate::runtime) async fn prepare_materialized_stream_restore(
        &self,
        placement: &RuntimeStatePlacement,
        schema: &StdArc<arrow_schema::Schema>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        // A copy a transfer left is already this node's selected checkpoint, so it is read from
        // the store in bounded pieces like any other, and it replaces whatever the placement
        // prepared earlier.
        if self.take_transferred_runtime_state_copy(placement) {
            self.inner
                .restored_materialized_stream_states
                .remove(placement);
        } else {
            let prepared = &self.inner.restored_materialized_stream_states;
            let installed = &self.inner.replicated_materialized_stream_states;
            if prepared.contains_key(placement) || installed.contains_key(placement) {
                return Ok(());
            }
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(());
        };
        let store = store.clone();
        let opening = placement.clone();
        let charge = self
            .inner
            .executor
            .reserve(
                nervix_execution::MemoryClass::Bulk,
                crate::runtime::RESTORE_STATE_WORKING_BYTES,
            )
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let reader = self
            .inner
            .executor
            .run_blocking(charge, move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)?;
                store.checkpoint_reader(&opening)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        let Some(reader) = reader else {
            return Ok(());
        };
        let source = RelayContainerSource::Sealed(SealedSource::stored(
            self.inner.executor.clone(),
            reader,
        ));
        self.install_materialized_stream_restore(placement, schema, source)
            .await
    }

    /// Opens `source`, the sealed rows of `placement`, and keeps the state built from them until
    /// the unit's relay publishes it. The opening takes the container's state-read share before it
    /// charges any section it reads to the bulk class, and it waits for both.
    pub(in crate::runtime) async fn install_materialized_stream_restore(
        &self,
        placement: &RuntimeStatePlacement,
        schema: &StdArc<arrow_schema::Schema>,
        source: RelayContainerSource<'_>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let opened =
            RestoredMaterializedSnapshot::open_relay(&self.inner.executor, schema, source).await;
        let restored = match opened {
            Ok(restored) => restored,
            Err(error) => {
                // A refusal of the work that reads the snapshot judged nothing about its bytes.
                let failure = match error.current_context() {
                    MaterializedSnapshotError::Admission => {
                        RuntimePersistenceError::StorageAdmission
                    }
                    MaterializedSnapshotError::Execution => {
                        RuntimePersistenceError::StorageExecution
                    }
                    _ => RuntimePersistenceError::DecodeState,
                };
                return Err(error.change_context(failure));
            }
        };
        let state = ReplicatedMaterializedRelayState::restored(
            self.next_materialized_inspection_instance(),
            placement.clone(),
            schema.clone(),
            restored,
        );
        self.inner
            .restored_materialized_stream_states
            .insert(placement.clone(), Arc::new(state));
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(in crate::runtime) fn replicated_materialized_stream_state(
        &self,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
        primary_node: Option<ClusterNodeName>,
        replica_nodes: Vec<ClusterNodeName>,
        local_node: Option<&ClusterNodeName>,
    ) -> MaterializedRelayStateAssignment {
        let roles = StateReplicationRoles::new(primary_node, replica_nodes, 0);
        let prepared = self
            .inner
            .restored_materialized_stream_states
            .remove(&placement);
        let state = if prepared.is_none()
            && let Some(existing) = self
                .inner
                .replicated_materialized_stream_states
                .get(&placement)
        {
            existing.clone()
        } else {
            let state = match prepared {
                Some((_, prepared)) => prepared,
                None => Arc::new(ReplicatedMaterializedRelayState::new(
                    self.next_materialized_inspection_instance(),
                    placement.clone(),
                    schema,
                )),
            };
            self.inner
                .replicated_materialized_stream_states
                .insert(placement.clone(), state.clone());
            self.publish_state_replication_route(
                &placement,
                ReplicatedState::MaterializedRelay(state.clone()),
            );
            state
        };
        ReplicatedMaterializedRelayState::bind(
            &state,
            roles,
            local_node,
            self.executor().snapshot().data_cpu.workers,
        )
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installs a retained inference state at branch construction"
        )
    )]
    pub(in crate::runtime) async fn replicated_inferencer_state(
        &self,
        placement: RuntimeStatePlacement,
        plan: &crate::registry::InferencerStatePlan,
        executor: &Executor,
    ) -> error_stack::Result<Arc<ReplicatedInferencerState>, RuntimePersistenceError> {
        // A copy a transfer left is this node's selected checkpoint, read below under the
        // inferencer's own bounded charge.
        let transferred = self.take_transferred_runtime_state_copy(&placement);
        if !transferred
            && let Some(route) = self.inner.state_replication_routing.resolve(&placement)
            && let Some(existing) = route.state()
            && let ReplicatedState::Inferencer(state) = existing.as_ref()
        {
            return Ok(state.clone());
        }
        let limit = plan
            .snapshot_bytes()
            .change_context(RuntimePersistenceError::InferencerSnapshot)?;
        let working_bytes = crate::inferencer_state_snapshot::working_bytes(limit)
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let initial = match &self.inner.state_store {
            None => {
                let _ = working_bytes;
                None
            }
            Some(store) => {
                let store = store.clone();
                let placement = placement.clone();
                let charge = executor
                    .reserve(
                        nervix_execution::MemoryClass::Bulk,
                        RuntimeStateStore::bounded_snapshot_working_bytes(limit)?,
                    )
                    .await
                    .change_context(RuntimePersistenceError::StorageAdmission)?;
                executor
                    .run_blocking(charge, move |charge, cancellation| {
                        cancellation
                            .check()
                            .change_context(RuntimePersistenceError::Cancelled)?;
                        Ok::<_, Report<RuntimePersistenceError>>(
                            store
                                .select_latest_snapshot(&placement, limit)?
                                .map(|snapshot| (snapshot, charge)),
                        )
                    })
                    .await
                    .change_context(RuntimePersistenceError::StorageExecution)??
            }
        };
        let catalog = self.branch_checkpoint_catalog(&placement);
        let state = Arc::new(
            ReplicatedInferencerState::new(placement.clone(), initial, plan, executor)
                .await?
                .cataloged(&catalog),
        );
        self.publish_state_replication_route(
            &placement,
            ReplicatedState::Inferencer(state.clone()),
        );
        Ok(state)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(in crate::runtime) fn replicated_window_processor_state(
        &self,
        placement: RuntimeStatePlacement,
    ) -> error_stack::Result<Arc<ReplicatedWindowProcessorState>, RuntimePersistenceError> {
        let transferred = self.take_transferred_runtime_state_snapshot(&placement)?;
        if transferred.is_none()
            && let Some(existing) = self
                .inner
                .replicated_window_processor_states
                .get(&placement)
        {
            return Ok(existing.clone());
        }
        let initial = match transferred {
            Some(snapshot) => Some(snapshot),
            None => self.stored_runtime_state_snapshot(&placement)?,
        };
        let catalog = self.branch_checkpoint_catalog(&placement);
        let state = Arc::new(
            ReplicatedWindowProcessorState::new(placement.clone(), initial).cataloged(&catalog),
        );
        self.inner
            .replicated_window_processor_states
            .insert(placement.clone(), state.clone());
        self.publish_state_replication_route(
            &placement,
            ReplicatedState::WindowProcessor(state.clone()),
        );
        Ok(state)
    }

    pub(in crate::runtime) fn replicated_branch_aggregated_state(
        &self,
        placement: RuntimeStatePlacement,
        primary_node: Option<ClusterNodeName>,
    ) -> error_stack::Result<Arc<ReplicatedBranchAggregatedState>, RuntimePersistenceError> {
        let transferred = self.take_transferred_runtime_state_snapshot(&placement)?;
        if transferred.is_none()
            && let Some(existing) = self
                .inner
                .replicated_branch_aggregated_states
                .get(&placement)
        {
            existing.rebind_roles(StateReplicationRoles::owned_by(primary_node.clone()));
            if let Some(snapshot) = self
                .inner
                .state_store
                .as_ref()
                .map(|store| store.latest_snapshot(&placement))
                .transpose()?
                .flatten()
            {
                existing.restore_persisted_snapshot(&self.inner.metrics, snapshot)?;
            }
            return Ok(existing.clone());
        }
        let initial = match transferred {
            Some(snapshot) => Some(snapshot),
            None => self.stored_runtime_state_snapshot(&placement)?,
        };
        let state = Arc::new(ReplicatedBranchAggregatedState::new(
            placement.clone(),
            primary_node,
            &self.inner.metrics,
            initial,
        )?);
        self.inner
            .replicated_branch_aggregated_states
            .insert(placement.clone(), state.clone());
        self.publish_state_replication_route(
            &placement,
            ReplicatedState::BranchAggregated(state.clone()),
        );
        Ok(state)
    }
}

#[cfg(feature = "benchmarks")]
pub mod benchmark;
mod checkpoint_announcement;
mod checkpoint_listing;
mod lifecycle;
mod replica_branch_checkpoints;
mod replica_catch_up;
pub(in crate::runtime) mod routing;
mod schedule_installation;
mod tasks;
mod wasm_processor_state;

#[cfg(test)]
mod forced_recovery_store_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod inferencer_handoff_tests;

#[cfg(all(test, not(feature = "loom")))]
mod schedule_installation_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod transferred_install_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod unit_restore_tests;
