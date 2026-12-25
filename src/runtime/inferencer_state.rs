//! Layer: data plane.
//! Owns: branch-local native inference publications, restore, sealing and checkpoint persistence,
//! and which stored copy of them another node is told of and can fetch.
//! Depends on: the shared branch-state owner, bounded execution, typed plans and the snapshot engine.
//! Must not know: Models, language parsing, scheduling decisions or external transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns published inference tensor generations")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "consumes validated state plans and placements")
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation};
use nervix_models::{CheckpointRevision, ClusterNodeName};
use nervix_primitives::sync::{Arc, StdArc};

use super::{
    PersistedRuntimeStateEntry, RuntimePersistenceError, RuntimeStateOperationError,
    RuntimeStatePlacement, RuntimeStateResult, RuntimeStateStore, SharedStateAssignment,
    described_copies::{DescribedCopies, StoredCopyTurn},
    inferencer::NativeGeneration,
    published_generation::{Generation, PublishedGenerations},
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    snapshot_staging::SnapshotStaging,
    state_store::checkpoint_reader::SelectedCopy,
};
use crate::{
    inferencer_state_snapshot::{BranchSnapshot, Snapshot},
    registry::InferencerStatePlan,
};

/// Writes the generations of one branch's inference state, and keeps a stored one for each replica
/// that was told of it and still has to fetch it.
#[derive(Debug, Default)]
pub(super) struct InferencerSnapshotCodec {
    described: DescribedCopies,
}
pub(super) type ReplicatedInferencerState = ReplicatedBranchState<InferencerSnapshotCodec>;

#[derive(Debug, Clone)]
pub(super) struct InferencerGeneration {
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) generation: Arc<NativeGeneration>,
    snapshot_bytes: u64,
}

impl InferencerGeneration {
    /// The generation a branch of `incarnation` publishes, with the bytes its snapshot takes.
    pub(in crate::runtime) fn new(
        incarnation: u64,
        generation: Arc<NativeGeneration>,
        snapshot_bytes: u64,
    ) -> Self {
        Self {
            incarnation,
            generation,
            snapshot_bytes,
        }
    }
}

impl ReplicatedInferencerState {
    pub(super) async fn new(
        placement: RuntimeStatePlacement,
        initial: Option<(PersistedRuntimeStateEntry, Reservation)>,
        plan: &InferencerStatePlan,
        executor: &Executor,
    ) -> Result<Self, Report<RuntimePersistenceError>> {
        let Some((initial, reservation)) = initial else {
            return Ok(Self::from_generations(
                placement,
                PublishedGenerations::restored(0, None),
            ));
        };
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        let snapshot_bytes = plan
            .snapshot_bytes()
            .change_context(RuntimePersistenceError::InferencerSnapshot)?;
        crate::inferencer_state_snapshot::check_bound(
            initial.payload.len().arch_into(),
            snapshot_bytes,
        )
        .change_context(RuntimePersistenceError::InferencerSnapshot)?;
        let plan = plan.clone();
        let revision = initial.lsm;
        let held = executor
            .held_memory()
            .line(nervix_models::HeldMemoryHolder::State);
        // Restoring a branch's model state answers no waiting caller, so a full queue holds the
        // restore back rather than failing the domain's start.
        let value = executor
            .run(
                CpuForm::Behind(CpuSemaphore::DataPath),
                reservation,
                move |_charge, cancellation| {
                    let snapshot =
                        Snapshot::decode(initial.payload, limit.min(snapshot_bytes), cancellation)
                            .change_context(RuntimePersistenceError::InferencerSnapshot)?;
                    // A snapshot states the revision it was published at. A unit that takes it
                    // over from another unit can keep it under a greater one.
                    if snapshot.revision > revision {
                        return Err(Report::new(RuntimePersistenceError::InferencerSnapshot));
                    }
                    let Some(branch) = snapshot.branch else {
                        return Ok(None);
                    };
                    let generation = NativeGeneration::restore(branch.tensors, &plan, cancellation)
                        .change_context(RuntimePersistenceError::InferencerSnapshot)?
                        .account(&held, plan.bytes_per_branch);
                    Ok::<_, Report<RuntimePersistenceError>>(Some(InferencerGeneration {
                        incarnation: branch.incarnation,
                        generation: Arc::new(generation),
                        snapshot_bytes,
                    }))
                },
            )
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        Ok(Self::from_generations(
            placement,
            PublishedGenerations::restored(revision, value),
        ))
    }

    /// Keep described copies for the replicas `assignment` names.
    pub(super) fn assigned(mut self, assignment: SharedStateAssignment) -> Self {
        self.codec.described = DescribedCopies::of(assignment);
        self
    }

    /// Publish that no tensor is left, unless the last publication already says so, and return
    /// whether it had to.
    pub(super) fn withdraw_tensors(&self) -> bool {
        if self.generations.load().value.is_none() {
            return false;
        }
        self.publish(None);
        true
    }

    /// The revision the branch published last, under the history this node owns the state in.
    fn published_revision(&self) -> CheckpointRevision {
        CheckpointRevision::new(
            self.placement.checkpoint_lineage.current(),
            self.generations.load().revision,
        )
    }

    /// The stored copy that `node`, another node that holds `after`, is told of as it asks for the
    /// branch's state, or `None` when it holds everything the branch has published.
    ///
    /// The copy is at least as new as the branch's state was at the question, and is on this node's
    /// store before the other node is told of it. The branch goes on meanwhile and stores newer
    /// copies in its place, and still `node` can fetch the one it was told of until it asks again.
    /// `node` is absent when this node reads the state for itself.
    pub(super) async fn describe_newest(
        &self,
        node: Option<&ClusterNodeName>,
        after: Option<CheckpointRevision>,
        store: &RuntimeStateStore,
        executor: &Executor,
    ) -> RuntimeStateResult<Option<SelectedCopy>> {
        let described = &self.codec.described;
        // A node asks once at a time, so it no longer fetches what it was told of before.
        if let Some(node) = node {
            described.forget(node);
        }
        let asked_at = self.published_revision();
        if after >= Some(asked_at) {
            return Ok(None);
        }
        self.store_published_since(asked_at, store, executor)
            .await?;
        // The write took the turn with it. One that waited behind it may have stored a newer copy
        // by now, and then `node` is told of that one.
        let turn = described.take_turn().await;
        let copy = self.stored_since(asked_at, store)?;
        if let Some(copy) = &copy
            && let Some(node) = node
        {
            described.record(&turn, node, copy.metadata);
        }
        Ok(copy)
    }

    /// Store the newest generation unless the store holds one at `revision` or a later one already.
    ///
    /// The generation doesn't count as persisted yet. The periodic write finds it on the disk and
    /// records it, and then offers it again to every replica that is still behind.
    async fn store_published_since(
        &self,
        revision: CheckpointRevision,
        store: &RuntimeStateStore,
        executor: &Executor,
    ) -> RuntimeStateResult<()> {
        let turn = self.codec.described.take_turn().await;
        // The write that had the turn before may have stored what this caller waited for.
        let stored = store
            .latest_checkpoint_revision(&self.placement)
            .change_context(RuntimeStateOperationError::Persistence)?;
        if stored >= Some(revision) {
            return Ok(());
        }
        let newest = self.generations.load();
        self.store_generation(turn, newest, store, executor).await?;
        Ok(())
    }

    /// The copy the store selects for the branch, when it holds what this state published at
    /// `revision` or later. The store can also hold a copy this state never wrote, such as a later
    /// one the state could not be restored from.
    fn stored_since(
        &self,
        revision: CheckpointRevision,
        store: &RuntimeStateStore,
    ) -> RuntimeStateResult<Option<SelectedCopy>> {
        let selected = store
            .selected_copy(&self.placement)
            .change_context(RuntimeStateOperationError::Persistence)?;
        let Some(copy) = selected else {
            return Ok(None);
        };
        let stored = copy.metadata.revision();
        if stored < revision || stored > self.published_revision() {
            return Ok(None);
        }
        Ok(Some(copy))
    }

    /// The copy at `revision` that `node` was told of: the one the store selects, or the one kept
    /// for the node since a newer one replaced it. A node that opened its copy can read all of it,
    /// so nothing is kept for the node any longer.
    pub(super) fn open_described(
        &self,
        node: Option<&ClusterNodeName>,
        revision: CheckpointRevision,
        store: &RuntimeStateStore,
    ) -> RuntimeStateResult<Option<SelectedCopy>> {
        // A copy is recorded as kept before a newer one replaces it, so one the store no longer
        // selects here is found below.
        let selected = store
            .selected_copy(&self.placement)
            .change_context(RuntimeStateOperationError::Persistence)?;
        let copy = match selected {
            Some(copy) if copy.metadata.revision() == revision => copy,
            Some(_) | None => {
                let Some(node) = node else {
                    return Ok(None);
                };
                let Some(kept) = self.codec.described.kept(node, revision) else {
                    return Ok(None);
                };
                let reader = store
                    .held_copy_reader(&self.placement, &kept)
                    .change_context(RuntimeStateOperationError::Persistence)?;
                SelectedCopy {
                    metadata: kept.metadata(),
                    reader,
                }
            }
        };
        if let Some(node) = node {
            self.codec.described.opened(node, revision);
        }
        Ok(Some(copy))
    }

    /// Store `published` in `turn` in place of the branch's stored copy, and return its revision
    /// unless the store keeps a newer one. The replaced copy stays readable for every replica that
    /// was told of it and still has to fetch it.
    async fn store_generation(
        &self,
        turn: StoredCopyTurn,
        published: StdArc<Generation<Option<InferencerGeneration>>>,
        store: &RuntimeStateStore,
        executor: &Executor,
    ) -> RuntimeStateResult<Option<u64>> {
        // Keeping a copy takes memory of the class the snapshot takes, so it comes first.
        self.codec
            .described
            .keep_stored(&turn, &self.placement, store)
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        let (snapshot, charge) = Self::snapshot_of(
            self.placement.checkpoint_lineage.current(),
            published,
            executor,
        )
        .await
        .change_context(RuntimeStateOperationError::Persistence)?;
        let revision = snapshot.lsm;
        let written = store
            .persist_owned_snapshot_in_turn(&self.placement, snapshot, charge, turn)
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        Ok(written.then_some(revision))
    }

    /// Captures `published` behind the data-path semaphore. A capture feeds a peer's state sync for
    /// recovery or replication, or the branch's own checkpoint, and answers no request a caller
    /// could send again, so held permits hold it back rather than failing it.
    async fn snapshot_of(
        lineage: nervix_models::CheckpointLineage,
        published: StdArc<Generation<Option<InferencerGeneration>>>,
        executor: &Executor,
    ) -> Result<(PersistedRuntimeStateEntry, Reservation), Report<RuntimePersistenceError>> {
        let bytes = match &published.value {
            Some(value) => value.snapshot_bytes,
            None => crate::inferencer_state_snapshot::footprint([])
                .change_context(RuntimePersistenceError::InferencerSnapshot)?,
        };
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        let reservation = executor
            .reserve(
                MemoryClass::Bulk,
                RuntimeStateStore::bounded_snapshot_working_bytes(bytes)?,
            )
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        executor
            .run(
                CpuForm::Behind(CpuSemaphore::DataPath),
                reservation,
                move |charge, cancellation| {
                    let branch = if let Some(value) = &published.value {
                        let tensors = value
                            .generation
                            .snapshot(cancellation)
                            .change_context(RuntimePersistenceError::InferencerSnapshot)?;
                        Some(BranchSnapshot {
                            incarnation: value.incarnation,
                            tensors,
                        })
                    } else {
                        None
                    };
                    let payload = Snapshot {
                        revision: published.revision,
                        branch,
                    }
                    .encode(limit, cancellation)
                    .change_context(RuntimePersistenceError::InferencerSnapshot)?;
                    Ok((
                        PersistedRuntimeStateEntry {
                            lineage,
                            lsm: published.revision,
                            payload,
                        },
                        charge,
                    ))
                },
            )
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }
}

impl BranchSnapshotCodec for InferencerSnapshotCodec {
    type Published = Option<InferencerGeneration>;

    /// Get the newest generation onto the disk, which covers every one before it, and return its
    /// revision. A copy stored as a replica asked for it is on the disk already and is not written
    /// again.
    async fn persist_after(
        state: &ReplicatedInferencerState,
        after_lsm: u64,
        store: &RuntimeStateStore,
        executor: &Executor,
        _staging: &SnapshotStaging,
    ) -> RuntimeStateResult<Option<u64>> {
        let turn = state.codec.described.take_turn().await;
        let Some(newest) = state.generations.load_after(Some(after_lsm)) else {
            return Ok(None);
        };
        let revision = CheckpointRevision::new(
            state.placement.checkpoint_lineage.current(),
            newest.revision,
        );
        let stored = store
            .latest_checkpoint_revision(&state.placement)
            .change_context(RuntimeStateOperationError::Persistence)?;
        if stored == Some(revision) {
            return Ok(Some(revision.lsm));
        }
        state.store_generation(turn, newest, store, executor).await
    }
}

#[cfg(test)]
#[path = "inferencer_state_fixture.rs"]
mod fixture;

#[cfg(test)]
#[path = "inferencer_state_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "inferencer_state_shuttle_tests.rs"]
mod shuttle_tests;
