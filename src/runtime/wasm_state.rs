//! The state one WASM processor branch's guest saves, on the node that executes the branch.
//!
//! Layer: data plane.
//! - **Owns.** What the newest save of one branch holds and what a new guest instance restores
//!   from it, the count of its bytes in the node's state memory, writing one save of the branch at
//!   a time, and whether the latest save failed.
//! - **Depends on.** The shared owner of published branch state, runtime-state placements, the
//!   state store and held memory.
//! - **Must not know.** When a save is offered or written, how a replica receives it, guest
//!   execution, or which acknowledgements a save releases.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{fmt, num::NonZeroU64};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_execution::{Executor, HeldBytes, HeldLine};
use nervix_interconnect::RuntimeState;
use nervix_models::{
    CheckpointRevision, ClusterNodeName, WasmCheckpointInspection, WasmCheckpointState,
    WasmReplicaProgress, WasmStateGeneration,
};
use nervix_primitives::sync::{
    Arc, Mutex, OwnedMutexGuard, StdArc,
    atomic::{AtomicBool, Ordering},
};

use super::{
    PersistedRuntimeStateEntry, Runtime, RuntimeStateOperationError, RuntimeStatePlacement,
    RuntimeStateResult, RuntimeStateStore, SharedStateAssignment,
    branch_checkpoint_catalog::BranchCheckpointCatalog,
    published_generation::{Generation, PublishedGenerations},
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    snapshot_staging::SnapshotStaging,
    state_memory,
    state_replication::StateReplicationError,
};

/// One branch's guest state on the node that runs the branch.
///
/// The guest saves its state after every callback, and each save becomes the branch's newest
/// generation in memory at once. The shared owner offers the newest one to the replicas and writes
/// it to the disk afterwards, at its own pace, so no callback waits for either.
#[derive(Debug)]
pub(super) struct ReplicatedWasmProcessorState {
    pub(super) saves: ReplicatedBranchState<WasmSnapshotCodec>,
    /// Whether the latest attempt to save failed, which left the save before it the newest one.
    latest_save_failed: AtomicBool,
}

/// What the newest generation of a branch holds of its guest's state.
#[derive(Debug)]
pub(super) enum WasmGuestSave {
    /// The guest has saved nothing in this lifetime, so its first instance restores nothing.
    Nothing,
    /// What the guest's newest save returned.
    Held(Arc<SavedGuestState>),
    /// Memory keeps no save of the branch any more. Either the branch left its unit, and a key that
    /// returns starts a new state from the copy on this node's disk, or a reset ended the lifetime,
    /// and nothing restores its saves again.
    Released,
}

/// The bytes a guest returned when it saved its state. Everything that reads the save shares them:
/// a new guest instance, the write to the disk, a description and a backup.
pub(super) struct SavedGuestState {
    bytes: Vec<u8>,
    /// The bytes' count in the node's state memory, which ends with the last reader of the save.
    /// Absent for a state that has no node around it, as a benchmark builds one.
    _counted: Option<HeldBytes>,
}

/// One save of a guest with the revision it was published at, for a reader that keeps the save
/// while the branch goes on.
#[derive(Debug, Clone)]
pub(super) struct GuestSave {
    revision: NonZeroU64,
    state: Arc<SavedGuestState>,
}

/// Saved guest state a new guest instance restores, and the revision it was saved at.
pub(super) struct RestorableGuestState<'a> {
    pub(super) revision: u64,
    pub(super) bytes: &'a [u8],
}

/// One read of a branch's guest state for a state inspection.
pub(super) struct ObservedGuestState {
    pub(super) checkpoint: WasmCheckpointInspection,
    /// The newest save, absent while the guest has saved nothing in this lifetime.
    pub(super) newest: Option<GuestSave>,
}

/// Writes the saves of one branch's guest.
///
/// The bytes the guest returned are the stored payload, so a write reads the buffer every other
/// reader shares and encodes nothing.
#[derive(Debug)]
pub(super) struct WasmSnapshotCodec {
    /// The permit to write one save of the branch. The write itself keeps it until it ended, also
    /// when its caller stopped waiting, and a save is chosen for writing only under it. A branch
    /// therefore holds its newest save and at most the one being written. The branch task never
    /// takes it.
    writing: StdArc<Mutex<()>>,
    /// What says whether this node still holds the lifetime and the ownership the saves belong to.
    /// The branch task reads it before each save, and a write before it stores one.
    assignment: SharedStateAssignment,
}

/// A save on its way to the disk, with the branch's permit to write one.
struct WritingSave {
    state: Arc<SavedGuestState>,
    _permit: OwnedMutexGuard<()>,
}

impl fmt::Debug for SavedGuestState {
    /// A guest's state is its user's data, so only its size is ever printed.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SavedGuestState")
            .field("bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

impl SavedGuestState {
    fn new(bytes: Vec<u8>, line: Option<&HeldLine>) -> Self {
        let counted = line.map(|line| line.hold(state_memory::slots::<u8>(bytes.capacity())));
        Self {
            bytes,
            _counted: counted,
        }
    }

    /// The allocation the save keeps in memory.
    fn allocated_bytes(&self) -> u64 {
        state_memory::slots::<u8>(self.bytes.capacity())
    }
}

impl GuestSave {
    pub(super) fn revision(&self) -> NonZeroU64 {
        self.revision
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.state.bytes
    }

    /// The state a new guest instance restores, or `None` when the guest saved no bytes, which
    /// leaves a new instance nothing to restore.
    pub(super) fn restorable(&self) -> Option<RestorableGuestState<'_>> {
        if self.state.bytes.is_empty() {
            return None;
        }
        Some(RestorableGuestState {
            revision: self.revision.get(),
            bytes: &self.state.bytes,
        })
    }
}

#[cfg(test)]
impl GuestSave {
    /// The save of `bytes` at `revision`, which an owner test reads without a branch around it.
    pub(super) fn saved_at(revision: NonZeroU64, bytes: Vec<u8>) -> Self {
        Self {
            revision,
            state: Arc::new(SavedGuestState::new(bytes, None)),
        }
    }
}

impl<'a> RestorableGuestState<'a> {
    /// The guest state a transferred snapshot carries, or `None` when the guest had saved nothing.
    pub(super) fn of_snapshot(snapshot: &'a PersistedRuntimeStateEntry) -> Option<Self> {
        if snapshot.payload.is_empty() {
            return None;
        }
        Some(Self {
            revision: snapshot.lsm,
            bytes: &snapshot.payload,
        })
    }
}

impl AsRef<[u8]> for WritingSave {
    fn as_ref(&self) -> &[u8] {
        &self.state.bytes
    }
}

impl WasmSnapshotCodec {
    /// Wait until no other save of the branch is being written, and keep others from starting for
    /// as long as the permit lives.
    async fn write_permit(&self) -> OwnedMutexGuard<()> {
        StdArc::clone(&self.writing).lock_owned().await
    }
}

impl BranchSnapshotCodec for WasmSnapshotCodec {
    type Published = WasmGuestSave;

    /// Write the newest save, which covers every one before it, unless the disk holds it.
    async fn persist_after(
        state: &ReplicatedBranchState<Self>,
        _after_lsm: u64,
        store: &Arc<RuntimeStateStore>,
        _executor: &Executor,
        _staging: &SnapshotStaging,
    ) -> RuntimeStateResult<Option<u64>> {
        let permit = state.codec.write_permit().await;
        // The write that held the permit may have stored what this one was called for.
        let newest = state.generations.load();
        if newest.revision <= state.generations.last_persisted_lsm() {
            return Ok(None);
        }
        state.write_save(permit, newest, store).await
    }
}

impl ReplicatedBranchState<WasmSnapshotCodec> {
    /// Write the save `newest` holds under `permit`, and return its revision once the store took
    /// it. `None` when the generation holds no save, the store keeps a newer copy, or the schedule
    /// has given the branch another lifetime, as a reset does while the last write of the one it
    /// ends is still on its way.
    ///
    /// From here on the write alone keeps the save. A caller that kept it too would still hold it
    /// once the permit is free again, beside the next save being written and the newest one.
    async fn write_save(
        &self,
        permit: OwnedMutexGuard<()>,
        newest: StdArc<Generation<WasmGuestSave>>,
        store: &RuntimeStateStore,
    ) -> RuntimeStateResult<Option<u64>> {
        let WasmGuestSave::Held(saved) = &newest.value else {
            return Ok(None);
        };
        let revision =
            CheckpointRevision::new(self.placement.checkpoint_lineage.current(), newest.revision);
        let writing = WritingSave {
            state: saved.clone(),
            _permit: permit,
        };
        drop(newest);
        let placement = self.placement.clone();
        let assignment = self.codec.assignment.clone();
        let names_this_lifetime = move || match assignment.load().as_ref() {
            Some(current) => current.names(&placement),
            // No schedule is installed, so nothing has ended the lifetime.
            None => true,
        };
        let written = store
            .persist_shared_snapshot_while(&self.placement, revision, writing, names_this_lifetime)
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        Ok(written.then_some(revision.lsm))
    }
}

impl ReplicatedWasmProcessorState {
    /// The guest state of a branch whose newest save is `initial`: what this node's storage holds
    /// for the branch or a transfer handed over, or nothing for a guest that never saved.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) fn new(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        assignment: SharedStateAssignment,
    ) -> Self {
        Self::from_checkpoint(placement, initial, assignment, None)
    }

    /// The guest state of a branch this node starts, as [`Self::from_checkpoint`] reads it from
    /// `initial`, with every save it keeps counted in the node's state memory.
    pub(super) fn counted(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        assignment: SharedStateAssignment,
        runtime: &Runtime,
    ) -> Self {
        let line = runtime.state_line(&placement.unit_ref());
        let Self {
            saves,
            latest_save_failed,
        } = Self::from_checkpoint(placement, initial, assignment, Some(&line));
        let saves = saves.account(runtime, |generation, memory| {
            if let WasmGuestSave::Held(saved) = &generation.value {
                memory.add_private(saved.allocated_bytes());
            }
        });
        Self {
            saves,
            latest_save_failed,
        }
    }

    /// A copy at revision zero stands for a guest that has saved nothing: a transfer hands one
    /// over for a branch without a save, and a recovery that found no copy starts from one.
    fn from_checkpoint(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        assignment: SharedStateAssignment,
        line: Option<&HeldLine>,
    ) -> Self {
        let generations = match initial {
            Some(saved) if saved.lsm > 0 => PublishedGenerations::restored(
                saved.lsm,
                WasmGuestSave::Held(Arc::new(SavedGuestState::new(saved.payload, line))),
            ),
            Some(_) | None => PublishedGenerations::restored(0, WasmGuestSave::Nothing),
        };
        let codec = WasmSnapshotCodec {
            writing: StdArc::new(Mutex::new(())),
            assignment,
        };
        Self {
            saves: ReplicatedBranchState::with_codec(placement, generations, codec),
            latest_save_failed: AtomicBool::new(false),
        }
    }

    /// This state as that of a branch this node owns, with every offered save recorded in
    /// `catalog`, so the entity's replicas learn of it.
    pub(super) fn cataloged(self, catalog: &BranchCheckpointCatalog) -> Self {
        Self {
            saves: self.saves.cataloged(catalog),
            latest_save_failed: self.latest_save_failed,
        }
    }

    pub(super) fn placement(&self) -> &RuntimeStatePlacement {
        &self.saves.placement
    }

    /// The schedule's current assignment of the unit these saves belong to.
    pub(super) fn assignment(&self) -> &SharedStateAssignment {
        &self.saves.codec.assignment
    }

    /// The guest-state lifetime these saves belong to.
    pub(super) fn generation(&self) -> WasmStateGeneration {
        let named = match self.saves.placement.state {
            RuntimeState::WasmProcessor { generation, .. } => Some(generation),
            _ => None,
        };
        named.assured("a WASM processor's state is only ever placed as WASM processor state")
    }

    /// This branch's replication: what each replica reported holding, and the offer of its newest
    /// stored save to the replicas that lack it.
    pub(super) fn replication(&self) -> &CheckpointReplication {
        self.saves.replication()
    }

    /// Make `bytes`, what the guest returned from a save, the branch's newest save, and return the
    /// revision it is stamped with. Keeping it is one pointer, not a copy of the guest's buffer.
    pub(super) fn save(&self, bytes: Vec<u8>) -> u64 {
        let saved = Arc::new(SavedGuestState::new(bytes, self.saves.held_state.as_ref()));
        let revision = self
            .saves
            .generations
            .publish_ahead(WasmGuestSave::Held(saved));
        self.latest_save_failed.store(false, Ordering::Release);
        revision
    }

    /// Make the newest save of `former`, the state this node kept from when it owned the branch's
    /// unit before, the newest save here. The two share its bytes.
    pub(super) fn carry_over(&self, former: &Self) {
        let kept = former.saves.generations.load();
        if let WasmGuestSave::Held(state) = &kept.value {
            self.saves
                .generations
                .publish_ahead(WasmGuestSave::Held(state.clone()));
        }
    }

    /// Record that a save failed. The newest save stays the one before it.
    pub(super) fn record_failed_save(&self) {
        self.latest_save_failed.store(true, Ordering::Release);
    }

    /// The newest save, which a new guest instance restores, or `None` while the guest has saved
    /// nothing in this lifetime.
    ///
    /// Refuses a state that keeps no save in memory any more. The save of a branch that left its
    /// unit is on the disk alone, and restoring nothing in its place would silently start the guest
    /// over.
    pub(super) fn newest_save(
        &self,
    ) -> error_stack::Result<Option<GuestSave>, StateReplicationError> {
        let newest = self.saves.generations.load();
        match &newest.value {
            WasmGuestSave::Nothing => Ok(None),
            WasmGuestSave::Held(state) => Ok(Some(Self::held_save(&newest, state))),
            WasmGuestSave::Released => Err(Report::new(StateReplicationError::Superseded {
                placement: self.saves.placement.clone(),
            })),
        }
    }

    /// The revision of the state this node keeps in memory, under the history it owned the state
    /// in, or `None` once memory keeps no save of the branch any more.
    pub(super) fn resident_revision(&self) -> Option<CheckpointRevision> {
        let newest = self.saves.generations.load();
        if let WasmGuestSave::Released = &newest.value {
            return None;
        }
        Some(CheckpointRevision::new(
            self.saves.placement.checkpoint_lineage.current(),
            newest.revision,
        ))
    }

    /// The revision of the save this node keeps in memory, or `None` when memory holds none: the
    /// guest has saved nothing in this lifetime, or its newest save left memory.
    pub(super) fn held_revision(&self) -> Option<CheckpointRevision> {
        let newest = self.saves.generations.load();
        let WasmGuestSave::Held(_) = &newest.value else {
            return None;
        };
        Some(CheckpointRevision::new(
            self.saves.placement.checkpoint_lineage.current(),
            newest.revision,
        ))
    }

    /// The newest save, when memory holds it and it is ahead of `stored`, the newest copy this
    /// node's store holds.
    pub(super) fn held_beyond(&self, stored: Option<CheckpointRevision>) -> Option<GuestSave> {
        let newest = self.saves.generations.load();
        let WasmGuestSave::Held(state) = &newest.value else {
            return None;
        };
        let held = CheckpointRevision::new(
            self.saves.placement.checkpoint_lineage.current(),
            newest.revision,
        );
        if stored >= Some(held) {
            return None;
        }
        Some(Self::held_save(&newest, state))
    }

    fn held_save(newest: &Generation<WasmGuestSave>, state: &Arc<SavedGuestState>) -> GuestSave {
        GuestSave {
            revision: NonZeroU64::new(newest.revision)
                .assured("a guest's first save is revision one, and no save is kept at zero"),
            state: state.clone(),
        }
    }

    /// One read of this state for an inspection, or `None` once memory keeps no save of the branch
    /// any more.
    ///
    /// `replicas` are the replicas the schedule assigns to the branch's unit. What each reported
    /// and what the disk holds are read before the newest save, so neither ever appears to be
    /// ahead of it.
    pub(super) fn observe(&self, replicas: &[&ClusterNodeName]) -> Option<ObservedGuestState> {
        let mut progress = Vec::with_capacity(replicas.len());
        self.saves.replication().with_progress(|reported| {
            for replica in replicas {
                progress.push(WasmReplicaProgress {
                    node: ClusterNodeName::clone(replica),
                    replicated_revision: reported.held(replica).and_then(NonZeroU64::new),
                });
            }
        });
        let persisted_revision = NonZeroU64::new(self.saves.generations.last_persisted_lsm());
        let newest = self.saves.generations.load();
        let newest = match &newest.value {
            WasmGuestSave::Nothing => None,
            WasmGuestSave::Held(state) => Some(Self::held_save(&newest, state)),
            WasmGuestSave::Released => return None,
        };
        let placement = &self.saves.placement;
        Some(ObservedGuestState {
            checkpoint: WasmCheckpointInspection {
                branch: placement
                    .branch_key
                    .as_ref()
                    .map(super::BranchKey::fingerprint),
                state: WasmCheckpointState {
                    generation: self.generation(),
                    published_revision: newest.as_ref().map(GuestSave::revision),
                    persisted_revision,
                    replicas: progress,
                    latest_save_failed: self.latest_save_failed.load(Ordering::Acquire),
                },
            },
            newest,
        })
    }

    /// Offer the newest save to the replicas and the disk, for a reader that needs everything the
    /// guest saved and not only what the last periodic offer covered.
    pub(super) fn offer_newest(&self) {
        self.saves.offer_newest();
    }

    /// The revision the replicas are told of, under the history this node owns the state in, or
    /// `None` while the guest has saved nothing in this lifetime.
    pub(super) fn offered_revision(&self) -> Option<CheckpointRevision> {
        let offered = NonZeroU64::new(self.saves.generations.offered_lsm())?;
        Some(CheckpointRevision::new(
            self.saves.placement.checkpoint_lineage.current(),
            offered.get(),
        ))
    }

    /// Write the newest save unless the store already holds what was offered last, so that a
    /// replica, a handoff or a recovery reads a stored copy that covers the offer.
    pub(super) async fn store_offered(&self, store: &RuntimeStateStore) -> RuntimeStateResult<()> {
        let permit = self.saves.codec.write_permit().await;
        // The write that held the permit may have stored what this caller waited for.
        let stored = store
            .latest_checkpoint_revision(&self.saves.placement)
            .change_context(RuntimeStateOperationError::Persistence)?;
        if stored >= self.offered_revision() {
            return Ok(());
        }
        let newest = self.saves.generations.load();
        if let Some(revision) = self.saves.write_save(permit, newest, store).await? {
            self.saves.generations.record_persisted(revision);
        }
        Ok(())
    }

    /// Drop the newest save from memory as the branch leaves its unit, once this node's disk holds
    /// it.
    ///
    /// The state itself stays registered: replicas go on learning of the save and read the stored
    /// copy, and a key that returns starts from that copy. A save the disk does not hold stays in
    /// memory, which is the only place that has it.
    pub(super) fn leave_memory(&self) {
        let generations = &self.saves.generations;
        let newest = generations.load();
        if let WasmGuestSave::Held(_) = &newest.value
            && newest.revision <= generations.last_persisted_lsm()
        {
            generations.replace_at_revision(&newest, WasmGuestSave::Released);
        }
    }

    /// Drop the newest save from memory as the schedule ends this lifetime, whether or not the disk
    /// holds it, since nothing restores it again.
    ///
    /// The last write of the lifetime may still wait for the one before it. It then finds nothing
    /// to store, and the branch keeps no more than the save being written beside the newest one of
    /// its next lifetime.
    pub(super) fn end_lifetime(&self) {
        let generations = &self.saves.generations;
        let newest = generations.load();
        if let WasmGuestSave::Held(_) = &newest.value {
            generations.replace_at_revision(&newest, WasmGuestSave::Released);
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use meticulous::ResultExt as _;
    use nervix_checkpoint_replication::SaveAnswer;
    use nervix_models::{
        CheckpointLineage, HeldMemoryHolder, ModelKind, ModelName, SchemaFingerprint, Unit,
        WasmStateGenerations, WasmStateResetScope,
    };
    use nervix_primitives::{
        publication::ArcSwapOption,
        sync::{mpsc, watch},
    };

    use super::*;
    use crate::runtime::{
        PublishedBranchState, ScheduledStateIdentity, UnitSaves,
        state_assignment::ScheduledStateAssignment,
        test_fixtures::{domain, named, string_branch_key},
    };

    fn placement() -> RuntimeStatePlacement {
        placement_in(CheckpointLineage::new(0))
    }

    /// The branch's place in the checkpoint history `lineage`.
    fn placement_in(lineage: CheckpointLineage) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: lineage.into(),
            domain: domain("test"),
            state: RuntimeState::WasmProcessor {
                schema: SchemaFingerprint::from_digest([7; 32]),
                generation: WasmStateGeneration::FIRST,
            },
            kind: ModelKind::WasmProcessor,
            identifier: named::<ModelName>("filter"),
            unit: Unit::SINGLE,
            branch_key: string_branch_key("tenant", "acme"),
        }
    }

    fn unassigned() -> SharedStateAssignment {
        Arc::new(ArcSwapOption::empty())
    }

    /// The schedule's assignment of the branch's unit in the lifetimes `generations` names.
    fn assigned(generations: WasmStateGenerations) -> StdArc<ScheduledStateAssignment> {
        StdArc::new(ScheduledStateAssignment {
            checkpoint_lineage: CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                inferencer_model: None,
                wasm_state_generations: Some(generations),
            },
            checkpoint_owners: None,
        })
    }

    /// The state of a branch whose guest has saved nothing.
    fn fresh() -> ReplicatedWasmProcessorState {
        ReplicatedWasmProcessorState::new(placement(), None, unassigned())
    }

    fn stored_copy(lsm: u64, payload: Vec<u8>) -> PersistedRuntimeStateEntry {
        PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm,
            payload,
        }
    }

    fn revision(lineage: u64, lsm: u64) -> CheckpointRevision {
        CheckpointRevision::new(CheckpointLineage::new(lineage), lsm)
    }

    fn node(name: &str) -> ClusterNodeName {
        named(name)
    }

    fn newest(state: &ReplicatedWasmProcessorState) -> Option<GuestSave> {
        state
            .newest_save()
            .assured("the branch has not left its unit")
    }

    fn observed(
        state: &ReplicatedWasmProcessorState,
        replicas: &[&ClusterNodeName],
    ) -> WasmCheckpointState {
        state
            .observe(replicas)
            .assured("the branch has not left its unit")
            .checkpoint
            .state
    }

    fn runtime(directory: &tempfile::TempDir) -> Runtime {
        let database = fjall::Database::builder(directory.path())
            .open()
            .assured("a new state directory opens");
        Runtime::with_persistence(Some(database), Duration::from_secs(600))
            .assured("a runtime opens an empty state store")
    }

    fn store(runtime: &Runtime) -> &Arc<RuntimeStateStore> {
        runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime was started over a state store")
    }

    fn on_disk(runtime: &Runtime) -> Option<PersistedRuntimeStateEntry> {
        store(runtime)
            .latest_snapshot(&placement())
            .assured("the stored copy reads back whole")
    }

    /// Write what the periodic write of the branch would.
    async fn persist(
        state: &ReplicatedWasmProcessorState,
        runtime: &Runtime,
    ) -> RuntimeStateResult<Option<u64>> {
        state
            .saves
            .persist_published(
                store(runtime),
                &runtime.inner.executor,
                &runtime.inner.snapshot_staging,
            )
            .await
    }

    #[test]
    fn a_stored_copy_restores_the_guests_own_bytes() {
        let state = ReplicatedWasmProcessorState::new(
            placement(),
            Some(stored_copy(7, vec![9, 8, 7])),
            unassigned(),
        );

        let saved = newest(&state).assured("a stored copy is the branch's newest save");
        let restorable = saved.restorable().assured("the guest saved three bytes");
        assert_eq!(restorable.bytes, [9_u8, 8, 7].as_slice());
        assert_eq!(restorable.revision, 7);
        assert!(
            !state.saves.generations.holds_unsaved_publication(),
            "the disk already holds what was read from it"
        );
        assert_eq!(
            state.save(vec![6]),
            8,
            "the next save takes the next revision"
        );
    }

    /// The guest is saved after every callback. Keeping the save for the next guest instance, the
    /// replicas, an inspection and the disk must not copy the guest's whole buffer each time.
    #[nervix_primitives::test]
    async fn every_reader_of_a_save_shares_the_guests_buffer() {
        let state = fresh();
        let bytes = vec![7_u8; 4_096];
        let buffer = bytes.as_ptr();
        assert_eq!(state.save(bytes), 1);

        let restored = newest(&state).assured("the guest saved once");
        assert_eq!(restored.bytes().as_ptr(), buffer);
        let inspected = state
            .observe(&[])
            .assured("the branch has not left its unit")
            .newest
            .assured("the guest saved once");
        assert_eq!(inspected.bytes().as_ptr(), buffer);
        let archived = state
            .held_beyond(None)
            .assured("the store holds no copy of the save");
        assert_eq!(archived.bytes().as_ptr(), buffer);
        let writing = WritingSave {
            state: restored.state.clone(),
            _permit: state.saves.codec.write_permit().await,
        };
        assert_eq!(writing.as_ref().as_ptr(), buffer);

        let next = fresh();
        next.carry_over(&state);
        let carried = newest(&next).assured("the former state held a save");
        assert_eq!(carried.bytes().as_ptr(), buffer);
    }

    /// A guest that could not save goes on from the save before it, and the failure shows until the
    /// guest saves again. A failed save takes no revision.
    #[test]
    fn a_failed_save_keeps_the_one_before_it_the_newest() {
        let state = fresh();
        state.record_failed_save();
        let first_failed = observed(&state, &[]);
        assert!(first_failed.latest_save_failed);
        assert_eq!(first_failed.published_revision, None);
        assert!(newest(&state).is_none());

        assert_eq!(state.save(vec![1]), 1);
        assert!(!observed(&state, &[]).latest_save_failed);
        state.record_failed_save();
        let failed = observed(&state, &[]);
        assert!(failed.latest_save_failed);
        assert_eq!(failed.published_revision, NonZeroU64::new(1));
        let kept = newest(&state).assured("the save before the failed one stays");
        assert_eq!(kept.bytes(), [1_u8].as_slice());

        assert_eq!(state.save(vec![2]), 2);
        let saved = observed(&state, &[]);
        assert!(!saved.latest_save_failed);
        assert_eq!(saved.published_revision, NonZeroU64::new(2));
    }

    /// An inspection names the newest save in memory, the newest one on the disk and what each
    /// assigned replica reported, in the schedule's order, whether or not a replica reported yet.
    #[test]
    fn an_inspection_reports_memory_the_disk_and_each_replica() {
        let state = fresh();
        let nearby = node("node-2");
        let remote = node("node-1");
        let replicas = [&nearby, &remote];
        let nothing = observed(&state, &replicas);
        assert_eq!(nothing.published_revision, None);
        assert_eq!(nothing.persisted_revision, None);
        let mut progress = Vec::new();
        for replica in &nothing.replicas {
            progress.push((replica.node.as_str(), replica.replicated_revision));
        }
        assert_eq!(progress, [("node-2", None), ("node-1", None)]);

        for saved in 1..=3 {
            state.save(vec![saved]);
        }
        state.saves.generations.record_persisted(2);
        state.replication().record(&remote, 1);
        state.replication().record(&node("node-9"), 3);
        let inspected = observed(&state, &replicas);
        assert_eq!(inspected.generation, WasmStateGeneration::FIRST);
        assert_eq!(inspected.published_revision, NonZeroU64::new(3));
        assert_eq!(inspected.persisted_revision, NonZeroU64::new(2));
        let mut progress = Vec::new();
        for replica in &inspected.replicas {
            progress.push((replica.node.as_str(), replica.replicated_revision));
        }
        assert_eq!(progress, [("node-2", None), ("node-1", NonZeroU64::new(1))]);
    }

    /// A guest that has saved nothing leaves nothing to restore, offer, archive or write. A copy at
    /// revision zero, which a transfer leaves for such a branch, means the same.
    #[nervix_primitives::test]
    async fn a_guest_that_saved_nothing_leaves_nothing_to_copy() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let runtime = runtime(&directory);
        for initial in [None, Some(stored_copy(0, Vec::new()))] {
            let state = ReplicatedWasmProcessorState::new(placement(), initial, unassigned());
            assert!(newest(&state).is_none());
            assert_eq!(state.held_revision(), None);
            assert!(state.held_beyond(None).is_none());
            assert_eq!(state.resident_revision(), Some(revision(0, 0)));
            state.offer_newest();
            assert_eq!(state.offered_revision(), None);
            assert_eq!(
                persist(&state, &runtime)
                    .await
                    .assured("there is nothing to write"),
                None
            );
            state
                .store_offered(store(&runtime))
                .await
                .assured("there is nothing to write");
            assert_eq!(on_disk(&runtime), None);
            assert_eq!(state.save(vec![1]), 1);
        }
    }

    /// The disk receives the newest save, which covers every one before it, and receives it once.
    /// What a replica was told of is stored before the replica is answered.
    #[nervix_primitives::test]
    async fn a_write_stores_the_newest_save_once() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let runtime = runtime(&directory);
        let state = fresh();
        for saved in 1..=3 {
            state.save(vec![saved]);
        }
        assert_eq!(state.offered_revision(), None);
        assert_eq!(
            persist(&state, &runtime).await.assured("the store is open"),
            Some(3)
        );
        assert_eq!(on_disk(&runtime), Some(stored_copy(3, vec![3])));
        assert_eq!(state.offered_revision(), Some(revision(0, 3)));
        assert_eq!(
            persist(&state, &runtime).await.assured("the store is open"),
            None,
            "the disk already holds the newest save"
        );

        state.save(vec![4]);
        state
            .store_offered(store(&runtime))
            .await
            .assured("the store is open");
        assert_eq!(
            on_disk(&runtime),
            Some(stored_copy(3, vec![3])),
            "the stored copy already covers what the replicas were told of"
        );
        state.offer_newest();
        state.save(vec![5]);
        state
            .store_offered(store(&runtime))
            .await
            .assured("the store is open");
        assert_eq!(on_disk(&runtime), Some(stored_copy(5, vec![5])));
        assert!(!state.saves.generations.holds_unsaved_publication());
    }

    /// The rows of a callback leave before the guest saves what the callback changed. A sync that
    /// asks once somebody has seen those rows waits until the branch is between two callbacks, and
    /// the store holds the save the guest has made by then. A writer that stored the newest save at
    /// once would have the sync report the callback as saved while a crash could still undo it.
    #[nervix_primitives::test]
    async fn a_sync_stores_the_save_of_the_callback_it_finds_running() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let runtime = runtime(&directory);
        let state = Arc::new(fresh());
        state.save(vec![1]);
        let (stop, _) = watch::channel(false);
        let (requests, mut branch) = mpsc::channel(1);
        let saves = UnitSaves::default();
        let writer = runtime
            .spawn_published_branch_state_snapshot_task(
                &stop,
                PublishedBranchState::WasmProcessor(state.clone()),
                requests,
                (),
                &saves,
            )
            .assured("a runtime with a state store starts the branch's writer");

        let asked = saves.ask();
        let mut answered = std::pin::pin!(asked.answer());
        let after_the_callback = nervix_primitives::select! {
            biased;
            answer = &mut answered => {
                panic!("the sync is told {answer:?} while the callback still runs")
            }
            request = branch.recv() => request.assured("the writer runs until its branch stops"),
        };
        // What the guest had saved until then does not wait for the callback.
        assert_eq!(on_disk(&runtime), Some(stored_copy(1, vec![1])));
        state.save(vec![2]);
        after_the_callback
            .send(Ok(()))
            .assured("the writer waits for its branch to answer");

        assert_eq!(answered.await, SaveAnswer::Saved);
        assert_eq!(on_disk(&runtime), Some(stored_copy(2, vec![2])));
        stop.send_replace(true);
        writer
            .await
            .assured("nothing cancels the writer of a branch that stops");
    }

    /// An enforced stop cuts a branch off wherever it is, in the middle of a callback whose rows
    /// have left as well. Nothing the writer can see shows that, and it still stores the newest
    /// save. It does not tell the sync that the branch's state was saved, though, because the
    /// change of that callback never will be.
    #[nervix_primitives::test]
    async fn a_branch_cut_off_in_a_callback_answers_no_sync() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let runtime = runtime(&directory);
        let state = Arc::new(fresh());
        state.save(vec![1]);
        let (stop, _) = watch::channel(false);
        let (requests, mut branch) = mpsc::channel(1);
        let saves = UnitSaves::default();
        let writer = runtime
            .spawn_published_branch_state_snapshot_task(
                &stop,
                PublishedBranchState::WasmProcessor(state.clone()),
                requests,
                (),
                &saves,
            )
            .assured("a runtime with a state store starts the branch's writer");

        let asked = saves.ask();
        let cut_off = async {
            let request = branch.recv().await;
            drop((branch, request, stop));
        };
        let (answer, ()) = tokio::join!(asked.answer(), cut_off);

        assert_eq!(answer, SaveAnswer::Interrupted);
        writer
            .await
            .assured("nothing cancels the writer of a branch that was cut off");
        assert_eq!(on_disk(&runtime), Some(stored_copy(1, vec![1])));
    }

    /// An owner that starts again begins a checkpoint history of its own. The copy on its disk, and
    /// the one a replica holds, still belong to the history before it. The replica is answered with a
    /// copy of the present history, also when the guest has saved nothing since the start.
    #[nervix_primitives::test]
    async fn a_restarted_owner_answers_with_a_copy_of_its_own_history() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let runtime = runtime(&directory);
        let before = fresh();
        before.save(vec![1]);
        before.save(vec![2]);
        persist(&before, &runtime)
            .await
            .assured("the store is open");
        let kept = on_disk(&runtime).assured("the owner stored its save before it ended");
        assert_eq!(kept, stored_copy(2, vec![2]));

        let restarted = ReplicatedWasmProcessorState::new(
            placement_in(CheckpointLineage::new(1)),
            Some(kept),
            unassigned(),
        );
        assert_eq!(restarted.offered_revision(), Some(revision(1, 2)));
        restarted
            .store_offered(store(&runtime))
            .await
            .assured("the store is open");
        assert_eq!(
            on_disk(&runtime),
            Some(PersistedRuntimeStateEntry {
                lineage: CheckpointLineage::new(1),
                ..stored_copy(2, vec![2])
            })
        );
    }

    /// A branch that left its unit keeps its save in memory until the disk holds it. From then on
    /// its state names no save of its own, and no guest instance silently starts over from nothing.
    #[test]
    fn a_departed_branch_keeps_its_save_until_the_disk_holds_it() {
        let state = fresh();
        state.save(vec![1]);
        state.save(vec![2]);
        state.saves.generations.record_persisted(1);
        state.leave_memory();
        assert_eq!(state.held_revision(), Some(revision(0, 2)));
        let kept = newest(&state).assured("the disk holds an older save");
        assert_eq!(kept.bytes(), [2_u8].as_slice());

        state.saves.generations.record_persisted(2);
        state.leave_memory();
        assert_eq!(state.held_revision(), None);
        assert_eq!(state.resident_revision(), None);
        assert_eq!(
            state.offered_revision(),
            Some(revision(0, 2)),
            "the replicas are still told of the stored save"
        );
        assert!(state.observe(&[]).is_none());
        assert!(state.held_beyond(None).is_none());
        let refused = state
            .newest_save()
            .err()
            .assured("the save is on the disk alone");
        assert!(matches!(
            refused.current_context(),
            StateReplicationError::Superseded { .. }
        ));
    }

    /// A reset ends a lifetime while its last write is still on its way. Once the schedule names
    /// the next lifetime the write stores nothing, and the save it was for leaves memory with the
    /// lifetime.
    #[nervix_primitives::test]
    async fn a_lifetime_a_reset_ended_writes_nothing_more_and_leaves_memory() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let runtime = runtime(&directory);
        let mut generations = WasmStateGenerations::first();
        let assignment: SharedStateAssignment =
            Arc::new(ArcSwapOption::from(Some(assigned(generations.clone()))));
        let state = ReplicatedWasmProcessorState::new(placement(), None, assignment.clone());
        state.save(vec![1]);
        assert_eq!(
            persist(&state, &runtime).await.assured("the store is open"),
            Some(1),
            "the schedule names the lifetime"
        );

        state.save(vec![2]);
        generations.begin_reset(&WasmStateResetScope::AllBranches);
        assignment.store(Some(assigned(generations)));
        assert_eq!(
            persist(&state, &runtime).await.assured("the store is open"),
            None
        );
        assert_eq!(on_disk(&runtime), Some(stored_copy(1, vec![1])));

        state.end_lifetime();
        assert_eq!(state.held_revision(), None);
        assert!(state.observe(&[]).is_none());
        assert!(
            state.newest_save().is_err(),
            "nothing restores a save of the ended lifetime"
        );
        assert_eq!(
            persist(&state, &runtime).await.assured("the store is open"),
            None
        );
    }

    /// The node counts the newest save, and an earlier one for exactly as long as something reads
    /// it.
    #[nervix_primitives::test]
    async fn a_node_counts_the_newest_save_and_those_still_read() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let runtime = runtime(&directory);
        let counted = || {
            runtime
                .executor()
                .held_memory()
                .report()
                .bytes_of(HeldMemoryHolder::State)
        };
        assert_eq!(counted(), Some(0));
        let state = ReplicatedWasmProcessorState::counted(
            placement(),
            Some(stored_copy(1, vec![0; 100])),
            unassigned(),
            &runtime,
        );
        assert_eq!(counted(), Some(100), "a restored save counts too");
        state.save(vec![0; 1_000]);
        assert_eq!(counted(), Some(1_000));

        let reading = newest(&state).assured("the guest saved");
        state.save(vec![0; 10]);
        assert_eq!(counted(), Some(1_010), "the save being read still counts");
        let next = ReplicatedWasmProcessorState::counted(placement(), None, unassigned(), &runtime);
        next.carry_over(&state);
        assert_eq!(
            counted(),
            Some(1_010),
            "two states that share a save count it once"
        );
        drop(reading);
        assert_eq!(counted(), Some(10));
        drop(state);
        assert_eq!(counted(), Some(10));
        drop(next);
        assert_eq!(counted(), Some(0));
    }

    /// A unit that returns to this node goes on from the save the node kept, as the first of the
    /// history it owns the unit in now. A former state without a save in memory adds none.
    #[test]
    fn a_kept_save_becomes_the_newest_of_the_next_history() {
        let former = fresh();
        for saved in 1..=5 {
            former.save(vec![saved]);
        }
        let next = ReplicatedWasmProcessorState::new(
            placement_in(CheckpointLineage::new(1)),
            None,
            unassigned(),
        );
        next.carry_over(&former);
        assert_eq!(next.held_revision(), Some(revision(1, 1)));
        let kept = newest(&next).assured("the former state held a save");
        assert_eq!(kept.bytes(), [5_u8].as_slice());
        assert!(
            next.saves.generations.is_live_dirty(),
            "the replicas of the new history are owed the save"
        );

        former.saves.generations.record_persisted(5);
        former.leave_memory();
        for without in [&former, &fresh()] {
            let next = ReplicatedWasmProcessorState::new(
                placement_in(CheckpointLineage::new(1)),
                None,
                unassigned(),
            );
            next.carry_over(without);
            assert_eq!(next.held_revision(), None);
        }
    }

    /// A backup reads a save from memory only when the store holds nothing as new. The history a
    /// copy belongs to decides before its revision does.
    #[test]
    fn a_save_is_ahead_of_the_store_by_history_before_revision() {
        let state = ReplicatedWasmProcessorState::new(
            placement_in(CheckpointLineage::new(1)),
            None,
            unassigned(),
        );
        state.save(vec![1]);
        state.save(vec![2]);
        for behind in [None, Some(revision(0, 9)), Some(revision(1, 1))] {
            let ahead = state
                .held_beyond(behind)
                .assured("the store holds an older copy");
            assert_eq!(ahead.revision().get(), 2);
        }
        for covering in [revision(1, 2), revision(2, 1)] {
            assert!(state.held_beyond(Some(covering)).is_none());
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "wasm_state_shuttle_tests.rs"]
mod shuttle_tests;
