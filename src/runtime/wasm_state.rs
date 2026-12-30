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
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::{BranchLifetime, StateOpening};
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_execution::{Executor, HeldBytes, HeldLine};
use nervix_interconnect::RuntimeState;
use nervix_models::{
    CheckpointRevision, ClusterNodeName, Timestamp, WasmCheckpointInspection, WasmCheckpointState,
    WasmReplicaProgress, WasmStateGeneration,
};
use nervix_primitives::sync::{
    Arc, Mutex, OwnedMutexGuard, StdArc,
    atomic::{AtomicBool, Ordering},
};
use nervix_wasm::WasmScheduledTimeouts;

use super::{
    PersistedRuntimeStateEntry, Runtime, RuntimeStateOperationError, RuntimeStatePlacement,
    RuntimeStateResult, RuntimeStateStore, SharedStateAssignment,
    branch_checkpoint_catalog::BranchCheckpointCatalog,
    published_generation::{Generation, PublishedGenerations},
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    snapshot_staging::SnapshotStaging,
    state_memory,
    state_replication::StateReplicationError,
    wasm_guest_save::{GuestSaveError, OpenedGuestSave, SealedGuestSave},
    wasm_guest_state_reset::OutstandingWasmRequest,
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
    /// Whether this branch's request for a new guest-state lifetime still waits to be taken.
    pub(super) guest_reset: OutstandingWasmRequest,
    /// Whether the refusal of this branch's saved state was raised and not answered yet.
    pub(super) recovery: OutstandingWasmRequest,
}

/// What the newest generation of a branch holds of its guest's state.
#[derive(Debug)]
pub(super) enum WasmGuestSave {
    /// The guest has saved nothing in this lifetime, so its first instance restores nothing.
    Nothing,
    /// What the guest's newest save returned.
    Held(Arc<SavedGuestState>),
    /// Memory keeps no save of the branch any more: a reset or the branch's eviction ended the
    /// lifetime, and nothing restores its saves again.
    Released,
}

/// One save of a guest's state as it is stored: the bytes the guest returned and any
/// host-scheduled timeouts, sealed with the lifetime of the branch that saved them. Everything
/// that reads the save shares them: a new guest instance, the write to the disk, a description and
/// a backup.
pub(super) struct SavedGuestState {
    stored: Vec<u8>,
    lifetime: BranchLifetime,
    next_timeout_deadline: Option<Timestamp>,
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

/// Saved guest state and host-scheduled timeouts a new guest instance restores, and the revision
/// they were saved at.
pub(super) struct RestorableGuestState<'a> {
    pub(super) revision: u64,
    pub(super) bytes: Option<&'a [u8]>,
    pub(super) timeouts: WasmScheduledTimeouts,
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
            .field("stored", &self.stored.len())
            .field("next_timeout_deadline", &self.next_timeout_deadline)
            .finish_non_exhaustive()
    }
}

impl SavedGuestState {
    fn new(
        stored: Vec<u8>,
        lifetime: BranchLifetime,
        next_timeout_deadline: Option<Timestamp>,
        line: Option<&HeldLine>,
    ) -> Self {
        let counted = line.map(|line| line.hold(state_memory::slots::<u8>(stored.capacity())));
        Self {
            stored,
            lifetime,
            next_timeout_deadline,
            _counted: counted,
        }
    }

    /// The allocation the save keeps in memory.
    fn allocated_bytes(&self) -> u64 {
        state_memory::slots::<u8>(self.stored.capacity())
    }
}

impl GuestSave {
    pub(super) fn revision(&self) -> NonZeroU64 {
        self.revision
    }

    /// The save exactly as it is written to storage, replicated, transferred and backed up.
    pub(super) fn stored(&self) -> &[u8] {
        &self.state.stored
    }

    /// The save read in place. A save in memory was sealed on this node or opened as its state was
    /// built, so it always opens.
    fn opened(&self) -> OpenedGuestSave<'_> {
        SealedGuestSave::open(&self.state.stored).verified(
            "a guest state opens its saves as it takes them, and a sealed save always opens",
        )
    }

    /// The lifetime of the branch that made this save.
    pub(super) fn lifetime(&self) -> BranchLifetime {
        self.state.lifetime
    }

    /// The state and host-scheduled timeouts a new guest instance restores, as `opening` decides
    /// for it: `None` when the save is not the branch's own or the guest saved neither bytes nor
    /// pending timeouts.
    pub(super) fn restorable(&self, opening: StateOpening) -> Option<RestorableGuestState<'_>> {
        RestorableGuestState::opened(self.revision.get(), self.opened(), opening)
    }

    /// The guest's saved bytes, whichever lifetime saved them, for a reader that describes the
    /// state rather than restores it into a branch.
    pub(super) fn saved_guest_bytes(&self) -> Option<RestorableGuestState<'_>> {
        RestorableGuestState::opened(self.revision.get(), self.opened(), StateOpening::Continue)
    }
}

#[cfg(test)]
impl GuestSave {
    /// The guest's bytes of this save, as a test compares them.
    pub(super) fn guest(&self) -> &[u8] {
        self.opened().guest
    }

    /// The save of `guest` at `revision` by a branch of `lifetime`, which an owner test reads
    /// without a branch around it.
    pub(super) fn saved_at(revision: NonZeroU64, lifetime: BranchLifetime, guest: Vec<u8>) -> Self {
        Self {
            revision,
            state: Arc::new(SavedGuestState::new(
                SealedGuestSave::new(lifetime, guest).encode(),
                lifetime,
                None,
                None,
            )),
        }
    }
}

impl<'a> RestorableGuestState<'a> {
    /// The guest state and host-scheduled timeouts a transferred snapshot carries, whichever
    /// lifetime saved it, for a proof that it restores at all: `None` when the guest had saved
    /// neither bytes nor pending timeouts.
    pub(super) fn of_snapshot(
        snapshot: &'a PersistedRuntimeStateEntry,
    ) -> error_stack::Result<Option<Self>, GuestSaveError> {
        if snapshot.payload.is_empty() {
            return Ok(None);
        }
        let opened = SealedGuestSave::open(&snapshot.payload)?;
        Ok(Self::opened(snapshot.lsm, opened, StateOpening::Continue))
    }

    /// The guest state and host-scheduled timeouts of the save `opened` at `revision`, when
    /// `opening` continues from it and the guest saved either bytes or pending timeouts.
    fn opened(revision: u64, opened: OpenedGuestSave<'a>, opening: StateOpening) -> Option<Self> {
        match opening {
            StateOpening::Continue if !opened.guest.is_empty() || !opened.timeouts.is_empty() => {
                Some(Self {
                    revision,
                    bytes: (!opened.guest.is_empty()).then_some(opened.guest),
                    timeouts: opened.timeouts,
                })
            }
            StateOpening::Continue | StateOpening::Leave | StateOpening::Withdraw => None,
        }
    }
}

impl AsRef<[u8]> for WritingSave {
    fn as_ref(&self) -> &[u8] {
        &self.state.stored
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
    ) -> error_stack::Result<Self, GuestSaveError> {
        Self::from_checkpoint(placement, initial, assignment, None)
    }

    /// The guest state of a branch this node starts, as [`Self::from_checkpoint`] reads it from
    /// `initial`, with every save it keeps counted in the node's state memory.
    pub(super) fn counted(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        assignment: SharedStateAssignment,
        runtime: &Runtime,
    ) -> error_stack::Result<Self, GuestSaveError> {
        let line = runtime.state_line(&placement.unit_ref());
        let Self {
            saves,
            latest_save_failed,
            guest_reset,
            recovery,
        } = Self::from_checkpoint(placement, initial, assignment, Some(&line))?;
        let saves = saves.account(runtime, |generation, memory| {
            if let WasmGuestSave::Held(saved) = &generation.value {
                memory.add_private(saved.allocated_bytes());
            }
        });
        Ok(Self {
            saves,
            latest_save_failed,
            guest_reset,
            recovery,
        })
    }

    /// A copy at revision zero stands for a guest that has saved nothing: a transfer hands one
    /// over for a branch without a save, and a recovery that found no copy starts from one. Stored
    /// bytes that are not a save are refused here, so every later read of the save opens.
    fn from_checkpoint(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        assignment: SharedStateAssignment,
        line: Option<&HeldLine>,
    ) -> error_stack::Result<Self, GuestSaveError> {
        let generations = match initial {
            Some(saved) if saved.lsm > 0 => {
                let opened = SealedGuestSave::open(&saved.payload)?;
                let lifetime = opened.lifetime;
                let next_timeout_deadline = opened.timeouts.next_deadline();
                PublishedGenerations::restored(
                    saved.lsm,
                    WasmGuestSave::Held(Arc::new(SavedGuestState::new(
                        saved.payload,
                        lifetime,
                        next_timeout_deadline,
                        line,
                    ))),
                )
            }
            Some(_) | None => PublishedGenerations::restored(0, WasmGuestSave::Nothing),
        };
        let codec = WasmSnapshotCodec {
            writing: StdArc::new(Mutex::new(())),
            assignment,
        };
        Ok(Self {
            saves: ReplicatedBranchState::with_codec(placement, generations, codec),
            latest_save_failed: AtomicBool::new(false),
            guest_reset: OutstandingWasmRequest::default(),
            recovery: OutstandingWasmRequest::default(),
        })
    }

    /// This state as that of a branch this node owns, with every offered save recorded in
    /// `catalog`, so the entity's replicas learn of it.
    pub(super) fn cataloged(self, catalog: &BranchCheckpointCatalog) -> Self {
        Self {
            saves: self.saves.cataloged(catalog),
            latest_save_failed: self.latest_save_failed,
            guest_reset: self.guest_reset,
            recovery: self.recovery,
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

    /// Make `guest`, what the guest of a branch of `lifetime` returned from a save, the branch's
    /// newest save with no pending host-scheduled timeouts, and return the revision it is stamped
    /// with. The save is sealed where the guest's bytes lie, in the spare capacity
    /// [`SealedGuestSave::SEAL_CAPACITY`] names, and keeping it is one pointer, not a copy of the
    /// guest's buffer.
    pub(super) fn save(&self, guest: Vec<u8>, lifetime: BranchLifetime) -> u64 {
        self.save_with_timeouts(guest, lifetime, &WasmScheduledTimeouts::default())
    }

    /// Make `guest` and `timeouts`, the guest's state and pending host-scheduled timeouts after a
    /// callback of `lifetime`, the branch's newest save, and return the revision it is stamped
    /// with.
    pub(super) fn save_with_timeouts(
        &self,
        guest: Vec<u8>,
        lifetime: BranchLifetime,
        timeouts: &WasmScheduledTimeouts,
    ) -> u64 {
        let next_timeout_deadline = timeouts.next_deadline();
        let stored = SealedGuestSave::seal_with_timeouts(guest, lifetime, timeouts)
            .assured("sealing writes a flat root into a growable buffer, which cannot fail");
        let saved = Arc::new(SavedGuestState::new(
            stored,
            lifetime,
            next_timeout_deadline,
            self.saves.held_state.as_ref(),
        ));
        let revision = self
            .saves
            .generations
            .publish_ahead(WasmGuestSave::Held(saved));
        self.latest_save_failed.store(false, Ordering::Release);
        revision
    }

    /// The earliest deadline among pending host-scheduled timeouts in the newest save held in
    /// memory for `lifetime`, so a restored branch can wait for a due timeout without
    /// instantiating Wasmtime until the timeout falls due.
    pub(super) fn next_timeout_deadline(&self, lifetime: BranchLifetime) -> Option<Timestamp> {
        let newest = self.saves.generations.load();
        match &newest.value {
            WasmGuestSave::Held(saved)
                if matches!(lifetime.opening(saved.lifetime), StateOpening::Continue) =>
            {
                saved.next_timeout_deadline
            }
            WasmGuestSave::Held(_) | WasmGuestSave::Nothing | WasmGuestSave::Released => None,
        }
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

    /// The lifetime of the branch that made the newest save this node holds in memory. A branch
    /// that has saved nothing, or whose save left memory, names none.
    pub(super) fn newest_save_lifetime(&self) -> BranchLifetime {
        let newest = self.saves.generations.load();
        match &newest.value {
            WasmGuestSave::Held(state) => Self::held_save(&newest, state).lifetime(),
            WasmGuestSave::Nothing | WasmGuestSave::Released => BranchLifetime::new(None),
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

    /// Drop the newest save from memory as the schedule or the branch's eviction ends this
    /// lifetime, whether or not the disk holds it, since nothing restores it again.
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

    use nervix_checkpoint_replication::SaveAnswer;
    use nervix_models::{
        CheckpointLineage, HeldMemoryHolder, ModelKind, ModelName, SchemaFingerprint, Unit,
        WasmStateGenerations, WasmStateResetScope,
    };
    use nervix_primitives::{
        publication::ArcSwapOption,
        sync::{mpsc, watch},
    };
    use nervix_wasm::{WasmTimeoutHandle, WasmTimeoutRequest};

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
            .assured("a stored copy is a save")
    }

    /// The lifetime of the branch every save of these tests names.
    const LIFETIME: BranchLifetime = BranchLifetime::new(Some(1));

    /// `bytes` as a guest returns them, with the spare capacity their seal takes.
    fn guest(bytes: Vec<u8>) -> Vec<u8> {
        let mut spare = Vec::with_capacity(bytes.len() + SealedGuestSave::SEAL_CAPACITY);
        spare.extend_from_slice(&bytes);
        spare
    }

    /// What the store holds at revision `lsm` for the guest bytes `payload`: the save sealed with
    /// [`LIFETIME`], or nothing for a guest that saved nothing.
    fn stored_copy(lsm: u64, payload: Vec<u8>) -> PersistedRuntimeStateEntry {
        stored_copy_with_timeouts(lsm, payload, &WasmScheduledTimeouts::default())
    }

    fn stored_copy_with_timeouts(
        lsm: u64,
        payload: Vec<u8>,
        timeouts: &WasmScheduledTimeouts,
    ) -> PersistedRuntimeStateEntry {
        let payload = if payload.is_empty() && timeouts.is_empty() {
            payload
        } else {
            let mut buffer =
                Vec::with_capacity(payload.len() + SealedGuestSave::seal_capacity_for(timeouts));
            buffer.extend_from_slice(&payload);
            SealedGuestSave::seal_with_timeouts(buffer, LIFETIME, timeouts)
                .assured("a test save seals")
        };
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
        )
        .assured("a stored copy is a save");

        let saved = newest(&state).assured("a stored copy is the branch's newest save");
        let restorable = saved
            .restorable(StateOpening::Continue)
            .assured("the guest saved three bytes");
        assert_eq!(restorable.bytes, Some([9_u8, 8, 7].as_slice()));
        assert_eq!(restorable.revision, 7);
        assert!(restorable.timeouts.is_empty());
        assert!(
            !state.saves.generations.holds_unsaved_publication(),
            "the disk already holds what was read from it"
        );
        assert_eq!(
            state.save(guest(vec![6]), LIFETIME),
            8,
            "the next save takes the next revision"
        );
    }

    /// Host-scheduled timeouts survive a checkpoint round-trip alongside guest bytes, and also
    /// when a guest saved empty bytes while keeping pending timeouts.
    #[test]
    fn host_scheduled_timeouts_survive_checkpoint_roundtrip() {
        let timeouts = WasmScheduledTimeouts {
            next_handle: 5,
            requests: vec![
                WasmTimeoutRequest {
                    handle: WasmTimeoutHandle::from_raw(2),
                    requested_at: Timestamp::from_unix_nanos(1_000_000_000),
                    delay: Duration::from_secs(20),
                },
                WasmTimeoutRequest {
                    handle: WasmTimeoutHandle::from_raw(4),
                    requested_at: Timestamp::from_unix_nanos(500_000_000),
                    delay: Duration::from_secs(10),
                },
            ],
        };
        let state = fresh();
        assert_eq!(state.save_with_timeouts(Vec::new(), LIFETIME, &timeouts), 1);
        assert_eq!(
            state.next_timeout_deadline(LIFETIME),
            Some(Timestamp::from_unix_nanos(10_500_000_000))
        );
        assert_eq!(
            state.next_timeout_deadline(BranchLifetime::new(Some(2))),
            None,
            "a later lifetime must not see an ended lifetime's timeout deadline"
        );
        let saved = newest(&state).assured("a timeout-only save is held");
        let restorable = saved
            .restorable(StateOpening::Continue)
            .assured("pending host timeouts make an empty-byte save restorable");
        assert_eq!(restorable.bytes, None);
        assert_eq!(restorable.timeouts, timeouts);

        let restored = ReplicatedWasmProcessorState::new(
            placement(),
            Some(stored_copy_with_timeouts(9, vec![42], &timeouts)),
            unassigned(),
        )
        .assured("a stored copy with timeouts is a save");
        assert_eq!(
            restored.next_timeout_deadline(LIFETIME),
            Some(Timestamp::from_unix_nanos(10_500_000_000))
        );
        let restored_save = newest(&restored).assured("restored save is held");
        let restorable = restored_save
            .restorable(StateOpening::Continue)
            .assured("restored save has bytes and timeouts");
        assert_eq!(restorable.bytes, Some([42_u8].as_slice()));
        assert_eq!(restorable.timeouts, timeouts);
    }

    /// The guest is saved after every callback. Keeping the save for the next guest instance, the
    /// replicas, an inspection and the disk must not copy the save's buffer each time.
    #[nervix_primitives::test]
    async fn every_reader_of_a_save_shares_the_guests_buffer() {
        let state = fresh();
        let bytes = guest(vec![7_u8; 4_096]);
        let buffer = bytes.as_ptr();
        assert_eq!(state.save(bytes, LIFETIME), 1);

        let restored = newest(&state).assured("the guest saved once");
        assert_eq!(restored.guest().as_ptr(), buffer);
        let inspected = state
            .observe(&[])
            .assured("the branch has not left its unit")
            .newest
            .assured("the guest saved once");
        assert_eq!(inspected.guest().as_ptr(), buffer);
        let archived = state
            .held_beyond(None)
            .assured("the store holds no copy of the save");
        assert_eq!(archived.guest().as_ptr(), buffer);
        let writing = WritingSave {
            state: restored.state.clone(),
            _permit: state.saves.codec.write_permit().await,
        };
        assert_eq!(writing.as_ref().as_ptr(), buffer);

        let next = fresh();
        next.carry_over(&state);
        let carried = newest(&next).assured("the former state held a save");
        assert_eq!(carried.guest().as_ptr(), buffer);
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

        assert_eq!(state.save(guest(vec![1]), LIFETIME), 1);
        assert!(!observed(&state, &[]).latest_save_failed);
        state.record_failed_save();
        let failed = observed(&state, &[]);
        assert!(failed.latest_save_failed);
        assert_eq!(failed.published_revision, NonZeroU64::new(1));
        let kept = newest(&state).assured("the save before the failed one stays");
        assert_eq!(kept.guest(), [1_u8].as_slice());

        assert_eq!(state.save(guest(vec![2]), LIFETIME), 2);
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
            state.save(guest(vec![saved]), LIFETIME);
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
            let state = ReplicatedWasmProcessorState::new(placement(), initial, unassigned())
                .assured("a stored copy is a save");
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
            assert_eq!(state.save(guest(vec![1]), LIFETIME), 1);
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
            state.save(guest(vec![saved]), LIFETIME);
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

        state.save(guest(vec![4]), LIFETIME);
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
        state.save(guest(vec![5]), LIFETIME);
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
        state.save(guest(vec![1]), LIFETIME);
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
        state.save(guest(vec![2]), LIFETIME);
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
        state.save(guest(vec![1]), LIFETIME);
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
        before.save(guest(vec![1]), LIFETIME);
        before.save(guest(vec![2]), LIFETIME);
        persist(&before, &runtime)
            .await
            .assured("the store is open");
        let kept = on_disk(&runtime).assured("the owner stored its save before it ended");
        assert_eq!(kept, stored_copy(2, vec![2]));

        let restarted = ReplicatedWasmProcessorState::new(
            placement_in(CheckpointLineage::new(1)),
            Some(kept),
            unassigned(),
        )
        .assured("a stored copy is a save");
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
        let state = ReplicatedWasmProcessorState::new(placement(), None, assignment.clone())
            .assured("a stored copy is a save");
        state.save(guest(vec![1]), LIFETIME);
        assert_eq!(
            persist(&state, &runtime).await.assured("the store is open"),
            Some(1),
            "the schedule names the lifetime"
        );

        state.save(guest(vec![2]), LIFETIME);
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
        // A save holds its guest's bytes and the seal after them.
        let held = |guest: u64| {
            let seal = u64::try_from(SealedGuestSave::SEAL_CAPACITY).assured("a seal is small");
            guest + seal
        };
        assert_eq!(counted(), Some(0));
        let state = ReplicatedWasmProcessorState::counted(
            placement(),
            Some(stored_copy(1, vec![0; 100])),
            unassigned(),
            &runtime,
        )
        .assured("a stored copy is a save");
        assert_eq!(counted(), Some(held(100)), "a restored save counts too");
        state.save(guest(vec![0; 1_000]), LIFETIME);
        assert_eq!(counted(), Some(held(1_000)));

        let reading = newest(&state).assured("the guest saved");
        state.save(guest(vec![0; 10]), LIFETIME);
        assert_eq!(
            counted(),
            Some(held(1_000) + held(10)),
            "the save being read still counts"
        );
        let next = ReplicatedWasmProcessorState::counted(placement(), None, unassigned(), &runtime)
            .assured("a stored copy is a save");
        next.carry_over(&state);
        assert_eq!(
            counted(),
            Some(held(1_000) + held(10)),
            "two states that share a save count it once"
        );
        drop(reading);
        assert_eq!(counted(), Some(held(10)));
        drop(state);
        assert_eq!(counted(), Some(held(10)));
        drop(next);
        assert_eq!(counted(), Some(0));
    }

    /// A unit that returns to this node goes on from the save the node kept, as the first of the
    /// history it owns the unit in now. A former state without a save in memory adds none.
    #[test]
    fn a_kept_save_becomes_the_newest_of_the_next_history() {
        let former = fresh();
        for saved in 1..=5 {
            former.save(guest(vec![saved]), LIFETIME);
        }
        let next = ReplicatedWasmProcessorState::new(
            placement_in(CheckpointLineage::new(1)),
            None,
            unassigned(),
        )
        .assured("a stored copy is a save");
        next.carry_over(&former);
        assert_eq!(next.held_revision(), Some(revision(1, 1)));
        let kept = newest(&next).assured("the former state held a save");
        assert_eq!(kept.guest(), [5_u8].as_slice());
        assert!(
            next.saves.generations.is_live_dirty(),
            "the replicas of the new history are owed the save"
        );

        former.saves.generations.record_persisted(5);
        former.end_lifetime();
        for without in [&former, &fresh()] {
            let next = ReplicatedWasmProcessorState::new(
                placement_in(CheckpointLineage::new(1)),
                None,
                unassigned(),
            )
            .assured("a stored copy is a save");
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
        )
        .assured("a stored copy is a save");
        state.save(guest(vec![1]), LIFETIME);
        state.save(guest(vec![2]), LIFETIME);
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

    #[test]
    fn bolero_wasm_state_envelope_roundtrip() {
        bolero::check!().for_each(|input: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(input, nervix_arbitrary::Domain::Vocabulary);
            let guest_len = usize::from(arbitrary.entropy().byte() % 64);
            let mut guest_bytes = Vec::with_capacity(guest_len);
            for _ in 0..guest_len {
                guest_bytes.push(arbitrary.entropy().byte());
            }
            let timeout_count = usize::from(arbitrary.entropy().byte() % 8);
            let mut requests = Vec::with_capacity(timeout_count);
            let mut max_handle = 0_i64;
            for _ in 0..timeout_count {
                let raw = i64::from(arbitrary.entropy().byte()).saturating_add(1);
                max_handle = max_handle.max(raw);
                let requested_at = Timestamp::from_unix_nanos(arbitrary.entropy().any_i64());
                let delay_secs = u64::from(arbitrary.entropy().byte());
                let delay_subsec_nanos = u32::from(arbitrary.entropy().byte()) * 1_000_000;
                requests.push(WasmTimeoutRequest {
                    handle: WasmTimeoutHandle::from_raw(raw),
                    requested_at,
                    delay: Duration::new(delay_secs, delay_subsec_nanos),
                });
            }
            let next_handle = max_handle
                .saturating_add(1)
                .max(i64::from(arbitrary.entropy().byte()).saturating_add(1));
            let timeouts = WasmScheduledTimeouts {
                next_handle,
                requests,
            };
            let lifetime = match arbitrary.entropy().byte() % 3 {
                0 => BranchLifetime::new(None),
                1 => BranchLifetime::new(Some(1)),
                _ => BranchLifetime::new(Some(u64::from(arbitrary.entropy().byte()) + 1)),
            };
            let mut buffer = Vec::with_capacity(
                guest_bytes.len() + SealedGuestSave::seal_capacity_for(&timeouts),
            );
            buffer.extend_from_slice(&guest_bytes);
            let start = buffer.as_ptr();
            let sealed = SealedGuestSave::seal_with_timeouts(buffer, lifetime, &timeouts)
                .assured("bounded save with timeouts seals");
            assert_eq!(sealed.as_ptr(), start, "sealing moved the guest bytes");
            let opened =
                SealedGuestSave::open(&sealed).assured("sealed save with timeouts must open");
            assert_eq!(opened.lifetime, lifetime);
            assert_eq!(opened.guest, guest_bytes.as_slice());
            assert_eq!(opened.timeouts, timeouts);
            // Arbitrary untrusted bytes must never panic on decode.
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(input.len());
            aligned.extend_from_slice(input);
            if let Ok(opened) = SealedGuestSave::open(&aligned) {
                assert!(opened.guest.len() <= aligned.len());
            }
        });
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "wasm_state_shuttle_tests.rs"]
mod shuttle_tests;
