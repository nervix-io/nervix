//! The stored lifecycle both sides of a claim wait for: the unit that installed a key, before the
//! key's input runs and its holder is asked to forget it, and the holder, before it confirms that
//! it forgot the key.
//!
//! Layer: data plane.
//!
//! - **Owns.** The waits of a unit's claims and forgets for a stored lifecycle, whether the unit
//!   owes them a save, what the unit's replicas learn of that save, and the one save of the
//!   lifecycle that runs beside the unit's loop for them.
//! - **Depends on.** The wait for a stored revision, a unit's branch keys and lifetimes, its owner
//!   history, the lifecycle's measured encoding, the lifecycle this node holds in memory and its
//!   offers to the unit's replicas, the bounded executor and the state store.
//! - **Must not know.** How a key's state moves between units, what a claim or a forget does once
//!   its lifecycle is stored, when the unit's own lifecycle snapshots and offers fall due, or
//!   Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the claims that installed a key's branch and the forgets that dropped one since \
                  the last save share one save of their unit's lifecycle"
    )
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{
    AdmissionError, CooperativeUnits, CpuForm, CpuSemaphore, Executor, Reservation,
};
use nervix_primitives::{
    sync::{CancellationToken, StdArc},
    task::AbortOnDropHandle,
};

use super::{
    BranchKey, BranchSnapshotEntry, CheckpointLineageHandle, PersistedRuntimeStateEntry, Runtime,
    RuntimeStatePlacement, RuntimeStateStore,
    branch_lifecycle_state::{BranchLifecycleCheckpoint, LifecycleReach},
    branch_lru_state::{BranchLruSnapshotError, LifecycleFootprint, StoredTransition},
    state_replication::settle_stored_lifecycle,
    stored_revision::{StoredRevision, StoredRevisions},
};

#[cfg(test)]
#[path = "claimed_lifecycle_tests.rs"]
mod tests;

/// The lifecycle that the claims and forgets of one unit wait to see stored.
///
/// A key that moves changes the lifecycle of both its units. The claimant's names it once its branch
/// is installed: until a stored one does, a crash brings the unit back without the key, and the key
/// is claimed again from the holder that still keeps its state. The holder's no longer names it once
/// it is forgotten: until a stored one leaves it out, a crash brings the unit back with the key, and
/// the claimant has to ask again. So a claim settles, and a forget is confirmed, only once the
/// lifecycle that holds the change is stored. Any save of the lifecycle does that, whether made for
/// them, by the unit's periodic snapshot or by an offer to its replicas.
///
/// The unit starts one save for each of them, shared with every one that came before it started. A
/// save that fails is not repeated: they wait for whichever of the other saves comes next.
///
/// The claim of a key that no input waits for starts no save of its own. A unit can install many
/// such keys one after another, and its lifecycle grows with each, so a save for each would write
/// the square of what they need. They all settle together with the first save that names the newest
/// of them.
///
/// Its replicas go on from a save that a claim waits for: they take the claimed key's state only
/// once a lifecycle names the key. A settled forget also offers its removal promptly, once the
/// claimant's replicas have the key. An older input's forget is stored locally first and offered
/// only after settlement or with the periodic snapshot. One lifecycle holds every removal, so a
/// settled one is not offered promptly together with a removal that has yet to settle. It then goes
/// with the first later save that may be offered, as it does when the save made for it failed.
pub(super) struct ClaimedLifecycle {
    stored: StoredRevisions,
    /// Whether a claim or a forget began to wait since the last save for them started, so the unit
    /// starts another.
    save_due: bool,
    /// The newest revision without a key whose claim settled, until the unit's replicas are offered
    /// it or a newer one. A replica may still hold a lifecycle with the key when this unit, and its
    /// store, lack the key already.
    unoffered: Option<u64>,
    /// The newest revision a claim waits for, until a stored lifecycle covers it.
    claimed: Option<u64>,
    /// The revision that names the newest installed key no input waits for, until a stored one
    /// covers it.
    unawaited: Option<u64>,
}

impl ClaimedLifecycle {
    /// The accounting of a unit whose claims and forgets wait for nothing yet.
    pub(super) fn new() -> Self {
        Self {
            stored: StoredRevisions::new(),
            save_due: false,
            unoffered: None,
            claimed: None,
            unawaited: None,
        }
    }

    /// Makes a claim, whose key the unit's lifecycle names since `revision`, wait until a lifecycle
    /// of that revision or a newer one is stored.
    pub(super) fn await_claim(&mut self, revision: u64) -> StoredRevision {
        let newest = match self.claimed {
            Some(earlier) => earlier.max(revision),
            None => revision,
        };
        self.claimed = Some(newest);
        self.await_stored(revision)
    }

    /// Notes a claim whose key no input waits for, and whose branch the unit's lifecycle names since
    /// `revision`. It asks for no save.
    pub(super) fn note_unawaited(&mut self, revision: u64) {
        let newest = match self.unawaited {
            Some(noted) => noted.max(revision),
            None => revision,
        };
        self.unawaited = Some(newest);
    }

    /// Whether claims that no input waits for were noted and the stored lifecycle of `revision`
    /// names the keys of all of them, reported once.
    pub(super) fn take_unawaited_covered_by(&mut self, revision: u64) -> bool {
        self.unawaited.take_if(|noted| *noted <= revision).is_some()
    }

    /// Makes a forget, whose key the unit's lifecycle no longer names since `revision`, wait until a
    /// lifecycle of that revision or a newer one is stored. `settled` says whether it settles the
    /// key's claim, so that it waits for the unit's replicas as well.
    pub(super) fn await_forget(&mut self, revision: u64, settled: bool) -> StoredRevision {
        if settled {
            let newest = match self.unoffered {
                Some(earlier) => earlier.max(revision),
                None => revision,
            };
            self.unoffered = Some(newest);
        }
        self.await_stored(revision)
    }

    fn await_stored(&mut self, revision: u64) -> StoredRevision {
        self.save_due = true;
        self.stored.wait_for(revision)
    }

    /// Whether a claim or a forget has yet to see its lifecycle stored.
    pub(super) fn is_awaited(&self) -> bool {
        self.stored.is_awaited()
    }

    /// Whether a claim has yet to see its lifecycle stored.
    pub(super) fn awaits_claim(&self) -> bool {
        self.claimed.is_some()
    }

    /// Whether `revision` covers every lifecycle revision that claims and forgets currently wait
    /// for.
    pub(super) fn is_covered_by(&self, revision: u64) -> bool {
        self.stored.are_covered_by(revision)
    }

    /// Notes that the unit's replicas are offered its stored lifecycle of `revision`, and with it
    /// the removal of every key that a settled forget dropped by then.
    pub(super) fn observe_offered(&mut self, revision: u64) {
        if self
            .unoffered
            .is_some_and(|unoffered| unoffered <= revision)
        {
            self.unoffered = None;
        }
    }

    /// Notes that the unit's lifecycle of `revision` is stored, which ends every wait it covers. No
    /// save is due any more once nothing waits. A settled removal can have yet to be offered then,
    /// because the lifecycle leaves out a key whose claim has yet to settle. The forget that settles
    /// that claim asks for a save again.
    pub(super) fn observe_stored(&mut self, revision: u64) {
        self.stored.observe(revision);
        if self.claimed.is_some_and(|claimed| claimed <= revision) {
            self.claimed = None;
        }
        if !self.stored.is_awaited() {
            self.save_due = false;
        }
    }

    /// The save the unit starts now, because a claim or a forget began to wait since the last one
    /// started. The caller starts it, for all of them, with the lifecycle as it is now.
    ///
    /// `may_offer` answers whether the unit's replicas may hear of every removal in that lifecycle,
    /// and is told whether a settled removal has yet to be offered. It is asked now and not when the
    /// forget came: a key given up since is missing in the same lifecycle, and its claimant may lack
    /// a replica that has the key.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the unit answers from the holdings that it publishes itself")
    )]
    pub(super) fn take_due_save(
        &mut self,
        may_offer: impl FnOnce(bool) -> bool,
    ) -> Option<DueSave> {
        if !std::mem::take(&mut self.save_due) {
            return None;
        }
        if may_offer(self.unoffered.is_some()) {
            return Some(DueSave::Offered);
        }
        if self.awaits_claim() {
            return Some(DueSave::ForReplicas);
        }
        Some(DueSave::ForNode)
    }
}

/// A save that a unit owes its claims and forgets, by what the unit's replicas learn of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DueSave {
    /// Nothing, because it leaves out a key whose claim has yet to settle, or no settled forget waits
    /// for it. The unit's replicas may be the only ones left with such a key if the claimant's node
    /// is lost, so they stay with the lifecycle before.
    ForNode,
    /// A replica that asks gets it, because a claim waits for it. The claim then has every replica
    /// ask for the state of its key.
    ForReplicas,
    /// Every replica is offered it once it is stored, because a forget waits until none of them has
    /// its key any more. The offer of what changed among the unit's branches can go out before the
    /// lifecycle is ready, and the key's branch can have ended long before its claim settled. So the
    /// save itself asks for that offer.
    Offered,
}

impl DueSave {
    /// Who goes on from the saved lifecycle.
    pub(super) fn reach(self) -> LifecycleReach {
        match self {
            Self::ForNode => LifecycleReach::Node,
            Self::ForReplicas | Self::Offered => LifecycleReach::Replicas,
        }
    }
}

/// The save of a unit's lifecycle that runs beside its loop for its claims and forgets, at most one
/// at a time, so that a large lifecycle never holds back the unit's input, reads and commands.
///
/// It stores the lifecycle, which is what they wait for, and first makes it the lifecycle this node
/// holds in memory: a unit restarted in the same process continues from that one, and one older
/// than the store's would keep the store from taking the unit's next lifecycles. What the unit's
/// replicas learn of it is up to the [`DueSave`]. It sends them nothing itself. Where a settled
/// forget waits for them, it asks for the next paced offer of what changed among the unit's
/// branches, so a unit that gives up many keys at once offers them together.
#[derive(Default)]
pub(super) struct ClaimedLifecycleSave {
    running: Option<RunningSave>,
}

struct RunningSave {
    task: AbortOnDropHandle<LifecycleSaveEnd>,
    /// Ends the save's waits for memory and for a CPU permit, before it has written anything.
    waits: CancellationToken,
}

/// How a save of the lifecycle ended.
#[derive(Debug)]
pub(super) enum LifecycleSaveEnd {
    /// The store holds the unit's lifecycle of `revision`, or a newer one.
    Stored {
        revision: u64,
        /// Whether the save has the unit's replicas offered it.
        offered: bool,
    },
    /// The unit ended while the save still waited for its place.
    Withdrawn,
    /// The lifecycle is too large for one save using Data and the Quiesce Extra. The unit's own
    /// snapshot can still write it.
    Oversized(Report<BranchLruSnapshotError>),
    Failed(Report<BranchLruSnapshotError>),
}

impl LifecycleSaveEnd {
    /// The end of a save that could not encode its lifecycle.
    fn unencoded(error: Report<BranchLruSnapshotError>) -> Self {
        match error.downcast_ref::<AdmissionError>() {
            Some(AdmissionError::ExceedsBudget { .. }) => Self::Oversized(error),
            _ => Self::Failed(error),
        }
    }
}

impl ClaimedLifecycleSave {
    /// Whether a save runs.
    pub(super) fn runs(&self) -> bool {
        self.running.is_some()
    }

    /// Starts storing `branches`, the lifecycle of `revision` that the unit has, under `placement`,
    /// with what `transition` says about the partition transition the unit takes part in. `due` says
    /// what the unit's replicas learn of it. The caller starts one save at a time.
    pub(super) fn start(
        &mut self,
        runtime: &Runtime,
        placement: RuntimeStatePlacement,
        revision: u64,
        branches: Vec<BranchSnapshotEntry<Option<BranchKey>>>,
        transition: Option<StoredTransition>,
        due: DueSave,
    ) {
        debug_assert!(self.running.is_none(), "one save of a lifecycle at a time");
        let waits = CancellationToken::new();
        let save = store_lifecycle(
            runtime.clone(),
            placement,
            revision,
            branches,
            transition,
            due,
            waits.clone(),
        );
        self.running = Some(RunningSave {
            task: AbortOnDropHandle::new(nervix_primitives::task::spawn(save)),
            waits,
        });
    }

    /// The end of the running save, or nothing once the runtime ended its task as it shut down.
    /// Pending while none runs. A panic in the save re-raises in this join.
    pub(super) async fn until_ended(&mut self) -> Option<LifecycleSaveEnd> {
        let ended = match &mut self.running {
            Some(save) => (&mut save.task).await,
            None => std::future::pending().await,
        };
        self.running = None;
        ended.ok()
    }

    /// Ends the save as its unit ends: one that still waits for its place gives it up, and one that
    /// writes finishes, so nothing of the unit is written once it has ended. Returns how the save
    /// ended, or nothing when none ran.
    pub(super) async fn finish(&mut self) -> Option<LifecycleSaveEnd> {
        let running = self.running.as_ref()?;
        running.waits.cancel();
        self.until_ended().await
    }
}

/// Stores `branches` as the lifecycle that the unit of `placement` has at `revision`, with what
/// `transition` says about the partition transition the unit takes part in, until `waits` ends it
/// before it has begun to write. `due` says what the unit's replicas learn of it.
///
/// The save asks for their offer only once the store keeps the lifecycle. An offer of the unit's
/// changed branches that goes out while the save still writes can name it before that. The node then
/// stores it before it answers a replica that asks for it, as it does with every lifecycle.
///
/// The node holds the lifecycle in memory before the store does. A task ended while it waits for
/// the store never learns that the write completed, and a unit restored in this process reads the
/// lifecycle the node holds.
///
/// The write takes no part in a backup's publication fence. The cut of a quiesced domain waits for
/// the claims this save settles, with the input they hold back, and every cut reads all lifecycles
/// and checkpoints from one view of the store. In that view a claimed key's checkpoint is stored
/// before a lifecycle names the key, and the claimant's lifecycle names a key before the holder is
/// asked to leave it out of its own.
///
/// The save can wait for its place while its unit's owner history goes on, so the lifecycle takes
/// the history the unit is in once it is encoded, and not the one the save began in. The history can
/// go on while the store writes too: the save has ended only once the store keeps the lifecycle in
/// the history the unit is in then.
async fn store_lifecycle(
    runtime: Runtime,
    placement: RuntimeStatePlacement,
    revision: u64,
    branches: Vec<BranchSnapshotEntry<Option<BranchKey>>>,
    transition: Option<StoredTransition>,
    due: DueSave,
    waits: CancellationToken,
) -> LifecycleSaveEnd {
    let Some(store) = runtime.inner.state_store.as_deref() else {
        // A node without a state store keeps no branch past its process, so a crash brings no unit
        // back with the keys of an earlier lifecycle.
        return LifecycleSaveEnd::Stored {
            revision,
            offered: false,
        };
    };
    let executor = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "a key's claim and its forget store their unit's lifecycle once each; the record path \
         does not invoke it",
        runtime.executor_for_unit(&placement.unit_ref())
    );
    let encoded = waits
        .run_until_cancelled_owned(encode_lifecycle(
            &executor,
            placement.checkpoint_lineage.clone(),
            revision,
            branches,
            transition,
        ))
        .await;
    let EncodedLifecycle {
        snapshot,
        held,
        charge,
    } = match encoded {
        Some(Ok(encoded)) => encoded,
        Some(Err(error)) => return LifecycleSaveEnd::unencoded(error),
        None => return LifecycleSaveEnd::Withdrawn,
    };
    let lifecycle = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "a key's claim and its forget store their unit's lifecycle once each; the record path \
         does not invoke it",
        runtime.replicated_branch_lifecycle(&placement)
    );
    lifecycle.install_own(&held, &placement.checkpoint_lineage, due.reach());
    let written = store
        .persist_owned_snapshot(&placement, snapshot, charge)
        .await
        .change_context(BranchLruSnapshotError::Persist { lsm: revision });
    let stored = match written {
        Ok(written) => {
            settle_stored_lifecycle(store, &placement, &lifecycle, held.revision(), written)
        }
        Err(error) => Err(error),
    };
    match stored {
        Ok(()) => {
            let offered = due == DueSave::Offered;
            if offered {
                runtime.offer_stored_lifecycle(&placement, &lifecycle);
            }
            LifecycleSaveEnd::Stored { revision, offered }
        }
        Err(error) => LifecycleSaveEnd::Failed(error),
    }
}

/// A lifecycle encoded for its save, once for the store and once for the node to hold, and the
/// charge that covers the save until it is stored.
struct EncodedLifecycle {
    snapshot: PersistedRuntimeStateEntry,
    held: StdArc<BranchLifecycleCheckpoint>,
    charge: Reservation,
}

/// Encodes the lifecycle that `branches` form at `revision`, beside what `transition` says, in the
/// owner history `lineage` names by then, once Data and the Quiesce Extra can hold the save.
async fn encode_lifecycle(
    executor: &Executor,
    lineage: CheckpointLineageHandle,
    revision: u64,
    branches: Vec<BranchSnapshotEntry<Option<BranchKey>>>,
    transition: Option<StoredTransition>,
) -> error_stack::Result<EncodedLifecycle, BranchLruSnapshotError> {
    let entries = branches.len();
    let too_large = || Report::new(BranchLruSnapshotError::Encode { entries });
    let mut footprint = LifecycleFootprint::default();
    let mut cooperative = CooperativeUnits::new();
    for branch in &branches {
        cooperative.item().await;
        footprint.add(branch).ok_or_else(too_large)?;
    }
    if let Some(transition) = &transition {
        footprint.add_transition(transition).ok_or_else(too_large)?;
    }
    let working = saving_bytes(&footprint, &branches, transition.as_ref())?;
    let charge = executor
        .reserve(nervix_execution::DataKind::Quiesce, working)
        .await
        .change_context(BranchLruSnapshotError::Admission { entries })?;
    executor
        .run(
            CpuForm::BySize(CpuSemaphore::DataPath),
            charge,
            move |charge, cancellation| {
                let payload = footprint.encode(&branches, transition.as_ref(), cancellation)?;
                let snapshot = PersistedRuntimeStateEntry {
                    lineage: lineage.current(),
                    lsm: revision,
                    payload,
                };
                let held = StdArc::new(BranchLifecycleCheckpoint::new(snapshot.clone()));
                Ok(EncodedLifecycle {
                    snapshot,
                    held,
                    charge,
                })
            },
        )
        .await
        .change_context(BranchLruSnapshotError::Admission { entries })?
}

/// The most a save of `branches` and `transition`, which `footprint` counted, holds at once: the
/// copy the node keeps, beside the two and what encoding them takes, or, once they are encoded,
/// beside the copies the store makes of the encoding.
fn saving_bytes(
    footprint: &LifecycleFootprint,
    branches: &[BranchSnapshotEntry<Option<BranchKey>>],
    transition: Option<&StoredTransition>,
) -> error_stack::Result<u64, BranchLruSnapshotError> {
    let entries = branches.len();
    let too_large = || Report::new(BranchLruSnapshotError::Encode { entries });
    let claimed = match transition {
        Some(transition) => transition.held_bytes().ok_or_else(too_large)?,
        None => 0,
    };
    let read = size_of_val(branches)
        .checked_add(claimed)
        .ok_or_else(too_large)?;
    let read: u64 = read.arch_into();
    let encoding = footprint.encoding_bytes().ok_or_else(too_large)?;
    let encoding = encoding.checked_add(read).ok_or_else(too_large)?;
    let payload: u64 = footprint.payload_bytes().ok_or_else(too_large)?.arch_into();
    let storing = RuntimeStateStore::bounded_snapshot_working_bytes(payload)
        .change_context(BranchLruSnapshotError::Encode { entries })?;
    encoding
        .max(storing)
        .checked_add(payload)
        .ok_or_else(too_large)
}
