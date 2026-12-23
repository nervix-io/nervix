//! The stored lifecycle an installed claim waits for before its key's input runs and its holder
//! forgets the key.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which revision of a claimant unit's lifecycle is known to be stored, the newest one
//!   its installed claims wait for, whether the unit owes them a save, and the one save of the
//!   lifecycle that runs beside the unit's loop for them.
//! - **Depends on.** A unit's branch keys and lifetimes, its owner history, the lifecycle's measured
//!   encoding, the lifecycle this node holds in memory, the bounded executor and the state store.
//! - **Must not know.** How a key's state moves between units, what an installed claim does once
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
        reason = "claims that installed their keys' branches since the last save share one save \
                  of their unit's lifecycle"
    )
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{
    AdmissionError, CooperativeUnits, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation,
};
use nervix_primitives::{
    sync::{CancellationToken, StdArc, watch},
    task::AbortOnDropHandle,
};

use super::{
    BranchKey, BranchSnapshotEntry, CheckpointLineageHandle, PersistedRuntimeStateEntry, Runtime,
    RuntimeStatePlacement, RuntimeStateStore,
    branch_lifecycle_state::BranchLifecycleCheckpoint,
    branch_lru_state::{BranchLruSnapshotError, LifecycleFootprint},
};

#[cfg(test)]
#[path = "claimed_lifecycle_tests.rs"]
mod tests;

/// Which revision of a claimant unit's lifecycle is known to be stored, and the newest one its
/// installed claims wait for.
///
/// Installing a claimed key's branch changes the unit's lifecycle. The claim settles only once a
/// stored revision names the key: until then a crash of the unit brings it back without the key,
/// and the key is claimed again from the holder that still keeps its state. Any save of the
/// lifecycle settles it, whether made for the claim, by the unit's periodic snapshot, by an offer
/// to its replicas or by a reset's commit.
///
/// The unit starts one save for each claim, shared with the claims that installed before it. A save
/// that fails is not repeated: its claims wait for whichever of the other saves comes next.
///
/// The claim of a key that no input waits for starts no save of its own. A unit can install many
/// such keys one after another, and its lifecycle grows with each, so a save for each would write
/// the square of what they need. They all settle together with the first save that names the newest
/// of them.
pub(super) struct ClaimedLifecycle {
    /// The newest stored revision these claims were told of, which each of them waits on.
    stored: watch::Sender<u64>,
    /// What the installed claims wait for, until a stored revision covers it.
    owed: Option<OwedLifecycle>,
    /// The revision that names the newest installed key no input waits for, until a stored one
    /// covers it.
    unawaited: Option<u64>,
}

/// The lifecycle the installed claims of a unit wait for.
struct OwedLifecycle {
    /// The newest revision one of the claims waits for.
    revision: u64,
    /// Whether a claim installed since the last save for these claims started, so the unit starts
    /// another.
    save_due: bool,
}

impl ClaimedLifecycle {
    /// The accounting of a unit that installed no claim yet.
    pub(super) fn new() -> Self {
        let (stored, _) = watch::channel(0);
        Self {
            stored,
            owed: None,
            unawaited: None,
        }
    }

    /// Makes a claim, whose key's branch the unit's lifecycle names since `revision`, wait until a
    /// lifecycle of that revision or a newer one is stored.
    pub(super) fn await_stored(&mut self, revision: u64) -> StoredRevision {
        let newest = match &self.owed {
            Some(owed) => owed.revision.max(revision),
            None => revision,
        };
        self.owed = Some(OwedLifecycle {
            revision: newest,
            save_due: true,
        });
        StoredRevision {
            stored: self.stored.subscribe(),
            revision,
        }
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

    /// Notes that the unit's lifecycle of `revision` is stored, which ends the wait of every claim
    /// it covers. Returns whether claims that no input waits for were noted and it names the keys of
    /// all of them.
    pub(super) fn observe_stored(&mut self, revision: u64) -> bool {
        // The unit asks on every pass of its loop, and almost always no claim waits.
        let covers_unawaited = match self.unawaited {
            Some(noted) => noted <= revision,
            None => false,
        };
        if covers_unawaited {
            self.unawaited = None;
        }
        let Some(owed) = &self.owed else {
            return covers_unawaited;
        };
        let covers_every_claim = owed.revision <= revision;
        self.stored.send_if_modified(|stored| {
            if revision <= *stored {
                return false;
            }
            *stored = revision;
            true
        });
        if covers_every_claim {
            self.owed = None;
        }
        covers_unawaited
    }

    /// Whether the unit starts a save for its claims now, because one of them installed since the
    /// last such save started. The caller starts it, for every claim that waits.
    pub(super) fn take_due_save(&mut self) -> bool {
        match &mut self.owed {
            Some(owed) => std::mem::take(&mut owed.save_due),
            None => false,
        }
    }
}

/// One installed claim's wait for a stored lifecycle that names its key.
pub(super) struct StoredRevision {
    stored: watch::Receiver<u64>,
    revision: u64,
}

impl StoredRevision {
    /// Waits until a lifecycle that names the key is stored. Returns whether one is: the unit's
    /// moves can end first, and with them the claim.
    pub(super) async fn reached(self) -> bool {
        let Self {
            mut stored,
            revision,
        } = self;
        stored.wait_for(|stored| *stored >= revision).await.is_ok()
    }
}

/// The save of a claimant unit's lifecycle that runs beside its loop, at most one at a time, so
/// that a large lifecycle never holds back the unit's input, reads and commands.
///
/// It stores the lifecycle, which is what the claims wait for, and first makes it the lifecycle
/// this node holds in memory: a unit restarted in the same process continues from that one, and one
/// older than the store's would keep the store from taking the unit's next lifecycles. It announces
/// nothing to the unit's replicas: the unit's periodic snapshot and its paced offers do, on their
/// own cadence.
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
    },
    /// The unit ended while the save still waited for its place.
    Withdrawn,
    /// The lifecycle is too large for a save, which holds no more at once than the whole bulk class
    /// has. No later attempt can store it either, but the unit's own snapshot can.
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

    /// Starts storing `branches`, the unit's lifecycle of `revision`, under `placement`. The caller
    /// starts one save at a time.
    pub(super) fn start(
        &mut self,
        runtime: &Runtime,
        placement: RuntimeStatePlacement,
        revision: u64,
        branches: Vec<BranchSnapshotEntry<Option<BranchKey>>>,
    ) {
        debug_assert!(self.running.is_none(), "one save of a lifecycle at a time");
        let waits = CancellationToken::new();
        let save = store_lifecycle(
            runtime.clone(),
            placement,
            revision,
            branches,
            waits.clone(),
        );
        self.running = Some(RunningSave {
            task: AbortOnDropHandle::new(nervix_primitives::task::spawn(save)),
            waits,
        });
    }

    /// The end of the running save, or nothing once the runtime ended its task as it shut down.
    /// Pending while none runs. A panic in the save resumes here.
    pub(super) async fn until_ended(&mut self) -> Option<LifecycleSaveEnd> {
        let ended = match &mut self.running {
            Some(save) => (&mut save.task).await,
            None => std::future::pending().await,
        };
        self.running = None;
        match ended {
            Ok(end) => Some(end),
            Err(ended) => match ended.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(_cancelled) => None,
            },
        }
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

/// Stores `branches` as the lifecycle of `placement` at `revision`, until `waits` ends it before it
/// has begun to write.
///
/// The node holds the lifecycle in memory before the store does. A task ended while it waits for
/// the store never learns that the write completed, and a unit restored in this process reads the
/// lifecycle the node holds.
///
/// The write takes no part in a backup's publication fence. The cut of a quiesced domain waits for
/// the claims this save settles, with the input they hold back, and every cut reads all lifecycles
/// and checkpoints from one view of the store, where a claimed key's checkpoint is stored before a
/// lifecycle names the key.
///
/// The save can wait for its place while its unit's owner history goes on, so the lifecycle takes
/// the history the unit is in once it is encoded, and not the one the save began in.
async fn store_lifecycle(
    runtime: Runtime,
    placement: RuntimeStatePlacement,
    revision: u64,
    branches: Vec<BranchSnapshotEntry<Option<BranchKey>>>,
    waits: CancellationToken,
) -> LifecycleSaveEnd {
    let Some(store) = runtime.inner.state_store.as_ref() else {
        // A node without a state store keeps no branch past its process, so no crash can bring the
        // unit back without the key.
        return LifecycleSaveEnd::Stored { revision };
    };
    let encoded = waits
        .run_until_cancelled_owned(encode_lifecycle(
            runtime.executor(),
            placement.checkpoint_lineage.clone(),
            revision,
            branches,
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
        "a claimed key's installation stores its unit's lifecycle once; the record path does not \
         invoke it",
        runtime.replicated_branch_lifecycle(&placement)
    );
    lifecycle.install_own(&held, &placement.checkpoint_lineage);
    let written = store
        .persist_owned_snapshot(&placement, snapshot, charge)
        .await
        .change_context(BranchLruSnapshotError::Persist { lsm: revision });
    let stored = match written {
        Ok(true) => Ok(()),
        Ok(false) => require_later_own_lifecycle(store, &placement, revision),
        Err(error) => Err(error),
    };
    match stored {
        Ok(()) => LifecycleSaveEnd::Stored { revision },
        Err(error) => LifecycleSaveEnd::Failed(error),
    }
}

/// Checks that the lifecycle the store kept instead of the one of `revision` settles the same
/// claims, which only a later one of the same unit does. A lifecycle of a later owner history than
/// the unit's own is another owner's, which never learned of the claims that wait here, so their
/// holders keep their keys.
fn require_later_own_lifecycle(
    store: &RuntimeStateStore,
    placement: &RuntimeStatePlacement,
    revision: u64,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let kept = store
        .latest_checkpoint_revision(placement)
        .change_context(BranchLruSnapshotError::Persist { lsm: revision })?;
    match kept {
        Some(kept)
            if kept.lineage <= placement.checkpoint_lineage.current() && kept.lsm >= revision =>
        {
            Ok(())
        }
        _ => Err(Report::new(BranchLruSnapshotError::Superseded {
            lsm: revision,
        })),
    }
}

/// A lifecycle encoded for its save, once for the store and once for the node to hold, and the
/// charge that covers the save until it is stored.
struct EncodedLifecycle {
    snapshot: PersistedRuntimeStateEntry,
    held: StdArc<BranchLifecycleCheckpoint>,
    charge: Reservation,
}

/// Encodes the lifecycle of `branches` at `revision`, in the owner history `lineage` names by then,
/// once the bulk class has room for all the save holds.
async fn encode_lifecycle(
    executor: &Executor,
    lineage: CheckpointLineageHandle,
    revision: u64,
    branches: Vec<BranchSnapshotEntry<Option<BranchKey>>>,
) -> error_stack::Result<EncodedLifecycle, BranchLruSnapshotError> {
    let entries = branches.len();
    let mut footprint = LifecycleFootprint::default();
    let mut cooperative = CooperativeUnits::new();
    for branch in &branches {
        cooperative.item().await;
        footprint
            .add(&branch.key)
            .ok_or_else(|| Report::new(BranchLruSnapshotError::Encode { entries }))?;
    }
    let working = saving_bytes(&footprint, &branches)?;
    let charge = executor
        .reserve(MemoryClass::Bulk, working)
        .await
        .change_context(BranchLruSnapshotError::Admission { entries })?;
    executor
        .run(
            CpuForm::BySize(CpuSemaphore::DataPath),
            charge,
            move |charge, cancellation| {
                let payload = footprint.encode(&branches, cancellation)?;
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

/// The most a save of `branches`, which `footprint` counted, holds at once: the copy the node
/// keeps, beside the branches and what encoding them takes, or, once they are encoded, beside the
/// copies the store makes of the encoding.
fn saving_bytes(
    footprint: &LifecycleFootprint,
    branches: &[BranchSnapshotEntry<Option<BranchKey>>],
) -> error_stack::Result<u64, BranchLruSnapshotError> {
    let entries = branches.len();
    let too_large = || Report::new(BranchLruSnapshotError::Encode { entries });
    let read: u64 = size_of_val(branches).arch_into();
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
