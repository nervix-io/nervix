//! The owner's announcements a replica keeps for one branch-keyed entity, and the lifecycle a node
//! holds for it, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant of an entity's pending announcements: an announcement that
//!   lands while the replica task takes the pending ones, or between that and its wait, is taken in
//!   the task's next round rather than lost. Also that a lifecycle its unit saves is held, and the
//!   one the replicas are told of stays the right one, even as a later owner history of the unit
//!   begins, and that the one a lost unit saves last never replaces its new owner's.
//! - **Depends on.** The production branch lifecycle handle and the server Shuttle runner.
//! - **Must not know.** What a checkpoint holds, the interconnect, or stable storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::RuntimeState;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{CheckpointLineage, CheckpointRevision, SchemaFingerprint};
use nervix_primitives::sync::StdArc;

use super::{
    AnnouncedCheckpoint, BranchLifecycleCheckpoint, CheckpointLineageHandle, LifecycleReach,
    PersistedRuntimeStateEntry, ReplicatedBranchLifecycle,
};
use crate::runtime::test_fixtures::string_branch_key;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn announced(lsm: u64) -> AnnouncedCheckpoint {
    AnnouncedCheckpoint {
        state: RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([7; 32]),
        },
        revision: CheckpointRevision::new(CheckpointLineage::new(0), lsm),
    }
}

/// The owner announces a branch checkpoint while the replica task of the entity takes the pending
/// announcements and then waits for the next one, as each of its rounds does. The task takes the
/// announcement whether it lands before the take, between the take and the wait, or during the
/// wait: a lost one would leave the task waiting, which Shuttle reports as a deadlock.
fn an_announced_branch_racing_the_replica_round() {
    shuttle::future::block_on(async {
        let lifecycle = StdArc::new(ReplicatedBranchLifecycle::default());
        let branch = string_branch_key("tenant", "acme");
        let replicating = nervix_primitives::task::spawn({
            let lifecycle = lifecycle.clone();
            let branch = branch.clone();
            async move {
                loop {
                    let taken = lifecycle.take_announcements();
                    if let Some(checkpoint) = taken.branches.get(&branch) {
                        return checkpoint.revision.lsm;
                    }
                    lifecycle.replication().next_announcement().await;
                }
            }
        });
        lifecycle.announce_branch(branch, announced(2));
        let taken = replicating.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            taken, 2,
            "the replica task took an announcement other than the one the owner made"
        );
    });
}

#[test]
fn shuttle_an_announced_branch_racing_the_replica_round_is_never_missed() {
    check_interleavings(an_announced_branch_racing_the_replica_round);
}

/// Two announcements of one branch land in either order while the replica task takes them. The
/// task never ends up with the older revision after it took the newer one: an older announcement
/// never replaces a newer one still pending.
fn announcements_of_one_branch_in_either_order() {
    shuttle::future::block_on(async {
        let lifecycle = StdArc::new(ReplicatedBranchLifecycle::default());
        let branch = string_branch_key("tenant", "acme");
        let older = nervix_primitives::task::spawn({
            let lifecycle = lifecycle.clone();
            let branch = branch.clone();
            async move { lifecycle.announce_branch(branch, announced(1)) }
        });
        let newer = nervix_primitives::task::spawn({
            let lifecycle = lifecycle.clone();
            let branch = branch.clone();
            async move { lifecycle.announce_branch(branch, announced(2)) }
        });
        let mut newest_taken = 0;
        let mut taken_after_newest = Vec::new();
        for _ in 0..3 {
            let taken = lifecycle.take_announcements();
            if let Some(checkpoint) = taken.branches.get(&branch) {
                if newest_taken == 2 {
                    taken_after_newest.push(checkpoint.revision.lsm);
                }
                newest_taken = newest_taken.max(checkpoint.revision.lsm);
            }
            nervix_primitives::task::yield_now().await;
        }
        older.await.assured(MODEL_TASK_JOINS);
        newer.await.assured(MODEL_TASK_JOINS);
        let taken = lifecycle.take_announcements();
        if let Some(checkpoint) = taken.branches.get(&branch) {
            newest_taken = newest_taken.max(checkpoint.revision.lsm);
        }
        assert_eq!(newest_taken, 2, "the newest announcement was lost");
        for lsm in taken_after_newest {
            assert_eq!(
                lsm, 1,
                "only the older announcement, landing after the newer one was taken, follows it"
            );
        }
    });
}

#[test]
fn shuttle_announcements_of_one_branch_keep_the_newest_pending() {
    check_interleavings(announcements_of_one_branch_in_either_order);
}

/// A lifecycle at `revision`. No order depends on the bytes it carries.
fn lifecycle_at(revision: CheckpointRevision) -> PersistedRuntimeStateEntry {
    PersistedRuntimeStateEntry {
        lineage: revision.lineage,
        lsm: revision.lsm,
        payload: Vec::new(),
    }
}

/// Which of a unit's own saves holds a lifecycle.
#[derive(Debug, Clone, Copy)]
enum OwnSave {
    /// The unit's loop saves its branches as they are now.
    OfTheLoop,
    /// A save beside the loop stores the branches that waiting claims need.
    ForClaims,
    /// A forget's save has installed its lifecycle in memory but has not stored it yet, so the
    /// replicas must still be offered the preceding one if they ask now.
    BeforeForgetStored,
}

impl OwnSave {
    const ALL: [Self; 3] = [Self::OfTheLoop, Self::ForClaims, Self::BeforeForgetStored];

    fn hold(
        self,
        lifecycle: &ReplicatedBranchLifecycle,
        saved: PersistedRuntimeStateEntry,
        history: &CheckpointLineageHandle,
    ) {
        let saved = StdArc::new(BranchLifecycleCheckpoint::new(saved));
        match self {
            Self::OfTheLoop => {
                let held = lifecycle.publish_own(&saved, history);
                assert!(
                    held,
                    "only a later owner's lifecycle stays in the place of a unit's own"
                );
            }
            Self::ForClaims => {
                lifecycle.install_own(&saved, history, LifecycleReach::Replicas);
            }
            Self::BeforeForgetStored => {
                lifecycle.install_own(&saved, history, LifecycleReach::Node);
            }
        }
    }

    /// The number of the lifecycle the replicas are told of once this save has held number `saved`
    /// in the place of number `before`, if there was one.
    fn offered(self, saved: u64, before: Option<u64>) -> Option<u64> {
        match self {
            Self::OfTheLoop | Self::ForClaims => Some(saved),
            Self::BeforeForgetStored => before,
        }
    }
}

/// A unit's save holds the lifecycle it formed while the node installs a later history of the same
/// owner, as a committed schedule brings it: the unit's history first, and then the lifecycles held
/// so far into it. `held_before` numbers that one, if the node held one. Whichever comes first, the
/// node ends up holding the saved lifecycle in the later history. Were it left with the one before,
/// a unit started again in this process would go on without the keys whose holders the save lets
/// forget them. Were the saved one left in the earlier history, the replicas would skip it. Before
/// a forget's save is stored, the lifecycle offered to replicas still names the old branches;
/// that offered lifecycle goes on into the later history as well.
fn a_saved_lifecycle_held_as_a_later_owner_history_begins(save: OwnSave, held_before: Option<u64>) {
    shuttle::future::block_on(async {
        let first = CheckpointLineage::new(1);
        let later = CheckpointLineage::new(2);
        let history = CheckpointLineageHandle::from(first);
        let lifecycle = StdArc::new(ReplicatedBranchLifecycle::default());
        if let Some(number) = held_before {
            lifecycle.publish(lifecycle_at(CheckpointRevision::new(first, number)));
        }
        let installing = nervix_primitives::task::spawn({
            let history = history.clone();
            let lifecycle = lifecycle.clone();
            async move {
                history.store(later);
                lifecycle.advance_lineage(later);
            }
        });
        let saving = nervix_primitives::task::spawn({
            let history = history.clone();
            let lifecycle = lifecycle.clone();
            async move {
                let formed_in = history.current();
                let saved = lifecycle_at(CheckpointRevision::new(formed_in, 7));
                save.hold(&lifecycle, saved, &history);
            }
        });
        installing.await.assured(MODEL_TASK_JOINS);
        saving.await.assured(MODEL_TASK_JOINS);
        let held = lifecycle
            .held()
            .verified("the save that just ended held its lifecycle");
        assert_eq!(
            held.newest.revision(),
            CheckpointRevision::new(later, 7),
            "{save:?} left the node without the saved lifecycle in the later history"
        );
        let offered = held.offered.as_ref().map(|offered| offered.revision());
        let expected = save.offered(7, held_before);
        assert_eq!(
            offered,
            expected.map(|number| CheckpointRevision::new(later, number)),
            "{save:?} left the replicas with another lifecycle, or with one of the earlier history"
        );
    });
}

#[test]
fn shuttle_a_saved_lifecycle_is_held_as_a_later_owner_history_begins() {
    for save in OwnSave::ALL {
        check_interleavings(move || {
            a_saved_lifecycle_held_as_a_later_owner_history_begins(save, Some(6));
        });
    }
}

#[test]
fn shuttle_a_units_first_saved_lifecycle_is_held_as_a_later_owner_history_begins() {
    for save in OwnSave::ALL {
        check_interleavings(move || {
            a_saved_lifecycle_held_as_a_later_owner_history_begins(save, None);
        });
    }
}

/// A unit its node lost saves its lifecycle one last time, while the node already keeps the copy
/// of the unit's new owner and installs the first lifecycle that owner sent. The last save has the
/// higher number. Whichever comes first, the node ends up holding the new owner's, because that is
/// what it confirms to the new owner. Otherwise it would confirm a list that lacks every branch
/// which began there.
fn a_lost_units_last_lifecycle_saved_as_the_new_owners_is_installed(save: OwnSave) {
    shuttle::future::block_on(async {
        let own = CheckpointLineage::new(1);
        let new_owners = CheckpointRevision::new(CheckpointLineage::new(2), 39);
        let history = CheckpointLineageHandle::from(own);
        let lifecycle = StdArc::new(ReplicatedBranchLifecycle::default());
        lifecycle.publish(lifecycle_at(CheckpointRevision::new(own, 40)));
        let installing = nervix_primitives::task::spawn({
            let lifecycle = lifecycle.clone();
            async move {
                let received =
                    StdArc::new(BranchLifecycleCheckpoint::new(lifecycle_at(new_owners)));
                let held = lifecycle.install(received);
                assert_eq!(
                    held.revision(),
                    new_owners,
                    "the replica confirms the lifecycle its owner sent"
                );
            }
        });
        let saving = nervix_primitives::task::spawn({
            let lifecycle = lifecycle.clone();
            async move {
                let saved = lifecycle_at(CheckpointRevision::new(own, 41));
                match save {
                    OwnSave::OfTheLoop => {
                        let saved = StdArc::new(BranchLifecycleCheckpoint::new(saved));
                        let held = lifecycle.publish_own(&saved, &history);
                        if !held {
                            let newest = lifecycle
                                .latest()
                                .verified("a refused save left another lifecycle in its place");
                            assert_eq!(newest.revision(), new_owners);
                        }
                    }
                    OwnSave::ForClaims | OwnSave::BeforeForgetStored => {
                        save.hold(&lifecycle, saved, &history);
                    }
                }
            }
        });
        installing.await.assured(MODEL_TASK_JOINS);
        saving.await.assured(MODEL_TASK_JOINS);
        let held = lifecycle
            .held()
            .verified("the node held a lifecycle before either task ran");
        assert_eq!(
            held.newest.revision(),
            new_owners,
            "{save:?} put a lost unit's lifecycle back over the new owner's"
        );
        assert_eq!(
            held.offered.as_ref().map(|offered| offered.revision()),
            Some(new_owners),
            "{save:?} left the lost unit's lifecycle where a later owner here would tell of it"
        );
    });
}

#[test]
fn shuttle_a_lost_units_last_lifecycle_never_replaces_the_new_owners() {
    for save in OwnSave::ALL {
        check_interleavings(move || {
            a_lost_units_last_lifecycle_saved_as_the_new_owners_is_installed(save);
        });
    }
}
