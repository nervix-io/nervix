//! The owner's announcements a replica keeps for one branch-keyed entity, and the lifecycle a node
//! holds for it, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant of an entity's pending announcements: an announcement that
//!   lands while the replica task takes the pending ones, or between that and its wait, is taken in
//!   the task's next round rather than lost. Also that a lifecycle its unit saves is held even as a
//!   later owner history of the unit begins.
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
    AnnouncedCheckpoint, BranchLifecycleCheckpoint, CheckpointLineageHandle,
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

/// A unit's save holds the lifecycle it formed while the node installs a later history of the same
/// owner, as a committed schedule brings it: the unit's history first, and then the lifecycle held
/// so far into it. Whichever comes first, the node ends up holding the saved lifecycle in the later
/// history. Were it left with the one before, a unit started again in this process would go on
/// without the keys whose holders the save lets forget them.
fn a_saved_lifecycle_held_as_a_later_owner_history_begins() {
    shuttle::future::block_on(async {
        let first = CheckpointLineage::new(1);
        let later = CheckpointLineage::new(2);
        let history = CheckpointLineageHandle::from(first);
        let lifecycle = StdArc::new(ReplicatedBranchLifecycle::default());
        lifecycle.publish(lifecycle_at(CheckpointRevision::new(first, 6)));
        let saved = StdArc::new(BranchLifecycleCheckpoint::new(lifecycle_at(
            CheckpointRevision::new(first, 7),
        )));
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
            async move { lifecycle.install_own(&saved, &history) }
        });
        installing.await.assured(MODEL_TASK_JOINS);
        saving.await.assured(MODEL_TASK_JOINS);
        let held = lifecycle
            .latest()
            .verified("the node held a lifecycle before either task ran");
        assert_eq!(
            held.revision(),
            CheckpointRevision::new(later, 7),
            "the node lost the saved lifecycle to the one before it"
        );
    });
}

#[test]
fn shuttle_a_saved_lifecycle_is_held_as_a_later_owner_history_begins() {
    check_interleavings(a_saved_lifecycle_held_as_a_later_owner_history_begins);
}
