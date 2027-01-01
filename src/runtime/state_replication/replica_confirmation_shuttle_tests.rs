//! The wait for the replicas of a unit that took a branch over, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the wait misses no report and no schedule, that a replica which
//!   has the branch already tells the unit so once the unit waits for it, and that the wait never
//!   ends on the word of a replica that lacks the branch.
//! - **Depends on.** The production wait, routing owner, catalog of branch checkpoints and record a
//!   replica keeps of them, and the Shuttle runner of the model harness.
//! - **Must not know.** Who held the branch before, how a copy or a report crosses the network, or
//!   how a schedule is committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nonzero_ext::nonzero;

use super::{
    tests::{
        CLAIMED, ClaimingUnit, LOCAL, NAMING, OTHER_REPLICA, REPLICA, held_by, list, state_of,
        taken_over, tenant,
    },
    *,
};
use crate::runtime::{
    branch_lifecycle_state::NamedBranches,
    state_replication::replica_branch_checkpoints::{Held, ReplicaBranchCheckpoints, StepOutcome},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// More than the changes one check makes to the catalog.
const PAGE: NonZeroUsize = nonzero!(8usize);

/// Waits until the replicas of `unit` have the branch of `key`, for as long as that takes.
async fn until_held(unit: &ClaimingUnit, key: &BranchKey) -> Option<HeldBy> {
    let ended = CancellationToken::new();
    unit.replicas()
        .until_they_hold(
            &taken_over(key),
            WhileMissing::Wait,
            unit.schedules(),
            &ended,
        )
        .await
}

/// The task of `replica`, whose server has the list of `unit` and the branch of `key` from before,
/// until `stopped`.
///
/// It finds nothing new to take, reads the unit's catalog whenever that changes, and reports the
/// branch only when it is asked. The model's replica hears of a change from the catalog itself. In a
/// cluster, the offer the unit sends for each change tells it.
async fn replica_that_has_the_branch(
    unit: Arc<ClaimingUnit>,
    replica: &'static str,
    key: BranchKey,
    stopped: CancellationToken,
) {
    // The first round of a replica task reports the list it has.
    unit.stored_by(replica, &list(), NAMING);
    let catalog = unit.lifecycle().catalog();
    let named = NamedBranches::from_keys([Some(key.clone())]);
    let mut checkpoints = ReplicaBranchCheckpoints::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        let changed = catalog.changed().notified();
        checkpoints.apply(catalog.changes_after(checkpoints.cursor(), PAGE));
        for step in checkpoints.plan(&named) {
            if step.acknowledge {
                unit.stored_by(replica, &state_of(&key), step.target.lsm);
            }
            let held = Held::Revision(step.target);
            checkpoints.settle(step, StepOutcome::Settled(held));
        }
        nervix_primitives::select! {
            biased;
            () = stopped.cancelled() => break,
            () = changed => {}
        }
    }
}

/// A server that started again doesn't know what the other one was told before. So the unit doesn't
/// know that its replica has the branch. Whether the replica reads the catalog before the unit
/// waits, while the unit begins to or later, its report ends the wait. A question the replica could
/// miss would leave the unit waiting for ever, which Shuttle reports as a deadlock.
fn a_wait_racing_a_replica_that_has_the_branch_already() {
    shuttle::future::block_on(async {
        let unit = Arc::new(ClaimingUnit::with_replicas(&[REPLICA]));
        let acme = tenant("acme");
        let _branch = unit.begin(&acme, CLAIMED);
        let stopped = CancellationToken::new();
        let replica = nervix_primitives::task::spawn(replica_that_has_the_branch(
            unit.clone(),
            REPLICA,
            acme.clone(),
            stopped.clone(),
        ));

        assert_eq!(until_held(&unit, &acme).await, Some(held_by(&[REPLICA])));

        stopped.cancel();
        replica.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_replica_that_has_a_claimed_branch_already_ends_the_wait_for_it() {
    check_interleavings(a_wait_racing_a_replica_that_has_the_branch_already);
}

/// The unit's replica is lost before it took the branch's state, and the schedule puts another one
/// in its place while the unit waits. The new one takes the list and the state. Whenever the unit
/// looks, it neither takes the lost replica's word for the list as an answer nor misses what the
/// new one reports.
fn a_wait_racing_the_replacement_of_a_lost_replica() {
    shuttle::future::block_on(async {
        let unit = Arc::new(ClaimingUnit::with_replicas(&[REPLICA]));
        let acme = tenant("acme");
        let _branch = unit.begin(&acme, CLAIMED);
        let lost = nervix_primitives::task::spawn({
            let unit = unit.clone();
            async move { unit.stored_by(REPLICA, &list(), NAMING) }
        });
        let replacement = nervix_primitives::task::spawn({
            let unit = unit.clone();
            let acme = acme.clone();
            async move {
                unit.schedule(LOCAL, &[OTHER_REPLICA]);
                unit.stored_by(OTHER_REPLICA, &list(), NAMING);
                unit.stored_by(OTHER_REPLICA, &state_of(&acme), CLAIMED);
            }
        });

        assert_eq!(
            until_held(&unit, &acme).await,
            Some(held_by(&[OTHER_REPLICA]))
        );

        lost.await.assured(MODEL_TASK_JOINS);
        replacement.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_replica_in_the_place_of_a_lost_one_ends_the_wait_for_a_claimed_branch() {
    check_interleavings(a_wait_racing_the_replacement_of_a_lost_replica);
}

/// The branch's former holder offers it, and the offer is answered from one look at the unit's
/// replicas. Meanwhile the schedule replaces the replica that had confirmed the branch, and the unit
/// waits for the new one, which has the branch from before and reports it only when it is asked. The
/// look can still find the former replica, and then take back what the wait has just asked the new
/// one. If it left it at that, the unit would wait for ever.
fn a_wait_racing_a_look_at_the_replaced_replica() {
    shuttle::future::block_on(async {
        let unit = Arc::new(ClaimingUnit::with_replicas(&[REPLICA]));
        let acme = tenant("acme");
        let _branch = unit.begin(&acme, CLAIMED);
        unit.stored_by(REPLICA, &list(), NAMING);
        unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);
        let offer = nervix_primitives::task::spawn({
            let unit = unit.clone();
            let taken = taken_over(&acme);
            async move {
                let replicas = unit.replicas();
                if replicas.look_for(&taken).is_none() {
                    replicas.ask_about(&taken);
                }
            }
        });
        let stopped = CancellationToken::new();
        let replacement = nervix_primitives::task::spawn(replica_that_has_the_branch(
            unit.clone(),
            OTHER_REPLICA,
            acme.clone(),
            stopped.clone(),
        ));

        unit.schedule(LOCAL, &[OTHER_REPLICA]);
        assert_eq!(
            until_held(&unit, &acme).await,
            Some(held_by(&[OTHER_REPLICA]))
        );

        offer.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            unit.replicas().look_for(&taken_over(&acme)),
            Some(held_by(&[OTHER_REPLICA])),
            "the holder's next offer lets it forget the branch"
        );
        stopped.cancel();
        replacement.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_look_at_the_replicas_never_takes_back_what_a_wait_asks_them() {
    check_interleavings(a_wait_racing_a_look_at_the_replaced_replica);
}

/// A step of the unit gives the branch another state while the unit waits for its replica. The step
/// ends the state the wait looked at, and nobody reports that one any more. The unit's next list
/// follows the step, and the replica takes that list and then the new state. So the report about the
/// list has the wait look for the new state in time for the report about that.
fn a_wait_racing_a_step_that_replaces_the_branchs_state() {
    shuttle::future::block_on(async {
        let unit = Arc::new(ClaimingUnit::with_replicas(&[REPLICA]));
        let acme = tenant("acme");
        let first = unit.begin(&acme, CLAIMED);
        let step = nervix_primitives::task::spawn({
            let unit = unit.clone();
            let acme = acme.clone();
            async move {
                unit.end(first);
                let next = unit.begin(&acme, 1);
                unit.stored_by(REPLICA, &list(), NAMING + 1);
                unit.stored_by(REPLICA, &state_of(&acme), 1);
                next
            }
        });

        assert_eq!(until_held(&unit, &acme).await, Some(held_by(&[REPLICA])));

        let _next = step.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_branch_given_another_state_ends_the_wait_for_its_replicas() {
    check_interleavings(a_wait_racing_a_step_that_replaces_the_branchs_state);
}

/// A follow-up replica wait watches for the branch ending everywhere while the branch drops from
/// the catalog, its partition table removes it, and the replica confirms the copy — all racing
/// concurrently in every order. Regardless of whether the catalog or the table drops the branch
/// first, or the replica confirms before the end completes, the wait always finishes without
/// deadlocking, and returns [`HeldBy::Nobody`] only once both the catalog and the partition table
/// have dropped the branch.
fn a_branch_end_watch_racing_replica_confirmation() {
    shuttle::future::block_on(async {
        let unit = Arc::new(ClaimingUnit::with_replicas(&[REPLICA]));
        let acme = tenant("acme");
        let branch = unit.begin(&acme, CLAIMED);
        let (table_ended_tx, table_ended_rx) = watch::channel(false);
        let table_ended = Arc::new(table_ended_tx);
        let catalog_end = nervix_primitives::task::spawn({
            let unit = unit.clone();
            async move {
                unit.end(branch);
            }
        });
        let table_end = nervix_primitives::task::spawn({
            let table_ended = table_ended.clone();
            async move {
                table_ended.send_replace(true);
            }
        });
        let replica = nervix_primitives::task::spawn({
            let unit = unit.clone();
            let acme = acme.clone();
            async move {
                unit.stored_by(REPLICA, &list(), NAMING);
                unit.stored_by(REPLICA, &state_of(&acme), CLAIMED);
            }
        });

        let ended = CancellationToken::new();
        let outcome = unit
            .replicas()
            .until_they_hold_with_end(
                &taken_over(&acme),
                WhileMissing::Wait,
                unit.schedules(),
                BranchEndSource::Flag(table_ended_rx),
                &ended,
            )
            .await;

        match outcome {
            Some(HeldBy::Nobody) => {
                assert!(
                    unit.lifecycle()
                        .catalog()
                        .starting_copy(&Some(acme.clone()))
                        .is_none(),
                    "HeldBy::Nobody requires the branch to have left the catalog"
                );
                assert!(
                    *table_ended.borrow(),
                    "HeldBy::Nobody requires the partition table to have dropped the branch"
                );
            }
            Some(held) => assert_eq!(held, held_by(&[REPLICA])),
            None => panic!("the wait must end with either replica confirmation or branch end"),
        }

        catalog_end.await.assured(MODEL_TASK_JOINS);
        table_end.await.assured(MODEL_TASK_JOINS);
        replica.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_branch_ending_while_replicas_confirm_always_ends_the_wait() {
    check_interleavings(a_branch_end_watch_racing_replica_confirmation);
}

/// With the branch-end watch armed, a state replacement (such as a WASM reset) temporarily removes
/// the branch from the catalog while the partition table keeps naming it (`false`). The wait must
/// never return [`HeldBy::Nobody`] during that gap and must always finish once the replica confirms
/// the replacement state.
fn a_branch_end_watch_racing_state_replacement() {
    shuttle::future::block_on(async {
        let unit = Arc::new(ClaimingUnit::with_replicas(&[REPLICA]));
        let acme = tenant("acme");
        let first = unit.begin(&acme, CLAIMED);
        let (_table_ended_tx, table_ended_rx) = watch::channel(false);
        let step = nervix_primitives::task::spawn({
            let unit = unit.clone();
            let acme = acme.clone();
            async move {
                unit.end(first);
                let next = unit.begin(&acme, 1);
                unit.stored_by(REPLICA, &list(), NAMING + 1);
                unit.stored_by(REPLICA, &state_of(&acme), 1);
                next
            }
        });

        let ended = CancellationToken::new();
        let outcome = unit
            .replicas()
            .until_they_hold_with_end(
                &taken_over(&acme),
                WhileMissing::Wait,
                unit.schedules(),
                BranchEndSource::Flag(table_ended_rx),
                &ended,
            )
            .await;

        assert_eq!(outcome, Some(held_by(&[REPLICA])));
        let _next = step.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_state_replacement_with_branch_end_watch_waits_for_the_new_state() {
    check_interleavings(a_branch_end_watch_racing_state_replacement);
}
