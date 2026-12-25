//! A sync's save of a unit beside the unit's work, its regular saves and the replacement of
//! whatever saves it, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The promise of a save: once a sync reports it, the store holds every record the unit
//!   had answered when the sync began. No replacement of the unit's loop, of its writers, of its
//!   replicas or of its history fails such a save, takes something out of it or leaves it waiting.
//! - **Depends on.** The production save, a unit that runs its production loop and writers over a
//!   real state store, and the server's Shuttle runner.
//! - **Must not know.** The statement that asks, how a replica copies what was saved, or who decides
//!   that a unit moves.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{future::Future, num::NonZeroUsize};

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::CheckpointRevision;
use nervix_primitives::{sync::watch, task};
use nonzero_ext::nonzero;
use shuttle::rand::{Rng as _, thread_rng};

use super::*;
use crate::runtime::{
    OwnershipHandoffError, named,
    test_fixtures::let_the_raced_work_go_on,
    unit_sync::{
        fixtures::OWNER,
        shuttle_fixtures::{
            AnsweredUsers, CheckStore, CheckedServer, FIRST_HISTORY, LATER_HISTORY, NEVER,
            OwnedUnit, SOON,
        },
    },
};

const PCT_DEPTH: usize = 3;
const PCT_ITERATIONS: usize = 1_000;
const RANDOM_ITERATIONS: usize = 1_000;

/// Explores `race` over one store, which every schedule finds empty.
///
/// How far the raced work gets before a change meets it is drawn at random, which a depth-first
/// search refuses, so random and PCT schedules explore the races.
fn explore<Race>(race: impl Fn(CheckStore) -> Race + Copy + Send + Sync + 'static)
where
    Race: Future<Output = ()> + 'static,
{
    let store = CheckStore::new();
    let schedule = move || shuttle::future::block_on(race(store.clone()));
    check_random(schedule.clone(), RANDOM_ITERATIONS);
    check_pct(schedule, PCT_ITERATIONS, PCT_DEPTH);
}

/// The unit answers records of two tenants. As the later of their branches begins, it drives out an
/// idle one. For a while every writer saves on its own as often as it can, one sync is called off
/// wherever it stands, and another one runs to its end.
///
/// That one finds in the store what the unit had answered as it began. A save that took a writer's
/// earlier answer for its own, that passed over a branch that began meanwhile, or that a withdrawn
/// save took along would leave a record out. One that counted on the branch that was driven out
/// would wait for good, which Shuttle reports as a deadlock.
#[test]
fn shuttle_a_sync_saves_every_record_its_unit_answered_before_it() {
    explore(syncs_beside_a_unit_at_work);
}

async fn syncs_beside_a_unit_at_work(store: CheckStore) {
    const MOST_BRANCHES: NonZeroUsize = nonzero!(2_usize);

    let OwnedUnit { server, input } = OwnedUnit::start(&store, &[], Some(MOST_BRANCHES));
    // This branch stays idle, so it is the one that has to go. Nothing is asked of its copy, which
    // goes with it.
    input.send("idle", 1, &AnsweredUsers::default()).await;

    let answered = AnsweredUsers::default();
    let mut raced = Vec::new();
    for tenant in ["acme", "beta"] {
        let input = input.clone();
        let answered = answered.clone();
        raced.push(task::spawn(async move {
            for user in 1..=2 {
                task::consume_budget().await;
                input.send(tenant, user, &answered).await;
            }
        }));
    }
    raced.push(task::spawn({
        let server = server.clone();
        async move {
            let_the_raced_work_go_on().await;
            server.save_every(SOON);
            let_the_raced_work_go_on().await;
            server.save_every(NEVER);
        }
    }));
    raced.push(task::spawn({
        let server = server.clone();
        async move { sync_until_called_off(&server).await }
    }));
    raced.push(task::spawn({
        let server = server.clone();
        let answered = answered.clone();
        async move {
            let_the_raced_work_go_on().await;
            save_what_was_answered(&server, &answered).await;
        }
    }));
    for work in raced {
        task::consume_budget().await;
        work.await
            .assured("a panicking check task fails its Shuttle execution");
    }
    save_what_was_answered(&server, &answered).await;
    server.stop().await;
    server.assert_stores(&answered.by_now());
}

/// An alteration that keeps the unit on its server ends the unit's loop while a sync has it save,
/// and starts another loop with the branches the first one handed over.
///
/// The sync ends with everything the unit had answered as it began. One that took the ended loop's
/// silence for a failure would report one that never happened, and one that missed the successor's
/// announcement would wait for good.
#[test]
fn shuttle_a_sync_goes_on_with_the_loop_its_units_branches_are_handed_to() {
    explore(a_sync_beside_a_replaced_loop);
}

async fn a_sync_beside_a_replaced_loop(store: CheckStore) {
    let OwnedUnit { server, input } = OwnedUnit::start(&store, &[], None);
    let answered = AnsweredUsers::default();
    // A record that is still on its way as a loop ends would never be answered, so none is.
    input.send("acme", 1, &answered).await;
    input.send("beta", 1, &answered).await;
    let sync = task::spawn({
        let server = server.clone();
        let answered = answered.clone();
        async move { save_what_was_answered(&server, &answered).await }
    });
    let_the_raced_work_go_on().await;
    let branches = server.hand_over().await;
    let input = server.run_unit(None, branches);
    server.announce();
    input.send("acme", 2, &answered).await;
    sync.await
        .assured("a panicking check task fails its Shuttle execution");
    save_what_was_answered(&server, &answered).await;
    server.stop().await;
    server.assert_stores(&answered.by_now());
}

/// A unit moves to another server while a sync has it save here.
///
/// Either the sync ends with everything the unit had answered, or it goes on waiting for a server
/// that runs the unit, as whoever asked it learns. It never reports a failure, and never reports a
/// save of a unit whose branches went on before all of them had saved.
#[test]
fn shuttle_a_sync_of_a_unit_that_moves_away_reports_nothing_it_did_not_save() {
    explore(a_sync_beside_a_move);
}

async fn a_sync_beside_a_move(store: CheckStore) {
    let OwnedUnit { server, input } = OwnedUnit::start(&store, &[], None);
    let answered = AnsweredUsers::default();
    input.send("acme", 1, &answered).await;
    input.send("beta", 1, &answered).await;
    let (reports, mut waits_for_an_owner) = watch::channel(0_u64);
    let sync = task::spawn({
        let server = server.clone();
        async move {
            let before = answered.by_now();
            let waiting = |waits_for| {
                if waits_for == SyncWait::Owner {
                    reports.send_modify(|reported| {
                        *reported = reported
                            .checked_add(1)
                            .assured("a schedule is far shorter than 2^64 steps");
                    });
                }
            };
            server
                .runtime
                .save_unit(server.asked(FIRST_HISTORY), waiting)
                .await
                .expect("a unit that moves away fails no save");
            server.assert_stores(&before);
        }
    });
    let_the_raced_work_go_on().await;
    drop(server.hand_over().await);
    let elsewhere = store.plan("node-2", &[]);
    server.reassign(&elsewhere, LATER_HISTORY).await;
    let reported = *waits_for_an_owner.borrow_and_update();
    server.announce();
    // The announcement has a sync that waits look the unit up once more, and the reports end with
    // a sync that ended. One that did neither would leave this waiting for good.
    let waits_again = waits_for_an_owner
        .wait_for(|reports| *reports > reported)
        .await
        .is_ok();
    if waits_again {
        // Nothing brings the unit back here.
        sync.abort();
    }
    match sync.await {
        Ok(()) => {}
        Err(task::Cancelled) => assert!(waits_again, "only a sync that still waits is called off"),
    }
    server.stop().await;
}

/// A planned move freezes the unit while a sync has it save, and is given up.
///
/// Nothing saved before the move stands once the move has begun, because the unit's branches then
/// publish what they hand over instead of what they hold. The sync goes on once the move is given
/// up, and ends with everything the unit had answered as it began. One that counted an earlier save
/// would report what the move could have emptied, and one that missed the end of the move would wait
/// for good.
#[test]
fn shuttle_a_sync_saves_again_after_a_move_that_is_given_up() {
    explore(a_sync_beside_a_move_that_is_given_up);
}

async fn a_sync_beside_a_move_that_is_given_up(store: CheckStore) {
    let OwnedUnit { server, input } = OwnedUnit::start(&store, &[], None);
    let answered = AnsweredUsers::default();
    input.send("acme", 1, &answered).await;
    let sync = task::spawn({
        let server = server.clone();
        let answered = answered.clone();
        async move { save_what_was_answered(&server, &answered).await }
    });
    let_the_raced_work_go_on().await;
    let planned = server.begin_move().await;
    let_the_raced_work_go_on().await;
    let saved_before_the_move = sync.is_finished();
    planned.give_up();
    let saved = sync
        .await
        .assured("a panicking check task fails its Shuttle execution");
    if saved_before_the_move {
        assert_eq!(
            server.runtime.replicas_of_saved(&saved, None).await,
            None,
            "a move ends what was saved before it, even one that is given up"
        );
    }
    save_what_was_answered(&server, &answered).await;
    server.stop().await;
    server.assert_stores(&answered.by_now());
}

/// A planned move has the branches of a frozen reorderer hand over one after another, and is given up
/// wherever that stands, while a sync has the unit save.
///
/// A branch hands over a copy without the rows it holds back, and goes on with these rows once the
/// move is given up. The sync ends with the rows of every branch in the store, and nothing takes them
/// out of a branch's copy afterwards. A hand-over that went on after the unit did would empty a copy
/// that the sync already counts, and a branch that still took its unit for frozen would have its empty
/// copy saved as everything it holds.
#[test]
fn shuttle_a_sync_saves_the_rows_a_unit_keeps_from_a_move_that_is_given_up() {
    explore(a_sync_beside_a_hand_over_that_outlasts_its_move);
}

async fn a_sync_beside_a_hand_over_that_outlasts_its_move(store: CheckStore) {
    const TENANTS: [&str; 2] = ["acme", "beta"];

    let unit = OwnedUnit::holding_rows(&store, &TENANTS).await;
    let server = &unit.server;
    let planned = server.begin_move().await;
    let captured = task::spawn({
        let server = server.clone();
        let purpose = planned.checkpoint();
        async move { server.capture(purpose).await }
    });
    let sync = task::spawn({
        let server = server.clone();
        async move {
            server
                .runtime
                .save_unit(server.asked(FIRST_HISTORY), |_| {})
                .await
                .expect("a move that is given up fails no save")
        }
    });
    let_the_raced_work_go_on().await;
    planned.give_up();
    let saved = sync
        .await
        .assured("a panicking check task fails its Shuttle execution");
    let captured = captured
        .await
        .assured("a panicking check task fails its Shuttle execution");
    if let Err(refused) = captured {
        assert!(
            matches!(
                refused.current_context(),
                OwnershipHandoffError::MoveEnded { .. }
            ),
            "only the end of its move keeps a branch from handing over: {refused:#}"
        );
    }
    server.assert_stores_rows_of(&TENANTS);
    assert!(
        server
            .runtime
            .replicas_of_saved(&saved, None)
            .await
            .is_some(),
        "nothing froze the unit after the sync saved it"
    );
    server.stop().await;
}

/// The unit's replicas change while a sync has it save. The owner replaces the unit's writers and
/// goes on in the same history.
///
/// The sync ends with everything the unit had answered, and what it saved stands for the unit under
/// its new replicas, which the sync gets to know. One that took a replaced writer for a unit that is
/// gone, or a replaced replica for something to save again, would never reach a level while replicas
/// change.
#[test]
fn shuttle_a_sync_outlives_the_writers_and_the_replica_a_reassignment_replaces() {
    explore(a_sync_beside_a_replaced_replica);
}

async fn a_sync_beside_a_replaced_replica(store: CheckStore) {
    let OwnedUnit { server, input } = OwnedUnit::start(&store, &["node-2"], None);
    let answered = AnsweredUsers::default();
    input.send("acme", 1, &answered).await;
    let feeder = task::spawn({
        let input = input.clone();
        let answered = answered.clone();
        async move { input.send("acme", 2, &answered).await }
    });
    let sync = task::spawn({
        let server = server.clone();
        let answered = answered.clone();
        async move {
            let_the_raced_work_go_on().await;
            let saved = save_what_was_answered(&server, &answered).await;
            until_copied_by(&server, &saved, "node-3").await;
        }
    });
    let_the_raced_work_go_on().await;
    let replaced = store.plan(OWNER, &["node-3"]);
    server.reassign(&replaced, FIRST_HISTORY).await;
    server.announce();
    for work in [feeder, sync] {
        task::consume_budget().await;
        work.await
            .assured("a panicking check task fails its Shuttle execution");
    }
    server.stop().await;
    server.assert_stores(&answered.by_now());
}

/// The cluster has the unit's owner go on in a later history, as it does when the owner's run
/// changes and the unit stays, and the sync's question names that history before the server has
/// learned of it.
///
/// The sync waits for the history and then ends with everything the unit had answered, and it marks
/// the list of the branches in the history its replicas follow. One that looked between the two steps
/// in which the server takes the history over could take a superseded save for a failed one, and one
/// that missed the end of the second would wait for good.
#[test]
fn shuttle_a_sync_waits_for_the_history_its_unit_goes_on_in() {
    explore(a_sync_beside_a_later_history);
}

async fn a_sync_beside_a_later_history(store: CheckStore) {
    let OwnedUnit { server, input } = OwnedUnit::start(&store, &[], None);
    let answered = AnsweredUsers::default();
    input.send("acme", 1, &answered).await;
    let feeder = task::spawn({
        let input = input.clone();
        let answered = answered.clone();
        async move { input.send("acme", 2, &answered).await }
    });
    let sync = task::spawn({
        let server = server.clone();
        let answered = answered.clone();
        async move {
            let_the_raced_work_go_on().await;
            let before = answered.by_now();
            let saved = server
                .runtime
                .save_unit(server.asked(LATER_HISTORY), |_| {})
                .await
                .expect("a history that goes on fails no save");
            server.assert_stores(&before);
            assert_eq!(
                list_mark(&saved).lineage,
                LATER_HISTORY,
                "the replicas compare the list in the history they follow"
            );
        }
    });
    let_the_raced_work_go_on().await;
    let plan = store.plan(OWNER, &[]);
    server.follow_history(&plan, LATER_HISTORY);
    for work in [feeder, sync] {
        task::consume_budget().await;
        work.await
            .assured("a panicking check task fails its Shuttle execution");
    }
    server.stop().await;
    server.assert_stores(&answered.by_now());
}

/// Has the unit save for a sync in [`FIRST_HISTORY`], and asserts that the store then holds every
/// record of `answered` that the unit had answered as the sync began. A replica that reaches what
/// the sync marks knows the branch of each of them too.
async fn save_what_was_answered(server: &CheckedServer, answered: &AnsweredUsers) -> SavedUnit {
    let before = answered.by_now();
    let listed = server.list_revision();
    let saved = server
        .runtime
        .save_unit(server.asked(FIRST_HISTORY), |_| {})
        .await
        .expect("the store takes every save");
    server.assert_stores(&before);
    assert!(
        Some(list_mark(&saved)) >= listed,
        "a replica is asked for a list that names every branch the unit had begun"
    );
    assert!(
        saved.marks().branches.is_some(),
        "a replica is asked for the state of the unit's branches"
    );
    saved
}

/// A sync that is called off after a random number of turns, unless it ended before.
async fn sync_until_called_off(server: &CheckedServer) {
    const MOST_TURNS: usize = 64;

    let turns = thread_rng().gen_range(0..MOST_TURNS);
    let called_off = async {
        for _ in 0..turns {
            task::consume_budget().await;
            task::yield_now().await;
        }
    };
    nervix_primitives::select! {
        biased;
        () = called_off => {}
        saved = server.runtime.save_unit(server.asked(FIRST_HISTORY), |_| {}) => {
            saved.expect("the store takes every save");
        }
    }
}

/// Follows the servers that copy `saved` until `replica` alone does. What was saved stands for the
/// unit all along.
async fn until_copied_by(server: &CheckedServer, saved: &SavedUnit, replica: &str) {
    let expected = BTreeSet::from([named::<ClusterNodeName>(replica)]);
    let mut known = None;
    while known.as_ref() != Some(&expected) {
        task::consume_budget().await;
        let current = server
            .runtime
            .replicas_of_saved(saved, known.as_ref())
            .await;
        assert!(
            current.is_some(),
            "a change of its replicas leaves standing what a unit saved"
        );
        known = current;
    }
}

/// The list of the unit's branches that `saved` has a replica reach.
fn list_mark(saved: &SavedUnit) -> CheckpointRevision {
    for mark in &saved.marks().states {
        if mark.state.kind() == RuntimeStateKind::BranchLru {
            return mark.revision;
        }
    }
    panic!("a unit that runs branches marks their list");
}
