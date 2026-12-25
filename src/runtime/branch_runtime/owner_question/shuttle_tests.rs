//! A route's open question to a partition's owner as the route is told to end, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that a question whose owner never answers, and the wait for a planned
//!   move that keeps the owner from deciding, end with the route's stop, wherever the stop finds
//!   them.
//! - **Depends on.** The production question and wait, what the route is told about its end, this
//!   node's plan of the domain, and the model harness's Shuttle runner.
//! - **Must not know.** How a question reaches an owner, records or their acknowledgements.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{RemoteOperationFailure, RemoteOperationSubject};
use nervix_model_harness::shuttle::{check_pct, check_random};

use super::*;
use crate::runtime::test_fixtures::{
    domain, install_unpaced_test_domain, let_the_raced_work_go_on, named, schedule_parametrizer,
    string_branch_key,
};

const PCT_DEPTH: usize = 3;
const PCT_ITERATIONS: usize = 1_000;
const RANDOM_ITERATIONS: usize = 1_000;

/// The owner of a partition can take a question and never answer it, as one does that is held up
/// itself. A teardown that takes the domain's plan from the node still ends the question, and so
/// does an enforced stop, which leaves the plan where it is. Nothing else ends the question in this
/// model, so one that missed its stop would wait for good, which Shuttle reports as a deadlock.
#[test]
fn shuttle_a_stop_ends_a_question_the_owner_never_answers() {
    for stop in [RouteStop::FinishWithDomain, RouteStop::Now] {
        // The raced stop starts after a random number of turns, which a depth-first search refuses,
        // so random and PCT schedules explore the race.
        let race = move || shuttle::future::block_on(a_stop_racing_an_open_question(stop));
        check_random(race, RANDOM_ITERATIONS);
        check_pct(race, PCT_ITERATIONS, PCT_DEPTH);
    }
}

async fn a_stop_racing_an_open_question(stop: RouteStop) {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    schedule_parametrizer(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [],
    );
    let ingestor = named::<IngestorName>("tenant_entry");
    let key = string_branch_key("tenant", "acme").assured("one string field forms a key");
    let (ending, told) = watch::channel(RouteEnding::Running);
    let stopping = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let domain = domain.clone();
        async move {
            let_the_raced_work_go_on().await;
            if stop == RouteStop::FinishWithDomain {
                drop(runtime.inner.executions.remove(&domain));
            }
            RouteEnding::announce(&ending, stop);
            // An operation keeps its signal until the route it waits for has ended.
            ending
        }
    });

    let question = OwnerQuestion {
        runtime_handle: &runtime,
        domain: &domain,
        ingestor: &ingestor,
        parametrizer: &parametrizer,
        key: &key,
        accepted_at: Timestamp::from_unix_nanos(1_000_000),
        ending: &told,
    };
    let unanswered = std::future::pending::<error_stack::Result<u64, BranchOwnershipError>>();
    let attempt = question.attempt("place", unanswered).await;

    assert!(
        matches!(attempt, Attempt::Abandoned),
        "the stop ends a question the owner never answers"
    );
    let _ending = stopping
        .await
        .assured("a panicking check task fails its Shuttle execution");
}

/// The owner of a partition decides nothing while a planned move takes the partition away, and the
/// operation that ends a route can be what keeps the move from ending on its node. So a route that
/// leaves with its domain, or that an enforced stop ends, gives up its wait for the move, wherever
/// the stop finds it. The enforced stop cuts the whole question, while a route that leaves with its
/// domain hears of it inside the wait. The domain's plan stays on the node and no move ends in this
/// model, so a wait that missed the stop would last for good, which Shuttle reports as a deadlock.
#[test]
fn shuttle_a_stop_ends_a_routes_wait_for_a_planned_move() {
    for stop in [RouteStop::FinishWithDomain, RouteStop::Now] {
        // The raced stop starts after a random number of turns, which a depth-first search refuses,
        // so random and PCT schedules explore the race.
        let race = move || shuttle::future::block_on(a_stop_racing_a_wait_for_a_move(stop));
        check_random(race, RANDOM_ITERATIONS);
        check_pct(race, PCT_ITERATIONS, PCT_DEPTH);
    }
}

async fn a_stop_racing_a_wait_for_a_move(stop: RouteStop) {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    schedule_parametrizer(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let moving = NodeUnitRef::new(
        NodeRef::new(ModelKind::Parametrizer, ModelName::from(&parametrizer)),
        Unit::SINGLE,
    );
    let ingestor = named::<IngestorName>("tenant_entry");
    let key = string_branch_key("tenant", "acme").assured("one string field forms a key");
    let (ending, told) = watch::channel(RouteEnding::Running);
    let stopping = nervix_primitives::task::spawn(async move {
        let_the_raced_work_go_on().await;
        RouteEnding::announce(&ending, stop);
        // An operation keeps its signal until the route it waits for has ended.
        ending
    });

    let question = OwnerQuestion {
        runtime_handle: &runtime,
        domain: &domain,
        ingestor: &ingestor,
        parametrizer: &parametrizer,
        key: &key,
        accepted_at: Timestamp::from_unix_nanos(1_000_000),
        ending: &told,
    };
    let refused_by_a_resting_owner = || async {
        Err::<u64, _>(Report::new(BranchOwnershipError::Refused(
            RemoteOperationFailure::not_ready(RemoteOperationSubject::moving_unit(
                &domain,
                moving.clone(),
                &named("node-1"),
            )),
        )))
    };
    let placement =
        runtime.ask_partition_owner(refused_by_a_resting_owner, question.told_to_leave());
    let attempt = question.attempt("place", placement).await;

    assert!(
        matches!(attempt, Attempt::Abandoned),
        "the stop ends a wait for a move that does not end"
    );
    let _ending = stopping
        .await
        .assured("a panicking check task fails its Shuttle execution");
}
