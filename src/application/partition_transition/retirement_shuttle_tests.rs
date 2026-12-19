//! The leader's retirement wait, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The checks that a retirement wait registered before its pass read the inputs ends on
//!   an answer, a commit's end, an alteration guard's release or a change of the domains' mutation
//!   leases that races the pass, that a burst costs one more pass, and that the pass's own commit
//!   wakes one pass that rests.
//! - **Depends on.** The production retirement wait, watch and oneshot channels and Shuttle.
//! - **Must not know.** How a node answers a question or how consensus commits a retirement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::future::pending;

use futures_util::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{ClusterNodeName, DomainName, ParametrizerName};
use nervix_primitives::{
    sync::{oneshot, watch},
    task,
};
use shuttle::future::block_on;

use super::{
    NodeAnswer, RetirementInput, RetirementWaits, SettledNode, TransitionKey, released_hold,
    wait_for_retirement_input,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn key() -> TransitionKey {
    TransitionKey {
        domain: DomainName::parse("payments").assured("the model domain name is valid"),
        parametrizer: ParametrizerName::parse("by_tenant")
            .assured("the model parametrizer name is valid"),
    }
}

fn answer(round: u64) -> NodeAnswer {
    NodeAnswer {
        key: key(),
        round,
        node: ClusterNodeName::parse("node-2").assured("the model node name is valid"),
        settled: Some(SettledNode {
            run: Some(7),
            claimed: 1,
        }),
    }
}

/// Registers for the schedule and the transactions, as a pass does before it reads them.
fn registered() -> (
    watch::Sender<u64>,
    watch::Receiver<u64>,
    watch::Sender<u64>,
    watch::Receiver<u64>,
) {
    let (schedule_publisher, mut schedule) = watch::channel(0);
    let (transactions_publisher, mut transactions) = watch::channel(0);
    schedule.mark_unchanged();
    transactions.mark_unchanged();
    (
        schedule_publisher,
        schedule,
        transactions_publisher,
        transactions,
    )
}

#[test]
fn shuttle_an_answer_racing_the_retirement_pass_ends_its_wait() {
    check_random_and_pct(|| {
        block_on(async {
            let (_schedule_publisher, mut schedule, _transactions_publisher, mut transactions) =
                registered();
            let (answered, answer_received) = oneshot::channel();
            let mut answers = FuturesUnordered::<BoxFuture<'static, NodeAnswer>>::new();
            answers.push(Box::pin(async move {
                answer_received
                    .await
                    .assured("the modeled node answers its question")
            }));
            let answering = task::spawn(async move {
                answered
                    .send(answer(1))
                    .map_err(|_| ())
                    .assured("the wait holds the question it asked");
            });
            let input = wait_for_retirement_input(
                &mut schedule,
                &mut transactions,
                pending(),
                &mut answers,
                pending(),
                pending(),
                &RetirementWaits::default(),
            )
            .await;
            assert!(
                matches!(&input, RetirementInput::Answer(answer) if answer.round == 1),
                "the wait ended on {input:?}"
            );
            answering.await.assured(MODEL_TASK_JOINS);
        });
    });
}

#[test]
fn shuttle_a_commit_end_racing_a_retirement_that_waits_for_it_ends_its_wait() {
    check_random_and_pct(|| {
        block_on(async {
            let (_schedule_publisher, mut schedule, transactions_publisher, mut transactions) =
                registered();
            let committed = task::spawn(async move {
                transactions_publisher.send_replace(1);
                transactions_publisher
            });
            let mut answers = FuturesUnordered::<BoxFuture<'static, NodeAnswer>>::new();
            let waits = RetirementWaits {
                transactions: true,
                ..RetirementWaits::default()
            };
            let input = wait_for_retirement_input(
                &mut schedule,
                &mut transactions,
                pending(),
                &mut answers,
                pending(),
                pending(),
                &waits,
            )
            .await;
            assert!(
                matches!(input, RetirementInput::Transactions),
                "the wait ended on {input:?}"
            );
            let _publisher = committed.await.assured(MODEL_TASK_JOINS);
        });
    });
}

#[test]
fn shuttle_a_guard_release_racing_a_retirement_that_waits_for_it_ends_its_wait() {
    check_random_and_pct(|| {
        block_on(async {
            let (_schedule_publisher, mut schedule, _transactions_publisher, mut transactions) =
                registered();
            // The alteration guard's release, as the runtime announces it to a waiter.
            let (release, released) = oneshot::channel::<()>();
            let releasing = task::spawn(async move {
                release
                    .send(())
                    .assured("the wait holds the release it waits for");
            });
            let mut answers = FuturesUnordered::<BoxFuture<'static, NodeAnswer>>::new();
            let mut waits = RetirementWaits::default();
            waits.guards.insert(key().domain);
            let input = wait_for_retirement_input(
                &mut schedule,
                &mut transactions,
                pending(),
                &mut answers,
                async move {
                    released
                        .await
                        .assured("the modeled guard announces its release");
                },
                pending(),
                &waits,
            )
            .await;
            assert!(
                matches!(input, RetirementInput::Released),
                "the wait ended on {input:?}"
            );
            releasing.await.assured(MODEL_TASK_JOINS);
        });
    });
}

#[test]
fn shuttle_a_lease_change_racing_a_retirement_that_waits_for_it_ends_its_wait() {
    check_random_and_pct(|| {
        block_on(async {
            let (_schedule_publisher, mut schedule, _transactions_publisher, mut transactions) =
                registered();
            // The domains' mutation leases, registered before the pass read them, as the task does.
            let (leases_publisher, mut leases) = watch::channel(0);
            leases.mark_unchanged();
            let given_up = task::spawn(async move {
                leases_publisher.send_replace(1);
                leases_publisher
            });
            let mut answers = FuturesUnordered::<BoxFuture<'static, NodeAnswer>>::new();
            let waits = RetirementWaits {
                leases: true,
                ..RetirementWaits::default()
            };
            let input = wait_for_retirement_input(
                &mut schedule,
                &mut transactions,
                pending(),
                &mut answers,
                released_hold(pending(), Some(&mut leases)),
                pending(),
                &waits,
            )
            .await;
            assert!(
                matches!(input, RetirementInput::Released),
                "the wait ended on {input:?}"
            );
            let _publisher = given_up.await.assured(MODEL_TASK_JOINS);
        });
    });
}

#[test]
fn shuttle_a_burst_of_commits_and_an_answer_costs_one_more_retirement_pass() {
    check_random_and_pct(|| {
        block_on(async {
            let (schedule_publisher, mut schedule, _transactions_publisher, mut transactions) =
                registered();
            let (answered, answer_received) = oneshot::channel();
            let mut answers = FuturesUnordered::<BoxFuture<'static, NodeAnswer>>::new();
            answers.push(Box::pin(async move {
                answer_received
                    .await
                    .assured("the modeled node answers its question")
            }));
            let burst = task::spawn(async move {
                schedule_publisher.send_replace(1);
                answered
                    .send(answer(1))
                    .map_err(|_| ())
                    .assured("the wait holds the question it asked");
                task::yield_now().await;
                schedule_publisher.send_replace(2);
                schedule_publisher
            });
            let first = wait_for_retirement_input(
                &mut schedule,
                &mut transactions,
                pending(),
                &mut answers,
                pending(),
                pending(),
                &RetirementWaits::default(),
            )
            .await;
            let _publisher = burst.await.assured(MODEL_TASK_JOINS);
            // The next pass registers again and takes every answer that arrived.
            schedule.mark_unchanged();
            let mut taken = matches!(first, RetirementInput::Answer(_));
            while let Some(Some(_answer)) = answers.next().now_or_never() {
                taken = true;
            }
            assert!(taken, "the burst's answer was never taken");
            assert_eq!(
                *schedule.borrow(),
                2,
                "the pass reads the burst's last schedule"
            );
            assert!(
                wait_for_retirement_input(
                    &mut schedule,
                    &mut transactions,
                    pending(),
                    &mut answers,
                    pending(),
                    pending(),
                    &RetirementWaits::default(),
                )
                .now_or_never()
                .is_none(),
                "the burst woke more than one more pass"
            );
        });
    });
}

#[test]
fn shuttle_the_retirement_passs_own_commit_wakes_one_pass_that_rests() {
    check_random_and_pct(|| {
        block_on(async {
            let (schedule_publisher, mut schedule, _transactions_publisher, mut transactions) =
                registered();
            let mut answers = FuturesUnordered::<BoxFuture<'static, NodeAnswer>>::new();
            // The pass commits a retirement, which the schedule announces.
            let committing = task::spawn(async move {
                schedule_publisher.send_replace(1);
                schedule_publisher
            });
            let woken = wait_for_retirement_input(
                &mut schedule,
                &mut transactions,
                pending(),
                &mut answers,
                pending(),
                pending(),
                &RetirementWaits::default(),
            )
            .await;
            assert!(
                matches!(woken, RetirementInput::Schedule),
                "woken by {woken:?}"
            );
            let _publisher = committing.await.assured(MODEL_TASK_JOINS);
            // The pass it woke finds nothing to retire and writes nothing: its wait rests.
            schedule.mark_unchanged();
            assert!(
                wait_for_retirement_input(
                    &mut schedule,
                    &mut transactions,
                    pending(),
                    &mut answers,
                    pending(),
                    pending(),
                    &RetirementWaits::default(),
                )
                .now_or_never()
                .is_none(),
                "a pass that wrote nothing woke again"
            );
        });
    });
}
