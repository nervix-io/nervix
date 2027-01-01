//! What becomes of a batch whose processor branch cannot take it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests for input that a branch without its domain's clock leaves in the relay,
//!   and for input whose branch task has ended, with the internal error the processor reports for it.
//! - **Depends on.** The production decisions about a processor's waiting input and the runtime's
//!   test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::sync::mpsc;

use super::{stepped_unit::SteppedUnit, *};
use crate::{
    runtime::{RuntimeEvent, test_fixtures::processor_feed::ProcessorFeed},
    runtime_ack::{AckOutcome, AckSet},
};

/// When the unit's one branch took its last batch before a test begins.
fn last_input() -> Timestamp {
    Timestamp::from_unix_nanos(1_000_000_000)
}

/// A stopped domain runs none of its input. What its branch had not taken as the domain's clock
/// stopped stays in the relay, unanswered and without an error, for whoever stops the domain to
/// decide about.
#[nervix_primitives::test]
async fn a_branch_without_its_domains_clock_leaves_its_input_in_the_relay() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let orders = ProcessorFeed::unparametrized(&runtime, &domain, &named("orders"), 1);
    let mut unit = SteppedUnit::of_junction(&runtime, &domain, &orders);
    let (tells, told) = oneshot::channel();
    let task = ProcessorBranchTask::stand_in(
        unit.clock.clone(),
        1,
        unit.counters(),
        |mut intake, commands| async move {
            // A task whose commands closed is one that ended.
            let _commands = commands;
            let took_nothing = intake.next_left().await.is_none();
            tells
                .send(took_nothing)
                .assured("the test waits for what the branch takes");
            std::future::pending::<()>().await;
        },
    );
    unit.parts.restored(
        None,
        last_input(),
        1,
        ProcessorBranchSlot::Live(Box::new(task)),
    );
    let mut events = runtime.subscribe_events();
    let (acks, completion) = AckSet::root();
    orders.publish(valued_batch(None, 1, acks)).await;
    runtime
        .domain_clock_lifecycle(&domain)
        .expect("the fixture installs the domain's clock")
        .stop(0);

    unit.look_after_input().await;

    assert!(
        told.await.expect("the branch runs until the test ends"),
        "a branch took input although its domain's clock had stopped"
    );
    assert_eq!(orders.unread(), 1);
    let mut answer = std::pin::pin!(completion.wait());
    assert!(futures_util::poll!(answer.as_mut()).is_pending());
    let mut event = std::pin::pin!(events.recv());
    assert!(futures_util::poll!(event.as_mut()).is_pending());
}

/// When a branch's task ended although nobody had told it to.
#[derive(Debug, Clone, Copy)]
enum EndedTask {
    BeforeItRead,
    AfterItBeganToRead,
}

#[rstest::rstest]
#[case::before_it_read(EndedTask::BeforeItRead)]
#[case::after_it_began_to_read(EndedTask::AfterItBeganToRead)]
#[nervix_primitives::test]
async fn input_for_a_branch_task_that_ended_fails_as_an_internal_error(#[case] ended: EndedTask) {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let orders = ProcessorFeed::unparametrized(&runtime, &domain, &named("orders"), 1);
    let mut unit = SteppedUnit::of_junction(&runtime, &domain, &orders);
    let task = match ended {
        EndedTask::BeforeItRead => ProcessorBranchTask::stand_in(
            unit.clock.clone(),
            1,
            unit.counters(),
            |intake, commands| {
                drop((intake, commands));
                std::future::ready(())
            },
        ),
        EndedTask::AfterItBeganToRead => {
            let (commands, command_rx) = mpsc::channel(1);
            drop(command_rx);
            ProcessorBranchTask::of_test_task(commands, nervix_primitives::task::spawn(async {}))
        }
    };
    unit.parts.restored(
        None,
        last_input(),
        1,
        ProcessorBranchSlot::Live(Box::new(task)),
    );
    let mut events = runtime.subscribe_events();
    let (acks, completion) = AckSet::root();
    orders.publish(valued_batch(None, 1, acks)).await;

    unit.look_after_input().await;

    let RuntimeEvent::Error(message) = events
        .recv()
        .await
        .expect("the processor reports the failure to the node's observers");
    let expected = "junction 'route_orders' internal error in domain 'default': the processor \
                    task is unavailable (unparametrized)";
    assert_eq!(message.message, expected);
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(expected.to_string())
    );
    assert_eq!(orders.unread(), 0);
    assert!(
        !unit.parts.contains_key(&None),
        "the unit keeps a branch whose task has ended"
    );
}
