//! A processor unit that still holds records ends when it is told to stop or to hand over, whether
//! or not the owner of its partition can still be asked about their branches.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the unit's supervisor loop with records in front of it whose domain's plan
//!   left the node, whose partition's owner does not answer, or whose partition goes from an owner
//!   that is gone to another one.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop, the node's branch tables and a loopback interconnect.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;

use super::*;
use crate::runtime::{
    RuntimeEvent,
    test_fixtures::{SilentOwner, scheduled_single_partition},
};

/// Takes the execution of `domain` from the node, as a teardown does before it stops the domain's
/// units: from then on the node no longer knows who owns the domain's partitions, and still holds
/// their tables.
fn withdraw_plan(runtime: &Runtime, domain: &DomainName) {
    assert!(
        runtime.inner.executions.remove(domain).is_some(),
        "the fixture installed the domain's execution"
    );
}

/// Queues one record of `branch` in front of the unit, and returns what its source learns of it.
async fn queue_record(
    fixture: &OpenWindowFixture,
    input: &RelayBroadcast<RelayRecordBatch>,
    branch: &Option<BranchKey>,
    latency: i64,
) -> AckCompletion {
    let (acks, completion) = AckSet::root();
    input
        .broadcast(fixture.input_batch(branch, latency, acks))
        .await
        .expect("the record queues in front of the unit");
    completion
}

/// Asserts that the source of a record learns that the unit did not process it, so that it sends
/// the record again.
async fn assert_refused(completion: AckCompletion) {
    let outcome = ack_outcome(completion).await;
    assert!(
        matches!(outcome, AckOutcome::NoAck(_)),
        "a record whose branch the node does not know goes back to its source, found {outcome:?}"
    );
}

/// Waits until the unit has asked `attempts` times about the branch of the record in front of it
/// without an answer. It reports each attempt that found no owner, so the second report shows that
/// it asked again after the first one failed.
async fn until_asked_in_vain(events: &mut broadcast::Receiver<RuntimeEvent>, attempts: usize) {
    for _ in 0..attempts {
        let RuntimeEvent::Error(report) = timeout(WAIT, events.recv())
            .await
            .expect("the unit reports an attempt that found no owner")
            .expect("the runtime keeps its events");
        assert!(
            report.message.contains("will retry"),
            "the unit keeps asking, found {}",
            report.message
        );
    }
}

/// A teardown takes a domain's plan from the node before it stops the domain's units, so a unit
/// with records in front of it can no longer learn who owns their branches. Told to stop, it runs
/// the record whose branch the node's table names, refuses the one whose branch it does not name,
/// and ends.
#[nervix_primitives::test]
async fn a_unit_told_to_stop_after_its_domains_plan_left_the_node_ends() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;
    let acme = string_branch_key("tenant", "acme");
    let globex = string_branch_key("tenant", "globex");
    place(&partition, &acme, 1).await;

    withdraw_plan(&runtime, &domain);
    // The unit takes the first record before its stop and the others while it drains.
    let named_before = queue_record(&fixture, &input, &acme, 10).await;
    let unnamed = queue_record(&fixture, &input, &globex, 20).await;
    let named_after = queue_record(&fixture, &input, &acme, 30).await;
    processor.stop().await;

    assert_eq!(
        ack_outcome(named_before).await,
        AckOutcome::Ack,
        "a record whose branch the node's table names runs"
    );
    assert_refused(unnamed).await;
    assert_eq!(
        ack_outcome(named_after).await,
        AckOutcome::Ack,
        "a refused record leaves the records behind it their turn"
    );
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// The owner of a unit's partition can take a question and never answer it, as one does that is
/// itself held up while its connection stays alive. A unit that is told to stop meanwhile gives the
/// question up, runs or refuses its records by the node's own table, and ends.
#[nervix_primitives::test]
async fn a_unit_told_to_stop_while_its_partitions_owner_does_not_answer_ends() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let acme = string_branch_key("tenant", "acme");
    let globex = string_branch_key("tenant", "globex");
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [(acme.clone().expect("the fixture's branches have keys"), 3)],
    );
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;

    let named = queue_record(&fixture, &input, &acme, 10).await;
    let unnamed = queue_record(&fixture, &input, &globex, 20).await;
    owner.until_asked().await;
    processor.stop().await;

    assert_eq!(
        ack_outcome(named).await,
        AckOutcome::Ack,
        "a record whose branch the node's table names runs without its owner's answer"
    );
    assert_refused(unnamed).await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// A unit that nobody told to stop keeps the record of a branch whose owner it cannot learn: it
/// asks again for as long as that takes, and runs the record once it learns the owner.
#[nervix_primitives::test]
async fn a_unit_that_is_not_stopping_keeps_its_record_until_it_learns_the_owner() {
    let mut fixture = OpenWindowFixture::new();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    attach_loopback_cluster(&runtime, &named::<ClusterNodeName>("node-1")).await;
    let partition = parametrize(&mut fixture, &runtime, &domain);
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;
    let acme = string_branch_key("tenant", "acme");
    place(&partition, &acme, 1).await;

    let mut events = runtime.subscribe_events();
    withdraw_plan(&runtime, &domain);
    let mut waiting = queue_record(&fixture, &input, &acme, 10).await;
    until_asked_in_vain(&mut events, 2).await;
    let answered = waiting.wait_for_progress().now_or_never();
    assert!(
        !matches!(answered, Some(AckProgress::Complete(_))),
        "a unit that is not stopping neither runs nor refuses a record whose owner it cannot \
         learn, found {answered:?}"
    );

    schedule_parametrizer(&runtime, &domain);
    assert_eq!(
        ack_outcome(waiting).await,
        AckOutcome::Ack,
        "the record runs once the unit learns its owner"
    );
    processor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// The revision that gives the partition of `by_tenant` to a third node, which has not made that
/// change yet.
fn partition_given_away(domain: &DomainName) -> Arc<ExecutionRevision> {
    ExecutionRevision::from_scheduled(&scheduled_single_partition(domain, "node-3"))
        .assured("the fixture schedules a complete revision")
}

/// The owner of a unit's partition left the cluster, and a change gives the partition to another
/// node. The node's own list then decides about the records in front of the unit, whether the same
/// change ends the unit or leaves it running. The change waits for them either way.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_unit_whose_partition_leaves_a_lost_owner_goes_by_the_nodes_own_list(
    #[values(false, true)] hands_over: bool,
) {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let acme = string_branch_key("tenant", "acme");
    let globex = string_branch_key("tenant", "globex");
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [(acme.clone().expect("the fixture's branches have keys"), 3)],
    );
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;

    owner.leave();
    let _successions = runtime.name_partition_successions(&domain, &partition_given_away(&domain));
    let named_first = queue_record(&fixture, &input, &acme, 10).await;
    let unnamed = queue_record(&fixture, &input, &globex, 20).await;
    let named_last = queue_record(&fixture, &input, &acme, 30).await;
    let still_running = if hands_over {
        let handed_over = processor.handoff().await;
        assert_eq!(
            handed_over.len(),
            1,
            "the unit hands over the one branch it ran"
        );
        None
    } else {
        Some(processor)
    };

    assert_eq!(ack_outcome(named_first).await, AckOutcome::Ack);
    assert_refused(unnamed).await;
    assert_eq!(
        ack_outcome(named_last).await,
        AckOutcome::Ack,
        "a refused record leaves the records behind it their turn"
    );
    if let Some(processor) = still_running {
        processor.stop().await;
    }
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// No list of the partition ever reached this node, and the next owner keeps none yet. Whether the
/// branch of a record lives is then unknown here. A unit that runs on waits for a list, and one
/// that hands over gives the record back to its source, since the next list may only come once the
/// unit has ended.
#[nervix_primitives::test]
async fn a_unit_without_any_list_keeps_its_record_until_it_hands_over() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition_without_table(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
    );
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;

    let mut events = runtime.subscribe_events();
    owner.leave();
    let _successions = runtime.name_partition_successions(&domain, &partition_given_away(&domain));
    let acme = string_branch_key("tenant", "acme");
    let mut waiting = queue_record(&fixture, &input, &acme, 10).await;
    until_asked_in_vain(&mut events, 2).await;
    let answered = waiting.wait_for_progress().now_or_never();
    assert!(
        !matches!(answered, Some(AckProgress::Complete(_))),
        "a unit that runs on neither runs nor refuses the record, found {answered:?}"
    );

    let handed_over = processor.handoff().await;
    assert!(
        handed_over.is_empty(),
        "the unit never ran a branch of its own"
    );
    assert_refused(waiting).await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}
