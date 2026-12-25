//! A processor unit asks the owner of its partition about a branch that this node does not know,
//! and ends when it is told to stop, whether or not that owner can still be asked.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the unit's supervisor loop with records in front of it whose branch no table
//!   on the node has named, whose domain's plan left the node, or whose partition's owner does not
//!   answer.
//! - **Depends on.** The window fixture of the processor restore tests, the production supervisor
//!   loop, the node's branch tables and a loopback interconnect.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_interconnect::BranchDecisionKind;

use super::*;
use crate::runtime::{RuntimeEvent, branch_work::WorkOrigin, test_fixtures::SilentOwner};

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

/// Queues one record that this node counts in `branch`'s lifetime `incarnation`, which no table on
/// it has named yet, and returns what its source learns of it.
async fn queue_record_ahead(
    fixture: &OpenWindowFixture,
    input: &RelayBroadcast<RelayRecordBatch>,
    partition: &TestBranchPartition,
    branch: &Option<BranchKey>,
    incarnation: u64,
) -> AckCompletion {
    let (acks, completion) = AckSet::root();
    let mut batch = fixture.input_batch(branch, 10, acks);
    let key = branch.as_ref().expect("the fixture's branches have keys");
    let count = partition.count_ahead(key, incarnation);
    batch.acks.count_in(count.carry_on(WorkOrigin::Accepted));
    input
        .broadcast(batch)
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

/// Records can reach a unit before any table on its node names their branch, and only the owner of
/// the partition knows then whether that branch still exists. The unit builds nothing for them until
/// the owner has answered. Then the record of a branch that the owner's table names runs, and the
/// record of one that is over goes back to its source.
#[nervix_primitives::test]
async fn a_unit_asks_about_a_branch_that_no_table_has_named_here() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;

    let acme = string_branch_key("tenant", "acme");
    let globex = string_branch_key("tenant", "globex");
    let mut created = queue_record_ahead(&fixture, &input, &partition, &acme, 7).await;
    let over = queue_record_ahead(&fixture, &input, &partition, &globex, 6).await;
    owner.until_asked().await;
    let answered = created.wait_for_progress().now_or_never();
    assert!(
        !matches!(answered, Some(AckProgress::Complete(_))),
        "the unit neither runs nor refuses a record before it knows about its branch, found \
         {answered:?}"
    );

    owner.answer_with(7, [(acme.expect("the fixture's branches have keys"), 7)]);
    assert_eq!(
        ack_outcome(created).await,
        AckOutcome::Ack,
        "the record runs once the owner's table names its branch"
    );
    assert_refused(over).await;
    processor.stop().await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// A unit that is told to stop while it asks about such a branch does not wait for the answer. It
/// refuses the record and ends.
#[nervix_primitives::test]
async fn a_unit_told_to_stop_refuses_a_record_of_a_branch_that_no_table_has_named_here() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;

    let acme = string_branch_key("tenant", "acme");
    let unnamed = queue_record_ahead(&fixture, &input, &partition, &acme, 7).await;
    owner.until_asked().await;
    processor.stop().await;

    assert_refused(unnamed).await;
    output
        .stop(TaskStopWait::Finish { report_after: WAIT })
        .await
        .expect("the fixture relay owner stops");
}

/// A partition lists a branch that it gave to the one claiming the key until that one has it forget
/// the key. By then the branch is the other partition's, so such a list does not tell the unit where
/// a record that no branch counts belongs. The unit asks the owner, and when that has no branch for
/// the key, the record goes back to its source, which sends it to wherever the key is now.
#[nervix_primitives::test]
async fn a_unit_asks_about_an_uncounted_record_of_a_branch_its_partition_gave_away() {
    let fixture = OpenWindowFixture::promoted();
    let directory = tempfile::tempdir().expect("the state directory opens");
    let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let acme = string_branch_key("tenant", "acme");
    let key = acme.clone().expect("the fixture's branches have keys");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [(key.clone(), 3)],
    );
    partition.publish(2, [(key, 3, BranchDecisionKind::Release)]);
    let output = fixture.start_output(&runtime, &domain);
    let input = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let processor = fixture.start(&runtime, &domain, &input, Vec::new());
    processor.restored_lifecycle().await;

    let record = queue_record(&fixture, &input, &acme, 10).await;
    owner.until_asked().await;
    owner.answer_with(3, []);
    assert_refused(record).await;
    processor.stop().await;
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
    // The unit reports each attempt that found no owner, so the second report shows that it asked
    // again after the first one failed.
    for _ in 0..2 {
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
