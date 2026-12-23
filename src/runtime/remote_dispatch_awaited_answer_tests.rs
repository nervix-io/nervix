//! What a node still counts of rows that another node admitted.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a sending node counts the row of a delivery in its branch until the
//!   receiver's answer has come back, from a producer to the relay's owner and from that owner to a
//!   consumer, and that it counts nothing for a consumer that gives no answer.
//! - **Depends on.** The relay boundary's deliveries over authenticated loopback transports, and the
//!   receiving node of the receiver restart tests.
//! - **Must not know.** How the receiving node counts its part, or how a partition ends a branch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::time::timeout;

use super::{
    receiver_restart_tests::{HANG_GUARD, ReceiverRun, RestartingReceiver},
    *,
};
use crate::{
    runtime::test_fixtures::{counted_branch, domain, named, quiesce_test_batch},
    runtime_ack::{AckCompletion, AckOutcome, AckRootTracker, AckSet},
};

/// The sending node's boundary of relay `orders`, whose consumers `consumers` names.
fn orders(
    receiver: &RestartingReceiver,
    consumers: Vec<RemoteRuntimeConsumer>,
) -> RelayBoundaryServices {
    RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        consumers,
        Some(receiver.dispatcher()),
        RelayPartitioning::Whole,
        Arc::new(AckRootTracker::default()),
    )
}

/// One row that `branch` accepted, and what its source hears of it.
fn accepted_row(branch: &BranchWork) -> (RelayRecordBatch, AckCompletion) {
    let (acks, source) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = RowAcks::new(vec![acks], branch.start(WorkOrigin::Accepted));
    (batch, source)
}

/// Answers the one row of `delivered`, which `run` admitted, and waits until the sending node has
/// told the row's source and counts nothing of `branch` any more.
async fn answer(
    run: &ReceiverRun,
    delivered: &RelayPayload,
    source: AckCompletion,
    branch: &BranchWork,
) {
    let row = delivered.acks[0]
        .as_ref()
        .assured("the row was delivered with its acknowledgement");
    run.answer(row, RemoteAckOutcome::Ack).await;
    let heard = timeout(HANG_GUARD, source.wait())
        .await
        .assured("the answer reaches the row's source");
    assert_eq!(heard, AckOutcome::Ack);
    timeout(HANG_GUARD, async {
        while branch.read().accepted {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the answered row is counted no longer");
}

/// A delivery ends for its producer once the relay's owner on another node admitted it.
#[nervix_primitives::test]
async fn a_row_the_relays_owner_admitted_is_counted_until_its_answer_is_back() {
    let (receiver, mut run) = RestartingReceiver::start(8).await;
    let services = orders(&receiver, Vec::new());
    services.replace_owner_routes(RelayOwnerRoutes::single(named("node-2")));
    let acme = counted_branch("acme");
    let (batch, source) = accepted_row(&acme);

    let domain = domain("default");
    let relay = named("orders");
    let (delivery, delivered) = tokio::join!(
        services.dispatch_to_owner(&domain, &relay, &batch, Unit::SINGLE),
        run.admit_next_payload(),
    );
    assert!(matches!(delivery, OwnerDelivery::Admitted), "{delivery:?}");
    batch.ack_success();
    drop(batch);
    assert!(
        acme.read().accepted,
        "the producer let the row go, and its answer is still to come"
    );

    answer(&run, &delivered, source, &acme).await;
    run.stop().await;
}

/// The relay's owner is through with a batch once it handed the batch on to every consumer.
#[nervix_primitives::test]
async fn a_row_a_consumer_elsewhere_admitted_is_counted_until_its_answer_is_back() {
    let (receiver, mut run) = RestartingReceiver::start(8).await;
    let acme = counted_branch("acme");
    let (batch, source) = accepted_row(&acme);

    let delivered = hand_on(&receiver, &mut run, AckMode::Attached, batch).await;
    assert!(
        acme.read().accepted,
        "the owner let the row go, and its answer is still to come"
    );

    answer(&run, &delivered, source, &acme).await;
    run.stop().await;
}

#[nervix_primitives::test]
async fn a_row_a_detached_consumer_elsewhere_admitted_is_counted_no_longer() {
    let (receiver, mut run) = RestartingReceiver::start(8).await;
    let acme = counted_branch("acme");
    let (batch, source) = accepted_row(&acme);

    let delivered = hand_on(&receiver, &mut run, AckMode::Detached, batch).await;
    assert!(delivered.acks[0].is_none(), "the consumer answers nothing");
    assert!(!acme.read().accepted);
    let heard = timeout(HANG_GUARD, source.wait())
        .await
        .assured("the row's source waits for no detached consumer");
    assert_eq!(heard, AckOutcome::Ack);
    run.stop().await;
}

/// Hands `batch` on, as the owner of `orders` does on the sending node, to one consumer on the
/// receiving node that takes it in `mode`, and returns what `run` admitted.
async fn hand_on(
    receiver: &RestartingReceiver,
    run: &mut ReceiverRun,
    mode: AckMode,
    mut batch: RelayRecordBatch,
) -> RelayPayload {
    let relay = named::<RelayName>("orders");
    let services = orders(
        receiver,
        vec![RemoteRuntimeConsumer {
            node_id: named("node-2"),
            relay: relay.clone(),
            mode: Some(mode),
            unit_modes: BTreeMap::new(),
        }],
    );
    let faults = receiver.dispatcher().fault_injection.clone();
    let (_owner, owner_stop) = watch::channel(false);
    let domain = domain("default");
    let (handed_on, delivered) = tokio::join!(
        services.fanout_owner_batch(
            &domain,
            &relay,
            Unit::SINGLE,
            &mut batch,
            &faults,
            &owner_stop,
        ),
        run.admit_next_payload(),
    );
    handed_on.assured("the consumer's node admits the batch");
    delivered
}
