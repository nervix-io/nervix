//! Relay deliveries to a node that restarts before it decided them.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of what a sender does with a delivery whose receiver returned as a new
//!   run before membership removed it: a batch no run can have admitted reaches the new run once,
//!   one the earlier run may have admitted ends as indeterminate, and neither waits for an answer
//!   that no run can give. Likewise a delivery whose owner failover replaced while membership still
//!   lists it: it waits for no answer once this node cannot reach that owner, and takes the owner's
//!   answer while this node can. It also owns the Deloxide lane's entry points for the
//!   interrupted-body and cancelled-grant tests, which start the deadlock detector before the
//!   fixture binds its transports.
//! - **Depends on.** Production remote dispatch over authenticated loopback transports, the
//!   runtime test fixtures and, in a `deloxide` build, the diagnostic run of `nervix-deadlock`.
//! - **Must not know.** Relay graphs, placement or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use nervix_interconnect::{
    ConnectionDirection, ControlEnvelope, Envelope, HealthProbeAnswer, PoolClass,
    RelayAdmissionOutcome, RelayAdmissionStatus, RelayDelivery, Transport, TransportOptions,
    TransportSnapshot,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, RemoteAckTiming,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, StdArc},
    task::{JoinHandle, spawn},
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::runtime::{
    relay_boundary::RelayOutboundSlot,
    relay_slicing::DeliveryEnd,
    test_fixtures::{
        delivering_nodes::{DeliveringNode, HANG_GUARD, LeavingBatch, ReceivingRun},
        named,
    },
};

/// Waits until `transport` reports what `reached` looks for.
async fn wait_until(
    transport: &Transport,
    what: &str,
    reached: impl Fn(&TransportSnapshot) -> bool,
) {
    timeout(HANG_GUARD, async {
        while !reached(&transport.snapshot()) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|elapsed| panic!("{what}: {elapsed}"));
}

/// A node that delivers batches on one channel, and the node it delivers to, which runs again after
/// its run ended.
struct RestartingReceiver {
    node: Arc<DeliveringNode>,
    receiver: ClusterNodeName,
    slot: Arc<RelayOutboundSlot>,
}

impl RestartingReceiver {
    /// The two nodes, and the receiving node's first run, whose application queue holds
    /// `queue_capacity` items.
    async fn start(queue_capacity: usize) -> (Self, ReceivingRun) {
        let fixture = Self {
            node: Arc::new(DeliveringNode::start().await),
            receiver: named("node-2"),
            slot: Arc::new(RelayOutboundSlot::new()),
        };
        let options = TransportOptions {
            incoming_queue_capacity: queue_capacity,
            ..TransportOptions::default()
        };
        let run = fixture.node.run_of(&fixture.receiver, options).await;
        (fixture, run)
    }

    /// The receiving node's next run.
    async fn next_run(&self) -> ReceivingRun {
        self.node
            .run_of(&self.receiver, TransportOptions::default())
            .await
    }

    /// The transport of the delivering node.
    fn sending(&self) -> &Transport {
        &self.node.dispatcher.interconnect
    }

    /// Starts to deliver one batch on the channel.
    fn deliver(&self) -> JoinHandle<DeliveryEnd> {
        let node = self.node.clone();
        let receiver = self.receiver.clone();
        let slot = self.slot.clone();
        spawn(async move {
            let batch = LeavingBatch::unanswered(1, 8);
            node.deliver(&receiver, &slot, &batch).await
        })
    }

    /// Delivers the batch that opens the channel, which `run` admits.
    async fn open_channel(&self, run: &mut ReceivingRun) -> RelayDelivery {
        let opening = self.deliver();
        let opened = run.admit_next().await.delivery;
        assert_eq!(opened.sequence, 0);
        assert_admitted(opening).await;
        opened
    }

    /// Fills `run`'s one-item application queue, so that it takes no relay batch after this.
    async fn fill_queue_of(&self, run: &ReceivingRun) {
        self.sending()
            .send(
                run.transport.node_id(),
                Envelope::Control(ControlEnvelope::Terminate),
            )
            .await
            .expect("the run's application queue takes one item");
    }

    /// Waits until the receiver holds the body of `delivery`, received and undecided, as a run
    /// whose application queue is full holds it while it waits for a place there.
    async fn wait_until_the_receiver_holds_the_body_of(&self, delivery: RelayDelivery) {
        timeout(HANG_GUARD, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let status = self
                    .sending()
                    .relay_admission_status(&self.receiver, delivery, RemoteAckTiming::default())
                    .await
                    .expect("the receiver answers the batch's status");
                if status == RelayAdmissionStatus::BodyReceived {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|elapsed| panic!("the receiver holds the batch's body: {elapsed}"));
    }
}

/// Asserts that `run` admits the next batch it receives as the first of a channel opened for it,
/// rather than on `earlier`, the channel of an earlier run, and receives nothing more.
async fn assert_admits_once_on_a_fresh_channel(run: &mut ReceivingRun, earlier: RelayDelivery) {
    let delivered = run.admit_next().await.delivery;
    assert_eq!(
        delivered.sequence, 0,
        "the sender opens a channel for the new run"
    );
    assert_ne!(delivered.channel_incarnation, earlier.channel_incarnation);
    assert!(
        run.received.try_recv().is_err(),
        "the batch reaches the new run once"
    );
}

/// How many batches the transport of `snapshot` took the body of and refused.
fn refused_batches(snapshot: &TransportSnapshot) -> u64 {
    snapshot.counters.relay_outcomes[RelayAdmissionOutcome::Rejected.index()]
}

/// Asserts that `delivery` ends with its batch admitted.
async fn assert_admitted(delivery: JoinHandle<DeliveryEnd>) {
    let end = timeout(HANG_GUARD, delivery)
        .await
        .expect("the delivery ends once a run admits the batch")
        .expect("the delivery joins");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
}

/// A real HTTP/2 body reset after the grant resolves as an unadmitted position. The sender keeps
/// the held batch and its original deadline, advances the channel, and the receiver gets it once.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_body_broken_after_grant_is_resent_once_at_the_next_position() {
    let (fixture, mut receiver) = RestartingReceiver::start(8).await;
    let sending = fixture.sending();
    sending.interrupt_next_relay_body_for_test(named("default"));

    let delivery = fixture.deliver();
    let accepted = receiver.admit_next().await.delivery;
    assert_eq!(
        accepted.sequence, 1,
        "the first position was never admitted"
    );
    assert_eq!(
        sending.interrupted_relay_bodies_for_test(),
        1,
        "the first body was actually reset after its grant"
    );
    assert_eq!(
        refused_batches(&receiver.transport.snapshot()),
        1,
        "the receiver decided the broken body before the replacement"
    );
    assert_admitted(delivery).await;
    assert!(
        receiver.received.try_recv().is_err(),
        "the batch arrives once"
    );
    receiver.stop().await;
}

/// Runs the interrupted-body test above in a fresh diagnostic process of the Deloxide lane. The
/// detector starts first, because binding the fixture's transports constructs the tracked lock of
/// their relay body faults.
#[cfg(all(feature = "deloxide", feature = "testing"))]
#[test]
fn diagnostic_relay_body_interruption() {
    let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
        .map(nervix_deadlock::EvidenceDirectory::new);
    nervix_deadlock::DiagnosticRun::start(directory)
        .assured("this fresh diagnostic process starts its detector once, before its transports");
    a_body_broken_after_grant_is_resent_once_at_the_next_position();
}

/// Cancellation can win the race against a broken body. Its terminal verdict likewise proves the
/// receiver took nothing, so a live sender advances the held batch without losing its ACKs.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_grant_cancelled_before_its_body_is_resent_once_at_the_next_position() {
    let (fixture, mut receiver) = RestartingReceiver::start(8).await;
    let sending = fixture.sending();
    sending.cancel_next_relay_body_for_test(named("default"));

    let delivery = fixture.deliver();
    let accepted = receiver.admit_next().await.delivery;
    assert_eq!(accepted.sequence, 1, "the cancelled grant took no batch");
    assert_eq!(sending.cancelled_relay_bodies_for_test(), 1);
    assert_eq!(
        receiver.transport.snapshot().counters.relay_outcomes
            [RelayAdmissionOutcome::Cancelled.index()],
        1,
        "the receiver decided the cancelled grant before the replacement"
    );
    assert_admitted(delivery).await;
    assert!(
        receiver.received.try_recv().is_err(),
        "the batch arrives once"
    );
    receiver.stop().await;
}

/// Runs the cancelled-grant test above in a fresh diagnostic process of the Deloxide lane. The
/// detector starts first, because binding the fixture's transports constructs the tracked lock of
/// their relay body faults.
#[cfg(all(feature = "deloxide", feature = "testing"))]
#[test]
fn diagnostic_relay_body_cancellation() {
    let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
        .map(nervix_deadlock::EvidenceDirectory::new);
    nervix_deadlock::DiagnosticRun::start(directory)
        .assured("this fresh diagnostic process starts its detector once, before its transports");
    a_grant_cancelled_before_its_body_is_resent_once_at_the_next_position();
}

/// A node that stops ends its application before its transport. The transport then takes no batch:
/// it refuses the grant for capacity, and the sender holds the batch back while the node is away.
/// The run that replaces the stopping one never opened the sender's channel, so the sender opens one
/// for it and the batch reaches it once.
#[nervix_primitives::test]
async fn a_batch_held_back_by_a_stopping_run_reaches_the_run_that_replaces_it_once() {
    let (fixture, mut first) = RestartingReceiver::start(8).await;
    let opened = fixture.open_channel(&mut first).await;

    first.received.close();
    let delivery = fixture.deliver();
    wait_until(
        &first.transport,
        "the stopping run refuses the batch's grant",
        |snapshot| {
            let refusals =
                snapshot.counters.relay_grant_refusals[ConnectionDirection::Inbound.index()];
            refusals[RelayGrantRefusal::QueueItem.index()] > 0
        },
    )
    .await;
    first.stop().await;

    let mut second = fixture.next_run().await;
    assert_admits_once_on_a_fresh_channel(&mut second, opened).await;
    assert_admitted(delivery).await;
    second.stop().await;
}

/// A run that took a batch's body and refused the batch never admitted it. Once the sender learned
/// that, the run that replaces it is sent the batch on a channel opened for it, and takes it once.
#[nervix_primitives::test]
async fn a_batch_the_ended_run_refused_reaches_the_run_that_replaces_it_once() {
    let (fixture, mut first) = RestartingReceiver::start(1).await;
    let opened = fixture.open_channel(&mut first).await;

    // The run takes the batch's body and holds it while its application queue is full. Its
    // application then closes the queue, as a stopping node's application ends before its
    // transport, so the run refuses the batch.
    fixture.fill_queue_of(&first).await;
    let delivery = fixture.deliver();
    fixture
        .wait_until_the_receiver_holds_the_body_of(RelayDelivery {
            sequence: 1,
            ..opened
        })
        .await;
    first.received.close();
    wait_until(
        &first.transport,
        "the run refuses the batch and answers the request repeated for it",
        |snapshot| refused_batches(snapshot) == 1 && snapshot.relay_attempts == 0,
    )
    .await;
    wait_until(
        fixture.sending(),
        "the sender ends the exchange that answered it",
        |snapshot| snapshot.leased_streams[PoolClass::Management.index()] == 0,
    )
    .await;
    first.stop().await;

    let mut second = fixture.next_run().await;
    assert_admits_once_on_a_fresh_channel(&mut second, opened).await;
    assert_admitted(delivery).await;
    second.stop().await;
}

/// A run that took a batch's body and ended before its sender learned what became of the batch may
/// have admitted it. The run that replaces it never opened the channel and cannot tell, so the
/// delivery ends as indeterminate without asking it anything more, and the channel's next batch
/// opens a channel for the new run.
#[nervix_primitives::test]
async fn a_batch_the_ended_run_may_have_admitted_ends_as_indeterminate() {
    let (fixture, mut first) = RestartingReceiver::start(1).await;
    let opened = fixture.open_channel(&mut first).await;
    let sending = fixture.sending();

    // The run takes the batch's body and holds it while its application queue is full. The sender
    // then loses its route to the run: it holds the stream of the body and can ask nothing more, so
    // it never learns that the run refused the batch once the run's application closed the queue.
    fixture.fill_queue_of(&first).await;
    let undecided = fixture.deliver();
    fixture
        .wait_until_the_receiver_holds_the_body_of(RelayDelivery {
            sequence: 1,
            ..opened
        })
        .await;
    sending.replace_outbound_targets(&BTreeMap::new());
    first.received.close();
    wait_until(
        &first.transport,
        "the run takes the body and refuses the batch",
        |snapshot| refused_batches(snapshot) == 1,
    )
    .await;
    first.stop().await;

    let mut second = fixture.next_run().await;
    let end = timeout(HANG_GUARD, undecided)
        .await
        .expect("the new run's refusal ends the delivery")
        .expect("the delivery joins");
    let DeliveryEnd::Undelivered {
        admitted_rows: 0,
        error,
        ..
    } = end
    else {
        panic!("no run can tell what became of the batch: {end:?}");
    };
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::AdmissionIndeterminate { target, sequence: 1 }
                if *target == fixture.receiver
        ),
        "{error:?}"
    );

    let next = fixture.deliver();
    assert_admits_once_on_a_fresh_channel(&mut second, opened).await;
    assert_admitted(next).await;
    second.stop().await;
}

/// A run that never opened a channel holds nothing of a delivery that continues it, and nothing
/// that still reaches this run can open the channel at that position. Its answer to the delivery's
/// reconciliation is therefore final, so the sender stops asking and the channel's next delivery
/// goes on.
#[nervix_primitives::test]
async fn a_delivery_on_a_channel_the_new_run_never_opened_is_reconciled_at_once() {
    let (fixture, run) = RestartingReceiver::start(8).await;
    let timing = RemoteAckTiming::default();
    let delivery = RelayDelivery {
        channel_incarnation: uuid::Uuid::now_v7().into_bytes(),
        sequence: 1,
    };
    let RestartingReceiver {
        node,
        receiver,
        slot,
    } = &fixture;
    let dispatcher = &node.dispatcher;
    let mut guard =
        dispatcher
            .interconnect
            .relay_cancellation_guard(receiver.clone(), delivery, timing);
    let resolution = timeout(
        HANG_GUARD,
        dispatcher.resolve_failed_relay_admission(
            FailedRelayAttempt {
                receiver,
                delivery,
                route: slot,
            },
            Report::new(RemoteDispatchError::Send {
                target: receiver.clone(),
            }),
            &mut guard,
            timing,
            false,
        ),
    )
    .await
    .expect("the run's answer ends the reconciliation");
    let FailedRelayAdmissionResolution::Indeterminate(error) = resolution else {
        panic!("no run can tell what became of the delivery");
    };
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::AdmissionIndeterminate { target, sequence: 1 }
                if target == receiver
        ),
        "{error:?}"
    );
    run.stop().await;
}

/// The probes of `fixture`'s sender follow the receiving node's run `incarnation`, the run its record
/// names, and record that one probe of it came back with `answer`.
fn probe_receiver(fixture: &RestartingReceiver, incarnation: u64, answer: &HealthProbeAnswer) {
    let receiver = &fixture.receiver;
    let recorded = Some(ClusterNodeIncarnation::new(incarnation));
    let cluster = &fixture.node.dispatcher.cluster;
    cluster.follow_member_runs(&BTreeMap::from([(receiver.clone(), recorded)]));
    cluster.record_run_probe(receiver, recorded, answer, Instant::now());
}

/// A channel to a relay unit's owner, and what withdraws its route from that owner, as a forced swap
/// that moves the owner does.
fn owner_route() -> (CancellationToken, StdArc<RelayOutboundSlot>) {
    let withdrawing = CancellationToken::new();
    let route = StdArc::new(RelayOutboundSlot::to_owner_withdrawn_by(
        withdrawing.clone(),
    ));
    (withdrawing, route)
}

/// A forced swap's route change ends every delivery that named the owner it replaced. One still
/// asking that owner what became of its batch, which membership lists live although the cluster
/// recorded its run lost, as during a one-way loss, stops asking once this node's own probes of the
/// owner fail: it ends as indeterminate, so the swap waiting for its dispatch gates goes on, and its
/// cancellation guard keeps cancelling it in the background.
#[nervix_primitives::test]
async fn a_delivery_to_an_owner_failover_replaced_ends_once_this_node_cannot_reach_it() {
    let (fixture, run) = RestartingReceiver::start(8).await;
    let timing = RemoteAckTiming::default();
    let delivery = RelayDelivery {
        channel_incarnation: uuid::Uuid::now_v7().into_bytes(),
        sequence: 1,
    };
    // The receiver answers nothing more, and membership still lists it.
    run.stop().await;
    let (withdrawing, route) = owner_route();
    let receiver = &fixture.receiver;
    let dispatcher = &fixture.node.dispatcher;
    let mut guard =
        dispatcher
            .interconnect
            .relay_cancellation_guard(receiver.clone(), delivery, timing);
    let settling = dispatcher.resolve_failed_relay_admission(
        FailedRelayAttempt {
            receiver,
            delivery,
            route: &route,
        },
        Report::new(RemoteDispatchError::BranchEvicted {
            target: receiver.clone(),
            sequence: delivery.sequence,
        }),
        &mut guard,
        timing,
        false,
    );
    // The settlement waits before either holds: the forced swap withdraws the route from the owner
    // it moves, and this node's probe of that owner's run fails.
    let replacing = async {
        withdrawing.cancel();
        probe_receiver(&fixture, 1, &HealthProbeAnswer::Failed);
    };
    let (resolution, ()) = timeout(HANG_GUARD, async { tokio::join!(settling, replacing) })
        .await
        .expect("the replaced owner this node cannot reach ends the settlement");
    let FailedRelayAdmissionResolution::Indeterminate(error) = resolution else {
        panic!("no answer tells what became of the delivery");
    };
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::AdmissionIndeterminate { target, sequence: 1 }
                if target == receiver
        ),
        "{error:?}"
    );
    let replaced = RemoteDispatchError::ReceiverRouteWithdrawn {
        target: receiver.clone(),
    }
    .to_string();
    assert!(
        format!("{error:?}").contains(&replaced),
        "the outcome names the replaced owner: {error:?}"
    );
}

/// The receiver's answer decides what became of a delivery whenever this node can still get it: a
/// delivery whose route a forced swap withdrew from an owner this node still reaches, and one whose
/// owner this node cannot reach but whose route stands, each take the owner's answer that it
/// admitted the batch.
#[nervix_primitives::test]
async fn a_delivery_takes_its_owners_answer_unless_failover_replaced_an_owner_it_cannot_reach() {
    let (fixture, mut run) = RestartingReceiver::start(8).await;
    let admitted = fixture.open_channel(&mut run).await;
    let timing = RemoteAckTiming::default();
    let receiver = &fixture.receiver;
    let dispatcher = &fixture.node.dispatcher;
    let settle = |route: StdArc<RelayOutboundSlot>| async move {
        let mut guard =
            dispatcher
                .interconnect
                .relay_cancellation_guard(receiver.clone(), admitted, timing);
        timeout(
            HANG_GUARD,
            dispatcher.resolve_failed_relay_admission(
                FailedRelayAttempt {
                    receiver,
                    delivery: admitted,
                    route: &route,
                },
                Report::new(RemoteDispatchError::BranchEvicted {
                    target: receiver.clone(),
                    sequence: admitted.sequence,
                }),
                &mut guard,
                timing,
                false,
            ),
        )
        .await
        .expect("the owner answers the settlement")
    };

    let (withdrawing, withdrawn) = owner_route();
    withdrawing.cancel();
    probe_receiver(
        &fixture,
        1,
        &HealthProbeAnswer::Answered(ClusterNodeIdentity::new(
            receiver.clone(),
            ClusterNodeIncarnation::new(1),
        )),
    );
    assert!(
        matches!(
            settle(withdrawn).await,
            FailedRelayAdmissionResolution::Admitted
        ),
        "an owner this node reaches answers although failover replaced it"
    );

    probe_receiver(&fixture, 1, &HealthProbeAnswer::Failed);
    let (_standing, route) = owner_route();
    assert!(
        matches!(
            settle(route).await,
            FailedRelayAdmissionResolution::Admitted
        ),
        "an owner whose route stands answers although this node's probes of it fail"
    );
    run.stop().await;
}
