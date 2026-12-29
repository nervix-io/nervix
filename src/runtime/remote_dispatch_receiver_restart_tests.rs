//! Relay deliveries to a node that restarts, or does not list their sender, before it decided them.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of what a sender does with a delivery whose receiver returned as a new
//!   run before membership removed it: a batch no run can have admitted reaches the new run once,
//!   one the earlier run may have admitted ends as indeterminate, and neither waits for an answer
//!   that no run can give. Likewise a delivery whose owner failover replaced while membership still
//!   lists it: it waits for no answer once this node cannot reach that owner, and takes the owner's
//!   answer while this node can. A delivery of a relay owner that leaves this node, whose routes
//!   stay open until it ended, waits longer: until its receiver has failed this node's probes for
//!   the whole node-unavailability interval. It waits as long for a consumer's node that membership
//!   lists as gone, and hands its batch on once that node is back. A receiver that does not list
//!   the sender as a live member yet keeps any delivery waiting, and gets its batch once when it
//!   does. It also owns the Deloxide lane's entry points for the interrupted-body and
//!   cancelled-grant tests, which start the deadlock detector before the fixture binds its
//!   transports, and the two nodes that other delivery tests share.
//! - **Depends on.** Production remote dispatch over authenticated loopback transports, the
//!   runtime test fixtures and, in a `deloxide` build, the diagnostic run of `nervix-deadlock`.
//! - **Must not know.** Relay graphs, placement or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    time::Duration,
};

use nervix_execution::Executor;
use nervix_interconnect::{
    ConnectionDirection, ControlEnvelope, Envelope, HealthProbeAnswer, PoolClass,
    RelayAdmissionOutcome, RelayAdmissionStatus, RelayDelivery, RelayMessagePosition, RelayPayload,
    RelayPayloadRoute, RelayUndecidedRun, Transport, TransportOptions, TransportSnapshot,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, NodeEndpoint, RemoteAckTiming,
    Unit,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, StdArc},
    task::{JoinHandle, spawn},
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        relay_boundary::RelayOutboundSlot,
        test_fixtures::{
            attach_loopback_cluster_over, named,
            receiver_run::{ReceiverRun, resolve_outcomes},
        },
    },
};

/// Scheduler-independent hang guard for event-driven observations.
pub(super) const HANG_GUARD: Duration = Duration::from_secs(30);

/// An address on loopback whose port the system chooses.
fn loopback() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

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

impl ReceiverRun {
    /// Admits the next relay batch this run receives, and answers with where on its channel the
    /// batch was.
    async fn admit_next(&mut self) -> RelayDelivery {
        self.admit_next_batch().await.delivery
    }

    /// Asserts that the run admits the next batch it receives as the first of a channel opened for
    /// it, rather than on `earlier`, the channel of an earlier run, and receives nothing more.
    async fn assert_admits_once_on_a_fresh_channel(&mut self, earlier: RelayDelivery) {
        let delivered = self.admit_next().await;
        assert_eq!(
            delivered.sequence, 0,
            "the sender opens a channel for the new run"
        );
        assert_ne!(delivered.channel_incarnation, earlier.channel_incarnation);
        assert!(
            self.received.try_recv().is_err(),
            "the batch reaches the new run once"
        );
    }
}

/// The sending side of one relay channel.
#[derive(Clone)]
struct RelaySender {
    dispatcher: StdArc<RemoteDispatcher>,
    receiver: ClusterNodeName,
    route: RelayPayloadRoute,
    slot: Arc<RelayOutboundSlot>,
}

impl RelaySender {
    /// The channel's next batch, whose delivery captures `timing`. The caller holds the channel.
    fn next_payload(&self, timing: RemoteAckTiming) -> RelayPayload {
        RelayPayload {
            ack_timing: timing,
            decoded_bytes: 0,
            delivery: self.slot.next_delivery_with_policy(timing),
            route: self.route.clone(),
            domain: named("default"),
            relay: named("orders"),
            unit: Unit::SINGLE,
            branch: None,
            key: nervix_models::RemoteBranchKey::Unparametrized,
            batch_ipc: self
                .dispatcher
                .executor()
                .try_charge_owned(nervix_execution::DataKind::Transfer, vec![7; 8])
                .expect("an eight-byte body fits the node's total"),
            metadata: Vec::new(),
            acks: Vec::new(),
            admission: None,
        }
    }

    /// Delivers one batch on the channel, which ends with the receiver run that admitted it.
    async fn deliver(self) -> error_stack::Result<RelayAdmitted, RemoteDispatchError> {
        self.deliver_under(RemoteAckTiming::default()).await
    }

    /// As [`Self::deliver`], with a delivery that captures `timing`.
    async fn deliver_under(
        self,
        timing: RemoteAckTiming,
    ) -> error_stack::Result<RelayAdmitted, RemoteDispatchError> {
        let _gate = self
            .slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let mut payload = self.next_payload(timing);
        let mut question = self.dispatcher.question_room_for(&payload).await;
        let deadline = self.dispatcher.delivery_deadline(payload.ack_timing);
        self.dispatcher
            .dispatch_admitted_relay_payload(
                &self.receiver,
                &mut payload,
                &mut question,
                RelayDeliveryChannel::new(&self.slot, None, self.dispatcher.executor()),
                deadline,
            )
            .await
    }

    /// Fills `run`'s one-item application queue, so that it takes no relay batch after this.
    async fn fill_queue_of(&self, run: &ReceiverRun) {
        self.dispatcher
            .interconnect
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
        let interconnect = &self.dispatcher.interconnect;
        timeout(HANG_GUARD, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let status = interconnect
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

/// A sending node, and the node it delivers to, which runs again after its run ended.
pub(super) struct RestartingReceiver {
    authority: TestCertificateAuthority,
    runtime: Runtime,
    sender: RelaySender,
}

impl RestartingReceiver {
    /// The two nodes, and the receiving node's first run, whose application queue holds
    /// `queue_capacity` items.
    pub(super) async fn start(queue_capacity: usize) -> (Self, ReceiverRun) {
        let authority = TestCertificateAuthority::generate();
        let sending = named::<ClusterNodeName>("node-1");
        let (transport, received) = authority
            .interconnect_at(
                "test",
                &sending,
                loopback(),
                TransportOptions::default(),
                Executor::default(),
            )
            .await;
        let runtime = Runtime::default();
        attach_loopback_cluster_over(&runtime, &sending, transport.clone()).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("attaching the loopback cluster attaches the dispatcher");
        resolve_outcomes(&runtime, received);
        let fixture = Self {
            authority,
            runtime,
            sender: RelaySender {
                dispatcher,
                receiver: named("node-2"),
                route: RelayPayloadRoute::Routed(Box::new(nervix_interconnect::RoutedRelayBatch {
                    first: RelayMessagePosition::new([1; 16], 0),
                    readers: Vec::new(),
                    sessions: nervix_interconnect::RoutedSessions::Served,
                })),
                slot: Arc::new(RelayOutboundSlot::new()),
            },
        };
        let options = TransportOptions {
            incoming_queue_capacity: queue_capacity,
            ..TransportOptions::default()
        };
        let run = fixture.run(options).await;
        (fixture, run)
    }

    /// The sending node.
    pub(super) fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// What the sending node dispatches with.
    pub(super) fn dispatcher(&self) -> StdArc<RemoteDispatcher> {
        self.sender.dispatcher.clone()
    }

    /// Fills the application queue of `run`, which holds one item, so that whatever the sending
    /// node sends to it after this waits until the run takes something out.
    pub(super) async fn fill_queue_of(&self, run: &ReceiverRun) {
        self.sender.fill_queue_of(run).await;
    }

    /// The receiving node's next run.
    async fn next_run(&self) -> ReceiverRun {
        self.run(TransportOptions::default()).await
    }

    /// A run of the receiving node under `options`. The run and the sender each know where the
    /// other listens.
    async fn run(&self, options: TransportOptions) -> ReceiverRun {
        let sending = &self.sender.dispatcher.interconnect;
        let receiver = &self.sender.receiver;
        let (transport, received) = self
            .authority
            .interconnect_at("test", receiver, loopback(), options, Executor::default())
            .await;
        transport.register_outbound_target(
            sending.node_id().clone(),
            NodeEndpoint::from(sending.local_addr()),
        );
        sending
            .register_outbound_target(receiver.clone(), NodeEndpoint::from(transport.local_addr()));
        ReceiverRun {
            transport,
            received,
        }
    }

    /// Delivers the batch that opens the sender's channel, which `run` admits.
    async fn open_channel(&self, run: &mut ReceiverRun) -> RelayDelivery {
        let opening = spawn(self.sender.clone().deliver());
        let opened = run.admit_next().await;
        assert_eq!(opened.sequence, 0);
        opening
            .await
            .expect("the delivery joins")
            .expect("the run admits the batch that opens the channel");
        opened
    }
}

/// Asserts how the settlement of delivery `sequence` to `receiver` ended when no answer of its
/// receiver came: nothing tells what became of a batch a run was handed, and none admitted a batch
/// that no run was handed. Answers with the error, which also names why no answer came.
fn assert_unanswered(
    resolution: FailedRelayAdmissionResolution,
    undecided: RelayUndecidedRun,
    receiver: &ClusterNodeName,
    sequence: u64,
) -> Report<RemoteDispatchError> {
    let target = receiver.clone();
    let (error, expected) = match (undecided, resolution) {
        (RelayUndecidedRun::NoRun, FailedRelayAdmissionResolution::Unsent(error)) => {
            (error, RemoteDispatchError::Unadmitted { target, sequence })
        }
        (
            RelayUndecidedRun::Addressed | RelayUndecidedRun::Earlier,
            FailedRelayAdmissionResolution::Indeterminate(error),
        ) => (
            error,
            RemoteDispatchError::AdmissionIndeterminate { target, sequence },
        ),
        _ => panic!("the settlement of a batch with {undecided:?} undecided ended as another one"),
    };
    assert_eq!(*error.current_context(), expected, "{error:?}");
    error
}

/// How many batches the transport of `snapshot` took the body of and refused.
fn refused_batches(snapshot: &TransportSnapshot) -> u64 {
    snapshot.counters.relay_outcomes[RelayAdmissionOutcome::Rejected.index()]
}

/// Asserts that `delivery` ends with its batch admitted.
async fn assert_admitted(
    delivery: JoinHandle<error_stack::Result<RelayAdmitted, RemoteDispatchError>>,
) {
    timeout(HANG_GUARD, delivery)
        .await
        .expect("the delivery ends once the new run admits the batch")
        .expect("the delivery joins")
        .expect("the new run admits the batch");
}

/// A real HTTP/2 body reset after the grant resolves as an unadmitted position. The sender keeps
/// the held batch and its original deadline, advances the channel, and the receiver gets it once.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_body_broken_after_grant_is_resent_once_at_the_next_position() {
    let (fixture, mut receiver) = RestartingReceiver::start(8).await;
    let sending = &fixture.sender.dispatcher.interconnect;
    sending.interrupt_next_relay_body_for_test(named("default"));

    let delivery = spawn(fixture.sender.clone().deliver());
    let accepted = receiver.admit_next().await;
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
    let sending = &fixture.sender.dispatcher.interconnect;
    sending.cancel_next_relay_body_for_test(named("default"));

    let delivery = spawn(fixture.sender.clone().deliver());
    let accepted = receiver.admit_next().await;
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
    let delivery = spawn(fixture.sender.clone().deliver());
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
    second.assert_admits_once_on_a_fresh_channel(opened).await;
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
    fixture.sender.fill_queue_of(&first).await;
    let delivery = spawn(fixture.sender.clone().deliver());
    fixture
        .sender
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
        &fixture.sender.dispatcher.interconnect,
        "the sender ends the exchange that answered it",
        |snapshot| snapshot.leased_streams[PoolClass::Management.index()] == 0,
    )
    .await;
    first.stop().await;

    let mut second = fixture.next_run().await;
    second.assert_admits_once_on_a_fresh_channel(opened).await;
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
    let sending = &fixture.sender.dispatcher.interconnect;

    // The run takes the batch's body and holds it while its application queue is full. The sender
    // then loses its route to the run: it holds the stream of the body and can ask nothing more, so
    // it never learns that the run refused the batch once the run's application closed the queue.
    fixture.sender.fill_queue_of(&first).await;
    let undecided = spawn(fixture.sender.clone().deliver());
    fixture
        .sender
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
    let error = timeout(HANG_GUARD, undecided)
        .await
        .expect("the new run's refusal ends the delivery")
        .expect("the delivery joins")
        .expect_err("no run can tell what became of the batch");
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::AdmissionIndeterminate { target, sequence: 1 }
                if *target == fixture.sender.receiver
        ),
        "{error:?}"
    );

    let next = spawn(fixture.sender.clone().deliver());
    second.assert_admits_once_on_a_fresh_channel(opened).await;
    assert_admitted(next).await;
    second.stop().await;
}

/// A run that never opened a channel holds nothing of a delivery that continues it, and nothing
/// that still reaches this run can open the channel at that position. Its answer to the delivery's
/// reconciliation is therefore final, so the sender stops asking and the channel's next delivery
/// goes on. That next delivery carries the same batch where no run was handed it.
#[rstest::rstest]
#[case::a_batch_a_run_was_handed(RelayUndecidedRun::Addressed)]
#[case::a_batch_no_run_was_handed(RelayUndecidedRun::NoRun)]
#[nervix_primitives::test]
async fn a_delivery_on_a_channel_the_new_run_never_opened_is_reconciled_at_once(
    #[case] undecided: RelayUndecidedRun,
) {
    let (fixture, run) = RestartingReceiver::start(8).await;
    let timing = RemoteAckTiming::default();
    let delivery = RelayDelivery {
        channel_incarnation: uuid::Uuid::now_v7().into_bytes(),
        sequence: 1,
    };
    let RelaySender {
        dispatcher,
        receiver,
        slot,
        ..
    } = &fixture.sender;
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
            undecided,
        ),
    )
    .await
    .expect("the run's answer ends the reconciliation");
    let target = receiver.clone();
    let (error, expected) = match (undecided, resolution) {
        (RelayUndecidedRun::NoRun, FailedRelayAdmissionResolution::Unsent(error)) => (
            error,
            RemoteDispatchError::AdmissionCancelled {
                target,
                sequence: 1,
            },
        ),
        (RelayUndecidedRun::Addressed, FailedRelayAdmissionResolution::Indeterminate(error)) => (
            error,
            RemoteDispatchError::AdmissionIndeterminate {
                target,
                sequence: 1,
            },
        ),
        _ => panic!("only a batch that a run was handed is in doubt"),
    };
    assert_eq!(*error.current_context(), expected, "{error:?}");
    run.stop().await;
}

/// A sender whose own transport has ended gets no answer from any node any more. It stops asking at
/// once, and what it says of the batch still depends on whether a run was handed it.
#[rstest::rstest]
#[case::a_batch_a_run_was_handed(RelayUndecidedRun::Addressed)]
#[case::a_batch_no_run_was_handed(RelayUndecidedRun::NoRun)]
#[nervix_primitives::test]
async fn a_delivery_is_settled_at_once_when_its_sender_can_ask_nobody_any_more(
    #[case] undecided: RelayUndecidedRun,
) {
    let (fixture, run) = RestartingReceiver::start(8).await;
    let timing = RemoteAckTiming::default();
    let RelaySender {
        dispatcher,
        receiver,
        slot,
        ..
    } = &fixture.sender;
    let delivery = slot.next_delivery();
    let mut guard =
        dispatcher
            .interconnect
            .relay_cancellation_guard(receiver.clone(), delivery, timing);
    dispatcher
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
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
            undecided,
        ),
    )
    .await
    .expect("the end of the sender's own transport ends the settlement");
    let cancellation = RemoteDispatchError::AdmissionCancellation {
        target: receiver.clone(),
        sequence: delivery.sequence,
    };
    match (undecided, resolution) {
        (RelayUndecidedRun::NoRun, FailedRelayAdmissionResolution::Unsent(error)) => {
            assert_eq!(
                *error.current_context(),
                RemoteDispatchError::Unadmitted {
                    target: receiver.clone(),
                    sequence: delivery.sequence,
                },
                "{error:?}"
            );
            assert!(
                format!("{error:?}").contains(&cancellation.to_string()),
                "the outcome names the question that could not be asked: {error:?}"
            );
        }
        (RelayUndecidedRun::Addressed, FailedRelayAdmissionResolution::Indeterminate(error)) => {
            assert_eq!(*error.current_context(), cancellation, "{error:?}");
        }
        _ => panic!("only a batch that a run was handed is in doubt"),
    }
    run.stop().await;
}

/// A timing under which a receiver may hold a grant back for 200 milliseconds before it answers.
fn short_holds() -> RemoteAckTiming {
    RemoteAckTiming {
        remote_ack_alive_interval: Duration::from_millis(8),
        ..RemoteAckTiming::default()
    }
}

/// A receiver that does not list the sender's node as a live member grants it nothing, and that
/// says nothing about the batch. A node that was frozen meets such receivers when it wakes up,
/// because each of the others lists it again in its own time. The sender keeps the batch for longer
/// than the receiver holds one grant back, and the receiver gets it once as soon as it lists the
/// sender. That holds for the first batch of a channel, and for a later one, whose channel the
/// receiver forgot when it lost the sender.
#[rstest::rstest]
#[case::the_first_of_its_channel(false)]
#[case::a_later_one_of_its_channel(true)]
#[nervix_primitives::test]
async fn a_batch_waits_for_a_receiver_that_does_not_list_its_sender_yet(
    #[case] channel_is_open: bool,
) {
    let (fixture, mut run) = RestartingReceiver::start(8).await;
    if channel_is_open {
        fixture.open_channel(&mut run).await;
    }
    run.lose_every_other_node();
    let delivery = spawn(fixture.sender.clone().deliver_under(short_holds()));
    sleep(Duration::from_millis(600)).await;
    assert!(
        !delivery.is_finished(),
        "the sender keeps the batch while its receiver does not list it"
    );

    run.hear_from(&fixture.sender.dispatcher.interconnect);
    assert_eq!(
        run.admit_next().await.sequence,
        0,
        "the receiver knows no earlier batch of the channel"
    );
    assert_admitted(delivery).await;
    assert!(run.received.try_recv().is_err(), "the batch arrives once");
    run.stop().await;
}

/// The probes of `fixture`'s sender follow the receiving node's run `incarnation`, the run its record
/// names, and record that one probe of it came back with `answer`.
fn probe_receiver(fixture: &RestartingReceiver, incarnation: u64, answer: &HealthProbeAnswer) {
    let receiver = &fixture.sender.receiver;
    let recorded = Some(ClusterNodeIncarnation::new(incarnation));
    let cluster = &fixture.sender.dispatcher.cluster;
    cluster.follow_member_runs(&BTreeMap::from([(receiver.clone(), recorded)]));
    cluster.record_run_probe(receiver, recorded, answer, Instant::now());
}

/// As [`probe_receiver`], with every probe of that run failing for the whole node-unavailability
/// interval of `fixture`'s sender.
fn silence_receiver(fixture: &RestartingReceiver, incarnation: u64) {
    let receiver = &fixture.sender.receiver;
    let recorded = Some(ClusterNodeIncarnation::new(incarnation));
    let cluster = &fixture.sender.dispatcher.cluster;
    cluster.follow_member_runs(&BTreeMap::from([(receiver.clone(), recorded)]));
    let interval = cluster.node_unavailability_timeout();
    let now = Instant::now();
    for age in [interval, interval / 2, Duration::ZERO] {
        let failed_at = now
            .checked_sub(age)
            .expect("the test host has run for longer than the interval");
        cluster.record_run_probe(receiver, recorded, &HealthProbeAnswer::Failed, failed_at);
    }
}

/// A channel to a relay unit's owner, and what withdraws its route from that owner, as a forced swap
/// that moves the owner does.
fn owner_route() -> (CancellationToken, StdArc<RelayOutboundSlot>) {
    let withdrawing = CancellationToken::new();
    let route = StdArc::new(RelayOutboundSlot::withdrawn_by(withdrawing.clone()));
    (withdrawing, route)
}

/// A forced swap's route change ends every delivery that named the owner it replaced. One still
/// asking that owner what became of its batch, which membership lists live although the cluster
/// recorded its run lost, as during a one-way loss, stops asking once this node's own probes of the
/// owner fail, so the swap waiting for its dispatch gates goes on, and its cancellation guard keeps
/// cancelling it in the background. It ends as indeterminate where the owner was handed the batch.
/// Where no run was, none admitted it, and its rows can go to the unit's next owner.
#[rstest::rstest]
#[case::a_batch_the_owner_was_handed(RelayUndecidedRun::Addressed)]
#[case::a_batch_no_run_was_handed(RelayUndecidedRun::NoRun)]
#[nervix_primitives::test]
async fn a_delivery_to_an_owner_failover_replaced_ends_once_this_node_cannot_reach_it(
    #[case] undecided: RelayUndecidedRun,
) {
    let (fixture, run) = RestartingReceiver::start(8).await;
    let timing = RemoteAckTiming::default();
    let delivery = RelayDelivery {
        channel_incarnation: uuid::Uuid::now_v7().into_bytes(),
        sequence: 1,
    };
    // The receiver answers nothing more, and membership still lists it.
    run.stop().await;
    let (withdrawing, route) = owner_route();
    let RelaySender {
        dispatcher,
        receiver,
        ..
    } = &fixture.sender;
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
        undecided,
    );
    // The settlement waits before any of it holds: the forced swap withdraws the route from the
    // owner it moves and ends that route, and this node's probe of that owner's run fails.
    let replacing = async {
        withdrawing.cancel();
        route.cancellation().cancel();
        probe_receiver(&fixture, 1, &HealthProbeAnswer::Failed);
    };
    let (resolution, ()) = timeout(HANG_GUARD, async { tokio::join!(settling, replacing) })
        .await
        .expect("the replaced owner this node cannot reach ends the settlement");
    let error = assert_unanswered(resolution, undecided, receiver, delivery.sequence);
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
    let RelaySender {
        dispatcher,
        receiver,
        ..
    } = &fixture.sender;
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
                RelayUndecidedRun::Addressed,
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

/// The sender of `fixture` on a channel of its own, and what withdraws the channel's receiver, as a
/// forced swap does that moves a relay owner away from the sending node.
fn leaving_owner(fixture: &RestartingReceiver) -> (CancellationToken, RelaySender) {
    let withdrawing = CancellationToken::new();
    let sender = RelaySender {
        slot: Arc::new(RelayOutboundSlot::withdrawn_by(withdrawing.clone())),
        ..fixture.sender.clone()
    };
    (withdrawing, sender)
}

/// A relay owner that leaves this node hands on what it holds along routes that stay open, so a
/// delivery to a node that membership lists and that answers nothing would last as long as its
/// admission bound. It ends once the forced swap withdrew the owner's receivers and that node has
/// failed this node's own probes for the whole node-unavailability interval. Nothing of it was
/// sent, so its position on the channel is free again.
#[nervix_primitives::test]
async fn a_leaving_owners_delivery_ends_once_its_receiver_stays_silent() {
    let (fixture, run) = RestartingReceiver::start(8).await;
    // The receiver answers nothing more, and membership still lists it.
    run.stop().await;
    let (withdrawing, sender) = leaving_owner(&fixture);
    let receiver = &sender.receiver;
    let replacing = async {
        withdrawing.cancel();
        silence_receiver(&fixture, 1);
    };
    let (delivered, ()) = timeout(HANG_GUARD, async {
        tokio::join!(sender.clone().deliver(), replacing)
    })
    .await
    .expect("the silent receiver ends the delivery");
    let error = delivered.expect_err("the receiver admitted nothing");
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::Unreached { target, sequence: 0 } if target == receiver
        ),
        "{error:?}"
    );
    let withdrawn = RemoteDispatchError::ReceiverRouteWithdrawn {
        target: receiver.clone(),
    }
    .to_string();
    assert!(
        format!("{error:?}").contains(&withdrawn),
        "the outcome names the withdrawn receiver: {error:?}"
    );
    assert_eq!(sender.slot.next_delivery().sequence, 0);
}

/// The swap withdraws the receivers of an owner that leaves this node before that owner hands on
/// what it holds, and a receiver that runs takes its batch all the same. It does so even when the
/// latest probe of it failed, as the first probe can that this node sends after it was frozen.
#[rstest::rstest]
#[case::answered_its_latest_probe(true)]
#[case::failed_its_latest_probe(false)]
#[nervix_primitives::test]
async fn a_leaving_owners_delivery_reaches_a_receiver_that_runs(#[case] answered: bool) {
    let (fixture, mut run) = RestartingReceiver::start(8).await;
    let (withdrawing, sender) = leaving_owner(&fixture);
    withdrawing.cancel();
    let answer = if answered {
        HealthProbeAnswer::Answered(ClusterNodeIdentity::new(
            sender.receiver.clone(),
            ClusterNodeIncarnation::new(1),
        ))
    } else {
        HealthProbeAnswer::Failed
    };
    probe_receiver(&fixture, 1, &answer);
    let delivery = spawn(sender.deliver());
    assert_eq!(run.admit_next().await.sequence, 0);
    assert_admitted(delivery).await;
    run.stop().await;
}

/// Has the sender of `fixture` take its receiver for gone, as a node does with every other one for
/// a moment after it was frozen. The receiver stays a member of the cluster, and the first probe of
/// it failed.
fn lose_the_receiver(fixture: &RestartingReceiver) {
    probe_receiver(fixture, 1, &HealthProbeAnswer::Failed);
    let sending = &fixture.sender.dispatcher.interconnect;
    sending.replace_live_nodes(&BTreeSet::from([sending.node_id().clone()]));
}

/// Has the sender of `fixture` hear from `run`, its receiver's run, again.
fn hear_from_the_receiver_again(fixture: &RestartingReceiver, run: &ReceiverRun) {
    let sending = &fixture.sender.dispatcher.interconnect;
    let receiver = run.transport.node_id();
    sending.replace_live_nodes(&BTreeSet::from([
        sending.node_id().clone(),
        receiver.clone(),
    ]));
    sending.register_outbound_target(
        receiver.clone(),
        NodeEndpoint::from(run.transport.local_addr()),
    );
}

/// How long a test looks at a delivery that must not end yet.
const A_WHILE: Duration = Duration::from_millis(100);

/// A node that was frozen lists every other node as gone until it hears from each again. By then a
/// forced swap may already end its relay owners. Such an owner keeps the batch whose receiver seems
/// gone, and hands it on once as soon as membership lists that receiver again.
#[nervix_primitives::test]
async fn a_leaving_owners_delivery_waits_for_a_receiver_that_seems_gone() {
    let (fixture, mut run) = RestartingReceiver::start(8).await;
    lose_the_receiver(&fixture);
    let (withdrawing, sender) = leaving_owner(&fixture);
    withdrawing.cancel();
    let delivery = spawn(sender.deliver());
    sleep(A_WHILE).await;
    assert!(
        !delivery.is_finished(),
        "the owner keeps the batch while its receiver may come back"
    );

    hear_from_the_receiver_again(&fixture, &run);
    assert_eq!(run.admit_next().await.sequence, 0);
    assert_admitted(delivery).await;
    assert!(run.received.try_recv().is_err(), "the batch arrives once");
    run.stop().await;
}

/// Two nodes that lost each other list each other again one after the other. The receiver holds the
/// grant of an owner that leaves this node back, because it does not list this node yet, and
/// meanwhile this node loses the receiver. No run was handed the batch, so the owner keeps it, and
/// the receiver gets it once when both nodes list each other again.
#[nervix_primitives::test]
async fn a_leaving_owner_keeps_a_batch_whose_receiver_seems_gone_before_it_granted_it() {
    let (fixture, mut run) = RestartingReceiver::start(8).await;
    run.lose_every_other_node();
    let (withdrawing, sender) = leaving_owner(&fixture);
    withdrawing.cancel();
    let delivery = spawn(sender.deliver());
    let sending = &fixture.sender.dispatcher.interconnect;
    wait_until(
        sending,
        "the receiver holds the grant of the batch back",
        |snapshot| snapshot.leased_streams[PoolClass::Relay.index()] == 1,
    )
    .await;
    sleep(A_WHILE).await;
    lose_the_receiver(&fixture);
    sleep(A_WHILE).await;
    assert!(
        !delivery.is_finished(),
        "the owner keeps a batch that never left it"
    );

    hear_from_the_receiver_again(&fixture, &run);
    run.hear_from(sending);
    assert_eq!(run.admit_next().await.sequence, 0);
    assert_admitted(delivery).await;
    assert!(run.received.try_recv().is_err(), "the batch arrives once");
    run.stop().await;
}

/// What tells an owner that leaves this node to wait no longer for a receiver that seems gone.
#[derive(Debug, Clone, Copy)]
enum WaitEnds {
    TheReceiverStaysSilent,
    TheReceiverIsNoMemberAnyMore,
    TheRouteEnds,
    ThisNodeStops,
}

/// An owner that leaves this node waits only for as long as the receiver that seems gone can be
/// expected back. Nothing of the batch was sent, so its position on the channel is free again.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_leaving_owner_gives_up_a_receiver_that_does_not_come_back(
    #[values(
        WaitEnds::TheReceiverStaysSilent,
        WaitEnds::TheReceiverIsNoMemberAnyMore,
        WaitEnds::TheRouteEnds,
        WaitEnds::ThisNodeStops
    )]
    wait_ends: WaitEnds,
) {
    let (fixture, run) = RestartingReceiver::start(8).await;
    run.stop().await;
    lose_the_receiver(&fixture);
    let (withdrawing, sender) = leaving_owner(&fixture);
    withdrawing.cancel();
    let target = sender.receiver.clone();
    let slot = sender.slot.clone();
    let delivery = spawn(sender.deliver());
    sleep(A_WHILE).await;
    assert!(
        !delivery.is_finished(),
        "the owner keeps the batch while its receiver may come back"
    );

    let given_up = match wait_ends {
        WaitEnds::TheReceiverStaysSilent => {
            // The record names a later run, whose probes all failed for that long.
            silence_receiver(&fixture, 2);
            RemoteDispatchError::ReceiverRouteWithdrawn { target }
        }
        WaitEnds::TheReceiverIsNoMemberAnyMore => {
            let cluster = &fixture.sender.dispatcher.cluster;
            cluster.follow_member_runs(&BTreeMap::new());
            RemoteDispatchError::ReceiverRouteWithdrawn { target }
        }
        WaitEnds::TheRouteEnds => {
            slot.cancellation().cancel();
            RemoteDispatchError::Unreached {
                target,
                sequence: 0,
            }
        }
        WaitEnds::ThisNodeStops => {
            fixture.runtime.close_local_intake();
            RemoteDispatchError::ReceiverLeftWhileStopping { target }
        }
    };
    let error = timeout(HANG_GUARD, delivery)
        .await
        .expect("the wait for the receiver ends")
        .expect("the delivery joins")
        .expect_err("the receiver admitted nothing");
    assert_eq!(*error.current_context(), given_up, "{error:?}");
    assert!(
        RemoteDispatchError::receiver_left(&error),
        "the outcome tells that the receiver had left: {error:?}"
    );
    assert_eq!(slot.next_delivery().sequence, 0);
}

/// Nobody else waits for a receiver that seems gone. An owner that stays goes on serving its
/// relay's other readers. A subscription takes what its node can be sent now, so the owner that
/// leaves doesn't hold a batch back for one either.
#[rstest::rstest]
#[case::an_owner_that_stays(
    false,
    RelayPayloadRoute::Routed(Box::new(nervix_interconnect::RoutedRelayBatch {
        first: RelayMessagePosition::new([1; 16], 0),
        readers: Vec::new(),
        sessions: nervix_interconnect::RoutedSessions::Served,
    }))
)]
#[case::a_subscription(
    true,
    RelayPayloadRoute::SubscriptionFanout(nervix_interconnect::SessionHandOver::Awaited)
)]
#[nervix_primitives::test]
async fn any_other_delivery_ends_with_a_receiver_that_seems_gone(
    #[case] owner_leaves: bool,
    #[case] route: RelayPayloadRoute,
) {
    let (fixture, run) = RestartingReceiver::start(8).await;
    lose_the_receiver(&fixture);
    let (withdrawing, sender) = leaving_owner(&fixture);
    if owner_leaves {
        withdrawing.cancel();
    }
    let target = sender.receiver.clone();
    let error = timeout(HANG_GUARD, RelaySender { route, ..sender }.deliver())
        .await
        .expect("nothing holds the delivery back")
        .expect_err("the receiver that seems gone gets nothing");
    assert_eq!(
        *error.current_context(),
        RemoteDispatchError::Unreached {
            target,
            sequence: 0,
        },
        "{error:?}"
    );
    assert!(RemoteDispatchError::receiver_left(&error), "{error:?}");
    run.stop().await;
}

/// A delivery of an owner that leaves this node may have reached its receiver, and only that
/// receiver can tell. Nothing waits for the end of the owner's routes, which stay open, so the
/// failed probe that ends the question for an owner failover replaced says too little here: a node
/// that was frozen fails its first one. The receiver's silence ends it. Then nothing tells what
/// became of a batch the receiver was handed, and none admitted one that no run was handed.
#[rstest::rstest]
#[case::a_batch_the_receiver_was_handed(RelayUndecidedRun::Addressed)]
#[case::a_batch_no_run_was_handed(RelayUndecidedRun::NoRun)]
#[nervix_primitives::test]
async fn a_leaving_owner_asks_what_became_of_a_delivery_until_its_receiver_stays_silent(
    #[case] undecided: RelayUndecidedRun,
) {
    let (fixture, run) = RestartingReceiver::start(8).await;
    let timing = RemoteAckTiming::default();
    let delivery = RelayDelivery {
        channel_incarnation: uuid::Uuid::now_v7().into_bytes(),
        sequence: 1,
    };
    // The receiver answers nothing more, and membership still lists it.
    run.stop().await;
    let (withdrawing, sender) = leaving_owner(&fixture);
    withdrawing.cancel();
    probe_receiver(&fixture, 1, &HealthProbeAnswer::Failed);
    let RelaySender {
        dispatcher,
        receiver,
        slot,
        ..
    } = &sender;
    let mut guard =
        dispatcher
            .interconnect
            .relay_cancellation_guard(receiver.clone(), delivery, timing);
    let settling = dispatcher.resolve_failed_relay_admission(
        FailedRelayAttempt {
            receiver,
            delivery,
            route: slot,
        },
        Report::new(RemoteDispatchError::BranchEvicted {
            target: receiver.clone(),
            sequence: delivery.sequence,
        }),
        &mut guard,
        timing,
        undecided,
    );
    tokio::pin!(settling);
    assert!(
        timeout(A_WHILE, &mut settling).await.is_err(),
        "one failed probe leaves the receiver time to answer"
    );

    // The record names a later run, whose probes all failed for the whole interval.
    silence_receiver(&fixture, 2);
    let resolution = timeout(HANG_GUARD, settling)
        .await
        .expect("the receiver's silence ends the settlement");
    let error = assert_unanswered(resolution, undecided, receiver, delivery.sequence);
    let withdrawn = RemoteDispatchError::ReceiverRouteWithdrawn {
        target: receiver.clone(),
    }
    .to_string();
    assert!(
        format!("{error:?}").contains(&withdrawn),
        "the outcome names the withdrawn receiver: {error:?}"
    );
}

/// Only what a relay owner sends is given up for a withdrawn receiver. The route of a producer's
/// delivery ends right after the swap withdraws the owner it names, and the delivery then goes to
/// its unit's next owner, so it must not end a moment before its route does.
#[nervix_primitives::test]
async fn a_withdrawn_owner_does_not_end_a_producers_delivery_before_its_route_ends() {
    use futures_util::FutureExt as _;

    let (fixture, run) = RestartingReceiver::start(8).await;
    run.stop().await;
    let (withdrawing, sender) = leaving_owner(&fixture);
    withdrawing.cancel();
    silence_receiver(&fixture, 1);
    let gives_up = |kind: RelayPayloadKind| {
        let channel = RelayDeliveryChannel::new(&sender.slot, None, sender.dispatcher.executor());
        sender
            .dispatcher
            .sender_gives_up(&sender.receiver, 0, kind, channel)
            .now_or_never()
            .is_some()
    };
    assert!(gives_up(RelayPayloadKind::Routed));
    assert!(gives_up(RelayPayloadKind::SubscriptionFanout));
    assert!(!gives_up(RelayPayloadKind::Ingress));
}
