//! Relay admission and cancellation over the authenticated simulated transport.
//!
//! Layer: test harness outside the product layer order.
//!
//! - **Owns.** Relay retry, cancellation, restart fencing, and Arrow delivery assertions.
//! - **Depends on.** The transport fixture, production relay APIs, and Turmoil network faults.
//! - **Must not know.** Runtime graphs, persistent ACK stores, or connector behavior.

use nervix_interconnect::{
    RelayAdmissionDecision, RelayAdmissionStatus, RelayAsk, RelaySendProgress,
};
use nervix_models::{CoordinationIdentity, RemoteAckOutcome, RemoteAckResolution, Unit};
use nervix_primitives::{
    sync::atomic::{AtomicU8, AtomicUsize, Ordering},
    time::timeout,
};

use super::*;

#[derive(Clone, Copy, Debug)]
enum RelayCase {
    ResponseLostAfterAdmission,
    CancelBeforeGrant,
    CancelWhileReplyIsLost,
    CancelDuringReconnect,
}

impl RelayCase {
    fn name(self) -> &'static str {
        match self {
            Self::ResponseLostAfterAdmission => "relay response lost after admission",
            Self::CancelBeforeGrant => "relay cancellation before grant",
            Self::CancelWhileReplyIsLost => "relay cancellation while reply is lost",
            Self::CancelDuringReconnect => "relay cancellation during reconnect",
        }
    }

    fn plan(self) -> &'static str {
        match self {
            Self::ResponseLostAfterAdmission => {
                "drop the receiver's replies once it takes an Arrow relay and admits it, reconnect \
                 to the same receiver process, retry the relay and cancel it late"
            }
            Self::CancelBeforeGrant => {
                "fence the relay by cancelling it before it is sent, then send it; no fault on the \
                 link"
            }
            Self::CancelWhileReplyIsLost => {
                "drop the receiver's replies once it takes an Arrow relay, cancel while the reply \
                 is lost, reconnect and retry"
            }
            Self::CancelDuringReconnect => {
                "drop the receiver's replies once it takes an Arrow relay, cancel while \
                 reconnecting to the same receiver process, then retry"
            }
        }
    }

    /// The committed regression seeds.
    fn seeds(self) -> &'static [u64] {
        match self {
            Self::ResponseLostAfterAdmission => &[71],
            Self::CancelBeforeGrant => &[72],
            Self::CancelWhileReplyIsLost => &[73],
            Self::CancelDuringReconnect => &[74],
        }
    }

    fn delivery(self) -> RelayDelivery {
        let incarnation = match self {
            Self::ResponseLostAfterAdmission => 71,
            Self::CancelBeforeGrant => 72,
            Self::CancelWhileReplyIsLost => 73,
            Self::CancelDuringReconnect => 74,
        };
        RelayDelivery {
            channel_incarnation: [incarnation; 16],
            sequence: 0,
        }
    }

    fn ack_id(self) -> u64 {
        match self {
            Self::ResponseLostAfterAdmission => 71,
            Self::CancelBeforeGrant => 72,
            Self::CancelWhileReplyIsLost => 73,
            Self::CancelDuringReconnect => 74,
        }
    }
}

fn payload(case: RelayCase, sender: &Transport) -> RelayPayload {
    relay_payload(case.delivery(), case.ack_id(), sender)
}

/// Sends `payload` to `peer` as a delivery does, asking with the question it writes first.
async fn send_asking(
    sender: &Transport,
    peer: &ClusterNodeName,
    payload: RelayPayload,
    progress: &RelaySendProgress,
) -> Result<(), error_stack::Report<TransportError>> {
    let question = sender.relay_question_charged(&payload).await?;
    sender.send_relay(peer, payload, &question, progress).await
}

fn relay_payload(delivery: RelayDelivery, ack_id: u64, sender: &Transport) -> RelayPayload {
    let batch_ipc = Executor::default()
        .try_charge_owned(DataKind::Transfer, arrow_batch())
        .assured("the Arrow fixture fits the node's total");
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery,
        route: nervix_interconnect::RelayPayloadRoute::Ingress { installed_by: None },
        domain: DomainName::parse("simulated").assured("fixture domain is valid"),
        relay: RelayName::parse("records").assured("fixture relay is valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc,
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(fixture_registration(ack_id, sender)),
    }
}

/// The ask with which `sender` hands over the fixture batch of `delivery`.
async fn relay_ask(sender: &Transport, delivery: RelayDelivery, ack_id: u64) -> RelayAsk {
    sender
        .relay_ask(relay_payload(delivery, ack_id, sender))
        .await
        .assured("the fixture's request fits relay memory")
}

fn exercise_relay(case: RelayCase, run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let server_trace = run.trace();
    let client_trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (received_tx, received_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let received = received_tx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let (server, mut incoming) =
                        bind_with_incoming("server", credentials, seed).await;
                    let live = ["client", "server"]
                        .into_iter()
                        .map(|name| {
                            ClusterNodeName::parse(name).assured("fixture node name is valid")
                        })
                        .collect::<BTreeSet<_>>();
                    server.replace_live_nodes(&live);
                    ready.send_replace(true);
                    if !matches!(case, RelayCase::CancelBeforeGrant) {
                        let envelope =
                            nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                                .await
                                .assured(
                                    "the relay reaches the receiver before the simulated deadline",
                                )
                                .assured("the relay receiver remains open");
                        let Envelope::RelayPayload(ref body) = envelope.envelope else {
                            panic!("the relay channel carries a relay payload");
                        };
                        assert_eq!(body.delivery, case.delivery());
                        assert_eq!(
                            body.admission
                                .as_ref()
                                .assured("relay carries ACK registration")
                                .ack_id,
                            case.ack_id()
                        );
                        assert_eq!(decode_arrow(&body.batch_ipc), 3);
                        turmoil::partition_oneway("server", "client");
                        trace.record(
                            "server",
                            format!(
                                "{:?} Arrow body received; reply partitioned",
                                case.delivery()
                            ),
                        );
                        received.send_replace(true);
                        if matches!(case, RelayCase::ResponseLostAfterAdmission) {
                            assert_eq!(
                                envelope
                                    .relay_admission
                                    .assured("relay has admission token")
                                    .admit(),
                                RelayAdmissionDecision::Admitted
                            );
                            trace.record("server", "runtime admission committed");
                        } else {
                            let mut completion = done.clone();
                            wait_for(&mut completion).await;
                            assert_eq!(
                                envelope
                                    .relay_admission
                                    .assured("relay has admission token")
                                    .admit(),
                                RelayAdmissionDecision::Cancelled
                            );
                            trace.record("server", "cancellation fenced runtime admission");
                        }
                    }
                    wait_for(&mut done).await;
                    assert!(
                        incoming.try_recv().is_err(),
                        "a retained attempt enters the application queue only once"
                    );
                    server.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("two fixture hosts finish")
                });
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut ready = ready_rx.clone();
            let mut received = received_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let client = bind_with_incoming(
                        "client",
                        credentials,
                        seed.checked_add(1).assured("fixture seed fits"),
                    )
                    .await;
                    let (client, mut incoming) = client;
                    let peer =
                        ClusterNodeName::parse("server").assured("fixture node name is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        peer.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    let body = payload(case, &client);
                    if matches!(case, RelayCase::CancelBeforeGrant) {
                        assert_eq!(
                            client
                                .cancel_relay(
                                    &peer,
                                    case.delivery(),
                                    nervix_models::RemoteAckTiming::default()
                                )
                                .await
                                .assured("cancellation is acknowledged"),
                            RelayAdmissionStatus::Cancelled
                        );
                        trace.record("client", "cancellation fence established before grant");
                        let error = match client.send(&peer, Envelope::RelayPayload(body)).await {
                            Ok(()) => panic!("the fenced grant must be refused"),
                            Err(error) => error,
                        };
                        assert!(
                            matches!(error.current_context(), TransportError::RelayCancelled),
                            "{error:?}"
                        );
                        assert_eq!(
                            client
                                .relay_admission_status(
                                    &peer,
                                    case.delivery(),
                                    nervix_models::RemoteAckTiming::default()
                                )
                                .await
                                .assured("the cancellation fence remains known"),
                            RelayAdmissionStatus::Cancelled
                        );
                    } else {
                        let sending = client.clone();
                        let target = peer.clone();
                        let send_task = nervix_primitives::task::spawn(async move {
                            sending.send(&target, Envelope::RelayPayload(body)).await
                        });
                        wait_for(&mut received).await;
                        let cancellation = if matches!(case, RelayCase::CancelWhileReplyIsLost) {
                            let cancelling = client.clone();
                            let target = peer.clone();
                            trace.record(
                                "client",
                                "cancellation requested while body reply is pending",
                            );
                            Some(nervix_primitives::task::spawn(async move {
                                cancelling
                                    .cancel_relay(
                                        &target,
                                        case.delivery(),
                                        nervix_models::RemoteAckTiming::default(),
                                    )
                                    .await
                            }))
                        } else {
                            None
                        };
                        let first = send_task.await.assured("relay sender task joins");
                        let error = match first {
                            Ok(()) => panic!("the partition must hide the relay body response"),
                            Err(error) => error,
                        };
                        assert!(
                            matches!(
                                error.current_context(),
                                TransportError::Closed(_)
                                    | TransportError::Http2(_)
                                    | TransportError::Io(_)
                            ),
                            "{error:?}"
                        );
                        trace.record(
                            "client",
                            "body response lost after receiver took the attempt",
                        );
                        if let Some(cancellation) = cancellation {
                            let result = cancellation
                                .await
                                .assured("cancellation request task joins");
                            assert!(
                                result.is_err(),
                                "the partition hides the cancellation response"
                            );
                            trace.record(
                                "client",
                                "cancellation response lost with the body response",
                            );
                        }
                        turmoil::repair_oneway("server", "client");
                        client.replace_outbound_targets(&Default::default());
                        register_peer(&client, "server").await;
                        let cancellation = if matches!(case, RelayCase::CancelDuringReconnect) {
                            let cancelling = client.clone();
                            let target = peer.clone();
                            trace.record("client", "cancellation requested during reconnect");
                            Some(nervix_primitives::task::spawn(async move {
                                cancelling
                                    .cancel_relay(
                                        &target,
                                        case.delivery(),
                                        nervix_models::RemoteAckTiming::default(),
                                    )
                                    .await
                            }))
                        } else {
                            None
                        };
                        wait_for_connection(&client, &peer).await;
                        trace.record("client", "same receiver process reconnected");
                        let body = payload(case, &client);
                        if !matches!(case, RelayCase::ResponseLostAfterAdmission) {
                            if let Some(cancellation) = cancellation {
                                assert_eq!(
                                    cancellation
                                        .await
                                        .assured("reconnect cancellation task joins")
                                        .assured(
                                            "cancellation resolves through the reconnected \
                                             transport"
                                        ),
                                    RelayAdmissionStatus::Cancelled
                                );
                            }
                            assert_eq!(
                                client
                                    .relay_admission_status(
                                        &peer,
                                        case.delivery(),
                                        nervix_models::RemoteAckTiming::default()
                                    )
                                    .await
                                    .assured("fence status is known"),
                                RelayAdmissionStatus::Cancelled
                            );
                            let error = match client.send(&peer, Envelope::RelayPayload(body)).await
                            {
                                Ok(()) => panic!("the cancelled retry must be refused"),
                                Err(error) => error,
                            };
                            assert!(
                                matches!(error.current_context(), TransportError::RelayCancelled),
                                "{error:?}"
                            );
                            trace.record("client", "reconciled cancellation refused the retry");
                        } else {
                            client
                                .send(&peer, Envelope::RelayPayload(body))
                                .await
                                .assured("same-epoch retry reconciles admitted attempt");
                            let outcome =
                                nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                                    .await
                                    .assured("the semantic ACK arrives")
                                    .assured("sender queue remains open");
                            assert!(matches!(
                                outcome.envelope,
                                Envelope::Ack(RemoteAckResolution {
                                    registration: RemoteAckRegistration { ack_id: 71, .. },
                                    outcome: RemoteAckOutcome::Ack
                                })
                            ));
                            assert_eq!(
                                client
                                    .relay_admission_status(
                                        &peer,
                                        case.delivery(),
                                        nervix_models::RemoteAckTiming::default()
                                    )
                                    .await
                                    .assured("admission status is known"),
                                RelayAdmissionStatus::Admitted
                            );
                            assert_eq!(
                                client
                                    .cancel_relay(
                                        &peer,
                                        case.delivery(),
                                        nervix_models::RemoteAckTiming::default()
                                    )
                                    .await
                                    .assured("late cancellation returns the retained outcome"),
                                RelayAdmissionStatus::Admitted
                            );
                            trace.record(
                                "client",
                                "same-epoch retry and late cancellation returned admitted \
                                 identity and ACK",
                            );
                        }
                    }
                    done.send_replace(true);
                    client.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("two fixture hosts finish")
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            wait_for_count(&mut finished, 2).await;
            Ok(())
        });
    })
}

#[test]
fn relay_reconciliation_and_cancellation_survive_lost_replies() {
    for case in [
        RelayCase::ResponseLostAfterAdmission,
        RelayCase::CancelBeforeGrant,
        RelayCase::CancelWhileReplyIsLost,
        RelayCase::CancelDuringReconnect,
    ] {
        let scenario = Scenario {
            name: case.name(),
            fault_plan: case.plan(),
            seeds: case.seeds(),
        };
        scenario.check(fault_config, |run| exercise_relay(case, run));
    }
}

/// A relay sent to a receiver whose Data is full, on today's grant path: the receiver's grant
/// reserves the delivery as an arriving batch, which waits in line holding nothing while Data has no
/// room, and the delivery is admitted once the receiver's room returns.
fn exercise_receiver_at_data(run: ScenarioRun) -> Result<(), SimulationError> {
    const DELIVERY: RelayDelivery = RelayDelivery {
        channel_incarnation: [131; 16],
        sequence: 0,
    };
    const ACK_ID: u64 = 131;
    let seed = run.seed();
    let server_trace = run.trace();
    let client_trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let executor = Executor::default();
                    let waits = CapacityWaits::new();
                    // Every byte of Data is taken before the transport serves anything, so the
                    // grant finds no room for the delivery.
                    let filled = executor
                        .try_reserve(DataKind::Source, executor.data_limits().data.as_u64())
                        .assured("an idle receiver takes the whole of its Data");
                    let (server, mut incoming) = bind_with_incoming_on(
                        "server",
                        credentials,
                        seed,
                        TransportOptions::default(),
                        executor.reporting_waits_to(&waits),
                    )
                    .await;
                    let live = ["client", "server"]
                        .into_iter()
                        .map(|name| {
                            ClusterNodeName::parse(name).assured("fixture node name is valid")
                        })
                        .collect::<BTreeSet<_>>();
                    server.replace_live_nodes(&live);
                    ready.send_replace(true);
                    nervix_primitives::time::timeout(HOST_DEADLINE, waits.began())
                        .await
                        .assured("the grant waits for room in the receiver's Data");
                    assert_eq!(
                        executor.data_memory().waiting_of(DataKind::Arriving),
                        1,
                        "the grant waits as a batch arriving from another node"
                    );
                    assert!(
                        incoming.try_recv().is_err(),
                        "nothing is admitted while Data has no room for the delivery"
                    );
                    trace.record("server", "the grant waits for room in Data");
                    drop(filled);
                    trace.record("server", "the receiver's Data has room again");
                    let envelope = nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                        .await
                        .assured("the delivery reaches the receiver once its Data has room")
                        .assured("the relay receiver remains open");
                    let Envelope::RelayPayload(ref body) = envelope.envelope else {
                        panic!("the relay channel carries a relay payload");
                    };
                    assert_eq!(body.delivery, DELIVERY);
                    assert_eq!(decode_arrow(&body.batch_ipc), 3);
                    assert_eq!(
                        envelope
                            .relay_admission
                            .assured("relay has admission token")
                            .admit(),
                        RelayAdmissionDecision::Admitted
                    );
                    trace.record("server", "the delivery is admitted");
                    wait_for(&mut done).await;
                    assert_eq!(
                        executor.data_memory().refused,
                        0,
                        "the receiver refused nothing for want of room"
                    );
                    server.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("two fixture hosts finish")
                });
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut ready = ready_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let (client, _incoming) = bind_with_incoming(
                        "client",
                        credentials,
                        seed.checked_add(1).assured("fixture seed fits"),
                    )
                    .await;
                    let peer =
                        ClusterNodeName::parse("server").assured("fixture node name is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        peer.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;
                    let body = relay_payload(DELIVERY, ACK_ID, &client);
                    client
                        .send(&peer, Envelope::RelayPayload(body))
                        .await
                        .assured("the delivery is sent once the receiver has room for it");
                    trace.record("client", "the delivery the receiver held is sent");
                    done.send_replace(true);
                    client.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("two fixture hosts finish")
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            wait_for_count(&mut finished, 2).await;
            Ok(())
        });
    })
}

#[test]
fn a_relay_to_a_receiver_at_data_waits_and_is_admitted_once_room_returns() {
    let scenario = Scenario {
        name: "relay to a receiver at Data",
        fault_plan: "fill the receiver's Data before the relay is sent, release it once the grant \
                     waits for room; no fault on the link",
        seeds: &[131],
    };
    scenario.check(fault_config, exercise_receiver_at_data);
}

/// One partition's delivery of a partitioned relay: the unit it names, its own channel and its
/// acknowledgement registration.
#[derive(Clone, Copy, Debug)]
struct PartitionDelivery {
    unit: Unit,
    channel: u8,
    ack_id: u64,
}

impl PartitionDelivery {
    /// Partition 0, whose reply the scenario loses after admission, and partition 1, which is
    /// delivered on its own channel after the link is repaired.
    const LOST_REPLY: Self = Self {
        unit: Unit::partition(0),
        channel: 121,
        ack_id: 121,
    };
    const AFTER_REPAIR: Self = Self {
        unit: Unit::partition(1),
        channel: 122,
        ack_id: 122,
    };

    fn delivery(self) -> RelayDelivery {
        RelayDelivery {
            channel_incarnation: [self.channel; 16],
            sequence: 0,
        }
    }

    fn payload(self, sender: &Transport) -> RelayPayload {
        let mut payload = relay_payload(self.delivery(), self.ack_id, sender);
        payload.unit = self.unit;
        payload
    }
}

/// Two partitions of one relay deliver on their own channels: the receiver takes each payload
/// with the partition it names, a reply lost after one partition's admission is reconciled on the
/// reconnected link without a second enqueue, which resolves that partition's acknowledgement
/// once, and the other partition's delivery is admitted on its own channel.
fn exercise_partitioned_relay(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let server_trace = run.trace();
    let client_trace = run.trace();
    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(false);
    let (received_tx, received_rx) = watch::channel(false);
    let (admitted_tx, admitted_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    run.simulate(move |simulation| {
        let server_finished = finished_tx.clone();
        simulation.host("server", move || {
            let credentials = server_credentials.clone();
            let ready = ready_tx.clone();
            let received = received_tx.clone();
            let admitted = admitted_tx.clone();
            let mut done = done_rx.clone();
            let finished = server_finished.clone();
            let trace = server_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let (server, mut incoming) =
                        bind_with_incoming("server", credentials, seed).await;
                    let live = ["client", "server"]
                        .into_iter()
                        .map(|name| {
                            ClusterNodeName::parse(name).assured("fixture node name is valid")
                        })
                        .collect::<BTreeSet<_>>();
                    server.replace_live_nodes(&live);
                    ready.send_replace(true);

                    let first = nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                        .await
                        .assured("partition 0's relay reaches the receiver before the deadline")
                        .assured("the relay receiver remains open");
                    let Envelope::RelayPayload(ref body) = first.envelope else {
                        panic!("the relay channel carries a relay payload");
                    };
                    assert_eq!(body.unit, PartitionDelivery::LOST_REPLY.unit);
                    assert_eq!(body.delivery, PartitionDelivery::LOST_REPLY.delivery());
                    assert_eq!(decode_arrow(&body.batch_ipc), 3);
                    turmoil::partition_oneway("server", "client");
                    trace.record(
                        "server",
                        "partition 0 Arrow body received; reply partitioned",
                    );
                    assert_eq!(
                        first
                            .relay_admission
                            .assured("relay has admission token")
                            .admit(),
                        RelayAdmissionDecision::Admitted
                    );
                    trace.record("server", "partition 0 admitted");
                    received.send_replace(true);

                    let second = nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                        .await
                        .assured("partition 1's relay reaches the receiver before the deadline")
                        .assured("the relay receiver remains open");
                    let Envelope::RelayPayload(ref body) = second.envelope else {
                        panic!("the relay channel carries a relay payload");
                    };
                    assert_eq!(body.unit, PartitionDelivery::AFTER_REPAIR.unit);
                    assert_eq!(body.delivery, PartitionDelivery::AFTER_REPAIR.delivery());
                    assert_eq!(
                        second
                            .relay_admission
                            .assured("relay has admission token")
                            .admit(),
                        RelayAdmissionDecision::Admitted
                    );
                    trace.record("server", "partition 1 admitted on its own channel");
                    admitted.send_replace(true);

                    wait_for(&mut done).await;
                    assert!(
                        incoming.try_recv().is_err(),
                        "each partition's delivery enters the application queue once"
                    );
                    server.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("two fixture hosts finish")
                });
                result
            }
        });
        let client_finished = finished_tx.clone();
        simulation.host("client", move || {
            let credentials = client_credentials.clone();
            let mut ready = ready_rx.clone();
            let mut received = received_rx.clone();
            let mut admitted = admitted_rx.clone();
            let done = done_tx.clone();
            let finished = client_finished.clone();
            let trace = client_trace.clone();
            async move {
                let result = HostSupervisor::run(async move {
                    let (client, mut incoming) = bind_with_incoming(
                        "client",
                        credentials,
                        seed.checked_add(1).assured("fixture seed fits"),
                    )
                    .await;
                    let peer =
                        ClusterNodeName::parse("server").assured("fixture node name is valid");
                    client.replace_live_nodes(&BTreeSet::from([
                        client.node_id().clone(),
                        peer.clone(),
                    ]));
                    wait_for(&mut ready).await;
                    register_peer(&client, "server").await;

                    let sending = client.clone();
                    let target = peer.clone();
                    let first = PartitionDelivery::LOST_REPLY.payload(&client);
                    let send_task = nervix_primitives::task::spawn(async move {
                        sending.send(&target, Envelope::RelayPayload(first)).await
                    });
                    wait_for(&mut received).await;
                    let error = match send_task.await.assured("relay sender task joins") {
                        Ok(()) => panic!("the partition must hide partition 0's body response"),
                        Err(error) => error,
                    };
                    assert!(
                        matches!(
                            error.current_context(),
                            TransportError::Closed(_)
                                | TransportError::Http2(_)
                                | TransportError::Io(_)
                        ),
                        "{error:?}"
                    );
                    trace.record("client", "partition 0 body response lost after admission");

                    turmoil::repair_oneway("server", "client");
                    client.replace_outbound_targets(&Default::default());
                    register_peer(&client, "server").await;
                    wait_for_connection(&client, &peer).await;
                    trace.record("client", "same receiver process reconnected");

                    client
                        .send(
                            &peer,
                            Envelope::RelayPayload(PartitionDelivery::LOST_REPLY.payload(&client)),
                        )
                        .await
                        .assured("partition 0's same-epoch retry reconciles its admitted attempt");
                    client
                        .send(
                            &peer,
                            Envelope::RelayPayload(
                                PartitionDelivery::AFTER_REPAIR.payload(&client),
                            ),
                        )
                        .await
                        .assured("partition 1 is admitted on its own channel");

                    // The retry found partition 0 already admitted, so the sender resolved its
                    // acknowledgement registration itself. A first delivery's acknowledgement is
                    // the receiving runtime's to send, and this fixture runs none.
                    let outcome = nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                        .await
                        .assured("partition 0's semantic ACK arrives")
                        .assured("sender queue remains open");
                    let Envelope::Ack(RemoteAckResolution {
                        registration: RemoteAckRegistration { ack_id, .. },
                        outcome: RemoteAckOutcome::Ack,
                    }) = outcome.envelope
                    else {
                        panic!("only partition 0's ACK reaches the sender");
                    };
                    assert_eq!(ack_id, PartitionDelivery::LOST_REPLY.ack_id);
                    wait_for(&mut admitted).await;
                    for partition in [
                        PartitionDelivery::LOST_REPLY,
                        PartitionDelivery::AFTER_REPAIR,
                    ] {
                        assert_eq!(
                            client
                                .relay_admission_status(
                                    &peer,
                                    partition.delivery(),
                                    nervix_models::RemoteAckTiming::default()
                                )
                                .await
                                .assured("admission status is known"),
                            RelayAdmissionStatus::Admitted
                        );
                    }
                    trace.record(
                        "client",
                        "partition 0 acknowledged once and both partitions admitted on their own \
                         channels",
                    );
                    done.send_replace(true);
                    client.shutdown(super::teardown_ceiling()).await;
                    Ok::<(), io::Error>(())
                })
                .await;
                finished.send_modify(|count| {
                    *count = count.checked_add(1).assured("two fixture hosts finish")
                });
                result
            }
        });
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            wait_for_count(&mut finished, 2).await;
            Ok(())
        });
    })
}

#[test]
fn partitioned_relay_deliveries_keep_their_units_across_lost_replies_and_reconnect() {
    let scenario = Scenario {
        name: "partitioned relay deliveries across a lost reply",
        fault_plan: "deliver partition 0 of a relay, drop the receiver's replies once it admits \
                     it, reconnect to the same receiver process, retry partition 0 and deliver \
                     partition 1 on its own channel",
        seeds: &[121],
    };
    scenario.check(fault_config, exercise_partitioned_relay);
}

#[derive(Clone, Copy, Debug)]
enum RestartMilestone {
    BodyReceived,
    RuntimeAdmitted,
    RuntimeAdmittedWithDelayedReply,
}

impl RestartMilestone {
    fn name(self) -> &'static str {
        match self {
            Self::BodyReceived => "receiver restart after relay body receipt",
            Self::RuntimeAdmitted => "receiver restart after runtime admission",
            Self::RuntimeAdmittedWithDelayedReply => "receiver restart with delayed relay response",
        }
    }

    fn plan(self) -> &'static str {
        match self {
            Self::BodyReceived => {
                "drop the receiver's replies once it takes an Arrow relay body, crash and restart \
                 the receiver with a new process epoch, then send fresh work"
            }
            Self::RuntimeAdmitted => {
                "drop the receiver's replies once it admits an Arrow relay, crash and restart the \
                 receiver with a new process epoch, then send fresh work"
            }
            Self::RuntimeAdmittedWithDelayedReply => {
                "hold the receiver's replies once it admits an Arrow relay, crash the receiver, \
                 release the held reply, restart it with a new process epoch, then send fresh work"
            }
        }
    }

    /// The committed regression seeds.
    fn seeds(self) -> &'static [u64] {
        match self {
            Self::BodyReceived => &[81],
            Self::RuntimeAdmitted => &[83],
            // Seed 1036 found that a simulated crash tears a host's tasks down in an order set by
            // every Tokio task the process created before, so its two runs diverged until each
            // attempt ran in a fresh process.
            Self::RuntimeAdmittedWithDelayedReply => &[85, 1036],
        }
    }
}

fn restart_config(seed: u64) -> SimulationConfig {
    let mut scenario_config = config(seed);
    scenario_config.bounds.simulated_duration = Duration::from_secs(90);
    scenario_config
}

fn restarted_receiver_fences_unresolved_relay(
    milestone: RestartMilestone,
    run: ScenarioRun,
) -> Result<(), SimulationError> {
    const FIRST: RelayDelivery = RelayDelivery {
        channel_incarnation: [81; 16],
        sequence: 0,
    };
    const FRESH: RelayDelivery = RelayDelivery {
        channel_incarnation: [82; 16],
        sequence: 0,
    };

    let authority = Authority::new();
    let server_credentials = authority.issue("server");
    let client_credentials = authority.issue("client");
    let (ready_tx, ready_rx) = watch::channel(0_usize);
    let (fresh_tx, fresh_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    let epochs = StdArc::new(nervix_primitives::sync::blocking::Mutex::new(Vec::<
        CoordinationIdentity,
    >::new()));
    let incarnations = StdArc::new(AtomicUsize::new(0));
    let crash_phase = StdArc::new(AtomicU8::new(0));
    let seed = run.seed();
    let server_trace = run.trace();
    let client_trace = run.trace();
    let server_epochs = epochs.clone();
    let client_epochs = epochs.clone();
    let server_incarnations = incarnations.clone();
    let server_crash_phase = crash_phase.clone();
    let control_crash_phase = crash_phase.clone();
    let result = run.simulate_with_control(
        move |simulation| {
            let server_finished = finished_tx.clone();
            simulation.host("server", move || {
                let incarnation = server_incarnations.fetch_add(1, Ordering::SeqCst);
                let credentials = server_credentials.clone();
                let ready = ready_tx.clone();
                let mut fresh = fresh_rx.clone();
                let mut done = done_rx.clone();
                let finished = server_finished.clone();
                let epochs = server_epochs.clone();
                let crash_phase = server_crash_phase.clone();
                let trace = server_trace.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let process_seed = seed
                            .checked_add(
                                u64::try_from(incarnation).assured("two incarnations fit in u64"),
                            )
                            .assured("fixture seed fits");
                        let (server, mut incoming) =
                            bind_with_incoming("server", credentials, process_seed).await;
                        let identity = server
                            .next_coordination_identity()
                            .assured("fixture process can allocate its identity");
                        epochs.lock().push(identity);
                        let live = ["client", "server"]
                            .into_iter()
                            .map(|name| {
                                ClusterNodeName::parse(name).assured("fixture node name is valid")
                            })
                            .collect::<BTreeSet<_>>();
                        server.replace_live_nodes(&live);
                        ready.send_modify(|count| {
                            *count = count.checked_add(1).assured("two incarnations start")
                        });
                        if incarnation == 0 {
                            let envelope =
                                nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                                    .await
                                    .assured("the first relay reaches the receiver")
                                    .assured("the first receiver queue remains open");
                            let Envelope::RelayPayload(ref body) = envelope.envelope else {
                                panic!("the first receiver gets a relay body");
                            };
                            assert_eq!(body.delivery, FIRST);
                            assert_eq!(decode_arrow(&body.batch_ipc), 3);
                            if let RestartMilestone::RuntimeAdmittedWithDelayedReply = milestone {
                                turmoil::hold("server", "client");
                            } else {
                                turmoil::partition_oneway("server", "client");
                            }
                            if let RestartMilestone::RuntimeAdmitted
                            | RestartMilestone::RuntimeAdmittedWithDelayedReply = milestone
                            {
                                assert_eq!(
                                    envelope
                                        .relay_admission
                                        .assured("first relay has admission token")
                                        .admit(),
                                    RelayAdmissionDecision::Admitted
                                );
                                trace.record(
                                    "server",
                                    "first Arrow relay admitted; response hidden",
                                );
                            } else {
                                trace.record(
                                    "server",
                                    "first Arrow body received; admission pending",
                                );
                            }
                            crash_phase.store(1, Ordering::SeqCst);
                            std::future::pending::<()>().await;
                        }
                        assert_eq!(incarnation, 1, "only one receiver restart is scheduled");
                        wait_for(&mut fresh).await;
                        let envelope =
                            nervix_primitives::time::timeout(HOST_DEADLINE, incoming.recv())
                                .await
                                .assured("fresh relay reaches the restarted receiver")
                                .assured("restarted receiver queue remains open");
                        let Envelope::RelayPayload(ref body) = envelope.envelope else {
                            panic!("restarted receiver gets a relay body");
                        };
                        assert_eq!(body.delivery, FRESH, "stale relay was not replayed");
                        assert_eq!(decode_arrow(&body.batch_ipc), 3);
                        assert_eq!(
                            envelope
                                .relay_admission
                                .assured("fresh relay has admission token")
                                .admit(),
                            RelayAdmissionDecision::Admitted
                        );
                        trace.record("server", "fresh Arrow relay admitted after restart");
                        wait_for(&mut done).await;
                        assert!(
                            incoming.try_recv().is_err(),
                            "only the fresh relay was admitted"
                        );
                        server.shutdown(super::teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    if incarnation == 1 {
                        finished.send_modify(|count| {
                            *count = count.checked_add(1).assured("two hosts finish")
                        });
                    }
                    result
                }
            });
            let client_finished = finished_tx.clone();
            simulation.host("client", move || {
                let credentials = client_credentials.clone();
                let mut ready = ready_rx.clone();
                let fresh = fresh_tx.clone();
                let done = done_tx.clone();
                let finished = client_finished.clone();
                let epochs = client_epochs.clone();
                let trace = client_trace.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let (client, _incoming) = bind_with_incoming(
                            "client",
                            credentials,
                            seed.checked_add(2).assured("fixture seed fits"),
                        )
                        .await;
                        let peer =
                            ClusterNodeName::parse("server").assured("fixture node name is valid");
                        client.replace_live_nodes(&BTreeSet::from([
                            client.node_id().clone(),
                            peer.clone(),
                        ]));
                        wait_for_count(&mut ready, 1).await;
                        register_peer(&client, "server").await;
                        let progress = StdArc::new(RelaySendProgress::default());
                        let sending = client.clone();
                        let target = peer.clone();
                        let sending_progress = progress.clone();
                        let first = nervix_primitives::task::spawn(async move {
                            let payload = relay_payload(FIRST, 81, &sending);
                            send_asking(&sending, &target, payload, &sending_progress).await
                        });
                        wait_for_count(&mut ready, 2).await;
                        let first_outcome = first.await.assured("first relay task joins");
                        if let RestartMilestone::RuntimeAdmittedWithDelayedReply = milestone {
                            assert!(
                                first_outcome.is_ok(),
                                "the delayed reply confirms only historical body receipt"
                            );
                            trace.record(
                                "client",
                                "delayed reply confirmed historical body receipt",
                            );
                        } else {
                            assert!(first_outcome.is_err(), "crash hides the first response");
                        }
                        let ended = {
                            let identities = epochs.lock();
                            assert_eq!(identities.len(), 2);
                            assert_eq!(identities[0].coordinator(), identities[1].coordinator());
                            assert_ne!(
                                identities[0].process_epoch(),
                                identities[1].process_epoch()
                            );
                            identities[0].process_epoch()
                        };
                        assert_eq!(
                            progress.undecided_run(),
                            Some(ended),
                            "the run that took the body may have admitted it"
                        );
                        trace.record(
                            "client",
                            "same node restarted with a distinct process epoch",
                        );
                        client.replace_outbound_targets(&Default::default());
                        register_peer(&client, "server").await;
                        wait_for_connection(&client, &peer).await;
                        if let RestartMilestone::RuntimeAdmittedWithDelayedReply = milestone {
                            assert_eq!(
                                client
                                    .relay_admission_status(
                                        &peer,
                                        FIRST,
                                        nervix_models::RemoteAckTiming::default()
                                    )
                                    .await
                                    .assured("old admission resolves against the new epoch"),
                                RelayAdmissionStatus::Indeterminate
                            );
                        } else {
                            let payload = relay_payload(FIRST, 81, &client);
                            let error = match send_asking(&client, &peer, payload, &progress).await
                            {
                                Ok(()) => {
                                    panic!("the retained relay cannot cross the receiver epoch")
                                }
                                Err(error) => error,
                            };
                            assert!(
                                matches!(
                                    error.current_context(),
                                    TransportError::RelayIndeterminate
                                ),
                                "{error:?}"
                            );
                            assert_eq!(
                                progress.undecided_run(),
                                Some(ended),
                                "no later run decides the delivery"
                            );
                        }
                        trace.record("client", "retained relay returned indeterminate");
                        let continued = RelayDelivery {
                            sequence: 1,
                            ..FIRST
                        };
                        let unopened = RelaySendProgress::default();
                        let payload = relay_payload(continued, 83, &client);
                        let error = send_asking(&client, &peer, payload, &unopened)
                            .await
                            .expect_err("a new receiver cannot continue a channel it never opened");
                        assert!(
                            matches!(
                                error.current_context(),
                                TransportError::RelayGrantRefused(
                                    nervix_interconnect::RelayGrantRefusal::ChannelUnopened
                                )
                            ),
                            "the refusal proves no body was admitted: {error:?}"
                        );
                        assert_eq!(unopened.undecided_run(), None, "no body left the sender");
                        let timing = nervix_models::RemoteAckTiming::default();
                        assert_eq!(
                            client
                                .relay_admission_status(&peer, continued, timing)
                                .await
                                .assured("the new run answers about a channel it never opened"),
                            RelayAdmissionStatus::Indeterminate
                        );
                        assert_eq!(
                            client
                                .cancel_relay(&peer, continued, timing)
                                .await
                                .assured("the new run answers about a channel it never opened"),
                            RelayAdmissionStatus::Indeterminate
                        );
                        trace.record("client", "continued channel was definitely unadmitted");
                        fresh.send_replace(true);
                        client
                            .send(
                                &peer,
                                Envelope::RelayPayload(relay_payload(FRESH, 82, &client)),
                            )
                            .await
                            .assured("fresh relay reaches the restarted listener");
                        trace.record("client", "fresh relay body response received");
                        assert_eq!(
                            client
                                .relay_admission_status(
                                    &peer,
                                    FRESH,
                                    nervix_models::RemoteAckTiming::default()
                                )
                                .await
                                .assured("fresh admission status crosses the restarted transport"),
                            RelayAdmissionStatus::Admitted
                        );
                        trace.record("client", "fresh relay and authenticated status succeeded");
                        done.send_replace(true);
                        client.shutdown(super::teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    finished.send_modify(|count| {
                        *count = count.checked_add(1).assured("two hosts finish")
                    });
                    result
                }
            });
            simulation.client("observer", async move {
                let mut finished = finished_rx;
                nervix_primitives::time::timeout(Duration::from_secs(60), async {
                    while *finished.borrow() < 2 {
                        nervix_primitives::task::consume_budget().await;
                        finished
                            .changed()
                            .await
                            .assured("fixture hosts remain alive");
                    }
                })
                .await
                .assured("restart fixture hosts finish within the simulated deadline");
                Ok(())
            });
        },
        move |simulation| {
            if control_crash_phase
                .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                simulation.crash("server");
                if let RestartMilestone::RuntimeAdmittedWithDelayedReply = milestone {
                    simulation.release("server", "client");
                } else {
                    simulation.repair_oneway("server", "client");
                }
                simulation.bounce("server");
            }
        },
    );
    result?;
    assert_eq!(
        crash_phase.load(Ordering::SeqCst),
        2,
        "the receiver crashed and restarted exactly once"
    );
    Ok(())
}

#[test]
fn relay_restart_fences_unresolved_delivery_and_accepts_fresh_work() {
    for milestone in [
        RestartMilestone::BodyReceived,
        RestartMilestone::RuntimeAdmitted,
        RestartMilestone::RuntimeAdmittedWithDelayedReply,
    ] {
        let scenario = Scenario {
            name: milestone.name(),
            fault_plan: milestone.plan(),
            seeds: milestone.seeds(),
        };
        scenario.check(restart_config, |run| {
            restarted_receiver_fences_unresolved_relay(milestone, run)
        });
    }
}

#[test]
fn sender_retirement_reclaims_capacity_while_an_admitted_intake_is_retained() {
    const FIRST: RelayDelivery = RelayDelivery {
        channel_incarnation: [95; 16],
        sequence: 0,
    };
    const FRESH: RelayDelivery = RelayDelivery {
        channel_incarnation: [96; 16],
        sequence: 0,
    };
    Scenario {
        name: "sender replacement with a retained admitted intake",
        fault_plan: "remove the sender from live membership after admission; recreate its \
                     transport with a distinct process epoch and deliver Arrow rows through a \
                     one-item receiver while its first intake remains borrowed",
        seeds: &[95],
    }
    .check(config, |run| {
        let seed = run.seed();
        let trace = run.trace();
        let authority = Authority::new();
        let server_credentials = authority.issue("server");
        let client_credentials = authority.issue("client");
        let (ready_tx, ready_rx) = watch::channel(false);
        let (admitted_tx, admitted_rx) = watch::channel(false);
        let (departed_tx, departed_rx) = watch::channel(false);
        let (retired_tx, retired_rx) = watch::channel(false);
        let (fresh_tx, fresh_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);
        let (finished_tx, finished_rx) = watch::channel(0_usize);
        run.simulate(move |simulation| {
            let server_finished = finished_tx.clone();
            let server_trace = trace.clone();
            simulation.host("server", move || {
                let credentials = server_credentials.clone();
                let ready = ready_tx.clone();
                let admitted = admitted_tx.clone();
                let mut departed = departed_rx.clone();
                let retired = retired_tx.clone();
                let fresh = fresh_tx.clone();
                let mut done = done_rx.clone();
                let finished = server_finished.clone();
                let trace = server_trace.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let options = TransportOptions {
                            incoming_queue_capacity: 1,
                            ..TransportOptions::default()
                        };
                        let (server, mut incoming) =
                            bind_with_incoming_options("server", credentials, seed, options).await;
                        let live = BTreeSet::from([
                            server.node_id().clone(),
                            ClusterNodeName::parse("client").assured("the fixture client is valid"),
                        ]);
                        server.replace_live_nodes(&live);
                        ready.send_replace(true);
                        let first = timeout(HOST_DEADLINE, incoming.recv())
                            .await
                            .assured("the first frame arrives")
                            .assured("the receiver stays open");
                        let Envelope::RelayPayload(ref body) = first.envelope else {
                            panic!("the first intake carries Arrow rows");
                        };
                        assert_eq!(body.delivery, FIRST);
                        assert_eq!(decode_arrow(&body.batch_ipc), 3);
                        let first_registration = body
                            .admission
                            .clone()
                            .assured("the first intake has an identity");
                        let first_intake = first
                            .relay_admission
                            .as_ref()
                            .assured("the first body has an intake");
                        assert_eq!(first_intake.admit(), RelayAdmissionDecision::Admitted);
                        admitted.send_replace(true);
                        wait_for(&mut departed).await;
                        server.replace_live_nodes(&BTreeSet::from([server.node_id().clone()]));
                        assert_eq!(server.snapshot().relay_attempts, 0);
                        assert_eq!(first_intake.admit(), RelayAdmissionDecision::Admitted);
                        server.replace_live_nodes(&live);
                        trace.record(
                            "server",
                            "departed sender released one-item capacity while its intake remained \
                             admitted",
                        );
                        retired.send_replace(true);
                        let received = timeout(HOST_DEADLINE, incoming.recv())
                            .await
                            .assured("fresh work fits while the first intake is retained")
                            .assured("the replacement sender reaches the same receiver");
                        let Envelope::RelayPayload(ref body) = received.envelope else {
                            panic!("the replacement sender delivers Arrow rows");
                        };
                        assert_eq!(body.delivery, FRESH);
                        assert_eq!(decode_arrow(&body.batch_ipc), 3);
                        let registration = body
                            .admission
                            .as_ref()
                            .assured("the fresh intake has an identity");
                        assert_eq!(first_registration.ack_id, registration.ack_id);
                        assert_ne!(first_registration.registrar, registration.registrar);
                        assert_eq!(
                            received
                                .relay_admission
                                .as_ref()
                                .assured("fresh work has an intake")
                                .admit(),
                            RelayAdmissionDecision::Admitted
                        );
                        assert_eq!(first_intake.admit(), RelayAdmissionDecision::Admitted);
                        trace.record(
                            "server",
                            "three fresh rows admitted with an exact replacement process identity",
                        );
                        fresh.send_replace(true);
                        wait_for(&mut done).await;
                        server.shutdown(super::teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    finished.send_modify(|count| {
                        *count = count.checked_add(1).assured("two hosts finish")
                    });
                    result
                }
            });
            simulation.host("client", move || {
                let credentials = client_credentials.clone();
                let mut ready = ready_rx.clone();
                let mut admitted = admitted_rx.clone();
                let departed = departed_tx.clone();
                let mut retired = retired_rx.clone();
                let mut fresh = fresh_rx.clone();
                let done = done_tx.clone();
                let finished = finished_tx.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let client = bind(
                            "client",
                            credentials.clone(),
                            seed.checked_add(1).assured("fixture seed fits"),
                        )
                        .await;
                        let first_process = client
                            .next_coordination_identity()
                            .assured("the first transport can report its process identity");
                        wait_for(&mut ready).await;
                        register_peer(&client, "server").await;
                        let peer =
                            ClusterNodeName::parse("server").assured("the fixture server is valid");
                        client
                            .send(
                                &peer,
                                Envelope::RelayPayload(relay_payload(FIRST, 95, &client)),
                            )
                            .await
                            .assured("the first frame reaches the receiver");
                        wait_for(&mut admitted).await;
                        client.shutdown(super::teardown_ceiling()).await;
                        departed.send_replace(true);
                        wait_for(&mut retired).await;
                        let client = bind(
                            "client",
                            credentials,
                            seed.checked_add(2).assured("fixture seed fits"),
                        )
                        .await;
                        let fresh_process = client
                            .next_coordination_identity()
                            .assured("the fresh transport can report its process identity");
                        assert_eq!(first_process.coordinator(), fresh_process.coordinator());
                        assert_ne!(first_process.process_epoch(), fresh_process.process_epoch());
                        register_peer(&client, "server").await;
                        let mut fresh_payload = relay_payload(FRESH, 95, &client);
                        // The harness supplies runtime identities: this replacement is run two.
                        fresh_payload
                            .admission
                            .as_mut()
                            .assured("fresh work has an admission identity")
                            .registrar = ClusterNodeIdentity::new(
                            client.node_id().clone(),
                            ClusterNodeIncarnation::new(2),
                        );
                        client
                            .send(&peer, Envelope::RelayPayload(fresh_payload))
                            .await
                            .assured("the fresh process reaches the retained receiver");
                        wait_for(&mut fresh).await;
                        done.send_replace(true);
                        client.shutdown(super::teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    finished.send_modify(|count| {
                        *count = count.checked_add(1).assured("two hosts finish")
                    });
                    result
                }
            });
            simulation.client("observer", async move {
                wait_for_count(&mut finished_rx.clone(), 2).await;
                Ok(())
            });
        })
    });
}

/// How many acknowledgements the acknowledgement-stream scenario sends, and after how many the
/// receiver's packets to the sender are dropped.
const OWED_ACKNOWLEDGEMENTS: u64 = 6;
const ACKNOWLEDGEMENTS_BEFORE_LOSS: usize = 2;

/// The acknowledgements a node owes another travel on one ordered stream. Once the receiver took
/// the first two, every packet it sends the sender is dropped, so no receipt arrives, and then the
/// link is repaired. The sender opens its next stream and sends every acknowledgement the receiver
/// has not confirmed again, in order: the receiver takes each at least once, the first arrival of
/// each in the order it was sent, and every send completes once its acknowledgement is confirmed.
#[test]
fn unconfirmed_acknowledgements_go_again_in_order_on_the_next_stream() {
    Scenario {
        name: "acknowledgements whose receipts were lost go again in order",
        fault_plan: "send six acknowledgements on the acknowledgement stream; once the receiver \
                     took two, drop every packet it sends the sender, then repair the link; the \
                     sender sends every unconfirmed acknowledgement again on its next stream",
        seeds: &[117],
    }
    .check(fault_config, |run| {
        let seed = run.seed();
        let trace = run.trace();
        let authority = Authority::new();
        let server_credentials = authority.issue("server");
        let client_credentials = authority.issue("client");
        let (ready_tx, ready_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);
        let (finished_tx, finished_rx) = watch::channel(0_usize);
        run.simulate(move |simulation| {
            let server_finished = finished_tx.clone();
            let server_trace = trace.clone();
            simulation.host("server", move || {
                let credentials = server_credentials.clone();
                let ready = ready_tx.clone();
                let mut done = done_rx.clone();
                let finished = server_finished.clone();
                let trace = server_trace.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let (server, mut incoming) =
                            bind_with_incoming("server", credentials, seed).await;
                        server.replace_live_nodes(&BTreeSet::from([
                            server.node_id().clone(),
                            ClusterNodeName::parse("client").assured("the fixture client is valid"),
                        ]));
                        ready.send_replace(true);
                        let mut first_arrivals = Vec::new();
                        let mut arrivals = 0_usize;
                        while first_arrivals.len()
                            < usize::try_from(OWED_ACKNOWLEDGEMENTS)
                                .assured("six acknowledgements fit usize")
                        {
                            nervix_primitives::task::consume_budget().await;
                            let received = timeout(HOST_DEADLINE, incoming.recv())
                                .await
                                .assured("every acknowledgement arrives")
                                .assured("the receiver stays open");
                            let Envelope::Ack(ack) = received.envelope else {
                                panic!("the acknowledgement stream carries acknowledgements");
                            };
                            arrivals = arrivals
                                .checked_add(1)
                                .assured("the scenario takes few acknowledgements");
                            if !first_arrivals.contains(&ack.registration.ack_id) {
                                first_arrivals.push(ack.registration.ack_id);
                            }
                            if arrivals == ACKNOWLEDGEMENTS_BEFORE_LOSS {
                                turmoil::partition_oneway("server", "client");
                                trace.record(
                                    "server",
                                    "took two acknowledgements; its packets to the client are \
                                     dropped",
                                );
                                nervix_primitives::time::sleep(Duration::from_secs(2)).await;
                                turmoil::repair_oneway("server", "client");
                                trace.record("server", "the link to the client is repaired");
                            }
                        }
                        let sent = (1..=OWED_ACKNOWLEDGEMENTS).collect::<Vec<_>>();
                        assert_eq!(
                            first_arrivals, sent,
                            "each acknowledgement first arrives in the order it was sent"
                        );
                        trace.record(
                            "server",
                            "took every acknowledgement, each first in the order it was sent",
                        );
                        wait_for(&mut done).await;
                        server.shutdown(super::teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    finished.send_modify(|count| {
                        *count = count.checked_add(1).assured("two fixture hosts finish")
                    });
                    result
                }
            });
            let client_finished = finished_tx.clone();
            let client_trace = trace.clone();
            simulation.host("client", move || {
                let credentials = client_credentials.clone();
                let mut ready = ready_rx.clone();
                let done = done_tx.clone();
                let finished = client_finished.clone();
                let trace = client_trace.clone();
                async move {
                    let result = HostSupervisor::run(async move {
                        let (client, _incoming) = bind_with_incoming(
                            "client",
                            credentials,
                            seed.checked_add(1).assured("fixture seed fits"),
                        )
                        .await;
                        let peer =
                            ClusterNodeName::parse("server").assured("fixture node name is valid");
                        client.replace_live_nodes(&BTreeSet::from([
                            client.node_id().clone(),
                            peer.clone(),
                        ]));
                        wait_for(&mut ready).await;
                        register_peer(&client, "server").await;
                        let mut sends = Vec::new();
                        for ack_id in 1..=OWED_ACKNOWLEDGEMENTS {
                            nervix_primitives::task::consume_budget().await;
                            let sender = client.clone();
                            let peer = peer.clone();
                            let registration = RemoteAckRegistration {
                                ack_id,
                                registrar: ClusterNodeIdentity::new(
                                    peer.clone(),
                                    ClusterNodeIncarnation::new(1),
                                ),
                            };
                            sends.push(nervix_primitives::task::spawn(async move {
                                sender
                                    .send(
                                        &peer,
                                        Envelope::Ack(
                                            registration.resolution(RemoteAckOutcome::Ack),
                                        ),
                                    )
                                    .await
                            }));
                            // Each acknowledgement is owed before the next one is.
                            nervix_primitives::time::sleep(Duration::from_millis(1)).await;
                        }
                        for send in sends {
                            send.await.assured("the send task completes").assured(
                                "every acknowledgement is confirmed once the link returns",
                            );
                        }
                        trace.record("client", "every acknowledgement was confirmed");
                        done.send_replace(true);
                        client.shutdown(super::teardown_ceiling()).await;
                        Ok::<(), io::Error>(())
                    })
                    .await;
                    finished.send_modify(|count| {
                        *count = count.checked_add(1).assured("two fixture hosts finish")
                    });
                    result
                }
            });
            simulation.client("observer", async move {
                let mut finished = finished_rx;
                wait_for_count(&mut finished, 2).await;
                Ok(())
            });
        })
    });
}
