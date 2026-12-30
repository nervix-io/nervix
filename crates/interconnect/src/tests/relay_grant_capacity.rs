//! Grant requests a receiver answers while its total has no room for them.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that a grant request a full Data has no room for waits for that
//!   room rather than being refused, that the delivery is granted once room returns, that a grant's
//!   charge covers everything its delivery needs, and that a delivery Data could never hold, at all
//!   or beside the parts its receiver sends, is asked for with fewer rows.
//! - **Depends on.** The authenticated interconnect test fixture, the wire codec and the executor
//!   snapshot.
//! - **Must not know.** What a relay payload carries or what the runtime does with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

#[nervix_primitives::test]
async fn receive_bound_refusal_creates_no_attempt_and_a_revised_claim_is_adopted() {
    let receive = PeerReceiveSettings::resolve(
        Some(ubyte::ByteUnit::Byte(8)),
        None,
        None,
        None,
        &nervix_execution::OperationLimits::default(),
    )
    .expect("positive bounded claim");
    let mut pair = connected_transports_with_options(TransportOptions {
        peer_receive: Some(receive),
        ..TransportOptions::default()
    })
    .await;
    let executor = Executor::default();
    let mut payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [91; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("domain"),
        relay: RelayName::parse("records").expect("relay"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: executor
            .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1; 16])
            .expect("body charge"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(RemoteAckRegistration {
            registrar: ClusterNodeIdentity::new(
                pair.node_a.clone(),
                ClusterNodeIncarnation::new(1),
            ),
            ack_id: 91,
        }),
    };
    let refusal = pair
        .transport_a
        .send(&pair.node_b, Envelope::RelayPayload(payload.clone()))
        .await
        .expect_err("the receiver cannot accept sixteen bytes");
    assert!(
        matches!(refusal.current_context(), TransportError::RelayBoundsRefused(bounds) if bounds.relay_batch_bytes.get() == 8)
    );
    assert!(matches!(
        pair.incoming_b.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    payload.batch_ipc = executor
        .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1; 8])
        .expect("smaller body charge");
    let mut record = nervix_models::NodeCapabilityRecord {
        operational: Default::default(),
        identity: ClusterNodeIdentity::new(pair.node_b.clone(), ClusterNodeIncarnation::new(1)),
        capabilities: nervix_models::NodeCapabilities {
            runtime: nervix_models::DataPlaneSettings::default().capabilities(),
            shutdown: nervix_models::ShutdownSettings::default().capabilities(),
            interconnect: crate::TransportSettings::default().capabilities(),
            dns: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                .node_capability_record()
                .capabilities
                .dns,
            node_database: nervix_arbitrary::Arbitrary::new(
                &[],
                nervix_arbitrary::Domain::Vocabulary,
            )
            .node_capability_record()
            .capabilities
            .node_database,
            consensus_database: nervix_arbitrary::Arbitrary::new(
                &[],
                nervix_arbitrary::Domain::Vocabulary,
            )
            .node_capability_record()
            .capabilities
            .consensus_database,
            consensus: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                .node_capability_record()
                .capabilities
                .consensus,
            engines: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                .node_engine_capabilities(),
            connector_host: nervix_arbitrary::Arbitrary::new(
                &[],
                nervix_arbitrary::Domain::Vocabulary,
            )
            .node_connector_host_capabilities(),
            membership: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                .node_membership_capabilities(),
            listeners: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                .listener_bounds(),
            cpu_count: None,
            cpu_permits: nervix_models::CpuPermitCapabilities {
                data_path: std::num::NonZeroU64::MIN,
                password: std::num::NonZeroU64::MIN,
                control: std::num::NonZeroU64::MIN,
            },
            data_memory: nervix_models::DataMemoryCapabilities {
                data: std::num::NonZeroU64::MIN,
                completion_extra: std::num::NonZeroU64::MIN,
                transfer_extra: std::num::NonZeroU64::MIN,
                emitting_extra: std::num::NonZeroU64::MIN,
                quiesce_extra: std::num::NonZeroU64::MIN,
            },
            memory_bytes: None,
            host_memory_bytes: None,
            database_volume_bytes: 1 << 40,
            receive: receive.bounds(),
        },
    };
    record.capabilities.receive.relay_batch_bytes = std::num::NonZeroU64::new(4).expect("positive");
    pair.transport_a
        .publish_peer_capabilities(&BTreeMap::from([(pair.node_b.clone(), record.clone())]));
    let refusal = pair
        .transport_a
        .send(&pair.node_b, Envelope::RelayPayload(payload.clone()))
        .await
        .expect_err("the committed four-byte claim governs this sender");
    assert!(
        matches!(refusal.current_context(), TransportError::RelayBoundsRefused(bounds) if bounds.relay_batch_bytes.get() == 4)
    );
    record.identity = ClusterNodeIdentity::new(pair.node_b.clone(), ClusterNodeIncarnation::new(2));
    record.capabilities.receive = receive.bounds();
    pair.transport_a
        .publish_peer_capabilities(&BTreeMap::from([(pair.node_b.clone(), record)]));
    pair.transport_a
        .send(&pair.node_b, Envelope::RelayPayload(payload))
        .await
        .expect("the raised committed bound admits the same unused delivery sequence");
    let received = timeout(Duration::from_secs(2), pair.incoming_b.recv())
        .await
        .expect("bounded receive")
        .expect("open intake");
    assert!(
        matches!(received.envelope, Envelope::RelayPayload(payload) if payload.batch_ipc.len() == 8)
    );
    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A receiver whose Data has no room left at all holds a grant request back until room
/// returns, rather than refusing it for capacity, and grants the delivery then.
#[nervix_primitives::test]
async fn a_grant_asked_while_the_relay_budget_is_full_waits_and_is_granted_once_room_returns() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [4; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(1, &node_a)),
    };
    let data = executor_b.data_memory();
    let room = data
        .limits
        .data
        .as_u64()
        .checked_sub(data.total_bytes)
        .expect("an idle receiver's total is within Data");
    let occupied = executor_b
        .try_reserve(nervix_execution::DataKind::Source, room)
        .expect("an idle receiver's Data takes all of its room");

    let sender = transport_a.clone();
    let sending = nervix_primitives::task::spawn(async move {
        sender.send(&node_b, Envelope::RelayPayload(payload)).await
    });
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "a receiver without any relay room holds the grant back instead of refusing it"
    );

    drop(occupied);
    sending
        .await
        .expect("the sending task is joined")
        .expect("the delivery is granted once the receiver has room");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A grant request larger than the relay room its receiver has left waits for the room it needs
/// together with its decoding, holding none of the class meanwhile, and the delivery is granted
/// once room returns. Every record's metadata and acknowledgement travel in the request, so a large
/// batch asks with a request well past the room the test leaves.
#[nervix_primitives::test]
async fn a_grant_request_larger_than_the_free_relay_room_waits_and_is_granted_once_room_returns() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let records = 4096;
    let ingested_at = Timestamp::from_unix_nanos(1_000);
    let payload = RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [5; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: vec![
            RemoteRuntimeRecordMetadata {
                ingested_at_low_watermark: ingested_at,
                ingested_at_high_watermark: ingested_at,
            };
            records
        ],
        acks: vec![None; records],
        admission: Some(registration(1, &node_a)),
    };
    // The request and its decoding need more than what is left.
    let left = 8 * 1024;
    let data = executor_b.data_memory();
    let room = data
        .limits
        .data
        .as_u64()
        .checked_sub(data.total_bytes)
        .expect("an idle receiver's total is within Data");
    let taken = room
        .checked_sub(left)
        .expect("an idle receiver's Data has more room than the test leaves");
    let occupied = executor_b
        .try_reserve(nervix_execution::DataKind::Transfer, taken)
        .expect("an idle receiver's Data takes the rest of its room");

    let sender = transport_a.clone();
    let sending = nervix_primitives::task::spawn(async move {
        sender.send(&node_b, Envelope::RelayPayload(payload)).await
    });
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "a receiver without room for the whole request holds the grant back instead of refusing it"
    );

    drop(occupied);
    sending
        .await
        .expect("the sending task is joined")
        .expect("the delivery is granted once the receiver has room");
    let received = timeout(Duration::from_secs(10), incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    let Envelope::RelayPayload(received) = received.envelope else {
        panic!("the granted delivery is the relay payload");
    };
    assert_eq!(
        received.metadata.len(),
        records,
        "the whole request arrived"
    );
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A grant whose receiver's total stays full for as long as its sender lets the receiver hold
/// it, the delivery's retry ceiling, is answered with the capacity refusal the delivery is held back
/// on, which both ends count, and the same delivery is granted once room returns.
#[nervix_primitives::test]
async fn a_grant_still_without_room_when_its_wait_ends_is_refused_for_capacity_and_granted_later() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let payload = RelayPayload {
        // The receiver may hold this delivery's grant for its retry ceiling, twenty-five alive
        // intervals: 200 milliseconds.
        ack_timing: nervix_models::RemoteAckTiming {
            remote_ack_alive_interval: Duration::from_millis(8),
            ..nervix_models::RemoteAckTiming::default()
        },
        decoded_bytes: 0,
        delivery: RelayDelivery {
            channel_incarnation: [7; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: Vec::new(),
        acks: Vec::new(),
        admission: Some(registration(1, &node_a)),
    };
    let data = executor_b.data_memory();
    let room = data
        .limits
        .data
        .as_u64()
        .checked_sub(data.total_bytes)
        .expect("an idle receiver's total is within Data");
    let occupied = executor_b
        .try_reserve(nervix_execution::DataKind::Source, room)
        .expect("an idle receiver's Data takes all of its room");
    let refused = |snapshot: TransportSnapshot, direction: ConnectionDirection| {
        snapshot.counters.relay_grant_refusals[direction.index()][RelayGrantRefusal::Memory.index()]
    };

    let error = transport_a
        .send(&node_b, Envelope::RelayPayload(payload.clone()))
        .await
        .expect_err("a grant still without room when its wait ends is answered for capacity");
    assert!(
        matches!(
            error.current_context(),
            TransportError::RelayGrantRefused(RelayGrantRefusal::Memory)
        ),
        "a grant held past its wait is a capacity refusal, not {error:?}"
    );
    assert!(RelayGrantRefusal::Memory.is_capacity());
    assert_eq!(
        refused(transport_b.snapshot(), ConnectionDirection::Inbound),
        1
    );
    assert_eq!(
        refused(transport_a.snapshot(), ConnectionDirection::Outbound),
        1
    );

    drop(occupied);
    transport_a
        .send(&node_b, Envelope::RelayPayload(payload))
        .await
        .expect("the same delivery is granted once the receiver has room");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    assert!(matches!(received.envelope, Envelope::RelayPayload(_)));
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A delivery of one body byte whose every row registers an acknowledgement, at the first position
/// of the channel `channel` names.
pub(super) fn registered_rows(
    channel: u8,
    rows: usize,
    decoded_bytes: u64,
    sender: &ClusterNodeName,
) -> RelayPayload {
    let ingested_at = Timestamp::from_unix_nanos(1_000);
    RelayPayload {
        ack_timing: nervix_models::RemoteAckTiming::default(),
        decoded_bytes,
        delivery: RelayDelivery {
            channel_incarnation: [channel; 16],
            sequence: 0,
        },
        route: crate::RelayPayloadRoute::Routed(crate::RelayMessagePosition::new([1; 16], 0)),
        domain: DomainName::parse("test").expect("test domain should be valid"),
        relay: RelayName::parse("relay").expect("test relay should be valid"),
        unit: nervix_models::Unit::SINGLE,
        branch: None,
        key: nervix_models::RemoteBranchKey::Unparametrized,
        batch_ipc: Executor::default()
            .try_charge_owned(nervix_execution::DataKind::Transfer, vec![1])
            .expect("the test relay body should fit its budget"),
        metadata: vec![
            RemoteRuntimeRecordMetadata {
                ingested_at_low_watermark: ingested_at,
                ingested_at_high_watermark: ingested_at,
            };
            rows
        ],
        acks: vec![Some(registration(2, sender)); rows],
        admission: Some(registration(1, sender)),
    }
}

/// An executor whose Data limit holds 512 KiB, more than two whole operations of 160 KiB.
pub(super) fn small_relay_executor() -> Executor {
    use nervix_execution::{DataLimits, ExecutionConfig, OperationLimits};

    let defaults = ExecutionConfig::default();
    Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ubyte::ByteUnit::Kibibyte(512),
            ..defaults.data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(64),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(64),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(32),
            ..defaults.limits
        },
        ..defaults
    })
    .expect("a Data limit of two whole operations is valid")
}

/// Two connected transports, the second of which receives deliveries within `executor_b`.
pub(super) async fn transports_receiving_within(executor_b: Executor) -> ConnectedTransports {
    let pair = bound_transports_with_options(TransportOptions::default()).await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
    let (transport_b, incoming_b) = Transport::bind(
        "127.0.0.1:0".parse().expect("test address should be valid"),
        localhost_identity("test-cluster", pair.node_b.clone()),
        pair._authority.issue("test-cluster", &pair.node_b),
        TransportOptions::default(),
        executor_b.clone(),
        test_resolver().await,
    )
    .await
    .expect("the receiving transport should bind");
    transport_b.replace_live_nodes(&BTreeSet::from([pair.node_a.clone(), pair.node_b.clone()]));
    pair.transport_a.register_outbound_target(
        pair.node_b.clone(),
        NodeEndpoint::new("localhost", transport_b.local_addr().port()),
    );
    ConnectedTransports {
        transport_b,
        executor_b,
        incoming_b,
        ..pair
    }
}

/// A grant takes the relay memory of its delivery's acknowledgement watches with everything else
/// the delivery needs, in one charge, before the body is asked for. A delivery that took it only
/// once it held its body would wait for memory behind the grants that wait for its own. The
/// application takes that part for the watches, which outlive the body.
#[nervix_primitives::test]
async fn a_grant_charges_the_acknowledgement_watches_of_the_rows_its_delivery_registers() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = connected_transports().await;
    let rows = 512;
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(registered_rows(8, rows, 4096, &node_a)),
        )
        .await
        .expect("an idle receiver grants the delivery");
    let received = timeout(Duration::from_secs(2), incoming_b.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    let limits = executor_b.limits();
    let operation = 1 + limits.relay_decoded_bytes.as_u64() + limits.relay_scratch_bytes.as_u64();
    let watches = 512 * 1024 + 4096;
    let reserved = || executor_b.data_memory().total_bytes;
    let held = reserved();
    assert!(
        held >= operation + watches,
        "a received delivery holds its {watches} bytes of watches beside its operation of \
         {operation} bytes, not {held} bytes in all"
    );
    let mut admission = received
        .relay_admission
        .expect("a received relay carries its admission");
    let ack_watches = admission
        .take_ack_watches()
        .expect("a delivery that registers rows carries the charge of their watches");
    assert!(
        admission.take_ack_watches().is_none(),
        "the watches are charged once"
    );
    drop(received.envelope);
    assert_eq!(
        reserved(),
        held - operation,
        "the body returned everything but the watches, the metadata and the watermark"
    );
    drop(ack_watches);
    assert_eq!(reserved(), held - operation - watches);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A delivery whose rows' acknowledgement watches the whole relay budget could never hold is
/// refused for the number of its rows, however little they decode into, and half of its rows take
/// the position the refused delivery left unused. Nothing is lost, and neither end counts a refusal
/// for capacity, on which the sender would ask for the same delivery again.
#[nervix_primitives::test]
async fn a_delivery_whose_rows_the_relay_budget_could_never_follow_at_once_is_asked_for_in_parts() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        mut incoming_b,
        ..
    } = transports_receiving_within(small_relay_executor()).await;

    assert_refused_for_its_rows(
        &transport_a,
        &node_b,
        registered_rows(9, 600, 1, &node_a),
        "a budget of 512 KiB never holds the watches of 600 rows",
    )
    .await;
    for (transport, direction) in [
        (&transport_b, ConnectionDirection::Inbound),
        (&transport_a, ConnectionDirection::Outbound),
    ] {
        let counted = transport.snapshot().counters.relay_grant_refusals[direction.index()];
        assert_eq!(counted[RelayGrantRefusal::RowDescriptions.index()], 1);
        assert_eq!(counted[RelayGrantRefusal::ReceiveBounds.index()], 0);
        assert_eq!(counted[RelayGrantRefusal::Memory.index()], 0);
    }

    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(registered_rows(9, 300, 1, &node_a)),
        )
        .await
        .expect("half of the rows fit the budget and take the unused position");
    assert_eq!(rows_received(&mut incoming_b).await, 300);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The rows of a batch a node sends in parts can come back to it, and it gives back what those
/// parts hold of its relay memory only once the rows are through. So a delivery that has no room
/// beside the parts is not held back until they are answered: it is asked for with fewer rows at
/// once, and as many as fit beside the parts are granted while all of them are still out. Without
/// the parts the same node takes all of the rows in one delivery.
#[nervix_primitives::test]
async fn a_delivery_with_no_room_beside_the_parts_its_receiver_sends_is_asked_for_in_parts() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = transports_receiving_within(small_relay_executor()).await;
    // The watches alone take 350 KiB of the 512, and decoding any delivery takes 96.
    let parts = parts_sent_by(&transport_b, &executor_b, 128 * 1024);
    assert_refused_for_its_rows(
        &transport_a,
        &node_b,
        registered_rows(10, 350, 1, &node_a),
        "the parts are out for as long as the delivery waits",
    )
    .await;
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(registered_rows(10, 175, 1, &node_a)),
        )
        .await
        .expect("half of the rows fit beside the parts");
    assert_eq!(rows_received(&mut incoming_b).await, 175);

    drop(parts);
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(RelayPayload {
                admission: Some(registration(3, &node_a)),
                ..registered_rows(11, 350, 1, &node_a)
            }),
        )
        .await
        .expect("without parts on their way the budget holds all of the rows");
    assert_eq!(rows_received(&mut incoming_b).await, 350);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Under the unified Data limit, a node sending a batch in parts also holds the unsent batch and
/// any retained graph state in Data beside `RelayPartsMemory`. When that combined occupancy leaves
/// room to decode a smaller delivery (even below one whole operation) but not the incoming batch,
/// the receiver asks for fewer rows instead of waiting on memory that only those returning rows can
/// free. Once no batch is in parts, the same non-parts occupancy causes ordinary waiting.
#[nervix_primitives::test]
async fn a_delivery_with_no_room_beside_parts_and_other_held_data_is_asked_for_in_parts() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = transports_receiving_within(small_relay_executor()).await;
    // Data is 512 KiB, decoding is 96 KiB, and one whole operation is 160 KiB.
    // Parts hold 64 KiB and other Data holds 296 KiB (360 KiB total), leaving 152 KiB free:
    // below one whole operation (160 KiB) yet above the decoding + watermark + single-watch floor.
    let parts = parts_sent_by(&transport_b, &executor_b, 64 * 1024);
    let other_held = executor_b
        .try_reserve(nervix_execution::DataKind::Source, 296 * 1024)
        .expect("Data holds the other batch beside the sent parts");
    assert_refused_for_its_rows(
        &transport_a,
        &node_b,
        registered_rows(12, 100, 1, &node_a),
        "100 rows need ~205 KiB and only 152 KiB remain free while parts are out",
    )
    .await;
    transport_a
        .send(
            &node_b,
            Envelope::RelayPayload(registered_rows(12, 40, 1, &node_a)),
        )
        .await
        .expect("a smaller delivery fits in the 152 KiB remaining beside parts and other Data");
    assert_eq!(rows_received(&mut incoming_b).await, 40);

    // Once no batch is in parts, the same other Data occupancy is ordinary backpressure and waits.
    drop(parts);
    let sender = transport_a.clone();
    let receiver = node_b.clone();
    let delivery = RelayPayload {
        admission: Some(registration(4, &node_a)),
        ..registered_rows(13, 220, 1, &node_a)
    };
    let sending = nervix_primitives::task::spawn(async move {
        sender
            .send(&receiver, Envelope::RelayPayload(delivery))
            .await
    });
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "without parts out, a delivery that fits Data waits for the other held memory"
    );

    drop(other_held);
    sending
        .await
        .expect("the sending task is joined")
        .expect("the delivery is granted once the other held memory returns");
    assert_eq!(rows_received(&mut incoming_b).await, 220);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// When the parts a node sends and other Data occupancy leave no room above the fixed floor needed
/// to decode even a single-row part, splitting cannot produce a fitting delivery, so the delivery
/// waits whole and is granted once room returns.
#[nervix_primitives::test]
async fn a_delivery_beside_parts_that_leave_no_room_to_decode_a_part_waits_whole() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        executor_b,
        mut incoming_b,
        ..
    } = transports_receiving_within(small_relay_executor()).await;
    // Decoding alone takes 96 KiB, and 420 KiB held leaves 92 KiB: no part can fit.
    let parts = parts_sent_by(&transport_b, &executor_b, 420 * 1024);
    let sender = transport_a.clone();
    let receiver = node_b.clone();
    let delivery = registered_rows(14, 100, 1, &node_a);
    let sending = nervix_primitives::task::spawn(async move {
        sender
            .send(&receiver, Envelope::RelayPayload(delivery))
            .await
    });
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "the delivery is held back when free Data cannot decode even a single-row part"
    );

    drop(parts);
    sending
        .await
        .expect("the sending task is joined")
        .expect("the delivery is granted once the parts are answered");
    assert_eq!(rows_received(&mut incoming_b).await, 100);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Asserts that `receiver` refuses `delivery` for the number of its rows, and does so before the
/// wait its sender allows ends. `reason` says why no wait helps.
async fn assert_refused_for_its_rows(
    sender: &Transport,
    receiver: &ClusterNodeName,
    delivery: RelayPayload,
    reason: &str,
) {
    let refused = timeout(
        nervix_models::RemoteAckTiming::default().retry_ceiling() / 2,
        sender.send(receiver, Envelope::RelayPayload(delivery)),
    )
    .await
    .unwrap_or_else(|_| panic!("the refusal takes no wait: {reason}"))
    .expect_err(reason);
    assert!(
        matches!(
            refused.current_context(),
            TransportError::RelayGrantRefused(RelayGrantRefusal::RowDescriptions)
        ),
        "the receiver asks for fewer rows, not {refused:?}"
    );
}

/// The rows of the next delivery `incoming` takes, which its receiver then lets go of.
async fn rows_received(incoming: &mut IncomingEnvelopes) -> usize {
    let received = timeout(Duration::from_secs(2), incoming.recv())
        .await
        .expect("the granted relay should enter the application queue")
        .expect("the application queue should remain open");
    let Envelope::RelayPayload(received) = received.envelope else {
        panic!("the granted delivery is the relay payload");
    };
    received.acks.len()
}

/// What `transport` holds of `executor`'s relay memory for a batch it sends in parts: `bytes`, until
/// the parts are answered.
struct SentParts {
    _memory: nervix_execution::Reservation,
    _counted: crate::RelayPartsHold,
}

fn parts_sent_by(transport: &Transport, executor: &Executor, bytes: u64) -> SentParts {
    SentParts {
        _memory: executor
            .try_reserve(nervix_execution::DataKind::Transfer, bytes)
            .expect("an idle transfer budget holds the parts"),
        _counted: transport.relay_parts_memory().hold(bytes),
    }
}
