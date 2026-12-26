//! One-way control frames that reach a node whose every data-path permit is held.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a small one-way control frame is decoded at once on such a node, and the wait
//!   of a frame larger than a cooperative unit for a data-path permit: what the frame holds while
//!   it waits, and how its exchange ends the wait.
//! - **Depends on.** The interconnect test fixture and the held-permits fixture.
//! - **Must not know.** Product runtime graphs or consensus behavior.
#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::answer_admission_tests::{HeldPermits, eventually};

/// A placement a replication frame names.
fn placement() -> StatePlacementEnvelope {
    StatePlacementEnvelope {
        domain: DomainName::parse("orders").expect("the fixture domain is valid"),
        state: RuntimeState::KafkaOffset,
        kind: ModelKind::Ingestor,
        identifier: ModelName::parse("source").expect("the fixture ingestor name is valid"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: nervix_models::RemoteBranchKey::Unparametrized,
    }
}

/// Connected transports whose sending side has registered the receiving node as its target.
async fn connected() -> ConnectedTransports {
    let transports = bound_transports_with_options(TransportOptions::default()).await;
    transports.transport_a.register_outbound_target(
        transports.node_b.clone(),
        NodeEndpoint::new("localhost", transports.transport_b.local_addr().port()),
    );
    transports
}

/// Send `frame` and wait until the receiving node delivers it to its application.
async fn deliver(transports: &mut ConnectedTransports, frame: &ControlEnvelope) {
    timeout(
        Duration::from_secs(10),
        transports
            .transport_a
            .send(&transports.node_b, Envelope::Control(frame.clone())),
    )
    .await
    .expect("the frame is sent before the test deadline")
    .expect("an idle receiver takes the frame");
    let received = timeout(Duration::from_secs(10), transports.incoming_b.recv())
        .await
        .expect("the frame reaches the application before the test deadline")
        .expect("the application queue stays open");
    let Envelope::Control(received) = received.envelope else {
        panic!("a one-way control frame arrives as a control envelope");
    };
    assert_eq!(received, *frame);
}

/// `frame`, small enough to decode in the poll that reads it, is taken in at once by a node whose
/// every data-path permit is held, and its decoding takes none of them.
async fn assert_taken_in_while_data_path_permits_are_held(frame: ControlEnvelope) {
    let mut transports = connected().await;
    // The first frame opens the pool class's connection, so the frame under test is the only
    // work that reaches the receiver.
    deliver(&mut transports, &frame).await;

    let executor_b = transports.executor_b.clone();
    let held = HeldPermits::hold(&executor_b, CpuSemaphore::DataPath).await;
    let admitted = executor_b.snapshot().data_path.admitted;
    deliver(&mut transports, &frame).await;
    let data_path = executor_b.snapshot().data_path;
    assert_eq!(
        data_path.admitted, admitted,
        "the frame took no data-path permit"
    );
    assert_eq!(
        data_path.waiting, 0,
        "the frame waits for no data-path permit"
    );

    held.release().await;
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// `frame`, larger than a cooperative unit and sent to a node whose every data-path permit is held,
/// waits for a permit to be decoded while it holds only its own charge: its body and the room its
/// decoding takes, in its pool class's memory class. The wait lasts as long as the exchange that
/// carries the frame. A sender that gives up resets the exchange, which ends the wait and returns
/// the charge while the permits are still held. A sender that waits has the frame taken in once a
/// permit frees, and the charge stays with the frame until the application drops it.
async fn assert_waits_while_its_exchange_lives(frame: ControlEnvelope) {
    for sender_gives_up in [false, true] {
        let mut transports = connected().await;
        // The first frame opens the pool class's connection, so the frame under test is the only
        // work that waits for a held permit.
        deliver(&mut transports, &frame).await;

        let class = frame.pool_class();
        let memory = class.memory_class();
        let executor_b = transports.executor_b.clone();
        let body = wire::encode_rkyv(
            &executor_b,
            memory,
            class.control_body_limit(&executor_b),
            wire::JointAsk::Control {
                number: wire::JointRequestNumber::FIRST,
                control: frame.clone(),
            },
        )
        .await
        .expect("a test frame fits its class's control body limit");
        let length = u64::try_from(body.len()).expect("a test frame's length fits u64");
        drop(body);
        assert!(
            length > nervix_execution::INLINE_JOB_BYTES,
            "the frame is larger than a cooperative unit, so its decoding takes a data-path permit"
        );
        let held = HeldPermits::hold(&executor_b, CpuSemaphore::DataPath).await;
        let reserved = executor_b.memory(memory).reserved_bytes;
        let charge = length
            .checked_mul(2)
            .expect("a test frame's body and decoding room fit u64");
        let waiting_charge = reserved
            .checked_add(charge)
            .expect("the receiver's charge while the frame waits fits u64");

        let sender = transports.transport_a.clone();
        let target = transports.node_b.clone();
        let sent = frame.clone();
        let sending = nervix_primitives::task::spawn(async move {
            sender.send(&target, Envelope::Control(sent)).await
        });
        eventually(
            &executor_b,
            "the frame waiting for a place with exactly its body and its decoding room",
            |executor| {
                executor.snapshot().data_path.waiting == 1
                    && executor.memory(memory).reserved_bytes == waiting_charge
            },
        )
        .await;

        if sender_gives_up {
            sending.abort();
            eventually(
                &executor_b,
                "the sender's reset ending the frame's wait and returning its charge",
                |executor| {
                    executor.snapshot().data_path.waiting == 0
                        && executor.memory(memory).reserved_bytes == reserved
                },
            )
            .await;
            held.release().await;
        } else {
            held.release().await;
            timeout(Duration::from_secs(10), sending)
                .await
                .expect("the frame is sent before the test deadline")
                .expect("the sending task is joined")
                .expect("the frame is taken in once a receiver's permit frees");
            let received = timeout(Duration::from_secs(10), transports.incoming_b.recv())
                .await
                .expect("the frame reaches the application before the test deadline")
                .expect("the application queue stays open");
            let Envelope::Control(control) = &received.envelope else {
                panic!("a one-way control frame arrives as a control envelope");
            };
            assert_eq!(*control, frame);
            drop(received);
            eventually(
                &executor_b,
                "the frame's charge returning once the application drops it",
                |executor| executor.memory(memory).reserved_bytes == reserved,
            )
            .await;
        }
        transports
            .transport_a
            .shutdown(crate::test_teardown_ceiling())
            .await;
        transports
            .transport_b
            .shutdown(crate::test_teardown_ceiling())
            .await;
    }
}

#[nervix_primitives::test]
async fn a_state_replication_ack_is_taken_in_while_its_receivers_data_path_permits_are_held() {
    assert_taken_in_while_data_path_permits_are_held(ControlEnvelope::StateReplicationAck(
        StateReplicationAck {
            lineage: nervix_models::CheckpointLineage::new(0),
            placement: placement(),
            lsm: 7,
        },
    ))
    .await;
}

#[nervix_primitives::test]
async fn a_checkpoint_announcement_is_taken_in_while_its_receivers_data_path_permits_are_held() {
    assert_taken_in_while_data_path_permits_are_held(ControlEnvelope::StateCheckpointAvailable(
        StateCheckpointAvailable {
            placement: placement(),
            checkpoint: crate::OfferedCheckpoint::Revision(nervix_models::CheckpointRevision::new(
                nervix_models::CheckpointLineage::new(0),
                7,
            )),
        },
    ))
    .await;
}

#[nervix_primitives::test]
async fn a_runtime_error_event_is_taken_in_while_its_receivers_data_path_permits_are_held() {
    assert_taken_in_while_data_path_permits_are_held(ControlEnvelope::RuntimeErrorEvent(
        RuntimeErrorEvent {
            message: "the source lost its connection".to_string(),
            error: None,
        },
    ))
    .await;
}

/// A runtime error event whose message is larger than a cooperative unit, though within the
/// management class's event limit, waits for a data-path permit on its receiver for as long as its
/// exchange lives.
#[nervix_primitives::test]
async fn a_large_runtime_error_event_waits_for_a_data_path_permit_while_its_exchange_lives() {
    assert_waits_while_its_exchange_lives(ControlEnvelope::RuntimeErrorEvent(RuntimeErrorEvent {
        message: "x".repeat(66 * 1024),
        error: None,
    }))
    .await;
}

#[nervix_primitives::test]
async fn a_terminate_frame_is_taken_in_while_its_receivers_data_path_permits_are_held() {
    assert_taken_in_while_data_path_permits_are_held(ControlEnvelope::Terminate).await;
}
