//! The frames of a joint stream through the bounded wire codec.
//!
//! Layer: test harness.
//!
//! - **Owns.** Generated frames of both directions of a joint stream, and the properties that the
//!   bounded codec keeps each one whole and refuses damaged bytes with a typed failure that leaves
//!   no charge and no allocation behind.
//! - **Depends on.** The frames, the bounded codec, the executor and the damage the wire messages'
//!   properties apply.
//! - **Must not know.** What a request asks for, or which requests share a stream.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_arbitrary::Entropy;
use nervix_execution::{Charge, DataKind, Executor};

use super::{
    JointAnswer, JointAsk, JointRequestNumber, RelayAdmissionRequest, decode_rkyv_payload,
    encode_rkyv,
    properties::{MessageDamage, assert_same_branch_key, check_damaged, property_runtime},
};
use crate::{
    ControlEnvelope, PoolClass, RelayDelivery, RuntimeErrorEvent, StatePlacementEnvelope,
    request::{RemoteRequestFailure, RequestEnvelope},
};

fn assert_same_placement(actual: &StatePlacementEnvelope, expected: &StatePlacementEnvelope) {
    assert_eq!(actual.domain, expected.domain);
    assert_eq!(actual.state, expected.state);
    assert_eq!(actual.kind, expected.kind);
    assert_eq!(actual.identifier, expected.identifier);
    assert_eq!(actual.unit, expected.unit);
    assert_same_branch_key(&actual.branch_key, &expected.branch_key);
}

fn assert_same_joint_ask(actual: &JointAsk, expected: &JointAsk) {
    match (actual, expected) {
        (
            JointAsk::Control {
                number: actual_number,
                control: actual_control,
            },
            JointAsk::Control {
                number: expected_number,
                control: expected_control,
            },
        ) => {
            assert_eq!(actual_number, expected_number);
            match (actual_control, expected_control) {
                (ControlEnvelope::Terminate, ControlEnvelope::Terminate) => {}
                (
                    ControlEnvelope::StateReplicationAck(a),
                    ControlEnvelope::StateReplicationAck(b),
                ) => {
                    assert_same_placement(&a.placement, &b.placement);
                    assert_eq!(a.lineage, b.lineage);
                    assert_eq!(a.lsm, b.lsm);
                }
                (
                    ControlEnvelope::StateCheckpointAvailable(a),
                    ControlEnvelope::StateCheckpointAvailable(b),
                ) => {
                    assert_same_placement(&a.placement, &b.placement);
                    assert_eq!(a.checkpoint, b.checkpoint);
                }
                (
                    ControlEnvelope::BranchCheckpointsChanged(a),
                    ControlEnvelope::BranchCheckpointsChanged(b),
                ) => {
                    assert_same_placement(&a.lifecycle, &b.lifecycle);
                    assert_eq!(a.lifecycle_lsm, b.lifecycle_lsm);
                    assert_eq!(a.lifecycle_lineage, b.lifecycle_lineage);
                    assert_eq!(a.catalog, b.catalog);
                }
                (
                    ControlEnvelope::StateReplicaReadiness(a),
                    ControlEnvelope::StateReplicaReadiness(b),
                ) => {
                    assert_same_placement(&a.placement, &b.placement);
                    assert_eq!(a.readiness, b.readiness);
                    assert_eq!(a.incarnation, b.incarnation);
                    assert_eq!(a.counter, b.counter);
                }
                (ControlEnvelope::RuntimeErrorEvent(a), ControlEnvelope::RuntimeErrorEvent(b)) => {
                    assert_eq!(a, b);
                }
                (a, b) => panic!("control envelope variants differ: {a:?} != {b:?}"),
            }
        }
        (a, b) => assert_eq!(a, b),
    }
}

/// The bytes one case reads its frame from.
const CASE_BYTES: usize = 512;

/// The most bytes of one generated request or answer.
const PAYLOAD_BYTES: usize = 256;

/// The most bytes of one generated request name or failure text.
const TEXT_BYTES: usize = 32;

/// One frame of either direction, in the class its stream travels in.
#[derive(Debug, Clone)]
struct JointFrameCase {
    class: PoolClass,
    frame: JointFrame,
}

#[derive(Debug, Clone)]
enum JointFrame {
    Ask(JointAsk),
    Answer(JointAnswer),
}

impl JointFrameCase {
    fn draw(entropy: &mut Entropy<'_>) -> Self {
        let class = entropy.pick(PoolClass::ALL);
        let number = JointRequestNumber(entropy.boundary_biased(0..=u64::MAX));
        let frame = match entropy.byte() % 6 {
            0 => JointFrame::Ask(JointAsk::Request {
                number,
                request: RequestEnvelope {
                    class,
                    request: text(entropy),
                    payload: payload(entropy),
                },
            }),
            1 => JointFrame::Ask(JointAsk::Control {
                number,
                control: if entropy.flag() {
                    ControlEnvelope::Terminate
                } else {
                    ControlEnvelope::RuntimeErrorEvent(RuntimeErrorEvent {
                        message: text(entropy),
                        error: None,
                    })
                },
            }),
            2 => {
                let mut channel_incarnation = [0_u8; 16];
                for byte in &mut channel_incarnation {
                    *byte = entropy.byte();
                }
                JointFrame::Ask(JointAsk::RelayAdmission {
                    number,
                    cancel: entropy.flag(),
                    request: RelayAdmissionRequest {
                        sender_epoch: entropy.boundary_biased(0..=u64::MAX),
                        receiver_epoch: entropy.boundary_biased(0..=u64::MAX),
                        delivery: RelayDelivery {
                            channel_incarnation,
                            sequence: entropy.boundary_biased(0..=u64::MAX),
                        },
                        ack_timing: nervix_models::RemoteAckTiming::default(),
                    },
                })
            }
            3 => JointFrame::Ask(JointAsk::Withdrawn { number }),
            4 => JointFrame::Answer(JointAnswer {
                number,
                result: Ok(payload(entropy)),
            }),
            _ => JointFrame::Answer(JointAnswer {
                number,
                result: Err(failure(entropy)),
            }),
        };
        Self { class, frame }
    }
}

fn payload(entropy: &mut Entropy<'_>) -> Vec<u8> {
    let length = entropy.count(PAYLOAD_BYTES);
    (0..length).map(|_| entropy.byte()).collect()
}

fn text(entropy: &mut Entropy<'_>) -> String {
    let length = entropy.count(TEXT_BYTES);
    let bytes: Vec<u8> = (0..length).map(|_| entropy.byte()).collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Any reason a peer gives for a request it did not answer.
fn failure(entropy: &mut Entropy<'_>) -> RemoteRequestFailure {
    let class = entropy.pick(PoolClass::ALL);
    let other_class = entropy.pick(PoolClass::ALL);
    let size = entropy.boundary_biased(0..=u64::MAX);
    let bound = entropy.boundary_biased(0..=u64::MAX);
    let reason = text(entropy);
    entropy.pick([
        RemoteRequestFailure::HandlerNotRegistered,
        RemoteRequestFailure::InvalidPayload(reason.clone()),
        RemoteRequestFailure::ResponseEncode(reason),
        RemoteRequestFailure::WrongPoolClass {
            expected: class,
            actual: other_class,
        },
        RemoteRequestFailure::PayloadTooLarge {
            actual: size,
            limit: bound,
        },
        RemoteRequestFailure::MemoryBudgetExceeded {
            class,
            requested: size,
            capacity: bound,
        },
        RemoteRequestFailure::MemoryBudgetClosed { class },
        RemoteRequestFailure::ExecutionPoolClosed { class },
        RemoteRequestFailure::CoordinationIdentityMismatch,
        RemoteRequestFailure::PreconditionChanged,
    ])
}

/// Every frame of a joint stream reaches the other end whole through the codec, class budget and
/// limit both ends use: a request with its number, class, name and payload, the withdrawal of one,
/// and an answer with its payload or any failure. Nothing stays charged once it is dropped.
#[test]
fn bolero_joint_stream_frames_reach_the_other_end_whole() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let executor = Executor::default();
            let case = JointFrameCase::draw(&mut Entropy::new(input));
            let memory = case.class.charge();
            let limit = case.class.control_body_limit(&executor);
            runtime.block_on(async {
                match case.frame {
                    JointFrame::Ask(ask) => {
                        let encoded = encode_rkyv(&executor, memory, limit, ask.clone())
                            .await
                            .assured("a bounded frame encodes");
                        let frame = encoded.to_vec();
                        drop(encoded);
                        let decoded = decode_rkyv_payload::<JointAsk>(&executor, memory, frame)
                            .await
                            .assured("an encoded frame decodes");
                        assert_same_joint_ask(&decoded.into_value(), &ask);
                    }
                    JointFrame::Answer(answer) => {
                        let encoded = encode_rkyv(&executor, memory, limit, answer.clone())
                            .await
                            .assured("a bounded frame encodes");
                        let frame = encoded.to_vec();
                        drop(encoded);
                        let decoded = decode_rkyv_payload::<JointAnswer>(&executor, memory, frame)
                            .await
                            .assured("an encoded frame decodes");
                        assert_eq!(decoded.into_value(), answer);
                    }
                }
                let reserved = match memory {
                    Charge::Class(class) => executor.memory(class).reserved_bytes,
                    Charge::Data(_) => executor.data_memory().total_bytes,
                };
                assert_eq!(reserved, 0, "no charge outlives its frame");
            });
        });
}

/// Damaged frames of a joint stream, and arbitrary bytes, fail with the codec's typed decode failure
/// or decode to a frame that encodes and decodes back to itself, and leave no charge and no
/// allocation behind.
#[test]
fn bolero_damaged_joint_stream_frames_fail_typed_or_decode_to_a_frame() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let executor = Executor::default();
            let mut entropy = Entropy::new(input);
            // How the frame is damaged is read before the frame is generated.
            let damage = MessageDamage::draw(&mut entropy);
            let JointFrameCase { frame, .. } = JointFrameCase::draw(&mut entropy);
            runtime.block_on(async {
                let limit = executor.limits().relay_encoded_bytes.as_u64();
                match frame {
                    JointFrame::Ask(ask) => {
                        let valid = encode_rkyv(&executor, DataKind::Transfer.into(), limit, ask)
                            .await
                            .assured("a bounded frame encodes");
                        let damaged = damage.apply(valid.to_vec());
                        drop(valid);
                        let damaged = executor
                            .try_charge_owned(DataKind::Transfer, damaged)
                            .assured("a bounded frame fits Data");
                        check_damaged::<JointAsk>(&executor, damaged, |decoded, again| {
                            assert_same_joint_ask(again, decoded);
                        })
                        .await;
                    }
                    JointFrame::Answer(answer) => {
                        let valid =
                            encode_rkyv(&executor, DataKind::Transfer.into(), limit, answer)
                                .await
                                .assured("a bounded frame encodes");
                        let damaged = damage.apply(valid.to_vec());
                        drop(valid);
                        let damaged = executor
                            .try_charge_owned(DataKind::Transfer, damaged)
                            .assured("a bounded frame fits Data");
                        check_damaged::<JointAnswer>(&executor, damaged, |decoded, again| {
                            assert_eq!(again, decoded);
                        })
                        .await;
                    }
                }
                assert_eq!(
                    executor.data_memory().total_bytes,
                    0,
                    "no charge outlives its bytes"
                );
            });
        });
}
