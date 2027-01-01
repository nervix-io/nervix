//! Typed stream envelopes, relay delivery and acknowledgements through the bounded wire codec.
//!
//! Layer: test harness.
//!
//! - **Owns.** Generated stream request envelopes, relay grant requests and replies, admission exchanges, acknowledgement
//!   resolutions and connection bindings with their prerequisite records and refusals, with every
//!   branch key, record metadata and registration they carry, and the properties that the bounded rkyv codec keeps each one whole and refuses
//!   damaged bytes with a typed failure that leaves no charge and no allocation behind.
//! - **Depends on.** The wire messages, the bounded codec, the executor and the vocabulary
//!   generators.
//! - **Must not know.** Runtime branches, Arrow decoding or the transport's connection lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::VecDeque, num::NonZeroUsize};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_execution::{ChargedBytes, Executor, MemoryClass};
use nervix_models::{
    AckMode, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName, ModelName,
    NodeRef, RelayName, RemoteAckOutcome, RemoteAckRegistration, RemoteAckResolution,
    RemoteRuntimeElementValue, RemoteRuntimeField, RemoteRuntimeRecordMetadata, RemoteRuntimeValue,
};
use nervix_primitives::sync::StdArc;
use rkyv::{rancor::Error as RkyvError, util::AlignedVec};
use strum::{EnumCount as _, IntoEnumIterator as _};

use super::{
    AcknowledgementReceipt, ConnectionAccepted, ConnectionAnswer, ConnectionHello, Decoded,
    RelayAdmissionRequest, RelayAdmissionResponse, RelayGrantDisposition, RelayGrantRequest,
    RelayGrantResponse, RelayMetadata, decode_aligned, decode_rkyv_within, encode_rkyv,
    validation_depth,
};
use crate::{
    PoolClass, RelayAdmissionStatus, RelayDelivery, RelayGrantRefusal, RelayMessagePosition,
    RelayPayload, RelayPayloadBranch, RelayPayloadRoute, RelayRowsOrigin, RoutedReader,
    RoutedRelayBatch, RoutedSessions, SessionHandOver, TransportError,
};

/// Decode `bytes` as a receiver does: within room for the decoded value as large as the body,
/// taken beside the charge the body already holds.
async fn decode_rkyv<T>(
    executor: &Executor,
    class: impl Into<nervix_execution::Charge>,
    bytes: ChargedBytes,
) -> Result<Decoded<T>, error_stack::Report<TransportError>>
where
    T: rkyv::Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    let length = u64::try_from(bytes.len()).assured("a bounded fixture's length fits u64");
    let decoding = executor
        .reserve(class, length)
        .await
        .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
    decode_rkyv_within(executor, bytes, decoding).await
}

/// The bytes one case reads its messages from.
const CASE_BYTES: usize = 2048;

/// The most rows one generated relay payload describes.
const ROWS: usize = 6;

/// The most readers one generated routed payload names.
const READERS: usize = 3;

/// The most fields one generated branch key holds.
const KEY_FIELDS: usize = 3;

/// How deeply generated branch key values nest.
const VALUE_DEPTH: u8 = 2;

/// The most elements one generated branch key list holds.
const ELEMENTS: usize = 3;

/// The most bytes of one generated relay body.
const BODY_BYTES: usize = 64;

#[nervix_primitives::test]
async fn every_relay_grant_refusal_round_trips_through_the_bounded_codec() {
    let executor = Executor::default();
    for refusal in RelayGrantRefusal::iter() {
        nervix_primitives::task::consume_budget().await;
        let response = RelayGrantResponse {
            receiver_epoch: 41,
            disposition: RelayGrantDisposition::Refused(refusal),
        };
        let bytes = encode_rkyv(
            &executor,
            MemoryClass::Management.into(),
            4096,
            response.clone(),
        )
        .await
        .assured("a bounded grant refusal encodes");
        let decoded = decode_rkyv::<RelayGrantResponse>(&executor, MemoryClass::Management, bytes)
            .await
            .assured("a bounded grant refusal decodes");
        assert_eq!(decoded.into_value(), response);
        assert_eq!(executor.snapshot().management_memory.reserved_bytes, 0);
    }
}

/// A stream request's envelope copies the payload it nests, and its caller gives the payload's own
/// charge back first. A full class then holds the envelope's encoding back while the caller holds
/// nothing of it, and the encoding completes once room frees.
#[nervix_primitives::test]
async fn a_stream_request_envelope_waits_for_room_while_its_caller_holds_nothing() {
    use futures_util::FutureExt as _;

    let executor = Executor::default();
    let capacity = executor.memory(MemoryClass::Commands).capacity_bytes;
    let held = executor
        .try_reserve(MemoryClass::Commands, capacity - 1024)
        .assured("the fixture leaves less room than the encoding's first charge");
    let request = crate::request::StreamRequestEnvelope {
        receive: crate::PeerReceiveSettings::default().bounds(),
        request: crate::request::RequestEnvelope {
            class: PoolClass::Bulk,
            request: "test_snapshot".to_owned(),
            payload: vec![7; 4096],
        },
    };
    let mut encoding = Box::pin(super::encode_stream_request(&executor, request.clone()));
    assert!(
        encoding.as_mut().now_or_never().is_none(),
        "a full class holds the envelope's encoding back instead of refusing it"
    );
    drop(held);
    let encoded = encoding
        .await
        .assured("the envelope encodes once its class has room");
    let (decoded, charge) = decode_rkyv::<crate::request::StreamRequestEnvelope>(
        &executor,
        MemoryClass::Commands,
        encoded,
    )
    .await
    .assured("the encoded envelope decodes")
    .into_parts();
    assert_eq!(decoded, request);
    drop(decoded);
    drop(charge);
    assert_eq!(executor.memory(MemoryClass::Commands).reserved_bytes, 0);
}

/// The complete current envelope reaches the receiver through the stream's production encoding
/// boundary, and retains only the output allocation once encoding completes.
#[test]
fn bolero_bulk_request_envelopes_preserve_payload_and_release_charges() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(64)
        .with_max_len(4096)
        .for_each(|input| {
            let executor = Executor::default();
            let request = crate::request::StreamRequestEnvelope {
                receive: Arbitrary::new(input, Domain::Vocabulary)
                    .node_capability_record()
                    .capabilities
                    .receive,
                request: crate::request::RequestEnvelope {
                    class: PoolClass::Bulk,
                    request: "snapshot".to_owned(),
                    payload: input.to_vec(),
                },
            };
            let payload_bytes = u64::try_from(request.request.payload.len())
                .assured("the bounded property input fits the byte budget");
            let charge = executor
                .try_reserve(MemoryClass::Commands, payload_bytes)
                .assured("the bounded payload fits the untouched class");
            runtime.block_on(async {
                // The caller gives the payload's charge back before the envelope's encoding.
                drop(charge);
                let encoded = super::encode_stream_request(&executor, request.clone())
                    .await
                    .assured("the bounded envelope encodes");
                assert_eq!(
                    executor.memory(MemoryClass::Commands).reserved_bytes,
                    u64::try_from(encoded.len()).assured("the bounded envelope length fits"),
                    "the encoded envelope keeps only its own charge"
                );
                let (decoded, charge) = decode_rkyv::<crate::request::StreamRequestEnvelope>(
                    &executor,
                    MemoryClass::Commands,
                    encoded,
                )
                .await
                .assured("the current envelope decodes")
                .into_parts();
                assert_eq!(decoded, request);
                drop(decoded);
                drop(charge);
                assert_eq!(executor.memory(MemoryClass::Commands).reserved_bytes, 0);
            });
        });
}

pub(super) fn property_runtime() -> nervix_primitives::runtime::Runtime {
    nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the property runtime opens")
}

/// A branch key value as a peer compares it: every float by its bits, so a signed zero and every
/// NaN payload are told apart.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ExactValue {
    U8(u8),
    I8(i8),
    U16(u16),
    I16(i16),
    U32(u32),
    I32(i32),
    U64(u64),
    I64(i64),
    Bool(bool),
    String(String),
    Datetime(String),
    Duration(i64),
    Decimal(nervix_models::RemoteDecimal),
    F32(u32),
    F64(u64),
    Array(Vec<ExactValue>),
    Vec(Vec<ExactValue>),
}

impl ExactValue {
    fn of(value: &RemoteRuntimeValue) -> Self {
        match value {
            RemoteRuntimeValue::U8(v) => Self::U8(*v),
            RemoteRuntimeValue::I8(v) => Self::I8(*v),
            RemoteRuntimeValue::U16(v) => Self::U16(*v),
            RemoteRuntimeValue::I16(v) => Self::I16(*v),
            RemoteRuntimeValue::U32(v) => Self::U32(*v),
            RemoteRuntimeValue::I32(v) => Self::I32(*v),
            RemoteRuntimeValue::U64(v) => Self::U64(*v),
            RemoteRuntimeValue::I64(v) => Self::I64(*v),
            RemoteRuntimeValue::Bool(v) => Self::Bool(*v),
            RemoteRuntimeValue::String(v) => Self::String(v.clone()),
            RemoteRuntimeValue::Datetime(v) => Self::Datetime(v.clone()),
            RemoteRuntimeValue::Duration(v) => Self::Duration(*v),
            RemoteRuntimeValue::Decimal(v) => Self::Decimal(**v),
            RemoteRuntimeValue::F32(v) => Self::F32(v.to_bits()),
            RemoteRuntimeValue::F64(v) => Self::F64(v.to_bits()),
            RemoteRuntimeValue::Array(values) => {
                Self::Array(values.iter().map(Self::of_element).collect())
            }
            RemoteRuntimeValue::Vec(values) => {
                Self::Vec(values.iter().map(Self::of_element).collect())
            }
        }
    }

    fn of_element(value: &RemoteRuntimeElementValue) -> Self {
        match value {
            RemoteRuntimeElementValue::U8(v) => Self::U8(*v),
            RemoteRuntimeElementValue::I8(v) => Self::I8(*v),
            RemoteRuntimeElementValue::U16(v) => Self::U16(*v),
            RemoteRuntimeElementValue::I16(v) => Self::I16(*v),
            RemoteRuntimeElementValue::U32(v) => Self::U32(*v),
            RemoteRuntimeElementValue::I32(v) => Self::I32(*v),
            RemoteRuntimeElementValue::U64(v) => Self::U64(*v),
            RemoteRuntimeElementValue::I64(v) => Self::I64(*v),
            RemoteRuntimeElementValue::Bool(v) => Self::Bool(*v),
            RemoteRuntimeElementValue::String(v) => Self::String(v.clone()),
            RemoteRuntimeElementValue::Datetime(v) => Self::Datetime(v.clone()),
            RemoteRuntimeElementValue::Duration(v) => Self::Duration(*v),
            RemoteRuntimeElementValue::Decimal(v) => Self::Decimal(**v),
            RemoteRuntimeElementValue::F32(v) => Self::F32(v.to_bits()),
            RemoteRuntimeElementValue::F64(v) => Self::F64(v.to_bits()),
            RemoteRuntimeElementValue::Array(values) => {
                Self::Array(values.iter().map(Self::of_element).collect())
            }
            RemoteRuntimeElementValue::Vec(values) => {
                Self::Vec(values.iter().map(Self::of_element).collect())
            }
        }
    }

    fn key(
        key: &nervix_models::RemoteBranchKey,
    ) -> nervix_models::BranchKeyFields<(String, ExactValue)> {
        key.clone()
            .map_fields(|field| (field.name, Self::of(&field.value)))
    }
}

/// Asserts that two remote branch keys match field by field, including float bit patterns.
pub(super) fn assert_same_branch_key(
    actual: &nervix_models::RemoteBranchKey,
    expected: &nervix_models::RemoteBranchKey,
) {
    assert_eq!(
        ExactValue::key(actual),
        ExactValue::key(expected),
        "the branch key is kept to the bit"
    );
}

/// Asserts that `actual` is `expected` field by field, the branch key by its exact values.
fn assert_same_metadata(actual: &RelayMetadata, expected: &RelayMetadata) {
    assert_eq!(
        actual.ack_timing, expected.ack_timing,
        "the complete captured timing group is kept"
    );
    assert_eq!(
        actual.decoded_bytes, expected.decoded_bytes,
        "the decoded byte measure is kept"
    );
    assert_eq!(
        actual.route, expected.route,
        "what the receiver does with the payload is kept"
    );
    assert_eq!(actual.domain, expected.domain, "the domain is kept");
    assert_eq!(actual.relay, expected.relay, "the relay is kept");
    assert_eq!(
        actual.unit, expected.unit,
        "the concrete relay unit is kept"
    );
    assert_eq!(
        actual.branch, expected.branch,
        "the lifetime and the origin of the rows are kept"
    );
    assert_eq!(
        ExactValue::key(&actual.key),
        ExactValue::key(&expected.key),
        "the branch key is kept to the bit"
    );
    assert_eq!(
        actual.metadata, expected.metadata,
        "every row's watermarks are kept"
    );
    assert_eq!(
        actual.acks, expected.acks,
        "every row's registration is kept"
    );
    assert_eq!(
        actual.admission, expected.admission,
        "the admission is kept"
    );
}

fn assert_same_payload(actual: &RelayPayload, expected: &RelayPayload) {
    assert_eq!(
        actual.delivery, expected.delivery,
        "the delivery position is kept"
    );
    assert_same_metadata(
        &RelayMetadata::from(actual.clone()),
        &RelayMetadata::from(expected.clone()),
    );
    assert_eq!(
        actual.batch_ipc, expected.batch_ipc,
        "the body bytes are kept"
    );
}

/// Generated wire messages of one case.
struct WireCase {
    payload: RelayPayload,
    sender_epoch: u64,
    receiver_epoch: u64,
    disposition: RelayGrantDisposition,
    status: RelayAdmissionStatus,
    resolution: RemoteAckResolution,
    receipt: AcknowledgementReceipt,
    hello: ConnectionHello,
    answer: ConnectionAnswer,
}

impl WireCase {
    fn new(arbitrary: &mut Arbitrary<'_>, executor: &Executor) -> Self {
        // What selects each message's variant is read first. An ordinary run hands a property at
        // most 64 bytes, and a choice read after they run out takes its first option, which would
        // leave nearly every case with the first disposition, status and outcome and no branch
        // key.
        let disposition_choice = arbitrary.entropy().byte() % 10;
        let refusal_choice = arbitrary.entropy().byte();
        let status_choice = arbitrary.entropy().byte() % 10;
        let outcome_choice = arbitrary.entropy().byte() % 6;
        let answer_accepts = arbitrary.entropy().flag();
        let route = arbitrary.entropy().pick([
            GeneratedRoute::Ingress,
            GeneratedRoute::Routed(RoutedSessions::ReadAlong),
            GeneratedRoute::Routed(RoutedSessions::Served),
            GeneratedRoute::SubscriptionFanout(SessionHandOver::Awaited),
            GeneratedRoute::SubscriptionFanout(SessionHandOver::Offered),
        ]);
        let class = arbitrary.entropy().pick(PoolClass::ALL);
        let slot = usize::from(arbitrary.entropy().byte()) % class.connections_per_peer();
        let binding_sequence = arbitrary.entropy().any_u64();
        let branch = payload_branch(arbitrary.entropy());
        let key = branch_key(arbitrary);
        let rows = arbitrary.entropy().count(ROWS);
        let mut metadata = Vec::with_capacity(rows);
        let mut acks = Vec::with_capacity(rows);
        for _ in 0..rows {
            metadata.push(RemoteRuntimeRecordMetadata {
                ingested_at_low_watermark: arbitrary.timestamp(),
                ingested_at_high_watermark: arbitrary.timestamp(),
            });
            acks.push(if arbitrary.entropy().flag() {
                Some(registration(arbitrary))
            } else {
                None
            });
        }
        let admission = if arbitrary.entropy().flag() {
            Some(registration(arbitrary))
        } else {
            None
        };
        let body_length = arbitrary.entropy().count(BODY_BYTES);
        let mut body = Vec::with_capacity(body_length);
        for _ in 0..body_length {
            body.push(arbitrary.entropy().byte());
        }
        let ack_timing =
            nervix_models::RemoteAckTiming::from_parameters(&arbitrary.cluster_parameter_values());
        let decoded_bytes = arbitrary.entropy().any_u64();
        let delivery = delivery(arbitrary.entropy());
        let route = match route {
            GeneratedRoute::Ingress => RelayPayloadRoute::Ingress {
                installed_by: if arbitrary.entropy().flag() {
                    Some(arbitrary.entropy().any_u64())
                } else {
                    None
                },
            },
            GeneratedRoute::Routed(sessions) => {
                RelayPayloadRoute::Routed(Box::new(RoutedRelayBatch {
                    first: RelayMessagePosition::new(
                        delivery.channel_incarnation,
                        delivery.sequence,
                    ),
                    readers: readers(arbitrary),
                    sessions,
                }))
            }
            GeneratedRoute::SubscriptionFanout(hand_over) => {
                RelayPayloadRoute::SubscriptionFanout(hand_over)
            }
        };
        let payload = RelayPayload {
            ack_timing,
            decoded_bytes,
            delivery,
            route,
            domain: arbitrary.rule_name::<DomainName>(),
            relay: arbitrary.rule_name::<RelayName>(),
            unit: arbitrary.unit(),
            branch,
            key,
            batch_ipc: executor
                .try_charge_owned(nervix_execution::DataKind::Transfer, body)
                .assured("a bounded body fits the node's total"),
            metadata,
            acks,
            admission,
        };
        let reason = arbitrary.string();
        let disposition =
            relay_grant_disposition(disposition_choice, refusal_choice, arbitrary, &reason);
        let status = relay_admission_status(status_choice, &reason);
        let outcome = remote_ack_outcome(outcome_choice, arbitrary, reason);
        let resolution = registration(arbitrary).resolution(outcome);
        let receipt = AcknowledgementReceipt {
            applied: arbitrary.entropy().any_u64(),
        };
        let hello = ConnectionHello {
            class,
            slot,
            binding_sequence,
            process_epoch: arbitrary.entropy().any_u64(),
            node_id: arbitrary.rule_name::<ClusterNodeName>(),
            advertised_host: arbitrary.string(),
            prerequisites: arbitrary.node_prerequisites(),
        };
        let answer = if answer_accepts {
            ConnectionAnswer::Accepted(ConnectionAccepted {
                process_epoch: arbitrary.entropy().any_u64(),
                node_id: arbitrary.rule_name::<ClusterNodeName>(),
                prerequisites: arbitrary.node_prerequisites(),
                max_streams: u32::from_le_bytes(bytes(arbitrary.entropy())),
            })
        } else {
            ConnectionAnswer::Refused {
                mismatch: arbitrary.prerequisite_mismatch(),
            }
        };
        Self {
            payload,
            sender_epoch: arbitrary.entropy().any_u64(),
            receiver_epoch: arbitrary.entropy().any_u64(),
            disposition,
            status,
            resolution,
            receipt,
            hello,
            answer,
        }
    }

    fn grant(&self) -> RelayGrantRequest {
        RelayGrantRequest {
            sender_epoch: self.sender_epoch,
            delivery: self.payload.delivery,
            body_bytes: u64::try_from(self.payload.batch_ipc.len()).assured("a bounded body"),
            metadata: RelayMetadata::from(self.payload.clone()),
        }
    }
}

/// The grant disposition a generated choice names.
fn relay_grant_disposition(
    choice: u8,
    refusal_choice: u8,
    arbitrary: &mut Arbitrary<'_>,
    reason: &str,
) -> RelayGrantDisposition {
    match choice {
        0 => RelayGrantDisposition::SendBody {
            grant_id: arbitrary.entropy().any_u64(),
        },
        1 => RelayGrantDisposition::BodyReceived,
        2 => RelayGrantDisposition::Admitted,
        3 => RelayGrantDisposition::Rejected(reason.to_owned()),
        4 => RelayGrantDisposition::Cancelled,
        5 => RelayGrantDisposition::Retired,
        6 => RelayGrantDisposition::Resize(arbitrary.node_capability_record().capabilities.receive),
        7 => RelayGrantDisposition::BodyInterrupted,
        8 => RelayGrantDisposition::OwnedElsewhere,
        _ => RelayGrantDisposition::Refused(refusal(refusal_choice)),
    }
}

/// The admission status a generated choice names.
fn relay_admission_status(choice: u8, reason: &str) -> RelayAdmissionStatus {
    match choice {
        0 => RelayAdmissionStatus::Reserved,
        1 => RelayAdmissionStatus::BodyReceived,
        2 => RelayAdmissionStatus::Admitted,
        3 => RelayAdmissionStatus::Rejected(reason.to_owned()),
        4 => RelayAdmissionStatus::Cancelled,
        5 => RelayAdmissionStatus::Retired,
        6 => RelayAdmissionStatus::Unknown,
        7 => RelayAdmissionStatus::BodyInterrupted,
        8 => RelayAdmissionStatus::OwnedElsewhere,
        _ => RelayAdmissionStatus::Indeterminate,
    }
}

/// The remote acknowledgement outcome a generated choice names.
fn remote_ack_outcome(
    choice: u8,
    arbitrary: &mut Arbitrary<'_>,
    reason: String,
) -> RemoteAckOutcome {
    match choice {
        0 => RemoteAckOutcome::Alive,
        1 => RemoteAckOutcome::Progress {
            sequence: arbitrary.entropy().any_u64(),
            parked: arbitrary.entropy().flag(),
        },
        2 => RemoteAckOutcome::DeliveryAlive,
        3 => RemoteAckOutcome::Ack,
        4 => RemoteAckOutcome::Stopped,
        _ => RemoteAckOutcome::NoAck(reason),
    }
}

/// The grant refusal a generated choice names, every refusal reachable.
fn refusal(choice: u8) -> RelayGrantRefusal {
    let index = usize::from(choice) % RelayGrantRefusal::COUNT;
    RelayGrantRefusal::iter()
        .nth(index)
        .assured("an index below the refusal count names a refusal")
}

fn delivery(entropy: &mut Entropy<'_>) -> RelayDelivery {
    let mut channel_incarnation = [0; 16];
    for byte in &mut channel_incarnation {
        *byte = entropy.byte();
    }
    RelayDelivery {
        channel_incarnation,
        sequence: entropy.any_u64(),
    }
}

fn registration(arbitrary: &mut Arbitrary<'_>) -> RemoteAckRegistration {
    RemoteAckRegistration {
        ack_id: arbitrary.entropy().any_u64(),
        registrar: arbitrary.node_identity(),
    }
}

/// What a generated payload's route asks of its receiver, chosen before the parts that name it.
#[derive(Clone, Copy)]
enum GeneratedRoute {
    Ingress,
    Routed(RoutedSessions),
    SubscriptionFanout(SessionHandOver),
}

/// The graph nodes a routed payload names, none included: the wire carries whatever a peer wrote.
fn readers(arbitrary: &mut Arbitrary<'_>) -> Vec<RoutedReader> {
    let count = arbitrary.entropy().count(READERS);
    let mut readers = Vec::with_capacity(count);
    for _ in 0..count {
        let kind = arbitrary.model_kind();
        let mode = if arbitrary.entropy().flag() {
            AckMode::Attached
        } else {
            AckMode::Detached
        };
        readers.push(RoutedReader {
            node: NodeRef::new(kind, arbitrary.rule_name::<ModelName>()),
            mode,
        });
    }
    readers
}

/// The lifetime of the branch a payload's rows count in and where they come from, or none.
fn payload_branch(entropy: &mut Entropy<'_>) -> Option<RelayPayloadBranch> {
    let origin = match entropy.byte() % 3 {
        0 => return None,
        1 => RelayRowsOrigin::Accepted,
        _ => RelayRowsOrigin::Generated,
    };
    Some(RelayPayloadBranch {
        incarnation: entropy.any_u64(),
        origin,
    })
}

/// A branch key as the wire carries it, or none. The wire carries whatever a peer wrote, so a
/// field may hold any name, any datetime text, any decimal digits and any float bit pattern; the
/// receiving runtime validates the key against what a branch is.
fn branch_key(arbitrary: &mut Arbitrary<'_>) -> nervix_models::RemoteBranchKey {
    if !arbitrary.entropy().flag() {
        return nervix_models::RemoteBranchKey::Unparametrized;
    }
    let count = arbitrary.entropy().count(KEY_FIELDS);
    let mut fields = Vec::with_capacity(count);
    for _ in 0..count {
        fields.push(RemoteRuntimeField {
            name: arbitrary.string(),
            value: remote_value(arbitrary, VALUE_DEPTH),
        });
    }
    let origin = if arbitrary.entropy().flag() {
        None
    } else {
        Some(nervix_models::InheritedPartitionOrigin {
            unit: arbitrary.unit(),
            partition: nervix_models::ExternalPartition::new(
                u32::try_from(arbitrary.entropy().up_to(u64::from(u32::MAX)))
                    .verified("the draw is within u32"),
            ),
            epoch: nervix_models::PartitionEpochNumber::new(arbitrary.positive_u64()),
        })
    };
    nervix_models::RemoteBranchKey::parametrized(fields.into(), origin)
}

fn remote_value(arbitrary: &mut Arbitrary<'_>, depth: u8) -> RemoteRuntimeValue {
    let collections = if depth == 0 { 0 } else { 2 };
    let choice = arbitrary.entropy().byte() % (15 + collections);
    match choice {
        0 => RemoteRuntimeValue::U8(arbitrary.entropy().byte()),
        1 => RemoteRuntimeValue::I8(i8::from_le_bytes([arbitrary.entropy().byte()])),
        2 => RemoteRuntimeValue::U16(u16::from_le_bytes(bytes(arbitrary.entropy()))),
        3 => RemoteRuntimeValue::I16(i16::from_le_bytes(bytes(arbitrary.entropy()))),
        4 => RemoteRuntimeValue::U32(u32::from_le_bytes(bytes(arbitrary.entropy()))),
        5 => RemoteRuntimeValue::I32(i32::from_le_bytes(bytes(arbitrary.entropy()))),
        6 => RemoteRuntimeValue::U64(arbitrary.entropy().any_u64()),
        7 => RemoteRuntimeValue::I64(arbitrary.entropy().any_i64()),
        8 => RemoteRuntimeValue::Bool(arbitrary.entropy().flag()),
        9 => RemoteRuntimeValue::String(arbitrary.string()),
        10 => RemoteRuntimeValue::Datetime(arbitrary.string()),
        11 => RemoteRuntimeValue::F32(f32::from_bits(u32::from_le_bytes(bytes(
            arbitrary.entropy(),
        )))),
        12 => RemoteRuntimeValue::F64(f64::from_bits(arbitrary.entropy().any_u64())),
        13 => RemoteRuntimeValue::Duration(arbitrary.entropy().any_i64()),
        14 => RemoteRuntimeValue::Decimal(Box::new(remote_decimal(arbitrary.entropy()))),
        15 => RemoteRuntimeValue::Array(elements(arbitrary, depth)),
        _ => RemoteRuntimeValue::Vec(elements(arbitrary, depth)),
    }
}

fn elements(arbitrary: &mut Arbitrary<'_>, depth: u8) -> Vec<RemoteRuntimeElementValue> {
    let below = depth
        .checked_sub(1)
        .verified("a list is drawn only above depth zero");
    let count = arbitrary.entropy().count(ELEMENTS);
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        values.push(remote_element(arbitrary, below));
    }
    values
}

fn remote_element(arbitrary: &mut Arbitrary<'_>, depth: u8) -> RemoteRuntimeElementValue {
    let collections = if depth == 0 { 0 } else { 2 };
    let choice = arbitrary.entropy().byte() % (15 + collections);
    match choice {
        0 => RemoteRuntimeElementValue::U8(arbitrary.entropy().byte()),
        1 => RemoteRuntimeElementValue::I8(i8::from_le_bytes([arbitrary.entropy().byte()])),
        2 => RemoteRuntimeElementValue::U16(u16::from_le_bytes(bytes(arbitrary.entropy()))),
        3 => RemoteRuntimeElementValue::I16(i16::from_le_bytes(bytes(arbitrary.entropy()))),
        4 => RemoteRuntimeElementValue::U32(u32::from_le_bytes(bytes(arbitrary.entropy()))),
        5 => RemoteRuntimeElementValue::I32(i32::from_le_bytes(bytes(arbitrary.entropy()))),
        6 => RemoteRuntimeElementValue::U64(arbitrary.entropy().any_u64()),
        7 => RemoteRuntimeElementValue::I64(arbitrary.entropy().any_i64()),
        8 => RemoteRuntimeElementValue::Bool(arbitrary.entropy().flag()),
        9 => RemoteRuntimeElementValue::String(arbitrary.string()),
        10 => RemoteRuntimeElementValue::Datetime(arbitrary.string()),
        11 => RemoteRuntimeElementValue::F32(f32::from_bits(u32::from_le_bytes(bytes(
            arbitrary.entropy(),
        )))),
        12 => RemoteRuntimeElementValue::F64(f64::from_bits(arbitrary.entropy().any_u64())),
        13 => RemoteRuntimeElementValue::Duration(arbitrary.entropy().any_i64()),
        14 => RemoteRuntimeElementValue::Decimal(Box::new(remote_decimal(arbitrary.entropy()))),
        15 => RemoteRuntimeElementValue::Array(elements(arbitrary, depth)),
        _ => RemoteRuntimeElementValue::Vec(elements(arbitrary, depth)),
    }
}

/// A decimal as a peer may write it: any precision, scale and unscaled bytes.
fn remote_decimal(entropy: &mut Entropy<'_>) -> nervix_models::RemoteDecimal {
    nervix_models::RemoteDecimal {
        precision: entropy.byte(),
        scale: entropy.byte(),
        unscaled: bytes(entropy),
    }
}

fn bytes<const N: usize>(entropy: &mut Entropy<'_>) -> [u8; N] {
    std::array::from_fn(|_| entropy.byte())
}

/// Every relay delivery message reaches the receiver whole through the bounded codec, under the
/// class and limit the transport sends it with: a grant request with its delivery position, body
/// length and every branch key field, float bits included, every row's watermarks and
/// registration, and the admission; the payload the receiver rebuilds from it and the body it
/// read; and every grant reply, admission exchange, acknowledgement resolution and connection
/// binding. Nothing stays charged once the messages are dropped.
#[test]
fn bolero_relay_messages_reach_the_receiver_whole() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let executor = Executor::default();
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let case = WireCase::new(&mut arbitrary, &executor);
            runtime.block_on(async {
                let relay_limit = executor.limits().relay_encoded_bytes.as_u64();
                let management_limit = executor.limits().management_event_bytes.as_u64();
                let grant = case.grant();
                let encoded = encode_rkyv(
                    &executor,
                    nervix_execution::DataKind::Transfer.into(),
                    relay_limit,
                    grant.clone(),
                )
                .await
                .assured("a bounded grant request encodes");
                let decoded = decode_rkyv::<RelayGrantRequest>(
                    &executor,
                    nervix_execution::DataKind::Transfer,
                    encoded,
                )
                .await
                .assured("an encoded grant request decodes")
                .into_value();
                assert_eq!(decoded.sender_epoch, grant.sender_epoch);
                assert_eq!(decoded.delivery, grant.delivery);
                assert_eq!(decoded.body_bytes, grant.body_bytes);
                assert_same_metadata(&decoded.metadata, &grant.metadata);
                let rebuilt = decoded
                    .metadata
                    .into_payload(decoded.delivery, case.payload.batch_ipc.clone());
                assert_same_payload(&rebuilt, &case.payload);

                let response = RelayGrantResponse {
                    receiver_epoch: case.receiver_epoch,
                    disposition: case.disposition.clone(),
                };
                assert_eq!(
                    management_round_trip(&executor, management_limit, response.clone()).await,
                    response
                );
                let admission_request = RelayAdmissionRequest {
                    sender_epoch: case.sender_epoch,
                    receiver_epoch: case.receiver_epoch,
                    delivery: case.payload.delivery,
                    ack_timing: case.payload.ack_timing,
                };
                assert_eq!(
                    management_round_trip(&executor, management_limit, admission_request.clone())
                        .await,
                    admission_request
                );
                let admission_response = RelayAdmissionResponse {
                    receiver_epoch: case.receiver_epoch,
                    status: case.status.clone(),
                };
                assert_eq!(
                    management_round_trip(&executor, management_limit, admission_response.clone())
                        .await,
                    admission_response
                );
                assert_eq!(
                    management_round_trip(&executor, management_limit, case.resolution.clone())
                        .await,
                    case.resolution
                );
                assert_eq!(
                    management_round_trip(&executor, management_limit, case.receipt).await,
                    case.receipt
                );
                assert_eq!(
                    management_round_trip(&executor, management_limit, case.hello.clone()).await,
                    case.hello
                );
                assert_eq!(
                    management_round_trip(&executor, management_limit, case.answer.clone()).await,
                    case.answer
                );
            });
            drop(case);
            let snapshot = executor.snapshot();
            assert_eq!(
                snapshot.data.total_bytes, 0,
                "no transfer charge outlives its message"
            );
            assert_eq!(
                snapshot.management_memory.reserved_bytes, 0,
                "no management charge outlives its message"
            );
        });
}

async fn management_round_trip<T>(executor: &Executor, limit: u64, value: T) -> T
where
    T: rkyv::Archive
        + Send
        + 'static
        + for<'a, 'b> rkyv::Serialize<super::MessageSerializer<'a, 'b>>,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let encoded = encode_rkyv(executor, MemoryClass::Management.into(), limit, value)
        .await
        .assured("a bounded management message encodes");
    decode_rkyv::<T>(executor, MemoryClass::Management, encoded)
        .await
        .assured("an encoded management message decodes")
        .into_value()
}

/// Which message damaged bytes are read as.
#[derive(Debug, Clone, Copy)]
enum ReadAs {
    GrantRequest,
    GrantResponse,
    AdmissionRequest,
    AdmissionResponse,
    Resolution,
    Receipt,
    Hello,
    Answer,
}

impl ReadAs {
    const ALL: [Self; 8] = [
        Self::GrantRequest,
        Self::GrantResponse,
        Self::AdmissionRequest,
        Self::AdmissionResponse,
        Self::Resolution,
        Self::Receipt,
        Self::Hello,
        Self::Answer,
    ];
}

/// What a damage does to a message's bytes.
#[derive(Debug, Clone, Copy)]
enum MessageDamageKind {
    /// The bytes end early.
    Truncate,
    /// One bit is flipped.
    FlipBit,
    /// One byte holds another value.
    SetByte,
    /// The bytes are arbitrary.
    Arbitrary,
}

/// How damaged bytes differ from a message the codec wrote. It is drawn whole before the message,
/// with its place as a share of the message's length, so that an input that runs out while the
/// message is generated still damages it somewhere.
#[derive(Debug, Clone)]
pub(super) struct MessageDamage {
    kind: MessageDamageKind,
    /// Where the damage lands, as a share of the message's bytes out of 65536.
    place: u16,
    /// Which bit of the byte at that place a flip changes.
    bit: u8,
    /// The value a set byte holds.
    byte: u8,
    /// The bytes arbitrary damage replaces the message with.
    bytes: Vec<u8>,
}

impl MessageDamage {
    /// The most bytes arbitrary damage replaces a message with.
    const ARBITRARY_BYTES: usize = 256;

    pub(super) fn draw(entropy: &mut Entropy<'_>) -> Self {
        let kind = entropy.pick([
            MessageDamageKind::Truncate,
            MessageDamageKind::FlipBit,
            MessageDamageKind::SetByte,
            MessageDamageKind::Arbitrary,
        ]);
        let place = u16::from_le_bytes(bytes(entropy));
        let bit = entropy.byte() % 8;
        let byte = entropy.byte();
        let length = match kind {
            MessageDamageKind::Arbitrary => entropy.count(Self::ARBITRARY_BYTES),
            MessageDamageKind::Truncate
            | MessageDamageKind::FlipBit
            | MessageDamageKind::SetByte => 0,
        };
        let replacement = (0..length).map(|_| entropy.byte()).collect();
        Self {
            kind,
            place,
            bit,
            byte,
            bytes: replacement,
        }
    }

    /// `message` with this damage applied.
    pub(super) fn apply(&self, mut message: Vec<u8>) -> Vec<u8> {
        let position = self.place_in(message.len());
        match self.kind {
            MessageDamageKind::Truncate => message.truncate(position),
            MessageDamageKind::FlipBit => {
                if let Some(byte) = message.get_mut(position) {
                    *byte ^= 1 << self.bit;
                }
            }
            MessageDamageKind::SetByte => {
                if let Some(byte) = message.get_mut(position) {
                    *byte = self.byte;
                }
            }
            MessageDamageKind::Arbitrary => message = self.bytes.clone(),
        }
        message
    }

    /// The byte of a message `length` bytes long this damage lands at: its share of them, which
    /// is below `length` for every message that has a byte.
    fn place_in(&self, length: usize) -> usize {
        let length = u64::try_from(length).assured("supported targets address 64 bits");
        let scaled = u64::from(self.place)
            .checked_mul(length)
            .assured("a share of a message length in memory fits in 64 bits")
            / 65_536;
        usize::try_from(scaled).verified("a share of the bytes is below their count")
    }
}

/// Decodes `bytes` as a `T` on this thread, drops what the decoder returns, and asserts that the
/// decoder freed every allocation it made: a message the codec refuses leaves nothing behind, and
/// neither does one it decodes.
fn assert_decoding_frees_its_allocations<T>(bytes: &[u8], max_depth: NonZeroUsize)
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    // The first decode pays for whatever the codec and its failure report set up once.
    drop(decode_aligned::<T>(&aligned, max_depth));
    let before = alloc_count::stats();
    drop(decode_aligned::<T>(&aligned, max_depth));
    let after = alloc_count::stats();
    let allocated = after
        .alloc_calls
        .checked_sub(before.alloc_calls)
        .assured("a thread's allocation count only grows");
    let freed = after
        .dealloc_calls
        .checked_sub(before.dealloc_calls)
        .assured("a thread's deallocation count only grows");
    assert_eq!(
        freed, allocated,
        "the decoder frees every allocation it made"
    );
}

/// A grant request is refused when the registrar of one of its acknowledgement registrations is
/// no node's name, and the registrations read before that one are freed with the list that held
/// them. A registrar's name is checked when it is read back, after the list was allocated.
#[test]
fn a_grant_request_refused_for_a_registrar_frees_the_registrations_read_before_it() {
    let registered_by = |ack_id: u64, registrar: &str| RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse(registrar).assured("a literal node name"),
            ClusterNodeIncarnation::new(1),
        ),
    };
    let refused_registrar = "registrar-no-node-is-named-as";
    let request = RelayGrantRequest {
        sender_epoch: 1,
        delivery: RelayDelivery {
            channel_incarnation: [7; 16],
            sequence: 3,
        },
        body_bytes: 0,
        metadata: RelayMetadata {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            route: RelayPayloadRoute::Ingress { installed_by: None },
            domain: DomainName::parse("orders").assured("a literal domain name"),
            relay: RelayName::parse("accepted").assured("a literal relay name"),
            unit: nervix_models::Unit::SINGLE,
            branch: None,
            key: nervix_models::RemoteBranchKey::Unparametrized,
            metadata: Vec::new(),
            acks: vec![
                Some(registered_by(1, "registrar-read-before-the-refused-one")),
                None,
                Some(registered_by(2, refused_registrar)),
            ],
            admission: None,
        },
    };
    let mut bytes = rkyv::to_bytes::<RkyvError>(&request).assured("a small message encodes");
    // The archive holds the name's text once, and a name holds no exclamation mark.
    let position = bytes
        .windows(refused_registrar.len())
        .position(|window| window == refused_registrar.as_bytes())
        .assured("the archive holds the registrar's name as its text");
    bytes[position] = b'!';
    let max_depth = validation_depth(&Executor::default()).assured("a positive decoder depth");

    let refused = decode_aligned::<RelayGrantRequest>(&bytes, max_depth)
        .expect_err("no node is named with an exclamation mark");
    assert!(
        matches!(refused.current_context(), crate::TransportError::Decode(_)),
        "the request fails with the codec's decode failure: {refused:?}"
    );
    drop(refused);
    assert_decoding_frees_its_allocations::<RelayGrantRequest>(&bytes, max_depth);
}

/// A plain archived vector must release its earlier elements when a later name is refused.
/// This exercises rkyv's shared list reader, which is used by the other archive boundaries.
#[test]
fn a_refused_name_in_a_plain_archived_vector_frees_earlier_elements() {
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct Registrations {
        list: Vec<RemoteAckRegistration>,
    }

    let registration = |ack_id, registrar: &str| RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse(registrar).assured("a literal node name"),
            ClusterNodeIncarnation::new(1),
        ),
    };
    let refused_name = "registrar-no-node-is-named-as";
    let mut bytes = rkyv::to_bytes::<RkyvError>(&Registrations {
        list: vec![
            registration(1, "registrar-read-before-the-refused-one"),
            registration(2, refused_name),
        ],
    })
    .assured("a small list encodes");
    let position = bytes
        .windows(refused_name.len())
        .position(|window| window == refused_name.as_bytes())
        .assured("the archive holds the registrar's name as its text");
    bytes[position] = b'!';
    let max_depth = validation_depth(&Executor::default()).assured("a positive decoder depth");
    assert_decoding_frees_its_allocations::<Registrations>(&bytes, max_depth);
}

/// Boxed and shared slices use the same partial slice reader but own their
/// allocations through different paths. Both must release the initialized
/// prefix and the outer allocation when a later name is refused.
#[test]
fn a_refused_name_in_boxed_and_shared_slices_frees_every_allocation() {
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct Boxed {
        list: Box<[RemoteAckRegistration]>,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct Shared {
        list: StdArc<[RemoteAckRegistration]>,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    struct Deque {
        list: VecDeque<RemoteAckRegistration>,
    }

    let registration = |ack_id, registrar: &str| RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse(registrar).assured("a literal node name"),
            ClusterNodeIncarnation::new(1),
        ),
    };
    let refused_name = "registrar-no-node-is-named-as";
    let registrations = vec![
        registration(1, "registrar-read-before-the-refused-one"),
        registration(2, refused_name),
    ];
    let mut boxed = rkyv::to_bytes::<RkyvError>(&Boxed {
        list: registrations.clone().into_boxed_slice(),
    })
    .assured("a small boxed list encodes");
    let mut shared = rkyv::to_bytes::<RkyvError>(&Shared {
        list: StdArc::from(registrations.clone().into_boxed_slice()),
    })
    .assured("a small shared list encodes");
    let mut deque = rkyv::to_bytes::<RkyvError>(&Deque {
        list: VecDeque::from(registrations),
    })
    .assured("a small deque encodes");
    for bytes in [&mut boxed, &mut shared, &mut deque] {
        let position = bytes
            .windows(refused_name.len())
            .position(|window| window == refused_name.as_bytes())
            .assured("the archive holds the registrar's name as its text");
        bytes[position] = b'!';
    }
    let max_depth = validation_depth(&Executor::default()).assured("a positive decoder depth");
    assert_decoding_frees_its_allocations::<Boxed>(&boxed, max_depth);
    assert_decoding_frees_its_allocations::<Shared>(&shared, max_depth);
    assert_decoding_frees_its_allocations::<Deque>(&deque, max_depth);
}

/// Damaged encodings of relay messages, and arbitrary bytes, either fail with the codec's typed
/// decode failure, within the decoder's depth bound and without leaving a charge or an allocation
/// behind, or decode to a message that encodes and decodes back to itself.
#[test]
fn bolero_damaged_relay_messages_fail_typed_or_decode_to_a_message() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let executor = Executor::default();
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            // Which message is damaged and how is read before the messages are generated.
            let read_as = arbitrary.entropy().pick(ReadAs::ALL);
            let damage = MessageDamage::draw(arbitrary.entropy());
            let case = WireCase::new(&mut arbitrary, &executor);
            runtime.block_on(async {
                let limit = executor.limits().relay_encoded_bytes.as_u64();
                let valid = match read_as {
                    ReadAs::GrantRequest => {
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            case.grant(),
                        )
                        .await
                    }
                    ReadAs::GrantResponse => {
                        let response = RelayGrantResponse {
                            receiver_epoch: case.receiver_epoch,
                            disposition: case.disposition.clone(),
                        };
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            response,
                        )
                        .await
                    }
                    ReadAs::AdmissionRequest => {
                        let request = RelayAdmissionRequest {
                            sender_epoch: case.sender_epoch,
                            receiver_epoch: case.receiver_epoch,
                            delivery: case.payload.delivery,
                            ack_timing: case.payload.ack_timing,
                        };
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            request,
                        )
                        .await
                    }
                    ReadAs::AdmissionResponse => {
                        let response = RelayAdmissionResponse {
                            receiver_epoch: case.receiver_epoch,
                            status: case.status.clone(),
                        };
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            response,
                        )
                        .await
                    }
                    ReadAs::Resolution => {
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            case.resolution.clone(),
                        )
                        .await
                    }
                    ReadAs::Receipt => {
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            case.receipt,
                        )
                        .await
                    }
                    ReadAs::Hello => {
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            case.hello.clone(),
                        )
                        .await
                    }
                    ReadAs::Answer => {
                        encode_rkyv(
                            &executor,
                            nervix_execution::DataKind::Transfer.into(),
                            limit,
                            case.answer.clone(),
                        )
                        .await
                    }
                }
                .assured("a bounded message encodes");
                let damaged_bytes = damage.apply(valid.to_vec());
                drop(valid);
                let damaged = executor
                    .try_charge_owned(nervix_execution::DataKind::Transfer, damaged_bytes)
                    .assured("a bounded message fits the node's total");
                match read_as {
                    ReadAs::GrantRequest => {
                        check_damaged::<RelayGrantRequest>(&executor, damaged, |decoded, again| {
                            assert_eq!(decoded.sender_epoch, again.sender_epoch);
                            assert_eq!(decoded.delivery, again.delivery);
                            assert_eq!(decoded.body_bytes, again.body_bytes);
                            assert_same_metadata(&again.metadata, &decoded.metadata);
                        })
                        .await;
                    }
                    ReadAs::GrantResponse => {
                        check_damaged::<RelayGrantResponse>(
                            &executor,
                            damaged,
                            |decoded, again| {
                                assert_eq!(again, decoded);
                            },
                        )
                        .await;
                    }
                    ReadAs::AdmissionRequest => {
                        check_damaged::<RelayAdmissionRequest>(
                            &executor,
                            damaged,
                            |decoded, again| {
                                assert_eq!(again, decoded);
                            },
                        )
                        .await;
                    }
                    ReadAs::AdmissionResponse => {
                        check_damaged::<RelayAdmissionResponse>(
                            &executor,
                            damaged,
                            |decoded, again| {
                                assert_eq!(again, decoded);
                            },
                        )
                        .await;
                    }
                    ReadAs::Resolution => {
                        check_damaged::<RemoteAckResolution>(
                            &executor,
                            damaged,
                            |decoded, again| {
                                assert_eq!(again.registration, decoded.registration);
                                assert_eq!(again.outcome, decoded.outcome);
                            },
                        )
                        .await;
                    }
                    ReadAs::Receipt => {
                        check_damaged::<AcknowledgementReceipt>(
                            &executor,
                            damaged,
                            |decoded, again| {
                                assert_eq!(again, decoded);
                            },
                        )
                        .await;
                    }
                    ReadAs::Hello => {
                        check_damaged::<ConnectionHello>(&executor, damaged, |decoded, again| {
                            assert_eq!(again, decoded);
                        })
                        .await;
                    }
                    ReadAs::Answer => {
                        check_damaged::<ConnectionAnswer>(&executor, damaged, |decoded, again| {
                            assert_eq!(again, decoded);
                        })
                        .await;
                    }
                }
            });
            drop(case);
            let snapshot = executor.snapshot();
            assert_eq!(
                snapshot.data.total_bytes, 0,
                "no transfer charge outlives its bytes"
            );
        });
}

pub(super) async fn check_damaged<T>(
    executor: &Executor,
    damaged: ChargedBytes,
    same: impl Fn(&T, &T),
) where
    T: rkyv::Archive
        + Clone
        + Send
        + 'static
        + for<'a, 'b> rkyv::Serialize<super::MessageSerializer<'a, 'b>>,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let max_depth = validation_depth(executor).assured("a positive decoder depth");
    assert_decoding_frees_its_allocations::<T>(damaged.as_ref(), max_depth);
    let decoded =
        match decode_rkyv::<T>(executor, nervix_execution::DataKind::Transfer, damaged).await {
            Ok(decoded) => decoded.into_value(),
            Err(refused) => {
                assert!(
                    matches!(refused.current_context(), crate::TransportError::Decode(_)),
                    "damaged bytes fail with the codec's decode failure: {refused:?}"
                );
                return;
            }
        };
    let limit = executor.limits().relay_encoded_bytes.as_u64();
    let encoded = encode_rkyv(
        executor,
        nervix_execution::DataKind::Transfer.into(),
        limit,
        decoded.clone(),
    )
    .await
    .assured("a decoded message encodes again");
    let again = decode_rkyv::<T>(executor, nervix_execution::DataKind::Transfer, encoded)
        .await
        .assured("a re-encoded message decodes")
        .into_value();
    same(&decoded, &again);
}
