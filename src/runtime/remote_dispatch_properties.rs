//! Generated relay batches from the sending runtime's payload to the receiving runtime's rows.
//!
//! Layer: test harness.
//!
//! - **Owns.** The property that a relay batch a node sends to another arrives as the same rows,
//!   branch and watermarks, and the property that a payload whose parts disagree is refused with
//!   the first defect it has before any of its rows becomes a batch.
//! - **Depends on.** The generated batches and their logical oracle, the payload the sender builds
//!   from its part of the relay, and the receiver's decoding of a payload into rows.
//! - **Must not know.** The transport that carries a payload, which the interconnect's own wire
//!   properties cover, or the relay the rows are dispatched into.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_execution::{ChargedBytes, MemoryClass};
use nervix_interconnect::{
    RelayDelivery, RelayMessagePosition, RelayPayload, RelayPayloadBranch, RelayPayloadRoute,
    RoutedReader, RoutedRelayBatch, RoutedSessions, SessionHandOver,
};
use nervix_models::{
    AckMode, DomainName, RelayName, RemoteAckRegistration, RemoteBranchKey, RemoteRuntimeField,
    RemoteRuntimeValue, Unit,
};
use nervix_primitives::sync::Arc;

use super::{RemoteRelayDecodeError, Runtime};
use crate::{
    runtime::{
        BranchKey, RecordMetadataColumns, RelayBoundaryFanout, RelayPartitioning,
        parametrizer_partition::BranchStanding,
        relay_ask::{OutboundBatch, OutboundShares, SharedRelayBody},
        relay_batch::RelayRecordBatch,
        relay_part::{PartBranch, RelayPart},
        test_fixtures::{named, test_reader},
    },
    runtime_ack::AckSet,
    runtime_schema::{
        RuntimeRecordMetadata, batch_payload_bytes,
        generated_batches::{GeneratedDomain, GeneratedSchema, assert_same_batch},
    },
};

/// The bytes one case reads its batch, branch, watermarks and registrations from.
const CASE_BYTES: usize = 2048;

/// One relay batch a node sends to another, to the relay's owner or to readers of the relay there.
struct OutboundCase {
    schema: GeneratedSchema,
    /// The batch, whose rows have a share where their source waits for an answer.
    batch: RelayRecordBatch,
    /// Where the answer to the first row goes. The identities of the other rows follow its own.
    first_answer: RemoteAckRegistration,
    /// Where the answer to each row goes, unless nobody waits for one.
    acks: Vec<Option<RemoteAckRegistration>>,
    /// Where the receiver's decision goes.
    admission: RemoteAckRegistration,
    delivery: RelayDelivery,
    route: RelayPayloadRoute,
    domain: DomainName,
    relay: RelayName,
    /// How the relay's keys are divided among its units, and the unit that owns this batch's key.
    partitioning: RelayPartitioning,
    unit: Unit,
    /// The lifetime of the batch's branch, unless the sender knows none any more.
    incarnation: Option<u64>,
}

impl OutboundCase {
    fn new(arbitrary: &mut Arbitrary<'_>) -> Self {
        // What shapes the case is read before its batch: an ordinary run's few bytes run out while
        // a batch is generated, and a choice read after that takes its first option, which would
        // leave nearly every case unparametrized, attached and without a registration.
        let mut key = BranchKey::generated_scope(arbitrary);
        // A parametrized batch belongs to a relay of one through a few partitions; an unparametrized one to
        // a relay with one owner.
        let layout = key
            .as_ref()
            .map(|_| arbitrary.scheduled_parametrizer_partitions());
        let partitioning = match layout {
            Some(partitions) => RelayPartitioning::of_partitions(partitions),
            None => RelayPartitioning::Whole,
        };
        if let Some(partitions) = layout.filter(|partitions| partitions.is_inherited()) {
            let (fields, _) = BranchKey::to_remote_key(&key)
                .into_parts()
                .assured("a generated concrete key has fields");
            let partition =
                nervix_models::ExternalPartition::new(u32::from(arbitrary.entropy().byte()));
            key = BranchKey::from_remote_key(RemoteBranchKey::parametrized(
                fields,
                Some(nervix_models::InheritedPartitionOrigin {
                    partition,
                    epoch: nervix_models::PartitionEpochNumber::new(arbitrary.positive_u64()),
                    unit: partitions.unit_of(partition.seed()),
                }),
            ))
            .assured("the inherited wrapper preserves the generated valid fields");
        }
        let unit = partitioning.unit_of(&key).assured(
            "a parametrized batch has a partition and an unparametrized one the single unit",
        );
        let incarnation = match &key {
            Some(_) if arbitrary.entropy().flag() => Some(arbitrary.entropy().any_u64()),
            Some(_) | None => None,
        };
        let route = generated_route(arbitrary);
        let registered_rows = arbitrary.entropy().byte();
        // One node waits for all of it. A delivery's identities leave room for its rows.
        let registrar = arbitrary.node_identity();
        let first_answer = RemoteAckRegistration {
            ack_id: arbitrary.entropy().any_u64() / 2,
            registrar: registrar.clone(),
        };
        let admission = RemoteAckRegistration {
            ack_id: arbitrary.entropy().any_u64(),
            registrar: registrar.clone(),
        };
        let schema = GeneratedDomain::Arrow.schema(arbitrary);
        let rows = GeneratedDomain::Arrow.batch(arbitrary, &schema);
        let row_count = rows.num_rows();
        let mut low = Vec::with_capacity(row_count);
        let mut high = Vec::with_capacity(row_count);
        let mut shares = Vec::with_capacity(row_count);
        let mut acks = Vec::with_capacity(row_count);
        for row in 0..row_count {
            low.push(arbitrary.entropy().any_i64());
            high.push(arbitrary.entropy().any_i64());
            // A generated view holds fewer rows than the mask has bits.
            let registered = (registered_rows >> row) & 1 == 1;
            if registered {
                let (share, _answer) = AckSet::root();
                shares.push(share);
                let row = u64::try_from(row).assured("a generated batch has few rows");
                acks.push(Some(RemoteAckRegistration {
                    ack_id: first_answer
                        .ack_id
                        .checked_add(row)
                        .assured("half of all identities leaves room for a few rows"),
                    registrar: registrar.clone(),
                }));
            } else {
                shares.push(AckSet::empty());
                acks.push(None);
            }
        }
        let batch = RelayRecordBatch {
            key: key.clone(),
            keys: vec![key; row_count],
            batch: Arc::new(schema.runtime_batch(rows)),
            metadata: RecordMetadataColumns::from_nanos(low, high),
            acks: shares,
            relay_hold: None,
            claimed: false,
        };
        let mut channel_incarnation = [0; 16];
        for byte in &mut channel_incarnation {
            *byte = arbitrary.entropy().byte();
        }
        Self {
            schema,
            batch,
            first_answer,
            acks,
            admission,
            delivery: RelayDelivery {
                channel_incarnation,
                sequence: arbitrary.entropy().any_u64(),
            },
            route,
            domain: arbitrary.rule_name::<DomainName>(),
            relay: arbitrary.rule_name::<RelayName>(),
            partitioning,
            unit,
            incarnation,
        }
    }

    /// The part of the relay on `runtime`, the sender, that this batch belongs to.
    fn part(&self, runtime: &Runtime) -> RelayPart {
        let fanout = match &self.batch.key {
            Some(_) => RelayBoundaryFanout::parametrized_with_capacity(
                runtime,
                &self.domain,
                &named("by_key"),
                &self.relay,
                NonZeroUsize::MIN,
            ),
            None => RelayBoundaryFanout::unparametrized_with_capacity(NonZeroUsize::MIN),
        };
        let unit = fanout.unit(self.unit);
        match (&self.batch.key, self.incarnation) {
            (None, _) => RelayPart::of_relay(unit),
            (Some(_), None) => RelayPart::after_branches(unit),
            (Some(key), Some(incarnation)) => RelayPart::of_branch(
                unit,
                PartBranch {
                    key: key.clone(),
                    fingerprint: key.fingerprint(),
                    incarnation,
                },
                BranchStanding::Held,
                None,
            ),
        }
    }

    /// The payload the sending runtime describes this batch in, with its body charged as the
    /// receiver that granted it holds it.
    async fn payload(&self, runtime: &Runtime) -> RelayPayload {
        let encoded = self
            .batch
            .batch
            .encode_arrow_ipc(runtime.executor())
            .await
            .assured("a bounded batch encodes");
        let batch_ipc =
            crate::runtime_schema::granted_relay_body(runtime.executor(), encoded.to_vec());
        drop(encoded);
        let outbound = OutboundBatch {
            domain: &self.domain,
            relay: &self.relay,
            part: &self.part(runtime),
            records: &self.batch,
            route: &self.route,
            shares: OutboundShares::Own(&self.batch.acks),
            body: &SharedRelayBody::default(),
            timing: nervix_models::RemoteAckTiming::default(),
        };
        let payload = outbound.payload_for_test(
            self.delivery,
            self.first_answer.clone(),
            self.admission.clone(),
            batch_ipc,
        );
        assert_eq!(
            payload.decoded_bytes,
            batch_payload_bytes(self.batch.batch.batch())
        );
        payload
    }
}

/// Any way a batch goes from one node to another: to the relay's owner, to one or two readers of the
/// relay, or to the sessions of a node without a reader.
fn generated_route(arbitrary: &mut Arbitrary<'_>) -> RelayPayloadRoute {
    let mut readers = Vec::new();
    for name in ["archive", "billing"] {
        if arbitrary.entropy().flag() {
            readers.push(RoutedReader {
                node: test_reader(name),
                mode: arbitrary
                    .entropy()
                    .pick([AckMode::Attached, AckMode::Detached]),
            });
        }
    }
    if !readers.is_empty() {
        return RelayPayloadRoute::Routed(Box::new(RoutedRelayBatch {
            first: RelayMessagePosition::new([1; 16], u64::from(arbitrary.entropy().byte())),
            readers,
            sessions: arbitrary
                .entropy()
                .pick([RoutedSessions::ReadAlong, RoutedSessions::Served]),
        }));
    }
    arbitrary.entropy().pick([
        RelayPayloadRoute::Ingress { installed_by: None },
        RelayPayloadRoute::SubscriptionFanout(SessionHandOver::Awaited),
        RelayPayloadRoute::SubscriptionFanout(SessionHandOver::Offered),
    ])
}

/// The branch key that `payload` names.
fn named_key(payload: &RelayPayload) -> RemoteBranchKey {
    match payload.branch.clone() {
        Some(branch) => branch.into_key(),
        None => RemoteBranchKey::Unparametrized,
    }
}

/// `fields` as the key of a branch whose lifetime its sender does not know.
fn unknown_branch(fields: Vec<RemoteRuntimeField>) -> Option<RelayPayloadBranch> {
    RelayPayloadBranch::new(RemoteBranchKey::Direct(fields.into()), None)
}

/// A branch key's remote form compared exactly: field names, and floats by their bits.
fn exact_key(key: &RemoteBranchKey) -> nervix_models::BranchKeyFields<(String, String)> {
    key.clone()
        .map_fields(|field| (field.name, exact_value(&field.value)))
}

/// A remote value rendered with every float as its bits, which is how two values that compare
/// equal as floats, such as the two zeros, are told apart.
fn exact_value(value: &RemoteRuntimeValue) -> String {
    match value {
        RemoteRuntimeValue::F32(float) => format!("F32({:#010x})", float.to_bits()),
        RemoteRuntimeValue::F64(float) => format!("F64({:#018x})", float.to_bits()),
        RemoteRuntimeValue::Array(elements) | RemoteRuntimeValue::Vec(elements) => {
            let elements = elements
                .iter()
                .map(|element| format!("{element:?}|{}", exact_element_bits(element)))
                .collect::<Vec<_>>();
            format!("{elements:?}")
        }
        other => format!("{other:?}"),
    }
}

fn exact_element_bits(element: &nervix_models::RemoteRuntimeElementValue) -> String {
    use nervix_models::RemoteRuntimeElementValue as Element;
    match element {
        Element::F32(float) => format!("{:#010x}", float.to_bits()),
        Element::F64(float) => format!("{:#018x}", float.to_bits()),
        Element::Array(elements) | Element::Vec(elements) => elements
            .iter()
            .map(exact_element_bits)
            .collect::<Vec<_>>()
            .join(","),
        _ => String::new(),
    }
}

/// A relay batch a node sends to another arrives there as exactly that batch: the receiver decodes
/// the payload into the same rows of the relay's exact schema, every value and null with floats by
/// their bits, the same branch or the absence of one, every row's watermarks, and one
/// acknowledgement registration per row exactly as the sender registered them. The payload keeps
/// its way into the relay, names the unit of the relay that owns its key and the lifetime of the
/// branch that the sender knows, and the key the receiver decodes keeps its partition seed, so it
/// lands in that same unit.
#[test]
fn bolero_routed_batches_arrive_with_their_rows_branch_and_watermarks() {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the property runtime opens");
    bolero::check!()
        .with_iterations(128)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let receiver = Runtime::new();
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let case = OutboundCase::new(&mut arbitrary);
            runtime.block_on(async {
                let mut payload = case.payload(&receiver).await;
                assert_eq!(payload.delivery, case.delivery);
                assert_eq!(payload.domain, case.domain);
                assert_eq!(payload.relay, case.relay);
                assert_eq!(payload.route, case.route);
                assert_eq!(payload.acks, case.acks, "every row keeps its registration");
                assert_eq!(payload.admission.as_ref(), Some(&case.admission));
                assert_eq!(
                    payload.unit, case.unit,
                    "the payload names the unit that owns its key"
                );
                assert_eq!(
                    payload
                        .branch
                        .as_ref()
                        .and_then(RelayPayloadBranch::incarnation),
                    case.incarnation,
                    "the payload names the lifetime of the branch that its sender knows"
                );
                let sent_key = exact_key(&named_key(&payload));
                let decoded = receiver
                    .decode_remote_rows(&case.schema.compiled, &mut payload)
                    .await
                    .assured("a routed payload decodes on the receiver");
                assert_same_batch(decoded.batch.batch(), case.batch.batch.batch());
                assert_eq!(
                    decoded.key.as_ref().map(BranchKey::as_str),
                    case.batch.key.as_ref().map(BranchKey::as_str),
                    "the branch, or its absence, is kept"
                );
                assert_eq!(
                    exact_key(&BranchKey::to_remote_key(&decoded.key)),
                    sent_key,
                    "the branch key's values are kept to the bit"
                );
                if let (Some(sent), Some(received)) =
                    (case.batch.key.as_ref(), decoded.key.as_ref())
                {
                    assert_eq!(
                        received.partition_seed(),
                        sent.partition_seed(),
                        "the branch key keeps its partition seed"
                    );
                }
                let decoded_unit = case
                    .partitioning
                    .unit_of(&decoded.key)
                    .assured("the decoded key names a unit of its relay");
                assert_eq!(
                    decoded_unit, payload.unit,
                    "the decoded key lands in the unit the payload names"
                );
                let watermarks = RecordMetadataColumns::from_remote(payload.metadata.clone());
                assert_eq!(
                    watermarks.to_remote(),
                    case.batch.metadata.to_remote(),
                    "every row's watermarks are kept"
                );
                let rows = RelayRecordBatch::from_runtime_batch(
                    case.schema.compiled.clone(),
                    decoded.key,
                    decoded.batch,
                    watermarks,
                    vec![AckSet::empty(); case.acks.len()],
                )
                .assured("decoded rows and their sidecars form one relay batch");
                assert_eq!(rows.record_batch().num_rows(), case.acks.len());
            });
        });
}

/// A body received under a grant keeps its own bytes and its decoded columns charged once it is
/// decoded, and returns the rest of the room its grant reserved to decode it.
#[test]
fn a_decoded_body_keeps_its_bytes_and_columns_charged_and_returns_the_rest_of_its_grant() {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the test runtime opens");
    let input = (0..=u8::MAX).collect::<Vec<_>>();
    runtime.block_on(async {
        let receiver = Runtime::new();
        let mut arbitrary = Arbitrary::new(&input, Domain::Vocabulary);
        let case = OutboundCase::new(&mut arbitrary);
        let mut payload = case.payload(&receiver).await;
        let executor = receiver.executor();
        let limits = executor.limits();
        let body = payload.batch_ipc.to_vec();
        let body_bytes = u64::try_from(body.len()).assured("a bounded body's length fits in u64");
        let decode_room = limits
            .relay_decoded_bytes
            .as_u64()
            .checked_add(limits.relay_scratch_bytes.as_u64())
            .assured("the relay operation limits fit in u64");
        let granted = body_bytes
            .checked_add(decode_room)
            .assured("a bounded body and its decode room fit in u64");
        let grant = executor
            .try_reserve(MemoryClass::Relay, granted)
            .assured("an idle relay budget takes one grant");
        // The body arrives as a grant delivers it: charged for its own bytes and the room to
        // decode them. Replacing the sender's body returns that body's own charge.
        payload.batch_ipc = ChargedBytes::from_owned(body, grant);
        assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, granted);

        let decoded = receiver
            .decode_remote_rows(&case.schema.compiled, &mut payload)
            .await
            .assured("a routed payload decodes on the receiver");

        let columns = batch_payload_bytes(decoded.batch.batch());
        let kept = body_bytes
            .checked_add(columns)
            .assured("a decoded batch within its limit and its body fit in u64");
        assert!(
            kept < granted,
            "decoding a bounded body needs less than its grant"
        );
        assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, kept);
        drop(payload);
        assert_eq!(executor.memory(MemoryClass::Relay).reserved_bytes, 0);
    });
}

/// One way a routed payload's parts can disagree with each other.
#[derive(Debug, Clone, Copy)]
enum PayloadDefect {
    /// The body carries another schema's batch.
    ForeignBody,
    /// One watermark entry too many or too few.
    MetadataCount,
    /// One registration too many or too few.
    AckCount,
    /// The branch key names no field.
    EmptyKey,
    /// A branch key field is not a field name.
    KeyFieldName,
    /// A branch key datetime is not RFC 3339 text.
    KeyDatetime,
    /// A branch key float is not finite.
    KeyFloat,
}

impl PayloadDefect {
    const ALL: [Self; 7] = [
        Self::ForeignBody,
        Self::MetadataCount,
        Self::AckCount,
        Self::EmptyKey,
        Self::KeyFieldName,
        Self::KeyDatetime,
        Self::KeyFloat,
    ];

    /// The defect the receiver names first for a payload with this one defect: it decodes the
    /// body, then counts the watermarks and the registrations, then reads the branch key.
    fn expected(self, metadata: usize, acks: usize, rows: usize) -> RemoteRelayDecodeError {
        match self {
            Self::ForeignBody => RemoteRelayDecodeError::Body,
            Self::MetadataCount => RemoteRelayDecodeError::MetadataCount { metadata, rows },
            Self::AckCount => RemoteRelayDecodeError::AckCount { acks, rows },
            Self::EmptyKey | Self::KeyFieldName | Self::KeyDatetime | Self::KeyFloat => {
                RemoteRelayDecodeError::BranchKey
            }
        }
    }
}

/// A routed payload whose body, watermarks, registrations and branch key do not describe one batch
/// of its relay is refused with the first of its defects, in the order the receiver checks them,
/// before any of its rows becomes a batch.
#[test]
fn bolero_routed_payloads_whose_parts_disagree_are_refused_with_their_defect() {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the property runtime opens");
    bolero::check!()
        .with_iterations(128)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let receiver = Runtime::new();
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            // The defect is read before the cases: an ordinary run's few bytes run out while a
            // batch is generated, and a choice read after that takes its first option.
            let defect = arbitrary.entropy().pick(PayloadDefect::ALL);
            let grow = arbitrary.entropy().flag();
            let case = OutboundCase::new(&mut arbitrary);
            let foreign = OutboundCase::new(&mut arbitrary);
            runtime.block_on(async {
                let mut payload = case.payload(&receiver).await;
                let rows = case.acks.len();
                match defect {
                    PayloadDefect::ForeignBody => {
                        if foreign.schema.compiled.arrow_schema()
                            == case.schema.compiled.arrow_schema()
                        {
                            return;
                        }
                        payload.batch_ipc = foreign.payload(&receiver).await.batch_ipc;
                    }
                    PayloadDefect::MetadataCount => {
                        if grow || payload.metadata.is_empty() {
                            payload
                                .metadata
                                .push(RuntimeRecordMetadata::test().to_remote());
                        } else {
                            payload.metadata.pop();
                        }
                    }
                    PayloadDefect::AckCount => {
                        if grow || payload.acks.is_empty() {
                            payload.acks.push(None);
                        } else {
                            payload.acks.pop();
                        }
                    }
                    PayloadDefect::EmptyKey => payload.branch = unknown_branch(Vec::new()),
                    PayloadDefect::KeyFieldName => {
                        payload.branch = unknown_branch(vec![RemoteRuntimeField {
                            name: "not a field name".to_string(),
                            value: RemoteRuntimeValue::Bool(true),
                        }]);
                    }
                    PayloadDefect::KeyDatetime => {
                        payload.branch = unknown_branch(vec![RemoteRuntimeField {
                            name: "at".to_string(),
                            value: RemoteRuntimeValue::Datetime("yesterday".to_string()),
                        }]);
                    }
                    PayloadDefect::KeyFloat => {
                        payload.branch = unknown_branch(vec![RemoteRuntimeField {
                            name: "ratio".to_string(),
                            value: RemoteRuntimeValue::F64(f64::NAN),
                        }]);
                    }
                }
                check_refusal(&receiver, &case, payload, defect, rows).await;
            });
        });
}

async fn check_refusal(
    receiver: &Runtime,
    case: &OutboundCase,
    mut payload: RelayPayload,
    defect: PayloadDefect,
    rows: usize,
) {
    let metadata = payload.metadata.len();
    let acks = payload.acks.len();
    let refused = receiver
        .decode_remote_rows(&case.schema.compiled, &mut payload)
        .await;
    let Err(refused) = refused else {
        panic!("a payload with a {defect:?} defect is refused");
    };
    assert_eq!(
        refused.current_context(),
        &defect.expected(metadata, acks, rows),
        "the receiver names the payload's defect: {refused:?}"
    );
}
