//! Decode rejection tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** The record a codec refusal becomes, its transport position, the fields it names and
//!   how it is reported when no arm of the ingestor handles it.
//! - **Depends on.** The runtime's codec compilation, its runtime event bus and its test fixtures.
//! - **Must not know.** An ingestor driver or how an ingestor host settles a payload on its transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{IngestMetadataRow, NoIngestHeaders};
use nervix_execution::Executor;
use nervix_models::{
    CodecWireFormat, CreateCodec, CreateSchema, CreateWireSchema, JsonType, ParseAsType,
    ResolvedCodecWireFormat, SchemaField, WireSchemaField,
};

use super::{
    ingest_metadata::IngestMetadataProjection,
    message_error_decode::{RefusalContext, offer_refused_payload},
    *,
};
use crate::runtime_schema::{CodecError, compile_codec, compile_schema};

/// A strict JSON codec whose one field is a required integer.
fn event_codec() -> Arc<CompiledCodec> {
    let schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("event"),
        fields: vec![SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }));
    compile_codec(
        &CreateCodec {
            labels: Default::default(),
            name: named("event_codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: named("event_wire"),
            },
            schema: named("event"),
            encoding_rules: Vec::new(),
        },
        schema,
        ResolvedCodecWireFormat::Json(
            (&CreateWireSchema {
                labels: Default::default(),
                name: named("event_wire"),
                strictness: Default::default(),
                fields: vec![WireSchemaField {
                    name: named("user_id"),
                    ty: JsonType::Integer,
                    optional: false,
                }],
            })
                .into(),
        ),
    )
    .assured("the event codec compiles")
}

/// The report `codec` refuses `payload` with, as an ingest group decodes it.
async fn refusal(codec: &Arc<CompiledCodec>, payload: &[u8]) -> Report<CodecError> {
    let mut decoder = JsonDecoder::default();
    let mut records = codec.schema().batch_builder(1);
    let decoded = decode_ingested_payload(
        &Executor::default(),
        codec,
        payload,
        &mut decoder,
        &mut records,
        usize::try_from(nervix_models::PayloadUnfoldLimit::DEFAULT).expect("default fits usize"),
    )
    .await;
    match decoded {
        Err(PayloadDecodeFailure::Codec(report)) => report,
        Err(PayloadDecodeFailure::NotAdmitted(refusal)) => {
            panic!("an idle executor unfolded nothing for a JSON codec: {refusal:?}")
        }
        Ok(messages) => panic!("the test payload decoded into {messages} messages"),
    }
}

fn kafka_metadata() -> IngestMetadataRow<'static> {
    IngestMetadataRow {
        position: Some(nervix_connector::IngestTransportPosition::Kafka {
            topic: "orders",
            partition: 3,
            offset: 42,
        }),
        ..IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0))
    }
}

fn occurred_at() -> Timestamp {
    Timestamp::from_unix_nanos(1_700_000_000_000_000_000)
}

#[nervix_primitives::test]
async fn a_refused_field_is_named_with_its_codec_and_its_kafka_position() {
    let codec = event_codec();
    let report = refusal(&codec, br#"{"user_id":"one"}"#).await;
    let rejection = DecodeRejection::new(&codec, &kafka_metadata(), &report, occurred_at());

    assert_eq!(
        rejection.refused_by,
        DecodeRefuser::Codec(CodecName::from(&codec.name))
    );
    assert_eq!(
        rejection.position,
        Some(TransportPosition::Kafka {
            topic: "orders".to_string(),
            partition: 3,
            offset: 42,
        })
    );
    assert_eq!(
        rejection
            .fields
            .iter()
            .map(FieldPath::as_str)
            .collect::<Vec<_>>(),
        ["user_id"]
    );
    assert_eq!(rejection.message, format!("{report:#}"));
    assert_eq!(rejection.occurred_at, occurred_at());
    assert_eq!(
        rejection.to_string(),
        format!(
            "{} at {}: codec 'event_codec' refused the payload from Kafka topic 'orders' \
             partition 3 offset 42: {report:#}",
            rejection.reference,
            occurred_at().to_rfc3339()
        )
    );
}

#[nervix_primitives::test]
async fn a_payload_that_is_not_json_names_no_field_and_a_header_source_no_position() {
    let codec = event_codec();
    let report = refusal(&codec, b"not json").await;
    let headers =
        IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0));
    let rejection = DecodeRejection::new(&codec, &headers, &report, occurred_at());

    assert_eq!(rejection.position, None);
    assert!(rejection.fields.is_empty());
    assert_eq!(
        rejection.to_string(),
        format!(
            "{} at {}: codec 'event_codec' refused the payload: {report:#}",
            rejection.reference,
            occurred_at().to_rfc3339()
        )
    );
}

#[nervix_primitives::test]
async fn a_syslog_peer_is_the_position_of_its_frame() {
    let codec = event_codec();
    let report = refusal(&codec, b"{}").await;
    let peer = "192.0.2.7:514"
        .parse()
        .assured("the peer is a socket address literal");
    let rejection = DecodeRejection::new(
        &codec,
        &IngestMetadataRow {
            position: Some(nervix_connector::IngestTransportPosition::Syslog { peer }),
            ..IngestMetadataRow::headers(&NoIngestHeaders, &nervix_connector::NoIngestMetadata(0))
        },
        &report,
        occurred_at(),
    );

    let position = rejection
        .position
        .as_ref()
        .assured("a syslog frame names its peer");
    assert_eq!(*position, TransportPosition::Syslog { peer });
    assert_eq!(position.to_string(), "syslog peer 192.0.2.7:514");
    assert_eq!(
        rejection
            .fields
            .iter()
            .map(FieldPath::as_str)
            .collect::<Vec<_>>(),
        ["user_id"],
        "a missing field is named at fault"
    );
}

#[nervix_primitives::test]
async fn each_rejection_has_a_reference_of_its_own() {
    let codec = event_codec();
    let report = refusal(&codec, b"not json").await;
    let first = DecodeRejection::new(&codec, &kafka_metadata(), &report, occurred_at());
    let second = DecodeRejection::new(&codec, &kafka_metadata(), &report, occurred_at());

    assert_ne!(first.reference, second.reference);
    assert_eq!(first.reference.get_version_num(), 7);
}

/// A rejection no arm of the ingestor handles, here under a routing that gives the ingestor none,
/// is reported after the ingestor's name and domain, and its payload is consumed: its
/// acknowledgement resolves as done.
#[nervix_primitives::test]
async fn a_rejection_no_arm_handles_is_reported_and_its_payload_consumed() {
    let runtime = Runtime::default();
    let mut events = runtime.subscribe_events();
    let codec = event_codec();
    let report = refusal(&codec, br#"{"user_id":"one"}"#).await;
    let rejection = DecodeRejection::new(&codec, &kafka_metadata(), &report, occurred_at());
    let domain = domain("orders");
    let ingestor: IngestorName = named("orders_source");
    let node = NodeRef::new(ModelKind::Ingestor, ingestor.clone());
    let routing: SharedDomainRouting = nervix_primitives::sync::StdArc::new(
        nervix_primitives::publication::ArcSwap::from_pointee(DomainRoutingSnapshot::default()),
    );
    let (acks, completion) = AckSet::root();

    offer_refused_payload(
        &runtime,
        RefusalContext {
            routing: &routing,
            domain: &domain,
            node: &node,
            metadata: &IngestMetadataProjection::none(),
        },
        RefusedPayload {
            bytes: None,
            metadata: None,
            acks,
        },
        rejection.raised(),
    )
    .await;

    assert_eq!(completion.wait().await, AckOutcome::Ack);
    let RuntimeEvent::Error(message) = events
        .recv()
        .await
        .assured("a rejection no arm handles is reported to the node's observers");
    assert_eq!(
        message.message,
        format!(
            "ingestor 'orders_source' message error in domain 'orders': decode rejection \
             {rejection}"
        )
    );
    assert_eq!(
        message.error,
        Some(ReportedError {
            class: MessageErrorClass::CODEC,
            node: node.clone(),
        })
    );
}

/// A message a paced poll read but its connector could not decode is a decode rejection that
/// names the connector, renders the connector's whole cause once, and names no position or field.
#[test]
fn a_message_its_connector_could_not_decode_is_a_decode_rejection_of_the_connector() {
    #[derive(Debug, thiserror::Error)]
    #[error("the sample value is not a number")]
    struct NotANumber;

    let report = error_stack::Report::new(NotANumber).change_context(
        nervix_connector::IngestorError::Decode {
            connector: ConnectorKind::Prometheus.keyword(),
        },
    );

    let rejection = DecodeRejection::undecodable(ConnectorKind::Prometheus, &report, occurred_at());

    assert_eq!(
        rejection.refused_by,
        DecodeRefuser::Connector(ConnectorKind::Prometheus)
    );
    assert_eq!(rejection.position, None);
    assert!(rejection.fields.is_empty());
    assert_eq!(
        rejection.message,
        "PROMETHEUS ingestor could not decode one message it read: the sample value is not a \
         number"
    );
    assert_eq!(rejection.occurred_at, occurred_at());
    assert_eq!(
        rejection.to_string(),
        format!(
            "{} at {}: connector PROMETHEUS refused the payload: {}",
            rejection.reference,
            occurred_at().to_rfc3339(),
            rejection.message
        )
    );
}
