//! The record of a payload its ingestor's codec or connector definitively refused to decode, and
//! how a payload that failed before it became rows reaches its ingestor's own error arms.
//!
//! Layer: data plane.
//! - **Owns.** Turning one codec refusal of an ingestor payload, or one message a paced poll read
//!   but its connector could not decode, into its decode rejection, naming the transport position
//!   its ingest metadata row carries, and offering a payload that failed before it became rows to
//!   its ingestor's own error arms with its bytes and transport facts.
//! - **Depends on.** The codec's report, the ingestor's ingest metadata row, the domain's routing
//!   publication and the error arm handling.
//! - **Must not know.** The ingestor's driver, or how the host settles the payload's position on
//!   its transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{fmt, net::SocketAddr};

use nervix_connector::{IngestMetadataRow, IngestTransportPosition};
use nervix_models::ConnectorKind;
use nervix_primitives::time::uuid_v7;
use uuid::Uuid;

use super::{
    ingest_group::RefusedPayloadBytes,
    ingest_metadata::IngestMetadataBuilders,
    message_error_arms::{FailedPayload, UnfinishedErrorEnding},
    *,
};

/// Where on its transport a refused payload was read, as its ingestor's ingest metadata row names
/// it, owned so that it outlives the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TransportPosition {
    /// The topic, partition and offset of a Kafka record.
    Kafka {
        topic: String,
        partition: i32,
        offset: i64,
    },
    /// The peer a syslog frame came from.
    Syslog { peer: SocketAddr },
}

impl TransportPosition {
    /// The owned copy of a position a message lends.
    pub(super) fn retain(position: IngestTransportPosition<'_>) -> Self {
        match position {
            IngestTransportPosition::Kafka {
                topic,
                partition,
                offset,
            } => Self::Kafka {
                topic: topic.to_string(),
                partition,
                offset,
            },
            IngestTransportPosition::Syslog { peer } => Self::Syslog { peer },
        }
    }

    /// This position as a row lends it.
    pub(super) fn borrowed(&self) -> IngestTransportPosition<'_> {
        match self {
            Self::Kafka {
                topic,
                partition,
                offset,
            } => IngestTransportPosition::Kafka {
                topic,
                partition: *partition,
                offset: *offset,
            },
            Self::Syslog { peer } => IngestTransportPosition::Syslog { peer: *peer },
        }
    }
}

impl fmt::Display for TransportPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Kafka {
                topic,
                partition,
                offset,
            } => write!(
                formatter,
                "Kafka topic '{topic}' partition {partition} offset {offset}"
            ),
            Self::Syslog { peer } => write!(formatter, "syslog peer {peer}"),
        }
    }
}

/// What refused to decode a payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DecodeRefuser {
    /// The ingestor's codec, which refused the payload the ingestor read.
    Codec(CodecName),
    /// The ingestor's connector, which could not decode one message of its source's answer into a
    /// payload, such as a Prometheus sample whose value is not a number.
    Connector(ConnectorKind),
}

impl fmt::Display for DecodeRefuser {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Codec(codec) => write!(formatter, "codec '{}'", codec.as_str()),
            Self::Connector(connector) => write!(formatter, "connector {connector}"),
        }
    }
}

/// A payload its ingestor's codec or connector definitively refused to decode, as the message
/// error that remains of it once the ingestor consumed it.
///
/// Presenting the payload again would only repeat the refusal, so the payload is consumed rather
/// than retried. Every decode rejection has the class [`Self::CLASS`] and the operation
/// [`Self::OPERATION`]. It never holds the payload: its message is the refuser's own diagnostic,
/// which names what is at fault and never a payload value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodeRejection {
    /// The rejection's stable reference, a UUIDv7.
    pub(crate) reference: Uuid,
    pub(crate) refused_by: DecodeRefuser,
    /// Where the ingestor read the payload, when its metadata names a position.
    pub(crate) position: Option<TransportPosition>,
    /// The fields the codec named at fault.
    pub(crate) fields: SortedSet<FieldPath>,
    /// The codec's diagnostic, its whole chain rendered once.
    pub(crate) message: String,
    pub(crate) occurred_at: Timestamp,
}

impl DecodeRejection {
    /// The payload does not satisfy its codec's contract.
    pub(crate) const CLASS: MessageErrorClass = MessageErrorClass::CODEC;
    pub(crate) const OPERATION: MessageErrorOperation = MessageErrorOperation::Decode;

    /// The rejection of the payload an ingestor read at `metadata` and `codec` refused with `report`,
    /// when the ingestor took it in at `occurred_at`.
    pub(super) fn new(
        codec: &CompiledCodec,
        metadata: &IngestMetadataRow<'_>,
        report: &Report<CodecError>,
        occurred_at: Timestamp,
    ) -> Self {
        let mut fields = Vec::new();
        collect_refused_fields(report, &mut fields);
        Self {
            reference: uuid_v7(),
            refused_by: DecodeRefuser::Codec(CodecName::from(&codec.name)),
            position: metadata.position.map(TransportPosition::retain),
            fields: SortedSet::from_unsorted(fields),
            message: format!("{report:#}"),
            occurred_at,
        }
    }

    /// The rejection of one message a paced poll of the `connector` ingestor read and could not
    /// decode, for the typed cause `report`, when the poll was observed at `occurred_at`. A poll
    /// names no transport position and no field.
    pub(super) fn undecodable(
        connector: ConnectorKind,
        report: &Report<nervix_connector::IngestorError>,
        occurred_at: Timestamp,
    ) -> Self {
        Self {
            reference: uuid_v7(),
            refused_by: DecodeRefuser::Connector(connector),
            position: None,
            fields: SortedSet::new(),
            message: format!("{report:#}"),
            occurred_at,
        }
    }
}

impl DecodeRejection {
    /// The message error the rejection raises on its ingestor, whose message begins
    /// `decode rejection`.
    pub(super) fn raised(&self) -> RaisedMessageError {
        RaisedMessageError {
            reference: self.reference,
            class: Self::CLASS,
            message: format!("decode rejection {self}"),
            operation: Self::OPERATION,
            operation_index: None,
            fields: self.fields.clone(),
            occurred_at: self.occurred_at,
            external_code: None,
            retry_after: None,
        }
    }
}

impl fmt::Display for DecodeRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} at {}: {} refused the payload",
            self.reference,
            self.occurred_at.to_rfc3339(),
            self.refused_by
        )?;
        if let Some(position) = &self.position {
            write!(formatter, " from {position}")?;
        }
        write!(formatter, ": {}", self.message)
    }
}

/// Collects the fields the codec contexts of `report` name at fault, including those of the message
/// an unfolding payload failed in, which its context keeps as a report of its own.
fn collect_refused_fields(report: &Report<CodecError>, fields: &mut Vec<FieldPath>) {
    for frame in report.frames() {
        let Some(context) = frame.downcast_ref::<CodecError>() else {
            continue;
        };
        if let Some(field) = context.field() {
            fields.push(FieldPath::new(field));
        }
        if let CodecError::Unfold { cause, .. } = context {
            collect_refused_fields(cause, fields);
        }
    }
}

/// What one ingestor's intake on this node consumes the payloads its codec refuses with, bound
/// when the intake starts: the routing publication of the domain execution the ingestor belongs
/// to, whose ingestor's own error arms handle and count each refusal, the metadata the ingestor's
/// programs and arms read, the node's count of such payloads and the status `DESCRIBE INGESTOR`
/// reads the last of them from.
#[derive(Clone)]
pub(super) struct DecodeRejections {
    executor: Executor,
    routing: SharedDomainRouting,
    metadata: Arc<IngestMetadataProjection>,
    count: prometheus::IntCounter,
    status: Arc<IngestorStatus>,
}

/// The payload a decode rejection stands for, as the ingestor's arms read it.
pub(super) struct RefusedPayload<'a> {
    /// The payload's bytes, which the ingestor keeps only where an arm reads `error.payload`.
    pub(super) bytes: Option<bytes::Bytes>,
    /// The payload's transport facts, when the ingestor read it from a transport.
    pub(super) metadata: Option<&'a IngestMetadataRow<'a>>,
    /// What the payload's acknowledgement waits for: what the ingestor's arms send of it.
    pub(super) acks: AckSet,
}

impl DecodeRejections {
    pub(super) fn new(
        executor: Executor,
        routing: SharedDomainRouting,
        metadata: Arc<IngestMetadataProjection>,
        count: prometheus::IntCounter,
        status: Arc<IngestorStatus>,
    ) -> Self {
        Self {
            executor,
            routing,
            metadata,
            count,
            status,
        }
    }

    /// Whether the payloads the ingestor's codec refuses keep their bytes for its own arms: only
    /// while an arm of its current list reads `error.payload`.
    pub(super) fn refused_bytes(&self, ingestor: &IngestorName) -> RefusedPayloadBytes {
        refused_payload_bytes(
            &self.routing,
            &NodeRef::new(ModelKind::Ingestor, ingestor.clone()),
        )
    }

    /// Consumes the payload `rejection` stands for: offers its error to the ingestor's own arms,
    /// counts it, and publishes it as the ingestor's last decode rejection on this node. Whatever
    /// the arms do, the payload is consumed: presenting it again would repeat the refusal, so the
    /// arms only keep what they send of it, and `refused.acks` resolves once they have.
    pub(super) async fn consume(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        ingestor: &IngestorName,
        rejection: DecodeRejection,
        refused: RefusedPayload<'_>,
    ) {
        let error = rejection.raised();
        let node = NodeRef::new(ModelKind::Ingestor, ingestor.clone());
        offer_refused_payload(
            runtime,
            RefusalContext {
                executor: &self.executor,
                routing: &self.routing,
                domain,
                node: &node,
                metadata: &self.metadata,
            },
            refused,
            error,
        )
        .await;
        self.count.inc();
        self.status.record_decode_rejection(rejection);
    }

    /// Offers `error`, the outside system's refusal of one of the ingestor's polls, to its own
    /// arms, with the answer's `body` as `error.payload` where an arm reads it and `row` as its
    /// transport facts. Nothing of the answer is taken in, whatever the arms do.
    pub(super) async fn consume_refused_poll(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        ingestor: &IngestorName,
        error: RaisedMessageError,
        refused: RefusedPoll<'_>,
    ) {
        let node = NodeRef::new(ModelKind::Ingestor, ingestor.clone());
        let bytes = match (self.refused_bytes(ingestor), refused.body) {
            (RefusedPayloadBytes::Keep, Some(body)) => Some(bytes::Bytes::from(body)),
            (RefusedPayloadBytes::Keep | RefusedPayloadBytes::Discard, _) => None,
        };
        offer_refused_payload(
            runtime,
            RefusalContext {
                executor: &self.executor,
                routing: &self.routing,
                domain,
                node: &node,
                metadata: &self.metadata,
            },
            RefusedPayload {
                bytes,
                metadata: Some(refused.row),
                acks: AckSet::empty(),
            },
            error,
        )
        .await;
    }
}

/// A poll's answer the outside system refused, as its ingestor's arms read it.
pub(super) struct RefusedPoll<'a> {
    /// The answer's body, where the connector read it whole within its bound.
    pub(super) body: Option<Vec<u8>>,
    /// The answer's transport facts.
    pub(super) row: &'a IngestMetadataRow<'a>,
}

/// Where a payload that failed before it became rows is offered to its ingestor's own arms.
pub(super) struct RefusalContext<'a> {
    /// The ingestor's executor, which its arms' programs run through.
    pub(super) executor: &'a Executor,
    /// The routing publication of the domain execution the ingestor belongs to.
    pub(super) routing: &'a SharedDomainRouting,
    pub(super) domain: &'a DomainName,
    pub(super) node: &'a NodeRef,
    /// The metadata the ingestor's programs and arms read of each payload.
    pub(super) metadata: &'a Arc<IngestMetadataProjection>,
}

/// Offers `error`, of a payload that failed before it became rows, to the ingestor's own arms
/// under the domain's current routing, and consumes the payload whatever they do.
pub(super) async fn offer_refused_payload(
    runtime: &Runtime,
    context: RefusalContext<'_>,
    refused: RefusedPayload<'_>,
    error: RaisedMessageError,
) {
    offer_refused_payload_with_batch_rows(runtime, context, refused, None, error).await;
}

/// Like [`offer_refused_payload`], passing the batch row count for a client producer payload so
/// ingest metadata projections that include `payload.rows` populate every declared column.
pub(super) async fn offer_refused_payload_with_batch_rows(
    runtime: &Runtime,
    context: RefusalContext<'_>,
    refused: RefusedPayload<'_>,
    batch_rows: Option<usize>,
    error: RaisedMessageError,
) {
    let RefusalContext {
        executor,
        routing,
        domain,
        node,
        metadata,
    } = context;
    let RefusedPayload {
        bytes,
        metadata: row,
        acks,
    } = refused;
    let routing = routing.load_full();
    let ingest_metadata = match row {
        Some(row) => refused_payload_metadata(metadata, row, batch_rows),
        None => None,
    };
    let occurred_at = error.occurred_at;
    let taken_in = RuntimeRecordMetadata::from_ingested_at_watermarks(occurred_at, occurred_at);
    let handling = runtime.handle_payload_message_error(
        MessageErrorSourceContext {
            executor,
            routing: Some(&routing),
            domain,
            node_kind: node.kind,
            node: &node.identifier,
            execution_now: occurred_at,
        },
        FailedPayload {
            acks: &acks,
            metadata: &taken_in,
            ingest_metadata: ingest_metadata.as_ref(),
            bytes: bytes.as_ref(),
        },
        error,
        UnfinishedErrorEnding::Consume,
    );
    // Boxed, because only a refused payload runs its ingestor's arms, and the future of every
    // intake would carry them otherwise.
    Box::pin(handling).await;
}

/// Whether a payload `node` refuses before it becomes rows keeps its bytes for the node's own arms,
/// under the domain's current routing.
pub(super) fn refused_payload_bytes(
    routing: &SharedDomainRouting,
    node: &NodeRef,
) -> RefusedPayloadBytes {
    let routing = routing.load();
    match routing.error_arms.node(node) {
        Some(errors) if errors.node_reads_payload() => RefusedPayloadBytes::Keep,
        Some(_) | None => RefusedPayloadBytes::Discard,
    }
}

/// The transport facts of one refused payload, as its ingestor's arms read them: the metadata
/// fields the ingestor's programs and arms read, and its headers. A metadata value the fields
/// cannot hold leaves the arms without the payload's facts rather than failing its error.
fn refused_payload_metadata(
    projection: &Arc<IngestMetadataProjection>,
    row: &IngestMetadataRow<'_>,
    batch_rows: Option<usize>,
) -> Option<IngestFilterMapMetadata> {
    let mut builders = IngestMetadataBuilders::new(projection.clone(), 1);
    if let Err(error) = builders.append(row, batch_rows) {
        debug!(
            error = %format_args!("{error:#}"),
            "a refused payload's metadata does not fit its declared fields"
        );
        return None;
    }
    match builders.finish() {
        Ok(metadata) => Some(metadata),
        Err(error) => {
            debug!(
                error = %format_args!("{error:#}"),
                "a refused payload's metadata does not fit its declared fields"
            );
            None
        }
    }
}

#[cfg(test)]
#[path = "message_error_decode_tests.rs"]
mod tests;
