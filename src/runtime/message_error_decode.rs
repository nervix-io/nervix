//! The record of a payload its ingestor's codec or connector definitively refused to decode, and
//! how the ingestor's general error policy reports it.
//!
//! Layer: data plane.
//! - **Owns.** Turning one codec refusal of an ingestor payload, or one message a paced poll read
//!   but its connector could not decode, into its decode rejection, naming the transport position
//!   its ingest metadata row carries, and reporting the rejection under the ingestor's
//!   `ON GENERAL ERROR` policy.
//! - **Depends on.** The codec's report, the ingestor's ingest metadata row, the message-error
//!   vocabulary and the node's runtime event bus.
//! - **Must not know.** The payload's bytes, the ingestor's driver, or how the host settles the
//!   payload's position on its transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{fmt, net::SocketAddr};

use nervix_connector::{IngestMetadataRow, IngestTransportPosition};
use nervix_models::ConnectorKind;
use nervix_primitives::time::uuid_v7;
use uuid::Uuid;

use super::*;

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

/// What one ingestor's intake on this node consumes the payloads its codec refuses with, resolved
/// once when the intake starts: the ingestor's general error policy, the node's count of such
/// payloads and the status `DESCRIBE INGESTOR` reads the last of them from.
#[derive(Clone)]
pub(super) struct DecodeRejections {
    policy: GeneralErrorPolicy,
    count: prometheus::IntCounter,
    status: Arc<IngestorStatus>,
    /// The ingestor's error counters, which count every decode rejection under its class.
    errors: NodeMessageErrors,
}

impl DecodeRejections {
    pub(super) fn new(
        policy: GeneralErrorPolicy,
        count: prometheus::IntCounter,
        status: Arc<IngestorStatus>,
        errors: NodeMessageErrors,
    ) -> Self {
        Self {
            policy,
            count,
            status,
            errors,
        }
    }

    pub(super) fn policy(&self) -> &GeneralErrorPolicy {
        &self.policy
    }

    /// Consumes the payload `rejection` stands for: reports it under the policy of `ingestor`,
    /// counts it, and publishes it as the ingestor's last decode rejection on this node.
    pub(super) fn consume(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        ingestor: &IngestorName,
        rejection: DecodeRejection,
    ) {
        runtime.report_decode_rejection(domain, ingestor, &self.policy, &rejection);
        self.count.inc();
        self.errors
            .count(DecodeRejection::CLASS, DecodeRejection::OPERATION);
        self.status.record_decode_rejection(rejection);
    }
}

impl Runtime {
    /// Reports `rejection` under the `ON GENERAL ERROR` policy of `ingestor`, whose codec refused
    /// the payload.
    ///
    /// No policy fails the payload, because presenting it again would repeat the refusal: its
    /// ingestor consumes it whatever the policy says. `IGNORE` reports nothing, and `LOG` publishes
    /// the rejection as a runtime event and logs its fields. Either way the record stays visible
    /// in `DESCRIBE INGESTOR`, which the ingestor host publishes it to.
    pub(in crate::runtime) fn report_decode_rejection(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        policy: &GeneralErrorPolicy,
        rejection: &DecodeRejection,
    ) {
        match policy {
            GeneralErrorPolicy::Ignore => {
                debug!(
                    domain = domain.as_str(),
                    ingestor = ingestor.as_str(),
                    error_reference = %rejection.reference,
                    refused_by = %rejection.refused_by,
                    "consumed a payload its codec or connector refused under an IGNORE general \
                     error policy"
                );
            }
            GeneralErrorPolicy::Log => {
                self.inner.events.report_node_error(
                    format!(
                        "ingestor '{}' general error in domain '{}': decode rejection {rejection}",
                        ingestor.as_str(),
                        domain.as_str(),
                    ),
                    ReportedError {
                        class: DecodeRejection::CLASS,
                        node: NodeRef::new(ModelKind::Ingestor, ingestor.clone()),
                    },
                );
                warn!(
                    domain = domain.as_str(),
                    node_kind = ModelKind::Ingestor.as_str(),
                    node = ingestor.as_str(),
                    error_reference = %rejection.reference,
                    error_class = DecodeRejection::CLASS.as_str(),
                    error_operation = DecodeRejection::OPERATION.as_ref(),
                    refused_by = %rejection.refused_by,
                    rejection = %rejection,
                    "runtime node consumed a payload its codec or connector refused"
                );
            }
        }
    }
}

#[cfg(test)]
#[path = "message_error_decode_tests.rs"]
mod tests;
