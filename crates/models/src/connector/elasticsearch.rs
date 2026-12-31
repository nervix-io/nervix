//! Elasticsearch clients and provisioned index and data stream emitters in Plexus.
//!
//! Layer: vocabulary.
//! - **Owns.** The client and emitter Models, external target names, the document mapping contract,
//!   and the options and bounds exposed by each writer.
//! - **Depends on.** The driver-free declarations and common emitter vocabulary.
//! - **Must not know.** The HTTP client, Arrow encoding, or Elasticsearch's live index state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the Elasticsearch Models")
)]

use nervix_connector_elasticsearch_declarations::{
    CONNECT_TIMEOUT, DATA_STREAM_TIMESTAMP, DATA_STREAM_WRITER, INDEX_WRITER, MAX_BULK_REPLY_BYTES,
    MAX_INDEX_METADATA_BYTES, MAX_INDEX_NAME_BYTES, TIMEOUT,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{configured_client::configured_client, entity_union::connector_emitters};
use crate::{
    BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, ClientName,
    ConnectorKind, ConnectorOutcome, DeclaredBounds, DeclaredBuffer, DeclaredWait,
    EmitterBatchLegality, EmitterBodyForm, EmitterClientReference, EmitterDeclaration,
    EmitterEntityBody, EmitterEntityCapabilities, EmitterReference, EmitterReferenceKind,
    EmitterValueMapping, EmitterValueMappings, Expression, ExternalCodeDeclaration,
    ExternalNameError, ExternalOutcomeDeclaration, ExternalResponseCode, LocatorDeclaration,
    LocatorName, OmittedDeadline, OptionDeclaration, OptionForm, OptionPresence, OptionValue,
    ScalarEncoding, StoreEncoding, StoreEncodings, StoreScalar, WaitBound,
};

configured_client!(Elasticsearch: required_request_limit, CreateClientElasticsearch => ElasticsearchConfigEntry);

pub use nervix_connector_elasticsearch_declarations::{
    DATA_STREAM_TIMESTAMP as ELASTICSEARCH_DATA_STREAM_TIMESTAMP,
    MAX_DOCUMENT_ID_BYTES as ELASTICSEARCH_MAX_DOCUMENT_ID_BYTES,
    admits_document_id_size as admits_elasticsearch_document_id_size,
};

pub const ELASTICSEARCH_DOCUMENT_ID: &str = "_id";

/// A separately projected document ID. Its projection field is fixed and is not a `VALUES` key.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ElasticsearchDocumentId(EmitterValueMapping);

impl ElasticsearchDocumentId {
    pub fn new(expression: Expression) -> Self {
        Self(EmitterValueMapping {
            column: ELASTICSEARCH_DOCUMENT_ID.to_string(),
            expression,
        })
    }

    pub fn expression(&self) -> &Expression {
        &self.0.expression
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ElasticsearchIndexEmitter {
    pub client: ClientName,
    pub index: ElasticsearchIndexName,
    pub document_id: Option<ElasticsearchDocumentId>,
    pub mode: ElasticsearchIndexPublishingMode,
    pub values: Vec<EmitterValueMapping>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ElasticsearchDataStreamEmitter {
    pub client: ClientName,
    pub stream: ElasticsearchDataStreamName,
    pub document_id: Option<ElasticsearchDocumentId>,
    pub mode: ElasticsearchDataStreamPublishingMode,
    pub values: Vec<EmitterValueMapping>,
}

pub const ELASTICSEARCH_STORE_ENCODINGS: StoreEncodings = {
    use StoreEncoding as E;
    use StoreScalar as S;
    const SCALARS: [ScalarEncoding; StoreScalar::COUNT] = [
        ScalarEncoding::new(S::Bool, E::exact("boolean")),
        ScalarEncoding::new(S::U8, E::exact("short")),
        ScalarEncoding::new(S::I8, E::exact("byte")),
        ScalarEncoding::new(S::U16, E::exact("integer")),
        ScalarEncoding::new(S::I16, E::exact("short")),
        ScalarEncoding::new(S::U32, E::exact("long")),
        ScalarEncoding::new(S::I32, E::exact("integer")),
        ScalarEncoding::new(S::U64, E::exact("unsigned_long")),
        ScalarEncoding::new(S::I64, E::exact("long")),
        ScalarEncoding::new(S::F32, E::exact("finite float")),
        ScalarEncoding::new(S::F64, E::exact("finite double")),
        ScalarEncoding::new(S::String, E::exact("keyword or text with stored source")),
        ScalarEncoding::new(S::Bytes, E::exact("binary as standard padded base64")),
        ScalarEncoding::new(
            S::Datetime,
            E::exact("date_nanos or a whole-millisecond date"),
        ),
        ScalarEncoding::new(
            S::Duration,
            E::Rejected {
                reason: "Elasticsearch has no exact DURATION field",
            },
        ),
        ScalarEncoding::new(
            S::Decimal,
            E::Rejected {
                reason: "Elasticsearch has no exact DECIMAL field",
            },
        ),
    ];
    StoreEncodings::new(SCALARS, "Elasticsearch stored JSON arrays", SCALARS)
};

pub const ELASTICSEARCH_DOCUMENT_ID_OPTION: OptionDeclaration = OptionDeclaration {
    keywords: "DOCUMENT ID",
    presence: OptionPresence::Optional { default: None },
    form: OptionForm::Value {
        value: OptionValue::DocumentId,
        example: "DOCUMENT ID input.event_id",
    },
};

const PROVISIONED: OptionDeclaration = OptionDeclaration {
    keywords: "PROVISIONED",
    presence: OptionPresence::Required,
    form: OptionForm::Value {
        value: OptionValue::Marker,
        example: "PROVISIONED",
    },
};

const fn external_outcome(
    code: &'static str,
    outcome: ConnectorOutcome,
) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Text(code),
        outcome,
    }
}

pub const ELASTICSEARCH_ERROR_TYPES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "Elasticsearch error type",
    form: "the structured error type identifier",
    example: "version_conflict_engine_exception",
    outcomes: &[
        external_outcome(
            "version_conflict_engine_exception",
            ConnectorOutcome::RecordRejection,
        ),
        external_outcome(
            "content_too_long_exception",
            ConnectorOutcome::RecordRejection,
        ),
        external_outcome(
            "request_entity_too_large_exception",
            ConnectorOutcome::RecordRejection,
        ),
        external_outcome(
            "document_parsing_exception",
            ConnectorOutcome::RecordRejection,
        ),
        external_outcome(
            "mapper_parsing_exception",
            ConnectorOutcome::RecordRejection,
        ),
        external_outcome(
            "invalid_index_name_exception",
            ConnectorOutcome::Misconfiguration,
        ),
        external_outcome(
            "index_not_found_exception",
            ConnectorOutcome::Misconfiguration,
        ),
        external_outcome(
            "resource_not_found_exception",
            ConnectorOutcome::Misconfiguration,
        ),
        external_outcome("security_exception", ConnectorOutcome::Misconfiguration),
        external_outcome(
            "cluster_block_exception",
            ConnectorOutcome::Misconfiguration,
        ),
        external_outcome(
            "strict_dynamic_mapping_exception",
            ConnectorOutcome::Misconfiguration,
        ),
        external_outcome(
            "es_rejected_execution_exception",
            ConnectorOutcome::Transient,
        ),
        external_outcome("too_many_requests_exception", ConnectorOutcome::Transient),
        external_outcome("circuit_breaking_exception", ConnectorOutcome::Transient),
        external_outcome("unavailable_shards_exception", ConnectorOutcome::Transient),
    ],
};

const BULK_REQUEST_BUFFER: DeclaredBuffer = DeclaredBuffer {
    name: BufferName::new("bulk_request"),
    owner: crate::BufferOwner::Operation,
    counting: BufferCounting::WithHolder,
    holds: "one encoded bulk request and its document positions",
    bound: BufferBound::Bounded {
        capacity: BufferCapacity::Within {
            capacity: &BufferCapacity::BatchBytes(crate::BufferLimitScope::PerRequest),
            enclosing: &BufferCapacity::BatchMessages(crate::BufferLimitScope::PerRequest),
        },
        overflow: BufferOverflow::RefuseOversized,
    },
};

const BULK_REPLY_BUFFER: DeclaredBuffer = DeclaredBuffer {
    name: BufferName::new("bulk_reply"),
    owner: crate::BufferOwner::Operation,
    counting: BufferCounting::WithHolder,
    holds: "one bulk reply and its checked item results",
    bound: BufferBound::Bounded {
        capacity: BufferCapacity::Scoped {
            capacity: &BufferCapacity::Bytes(MAX_BULK_REPLY_BYTES),
            scope: crate::BufferLimitScope::PerResponse,
        },
        overflow: BufferOverflow::FailPublish,
    },
};

const INDEX_METADATA_BUFFER: DeclaredBuffer = DeclaredBuffer {
    name: BufferName::new("index_metadata"),
    owner: crate::BufferOwner::Operation,
    counting: BufferCounting::WithHolder,
    holds: "one index metadata reply",
    bound: BufferBound::Bounded {
        capacity: BufferCapacity::Scoped {
            capacity: &BufferCapacity::Bytes(MAX_INDEX_METADATA_BYTES),
            scope: crate::BufferLimitScope::PerResponse,
        },
        overflow: BufferOverflow::FailPublish,
    },
};

const BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        BULK_REQUEST_BUFFER,
        BULK_REPLY_BUFFER,
        INDEX_METADATA_BUFFER,
    ],
    waits: &[
        DeclaredWait {
            wait: "a place on the named client",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "name resolution, connection and TLS negotiation",
            bound: WaitBound::Key {
                key: CONNECT_TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "the entire metadata or bulk request through the last response byte",
            bound: WaitBound::Key {
                key: TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
    ],
    driver_limits: &[
        "A request holds only as many documents as can fit their verified answers into the 16 MiB \
         reply limit.",
    ],
};

const DATA_STREAM_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        BULK_REQUEST_BUFFER,
        BULK_REPLY_BUFFER,
        INDEX_METADATA_BUFFER,
        DeclaredBuffer {
            name: BufferName::new("stream_metadata"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::WithHolder,
            holds: "one data stream metadata reply, also while checking a bulk reply across \
                    rollover",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Scoped {
                    capacity: &BufferCapacity::Bytes(MAX_INDEX_METADATA_BYTES),
                    scope: crate::BufferLimitScope::PerResponse,
                },
                overflow: BufferOverflow::FailPublish,
            },
        },
    ],
    ..BOUNDS
};

impl EmitterDeclaration for ElasticsearchIndexEmitter {
    const STORE_ENCODINGS: Option<&'static StoreEncodings> = Some(&ELASTICSEARCH_STORE_ENCODINGS);

    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::new(&[
            crate::ConnectorEvent::ElasticsearchCreateWithShardShortfall,
        ]),
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::Elasticsearch),
        body: EmitterBodyForm::Values,
        payload: crate::EmitterPayloadFormat::ElasticsearchBulk,
        batch: EmitterBatchLegality::Required { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: ElasticsearchIndexPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Partial(crate::PartialTransfers {
            unit: crate::TransferUnit::ElasticsearchBulkDocuments,
            modes: &[crate::EmitterPublishingModeKind::RequestAck],
            transports: crate::LostInFlightTransports::Any,
        }),
        locator: Some(LocatorDeclaration {
            keywords: "INDEX",
            name: LocatorName::External(ElasticsearchIndexName::DECLARATION),
        }),
        options: &[PROVISIONED, ELASTICSEARCH_DOCUMENT_ID_OPTION],
        envelope: &[],
        external_code: Some(ELASTICSEARCH_ERROR_TYPES),
        bounds: BOUNDS,
    };
}

impl EmitterDeclaration for ElasticsearchDataStreamEmitter {
    const STORE_ENCODINGS: Option<&'static StoreEncodings> = Some(&ELASTICSEARCH_STORE_ENCODINGS);
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        publishing_modes: ElasticsearchDataStreamPublishingMode::KINDS,
        locator: Some(LocatorDeclaration {
            keywords: "DATA STREAM",
            name: LocatorName::External(ElasticsearchDataStreamName::DECLARATION),
        }),
        bounds: DATA_STREAM_BOUNDS,
        ..ElasticsearchIndexEmitter::CAPABILITIES
    };
}

impl EmitterEntityBody for ElasticsearchIndexEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Elasticsearch,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    fn mapped_value_types(&self) -> Option<crate::MappedValueTypes> {
        Some(crate::MappedValueTypes::Document {
            encodings: &ELASTICSEARCH_STORE_ENCODINGS,
            required_values: &[],
        })
    }

    fn value_mappings(&self) -> EmitterValueMappings<'_> {
        document_mappings(self.document_id.as_ref(), &self.values)
    }

    /// Elasticsearch keeps a document's ID beside its fields, so only `DOCUMENT ID` writes
    /// `_id`. A field has a name, and no name holds a NUL.
    fn check_value_key(&self, key: &str) -> Result<(), ExternalNameError> {
        check_document_key(key)
    }
}

impl EmitterEntityBody for ElasticsearchDataStreamEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Elasticsearch,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    fn mapped_value_types(&self) -> Option<crate::MappedValueTypes> {
        Some(crate::MappedValueTypes::Document {
            encodings: &ELASTICSEARCH_STORE_ENCODINGS,
            required_values: &[DATA_STREAM_TIMESTAMP],
        })
    }

    fn value_mappings(&self) -> EmitterValueMappings<'_> {
        document_mappings(self.document_id.as_ref(), &self.values)
    }

    fn check_value_key(&self, key: &str) -> Result<(), ExternalNameError> {
        check_document_key(key)
    }
}

fn document_mappings<'a>(
    document_id: Option<&'a ElasticsearchDocumentId>,
    values: &'a [EmitterValueMapping],
) -> EmitterValueMappings<'a> {
    EmitterValueMappings {
        document_id: document_id.map(|id| &id.0),
        ..EmitterValueMappings::values(values)
    }
}

fn check_document_key(key: &str) -> Result<(), ExternalNameError> {
    if key.is_empty() {
        return Err(ExternalNameError::Empty);
    }
    if key == ELASTICSEARCH_DOCUMENT_ID {
        return Err(ExternalNameError::Reserved {
            name: ELASTICSEARCH_DOCUMENT_ID,
        });
    }
    if key.contains('\0') {
        return Err(ExternalNameError::InvalidChar { ch: '\0' });
    }
    Ok(())
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ElasticsearchIndexEmitterChange {
    Index(ElasticsearchIndexName),
    DocumentId(ElasticsearchDocumentId),
    DropDocumentId,
    Mode(ElasticsearchIndexPublishingMode),
}

impl crate::EmitterEntityChange for ElasticsearchIndexEmitterChange {
    type Entity = ElasticsearchIndexEmitter;

    fn apply_to(
        &self,
        entity: &mut Self::Entity,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Index(index) => entity.index = index.clone(),
            Self::DocumentId(id) => entity.document_id = Some(id.clone()),
            Self::DropDocumentId => drop_document_id(&mut entity.document_id, INDEX_WRITER)?,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Index(index) => format!("SET INDEX {}", crate::string_literal(index.as_str())),
            Self::DocumentId(id) => format!(
                "SET DOCUMENT ID {}",
                crate::expression_to_plexus(id.expression())?
            ),
            Self::DropDocumentId => "DROP DOCUMENT ID".to_owned(),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ElasticsearchDataStreamEmitterChange {
    DataStream(ElasticsearchDataStreamName),
    DocumentId(ElasticsearchDocumentId),
    DropDocumentId,
    Mode(ElasticsearchDataStreamPublishingMode),
}

impl crate::EmitterEntityChange for ElasticsearchDataStreamEmitterChange {
    type Entity = ElasticsearchDataStreamEmitter;

    fn apply_to(
        &self,
        entity: &mut Self::Entity,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::DataStream(stream) => entity.stream = stream.clone(),
            Self::DocumentId(id) => entity.document_id = Some(id.clone()),
            Self::DropDocumentId => drop_document_id(&mut entity.document_id, DATA_STREAM_WRITER)?,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::DataStream(stream) => {
                format!("SET DATA STREAM {}", crate::string_literal(stream.as_str()))
            }
            Self::DocumentId(id) => format!(
                "SET DOCUMENT ID {}",
                crate::expression_to_plexus(id.expression())?
            ),
            Self::DropDocumentId => "DROP DOCUMENT ID".to_owned(),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

fn drop_document_id(
    document_id: &mut Option<ElasticsearchDocumentId>,
    entity: crate::EmitterEntityKind,
) -> error_stack::Result<(), crate::AlterEmitterError> {
    if document_id.take().is_none() {
        return Err(error_stack::Report::new(
            crate::AlterEmitterError::OptionNotWritten {
                entity,
                option: ELASTICSEARCH_DOCUMENT_ID_OPTION.keywords,
            },
        ));
    }
    Ok(())
}

connector_emitters! {
    connector Elasticsearch = "ELASTICSEARCH";
    /// What an Elasticsearch emitter writes.
    pub enum ElasticsearchEmitter;
    /// A publishing-policy change for an Elasticsearch emitter.
    pub enum ElasticsearchIndexEmitterMode;
    /// One change to the Elasticsearch emitter body.
    pub enum ElasticsearchEmitterChange;
    /// The Elasticsearch entities an emitter can write.
    pub enum ElasticsearchEmitterEntity {
        Index(ElasticsearchIndexEmitter, ElasticsearchIndexPublishingMode, ElasticsearchIndexEmitterChange) = "INDEX";
        DataStream(ElasticsearchDataStreamEmitter, ElasticsearchDataStreamPublishingMode, ElasticsearchDataStreamEmitterChange) = "DATA STREAM";
    }
}

super::publishing::emitter_modes! {
    pub enum ElasticsearchIndexPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::publishing::emitter_modes! {
    pub enum ElasticsearchDataStreamPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::external_name::external_names! {
    /// The literal name of an existing Elasticsearch index.
    pub struct ElasticsearchIndexName => elasticsearch_index_name,
        label "elasticsearch_index", example "device-readings";
}

super::external_name::external_names! {
    /// The literal name of an existing Elasticsearch data stream.
    pub struct ElasticsearchDataStreamName => elasticsearch_index_name,
        label "elasticsearch_data_stream", example "device-events";
}

fn elasticsearch_index_name(text: &str) -> Result<(), ExternalNameError> {
    super::external_name::require_length(text, MAX_INDEX_NAME_BYTES)?;
    if text == "." {
        return Err(ExternalNameError::Reserved { name: "." });
    }
    if text == ".." {
        return Err(ExternalNameError::Reserved { name: ".." });
    }
    if let Some(ch @ ('_' | '-' | '+')) = text.chars().next() {
        return Err(ExternalNameError::InvalidFirstChar { ch });
    }
    if let Some(ch) = text.chars().find(|ch| {
        ch.is_whitespace()
            || ch.is_control()
            || ch.is_uppercase()
            || matches!(
                ch,
                '\\' | '/'
                    | '*'
                    | '?'
                    | '"'
                    | '<'
                    | '>'
                    | '|'
                    | ','
                    | '#'
                    | ':'
                    | '{'
                    | '}'
                    | '['
                    | ']'
                    | '%'
            )
    }) {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;
    use crate::{EmitterRetryPolicy, LostInFlightAction, RetryPolicy};

    #[test]
    fn a_document_field_has_a_name_and_only_document_id_writes_the_id() {
        let emitter = ElasticsearchIndexEmitter {
            client: ClientName::try_from("writer").assured("the fixture is a client name"),
            index: ElasticsearchIndexName::parse("readings").assured("the fixture is an index"),
            document_id: None,
            mode: ElasticsearchIndexPublishingMode::Ack {
                retry_policy: EmitterRetryPolicy {
                    pacing: RetryPolicy {
                        backoff: "250ms".to_string(),
                        max_backoff: "30s".to_string(),
                    },
                    give_up_after: None,
                    lost_in_flight: Some(LostInFlightAction::Fail),
                },
            },
            values: Vec::new(),
        };
        for name in ["device", "_ID", "id", "reading.value", "Größe"] {
            assert_eq!(emitter.check_value_key(name), Ok(()), "{name:?}");
        }
        for (name, refusal) in [
            ("", ExternalNameError::Empty),
            (
                "_id",
                ExternalNameError::Reserved {
                    name: ELASTICSEARCH_DOCUMENT_ID,
                },
            ),
            ("device\0", ExternalNameError::InvalidChar { ch: '\0' }),
        ] {
            assert_eq!(emitter.check_value_key(name), Err(refusal), "{name:?}");
        }
    }
}
