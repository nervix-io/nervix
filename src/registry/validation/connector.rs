//! What each external system requires of the model that talks to it.
//!
//! Layer: decisions.
//!
//! - **Owns.** The ingestor and emitter contracts: the client an ingestor or emitter may use, the
//!   publishing and mapping rules of each emitter, the headers each side supports, the timestamp
//!   source an ingestor declares, and the hostnames and paths a listener claims.
//! - **Depends on.** The connector Models and the schema rules.
//! - **Must not know.** How a connector is instantiated or driven.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_jaq::{CompiledJaqProgram, StatefulJaqProgram};
use nervix_models::{
    Assignment, AssignmentTarget, ClientConfigBlock, ClientConfigEntity, ClientConfigEntry,
    ClientDeadline, ClientIngestMode, CodecBatchContainer, CreateClientHttp, CreateCodec,
    CreateEmitter, CreateIngestor, CreateSchema, CreateSignalingProtocol, DomainName,
    EmitterEntity, EmitterEntityModel, EmitterEnvelope, EndpointName, EnvelopeClauseForm,
    EnvelopeClauseKind, EnvelopeValueType, Expression, FieldName, FieldScope,
    HTTP_BODY_CODE_CLAUSE, HTTP_BODY_CONDITION_CLAUSE, HostnameOwners, HttpBodyMode, HttpEmitter,
    HttpMethod, HttpOrigin, HttpRequestIngestor, HttpResponseReader, HttpResponseRules,
    IcebergCatalogProperties, IcebergStorageBackend, IcebergTableEmitter, IngestTimestampSource,
    IngestorEntity, IngestorInput, IngestorMetadataType, LiteralHeaderWrite, Model, ModelIndex,
    ModelKind, ModelName, NodeRef, OtelEmitter, OtelMappings, OtelMetricKind, OtelMetricsEmitter,
    ParseAsType, ProcessorOutput, PropertyType, RelayName, RouteConstruction, SQS_DELAY_MAXIMUM,
    SchemaField, SchemaName, SignalingWireFormat, SqsEmitter, SqsQueueEmitter, SqsQueueName,
    VhostName, parse_duration_text,
};
use nervix_primitives::sync::StdArc;
use nervix_vm::{
    CompileBinding, CompileOptions, OutputMode, SchemaSensitivity, SemanticScopePolicy,
    compile_program_with_options_for_bindings_with_sensitivity,
    infer_set_expr_types_for_bindings_with_udfs, lower_route_construction,
    lower_transforming_route,
    program::{Expr, FunctionName, Literal, Program, SpannedNode},
};

use crate::{
    emitter_execution_plan::{EmitterExecutionPlan, EmitterOrderingGroupPlan},
    registry::{
        domain_state::in_node_order,
        error::{
            ConnectorDeclarationIssue, ConnectorDurationSetting, EnvelopeValueSite,
            IngestorPayloadReadSite, OtelMappingIssue, OtelMappingSection, OtelMappingSignal,
            RateLimitMeasureIssue, RegistryError,
        },
        ingestor_delivery::IngestorDelivery,
        validation::{
            expression::{
                LookupHashMapRewriteResult, collect_program_field_refs, lookup_hash_map_bindings,
                program_uses_header_reads, rewrite_lookup_hash_map_program,
            },
            materialized_state::{
                expression_contains_nondeterministic_or_side_effect_call,
                referenced_materialized_stream_bindings,
            },
            parametrization::relay_branch_schema,
            processor::{ModelValidationContext, validate_where_program_for_internal_schemas},
            schema::{
                arrow_schema_for_internal_schema, readonly_binding_for_internal_schema,
                schema_sensitivity_for_internal_schema, writable_binding_for_internal_schema,
            },
            vm::udf_compile_options,
        },
    },
};

#[cfg(test)]
#[path = "connector_payload_tests.rs"]
mod payload_tests;

#[cfg(test)]
#[path = "connector_rate_limit_tests.rs"]
mod rate_limit_tests;

#[cfg(test)]
#[path = "connector_metadata_tests.rs"]
mod metadata_tests;

pub(in crate::registry) fn validate_ingestor_source(
    domain: &DomainName,
    identifier: &ModelName,
    ingestor: &CreateIngestor,
) -> Result<(), Report<RegistryError>> {
    if let Some(nervix_models::IngestorEntity::Websockets(
        nervix_models::WebsocketsIngestor::Connection(source),
    )) = ingestor.input.transport_entity()
    {
        nervix_models::WebsocketsUpgradeHeaders::parse(&source.headers).change_context(
            RegistryError::InvalidWebsocketsUpgradeHeaders {
                domain: domain.clone(),
                ingestor: identifier.clone(),
            },
        )?;
    }
    let invalid = |reason: String| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason,
        })
    };
    if let Some(nervix_models::IngestorEntity::Http(nervix_models::HttpIngestor::Request(source))) =
        ingestor.input.transport_entity()
    {
        HttpMethod::parse(&source.method, HttpBodyMode::WithoutBody).change_context_lazy(|| {
            RegistryError::InvalidHttpRequestMethod {
                domain: domain.clone(),
                ingestor: identifier.clone(),
            }
        })?;
    }
    if let Some(unmet) = ingestor.input.unmet_delivery() {
        return Err(Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: nervix_models::NodeRef::new(
                nervix_models::ModelKind::Ingestor,
                identifier.clone(),
            ),
            issue: ConnectorDeclarationIssue::Delivery(unmet),
        }));
    }
    validate_ingestor_rate_limit_clauses(domain, identifier, &ingestor.input)?;
    let quiesce = ingestor.input.quiesce();
    if !ingestor.input.supports_quiesce(quiesce) {
        let mut message = format!(
            "{} ingestors do not support ON QUIESCE {}",
            ingestor.input.source_phrase(),
            quiesce.kind_label()
        );
        if let Some(acknowledgement) = ingestor.input.transport_acknowledgement()
            && nervix_models::IngestorEntityCapabilities::of(ingestor.input.entity_kind())
                .reference
                .endpoint_type()
                .is_some()
        {
            message.push_str(" with MODE ");
            message.push_str(acknowledgement.kind().phrase());
        }
        return Err(invalid(message));
    }
    match quiesce {
        nervix_models::IngestQuiesceMode::Buffer { max_size, .. }
        | nervix_models::IngestQuiesceMode::EndpointBuffer { max_size, .. } => {
            let parsed = max_size.parse::<ubyte::ByteUnit>().map_err(|error| {
                invalid(format!(
                    "invalid quiesce BUFFER MAX SIZE '{max_size}': {error}"
                ))
            })?;
            if parsed.as_u64() == 0 {
                return Err(invalid(
                    "quiesce BUFFER MAX SIZE must be greater than 0".to_string(),
                ));
            }
        }
        nervix_models::IngestQuiesceMode::Reject { retry_after } => {
            parse_duration_text(retry_after).map_err(|error| {
                invalid(format!(
                    "invalid quiesce REJECT RETRY AFTER duration '{retry_after}': {error}"
                ))
            })?;
        }
        nervix_models::IngestQuiesceMode::Suspend | nervix_models::IngestQuiesceMode::Drop => {}
    }
    if let IngestorInput::Client(source) = &ingestor.input {
        validate_client_ingest_mode(&source.mode, invalid)?;
    }
    if let Some(acknowledgement) = ingestor.input.transport_acknowledgement() {
        IngestorDelivery {
            domain,
            name: &ingestor.name,
        }
        .validate(acknowledgement)?;
    }
    Ok(())
}

/// A client ingestor's ACK timeout and retry policy are positive durations, and its retry ceiling
/// is at least its first backoff, so the plan and every producer read one valid policy.
fn validate_client_ingest_mode(
    mode: &ClientIngestMode,
    invalid: impl Fn(String) -> Report<RegistryError>,
) -> Result<(), Report<RegistryError>> {
    // A producer is told each policy duration in whole nanoseconds, so each must be one.
    let positive = |clause: &str, value: &str| {
        let parsed = parse_duration_text(value)
            .map_err(|error| invalid(format!("invalid {clause} duration '{value}': {error}")))?;
        if parsed.is_zero() {
            return Err(invalid(format!("{clause} must be greater than zero")));
        }
        if u64::try_from(parsed.as_nanos()).is_err() {
            return Err(invalid(format!(
                "{clause} {value} is longer than the longest duration a producer is told"
            )));
        }
        Ok(parsed)
    };
    positive("ACK TIMEOUT", &mode.ack_timeout)?;
    let backoff = positive("RETRY POLICY BACKOFF", &mode.retry_policy.backoff)?;
    let max_backoff = positive("RETRY POLICY MAX", &mode.retry_policy.max_backoff)?;
    if max_backoff < backoff {
        return Err(invalid(format!(
            "RETRY POLICY MAX {} is shorter than its BACKOFF {}",
            mode.retry_policy.max_backoff, mode.retry_policy.backoff
        )));
    }
    Ok(())
}

/// Holds an ingestor's shared and receive settings to the entity's requirements on each change.
pub(in crate::registry) fn validate_ingestor_client(
    domain: &DomainName,
    identifier: &ModelName,
    source: &IngestorEntity,
    client: &Model,
) -> Result<(), Report<RegistryError>> {
    let client = client.configured_client().verified(
        "the caller resolved this Model as a client, and every client Model is configured",
    );
    let context = || RegistryError::IngestorClientConfig {
        domain: domain.clone(),
        ingestor: identifier.clone(),
        kind: source.kind(),
        client: client.name.clone(),
    };
    let entity = ClientConfigEntity::Ingestor(source.kind());
    let entries = client.config.entries_for(entity.block());
    let schema = client.schema();
    schema
        .validate_entity_readers(&entries, entity)
        .change_context_lazy(context)?;
    source
        .validate_client_config(&entries)
        .change_context_lazy(context)?;
    schema
        .validate_entity_requirements(&entries, entity)
        .change_context_lazy(context)
}

/// Holds the client an emitter writes through to the keys its side reads, as
/// [`validate_ingestor_client`] does for an ingestor.
pub(in crate::registry) fn validate_emitter_client(
    domain: &DomainName,
    identifier: &ModelName,
    emitter: &CreateEmitter,
    client: &Model,
) -> Result<(), Report<RegistryError>> {
    let client = client.configured_client().verified(
        "the caller resolved this Model as a client, and every client Model is configured",
    );
    let context = || RegistryError::EmitterClientConfig {
        domain: domain.clone(),
        emitter: identifier.clone(),
        kind: emitter.connector.kind(),
        client: client.name.clone(),
    };
    let kind = emitter.connector.kind();
    let entity = ClientConfigEntity::Emitter(kind);
    let entries = client.config.entries_for(entity.block());
    let schema = client.schema();
    schema
        .validate_entity_readers(&entries, entity)
        .change_context_lazy(context)?;
    // Whether a write over the client's transport can break partway decides whether the emitter
    // must say what happens to the messages it wrote, and is judged on the complete result of
    // every change, a SET CLIENT or a client replaced in the same transaction included.
    let publishing = emitter.connector.publishing();
    let chosen = |key: &str| -> Option<String> {
        let entry = entries.iter().find(|entry| entry.key == key)?;
        if entry.value.contains("{{") {
            return None;
        }
        Some(entry.value.clone())
    };
    if let (Some(mode_kind), Some(retry)) = (publishing.kind(), publishing.retry_policy())
        && let Err(refusal) = nervix_models::EmitterEntityCapabilities::of(kind)
            .lost_in_flight
            .check(kind, mode_kind, retry.lost_in_flight, &chosen)
    {
        return Err(Report::new(refusal).change_context(context()));
    }
    schema
        .validate_entity_requirements(&entries, entity)
        .change_context_lazy(context)
}

pub(in crate::registry) fn validate_emitter_publishing_contract(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    emitter: &CreateEmitter,
) -> Result<(), Report<RegistryError>> {
    let invalid = |reason: String| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason,
        })
    };

    let expected = emitter.connector.capabilities().body;
    if !expected.admits(&emitter.body) {
        return Err(Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: nervix_models::NodeRef::new(
                nervix_models::ModelKind::Emitter,
                identifier.clone(),
            ),
            issue: ConnectorDeclarationIssue::Body {
                entity: emitter.connector.kind(),
                expected,
            },
        }));
    }

    if let Some(unmet) = emitter.connector.unmet_publishing() {
        return Err(Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: nervix_models::NodeRef::new(
                nervix_models::ModelKind::Emitter,
                identifier.clone(),
            ),
            issue: ConnectorDeclarationIssue::Publishing(unmet),
        }));
    }

    // The client's transport is judged where the emitter binds its client; here the entity and the
    // publishing mode alone decide whether the clause is refused, or required over every transport.
    let kind = emitter.connector.kind();
    let publishing = emitter.connector.publishing();
    let unwritten = |_: &str| -> Option<String> { None };
    if let (Some(mode_kind), Some(retry)) = (publishing.kind(), publishing.retry_policy())
        && let Err(refusal) = nervix_models::EmitterEntityCapabilities::of(kind)
            .lost_in_flight
            .check(kind, mode_kind, retry.lost_in_flight, &unwritten)
    {
        return Err(Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: nervix_models::NodeRef::new(
                nervix_models::ModelKind::Emitter,
                identifier.clone(),
            ),
            issue: ConnectorDeclarationIssue::LostInFlight(refusal),
        }));
    }

    emitter
        .validate_batch()
        .map_err(|error| invalid(error.current_context().to_string()))?;
    validate_emitter_envelope_declaration(domain, identifier, emitter)?;
    validate_emitter_publishing_durations(domain, identifier, emitter)?;

    match emitter.connector.as_ref() {
        EmitterEntity::Sqs(SqsEmitter::Queue(SqsQueueEmitter {
            queue, fifo_group, ..
        })) => {
            let fifo_queue = queue.is_fifo();
            if fifo_queue && fifo_group.is_none() {
                return Err(invalid(format!(
                    "SQS FIFO queue '{queue}' requires FIFO GROUP"
                )));
            }
            if !fifo_queue && fifo_group.is_some() {
                return Err(invalid(format!(
                    "SQS FIFO GROUP requires a queue name ending in .fifo, found '{queue}'"
                )));
            }
            validate_sqs_queue_envelope(domain, identifier, queue, &emitter.envelope)?;
        }
        EmitterEntity::Otel(connector) => {
            validate_otel_mapping_contract(domain, identifier, connector)?;
        }
        EmitterEntity::Nats(nervix_models::NatsEmitter::Subject(_)) => {
            validate_nats_reply_subject(domain, identifier, &emitter.envelope)?;
        }
        EmitterEntity::Prometheus(nervix_models::PrometheusEmitter::Exposition(exposition)) => {
            validate_prometheus_exposition_contract(
                domain, identifier, models, emitter, exposition,
            )?;
        }
        EmitterEntity::Client(_)
        | EmitterEntity::Http(_)
        | EmitterEntity::Kafka(_)
        | EmitterEntity::Pulsar(_)
        | EmitterEntity::RabbitMq(_)
        | EmitterEntity::Redis(_)
        | EmitterEntity::Mqtt(_)
        | EmitterEntity::Nats(nervix_models::NatsEmitter::Stream(_))
        | EmitterEntity::ZeroMq(_)
        | EmitterEntity::Syslog(_)
        | EmitterEntity::Sentry(_)
        | EmitterEntity::Iceberg(_)
        | EmitterEntity::ClickHouse(_)
        | EmitterEntity::BigQuery(_)
        | EmitterEntity::Elasticsearch(_)
        | EmitterEntity::Postgres(_)
        | EmitterEntity::MySql(_)
        | EmitterEntity::MongoDb(_)
        | EmitterEntity::Snowflake(_) => {}
    }

    validate_emitter_value_keys(domain, identifier, emitter)?;
    Ok(())
}

/// Validates the durations declared in an emitter's `MODE` retry policy and acknowledgement
/// timeout, when the entity carries them.
fn validate_emitter_publishing_durations(
    domain: &DomainName,
    identifier: &ModelName,
    emitter: &CreateEmitter,
) -> Result<(), Report<RegistryError>> {
    let invalid = |reason: String| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason,
        })
    };

    if let Some(retry) = emitter.connector.publishing().retry_policy() {
        let pacing = &retry.pacing;
        let backoff = parse_duration_text(&pacing.backoff).map_err(|error| {
            invalid(format!(
                "invalid MODE RETRY POLICY BACKOFF '{}': {error}",
                pacing.backoff
            ))
        })?;
        let max_backoff = parse_duration_text(&pacing.max_backoff).map_err(|error| {
            invalid(format!(
                "invalid MODE RETRY POLICY MAX '{}': {error}",
                pacing.max_backoff
            ))
        })?;
        if backoff.is_zero() {
            return Err(invalid(
                "MODE RETRY POLICY BACKOFF must be greater than zero".to_string(),
            ));
        }
        if max_backoff < backoff {
            return Err(invalid(format!(
                "MODE RETRY POLICY MAX '{}' must be at least BACKOFF '{}'",
                pacing.max_backoff, pacing.backoff
            )));
        }
        // `GIVE UP AFTER 0s` is a limit too: the emitter never retries.
        if let Some(give_up_after) = &retry.give_up_after {
            parse_duration_text(give_up_after).map_err(|error| {
                invalid(format!(
                    "invalid MODE RETRY POLICY GIVE UP AFTER '{give_up_after}': {error}"
                ))
            })?;
        }
    }

    if let Some(timeout) = emitter.connector.publishing().ack_timeout() {
        let timeout = parse_duration_text(timeout)
            .map_err(|error| invalid(format!("invalid MODE ACK TIMEOUT '{timeout}': {error}")))?;
        if timeout.is_zero() {
            return Err(invalid(
                "MODE ACK TIMEOUT must be greater than zero".to_string(),
            ));
        }
    }

    Ok(())
}

/// Validates a `PROMETHEUS EXPOSITION EMITTER`'s `HELP`, required `'value'` key, `LABELS` names,
/// and cross-emitter family consistency within `domain`.
fn validate_prometheus_exposition_contract(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    emitter: &CreateEmitter,
    exposition: &nervix_models::PrometheusExpositionEmitter,
) -> Result<(), Report<RegistryError>> {
    let invalid = |issue| {
        Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Emitter, identifier.clone()),
            issue,
        })
    };
    if exposition.metric.help.as_deref() == Some("") {
        return Err(invalid(ConnectorDeclarationIssue::EmptyPrometheusHelp));
    }
    let required_value = nervix_models::defined_names(nervix_models::ConnectorKind::Prometheus)
        .values_for(nervix_models::EmitterEntityKind::Prometheus(
            nervix_models::PrometheusEmitterEntity::Exposition,
        ))
        .assured("Prometheus exposition declares a closed VALUES contract")
        .shapes[0]
        .fields
        .first()
        .assured("Prometheus exposition declares the value field")
        .key;
    if !exposition
        .values
        .iter()
        .any(|mapping| mapping.column == required_value)
    {
        return Err(invalid(ConnectorDeclarationIssue::MissingRequiredValue {
            key: required_value,
        }));
    }
    let mut labels = std::collections::BTreeSet::new();
    let is_histogram = matches!(
        exposition.metric.kind,
        nervix_models::PrometheusMetricKind::Histogram { .. }
    );
    for mapping in &exposition.labels {
        if let Err(cause) = nervix_models::PrometheusLabelName::parse(&mapping.column) {
            return Err(
                cause.change_context(RegistryError::InvalidConnectorDeclaration {
                    domain: domain.clone(),
                    node: NodeRef::new(ModelKind::Emitter, identifier.clone()),
                    issue: ConnectorDeclarationIssue::InvalidPrometheusLabelName {
                        key: mapping.column.clone(),
                    },
                }),
            );
        }
        if is_histogram && mapping.column == nervix_models::PROMETHEUS_HISTOGRAM_BUCKET_LABEL {
            return Err(invalid(
                ConnectorDeclarationIssue::ReservedPrometheusHistogramLabel {
                    key: mapping.column.clone(),
                },
            ));
        }
        if !labels.insert(mapping.column.as_str()) {
            return Err(invalid(ConnectorDeclarationIssue::DuplicateLabel {
                key: mapping.column.clone(),
            }));
        }
    }
    for model in models.models() {
        let Model::Emitter(other) = model else {
            continue;
        };
        if other.name == emitter.name {
            continue;
        }
        let EmitterEntity::Prometheus(nervix_models::PrometheusEmitter::Exposition(
            other_exposition,
        )) = other.connector.as_ref()
        else {
            continue;
        };
        if other_exposition.metric.name != exposition.metric.name {
            continue;
        }
        let mismatch = match (&other_exposition.metric.kind, &exposition.metric.kind) {
            (
                nervix_models::PrometheusMetricKind::Histogram {
                    buckets: other_buckets,
                },
                nervix_models::PrometheusMetricKind::Histogram { buckets },
            ) if other_buckets != buckets => Some("histogram buckets do not match".to_owned()),
            (other_kind, kind) if other_kind != kind => Some(format!(
                "metric kind {} does not match {}",
                kind.as_ref(),
                other_kind.as_ref()
            )),
            _ if other_exposition.metric.help != exposition.metric.help => {
                Some("HELP text does not match".to_owned())
            }
            _ => {
                let other_labels: std::collections::BTreeSet<&str> = other_exposition
                    .labels
                    .iter()
                    .map(|mapping| mapping.column.as_str())
                    .collect();
                if other_labels != labels {
                    Some("label names do not match".to_owned())
                } else {
                    None
                }
            }
        };
        if let Some(reason) = mismatch {
            return Err(Report::new(RegistryError::PrometheusMetricFamilyMismatch {
                domain: domain.clone(),
                emitter: identifier.clone(),
                other: ModelName::from(&other.name),
                metric: exposition.metric.name.as_str().to_owned(),
                reason,
            }));
        }
    }
    Ok(())
}

/// A literal reply subject is known before execution; computed subjects are validated by the
/// connector when each record is handed over.
fn validate_nats_reply_subject(
    domain: &DomainName,
    identifier: &ModelName,
    envelope: &EmitterEnvelope,
) -> Result<(), Report<RegistryError>> {
    let Some(Expression::Literal(nervix_models::Literal::String(reply))) = &envelope.reply_to
    else {
        return Ok(());
    };
    nervix_models::NatsPublishSubjectName::try_from(reply.as_str()).map_err(|cause| {
        Report::new(cause).change_context(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Emitter, identifier.clone()),
            issue: ConnectorDeclarationIssue::NatsReplySubject,
        })
    })?;
    Ok(())
}

/// Each declared direct-value body names at least one distinct destination column. Protocol
/// entities validate their named fields before this common column rule.
fn validate_emitter_value_keys(
    domain: &DomainName,
    identifier: &ModelName,
    emitter: &CreateEmitter,
) -> error_stack::Result<(), RegistryError> {
    let Some(types) = emitter.connector.mapped_value_types() else {
        return Ok(());
    };
    let mappings = emitter.connector.value_mappings();
    let invalid = |issue| {
        Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: nervix_models::NodeRef::new(
                nervix_models::ModelKind::Emitter,
                identifier.clone(),
            ),
            issue,
        })
    };
    if mappings.values.is_empty() {
        return Err(invalid(ConnectorDeclarationIssue::EmptyValues));
    }
    let mut keys = HashSet::default();
    let mut bigquery_lower_keys = HashSet::default();
    for mapping in mappings.values {
        if let Err(reason) = emitter.connector.check_value_key(&mapping.column) {
            return Err(invalid(ConnectorDeclarationIssue::ValueKey {
                entity: emitter.connector.kind(),
                key: mapping.column.clone(),
                reason,
            }));
        }
        if matches!(emitter.connector.as_ref(), EmitterEntity::BigQuery(_))
            && !bigquery_lower_keys.insert(mapping.column.to_ascii_lowercase())
        {
            return Err(invalid(ConnectorDeclarationIssue::DuplicateValue {
                key: mapping.column.clone(),
            }));
        }
        if !keys.insert(mapping.column.as_str()) {
            return Err(invalid(ConnectorDeclarationIssue::DuplicateValue {
                key: mapping.column.clone(),
            }));
        }
    }
    for required in types.required_document_values() {
        if !keys.contains(required.key) {
            return Err(invalid(ConnectorDeclarationIssue::MissingRequiredValue {
                key: required.key,
            }));
        }
    }
    Ok(())
}

pub(in crate::registry) fn validate_direct_value_mappings(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    emitter: &CreateEmitter,
    input_schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    let mappings = emitter
        .connector
        .value_mappings()
        .declared()
        .collect::<Vec<_>>();
    if mappings.is_empty() {
        return Ok(());
    }

    let assignments = mappings
        .iter()
        .enumerate()
        .map(|(index, mapping)| {
            let field = FieldName::parse(&format!("c{index}"))
                .assured("c followed by decimal digits is a valid generated field name");
            Assignment {
                target: AssignmentTarget::bare(field),
                value: mapping.mapping.expression.clone(),
            }
        })
        .collect();
    let program = lower_route_construction(
        &RouteConstruction {
            assignments,
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_write("input", "emitted"),
    )
    .map_err(|reason| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("emitter VALUES is invalid: {reason}"),
        })
    })?;
    let empty_output = nervix_primitives::sync::StdArc::new(arrow_schema::Schema::new(Vec::<
        arrow_schema::Field,
    >::new(
    )));
    let bindings = [
        CompileBinding::writeonly("emitted", empty_output),
        readonly_binding_for_internal_schema("input", input_schema),
        readonly_binding_for_internal_schema("message", input_schema),
    ];
    let udf_signatures = udf_compile_options(models, CompileOptions::default()).udf_signatures;
    let inferred =
        match infer_set_expr_types_for_bindings_with_udfs(&program, bindings, udf_signatures) {
            Ok(inferred) => inferred,
            Err(error) => {
                let mappings_by_span = program
                    .inner
                    .set
                    .iter()
                    .zip(&mappings)
                    .map(|((_, expression), mapping)| (expression.span, mapping))
                    .collect::<HashMap<_, _>>();
                let context = match mappings_by_span.get(&error.current_context().span) {
                    Some(mapping) => RegistryError::InvalidConnectorDeclaration {
                        domain: domain.clone(),
                        node: nervix_models::NodeRef::new(
                            nervix_models::ModelKind::Emitter,
                            identifier.clone(),
                        ),
                        issue: ConnectorDeclarationIssue::MappedExpressionInference {
                            section: mapping.section,
                            key: mapping.mapping.column.clone(),
                        },
                    },
                    None => RegistryError::InvalidModel {
                        domain: domain.as_str().to_string(),
                        identifier: identifier.as_str().to_string(),
                        reason: format!(
                            "emitter VALUES type inference failed: {}",
                            error.current_context().message
                        ),
                    },
                };
                return Err(error.change_context(context));
            }
        };
    let invalid = |issue| {
        Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: nervix_models::NodeRef::new(
                nervix_models::ModelKind::Emitter,
                identifier.clone(),
            ),
            issue,
        })
    };
    let types = emitter.connector.mapped_value_types().ok_or_else(|| {
        invalid(ConnectorDeclarationIssue::MissingMappedValueContract {
            entity: emitter.connector.kind(),
        })
    })?;
    for (index, field) in inferred.iter().enumerate() {
        let mapping = mappings
            .get(index)
            .assured("one unique generated field is inferred for each VALUES mapping");
        let expected = types
            .value_type(mapping.section, &mapping.mapping.column)
            .ok_or_else(|| {
                invalid(ConnectorDeclarationIssue::UnsupportedMappedKey {
                    section: mapping.section,
                    key: mapping.mapping.column.clone(),
                })
            })?;
        let store = match types {
            nervix_models::MappedValueTypes::Columns(encodings) => Some(encodings),
            nervix_models::MappedValueTypes::Document { encodings, .. }
                if mapping.section == nervix_models::MappedValueSection::Values =>
            {
                Some(encodings)
            }
            _ => None,
        };
        if let Some(encodings) = store
            && let Some(refusal) = encodings.type_refusal(&field.data_type)
        {
            let issue = match refusal {
                nervix_models::StoreTypeRefusal::Unsupported { position, reason } => {
                    ConnectorDeclarationIssue::RejectedType {
                        section: mapping.section,
                        key: mapping.mapping.column.clone(),
                        position,
                        entity: emitter.connector.kind(),
                        reason,
                    }
                }
                nervix_models::StoreTypeRefusal::DecimalPrecision {
                    decimal,
                    maximum_digits,
                    nested,
                } => ConnectorDeclarationIssue::StoreDecimalPrecision {
                    section: mapping.section,
                    key: mapping.mapping.column.clone(),
                    entity: emitter.connector.kind(),
                    decimal,
                    maximum_digits,
                    nested,
                },
                nervix_models::StoreTypeRefusal::DecimalScale {
                    decimal,
                    maximum_scale,
                    nested,
                } => ConnectorDeclarationIssue::StoreDecimalScale {
                    section: mapping.section,
                    key: mapping.mapping.column.clone(),
                    entity: emitter.connector.kind(),
                    decimal,
                    maximum_scale,
                    nested,
                },
                nervix_models::StoreTypeRefusal::ListLevels {
                    levels,
                    maximum_levels,
                } => ConnectorDeclarationIssue::StoreListLevels {
                    section: mapping.section,
                    key: mapping.mapping.column.clone(),
                    entity: emitter.connector.kind(),
                    levels,
                    maximum_levels,
                },
            };
            return Err(invalid(issue));
        }
        if !expected.admits(&field.data_type) {
            return Err(invalid(ConnectorDeclarationIssue::MappedType {
                section: mapping.section,
                key: mapping.mapping.column.clone(),
                expected,
                actual: field.data_type.clone(),
            }));
        }
        if field.nullable && mapping.section == nervix_models::MappedValueSection::Values {
            let required = types.required_document_values();
            if let Some(field) = required
                .iter()
                .find(|field| field.key == mapping.mapping.column)
            {
                return Err(invalid(ConnectorDeclarationIssue::NullableDocumentValue {
                    key: field.key,
                }));
            }
        }
        if mapping.section == nervix_models::MappedValueSection::DocumentId {
            if field.nullable {
                return Err(invalid(
                    ConnectorDeclarationIssue::NullableElasticsearchDocumentId,
                ));
            }
            let maximum = nervix_models::ELASTICSEARCH_MAX_DOCUMENT_ID_BYTES;
            if let Expression::Literal(nervix_models::Literal::String(id)) =
                &mapping.mapping.expression
                && !nervix_models::admits_elasticsearch_document_id_size(id.len())
            {
                return Err(invalid(
                    ConnectorDeclarationIssue::ElasticsearchDocumentIdSize { maximum },
                ));
            }
        }
        if field.sensitive {
            return Err(Report::new(RegistryError::SensitiveEmitterValue {
                domain: domain.clone(),
                emitter: identifier.clone(),
                connector: emitter.connector.transport_label(),
                target: mapping.mapping.column.clone(),
            }));
        }
        if matches!(emitter.connector.as_ref(), EmitterEntity::BigQuery(_)) {
            validate_bigquery_direct_value_field(
                domain,
                identifier,
                &mapping.mapping.column,
                &field.data_type,
                field.nullable,
            )?;
        }
    }
    Ok(())
}

fn validate_bigquery_direct_value_field(
    domain: &DomainName,
    identifier: &ModelName,
    column: &str,
    data_type: &arrow_schema::DataType,
    nullable: bool,
) -> Result<(), Report<RegistryError>> {
    // Check BigQuery's 15 nested RECORD/STRUCT limit for optional/nested lists,
    // and verify any DECIMAL fits within BIGNUMERIC bounds (<= 38 integer, <= 38 frac).
    let mut depth = 0usize;
    let mut ty = data_type;
    let mut is_top = true;
    while let arrow_schema::DataType::List(inner)
    | arrow_schema::DataType::FixedSizeList(inner, _) = ty
    {
        if !is_top || nullable {
            depth += 1;
        }
        is_top = false;
        ty = inner.data_type();
    }
    if depth > 15 {
        return Err(Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "BIGQUERY TABLE VALUES key '{column}' requires {depth} nested RECORD levels, \
                 exceeding BigQuery's limit of 15"
            ),
        }));
    }
    if let arrow_schema::DataType::Decimal128(precision, scale)
    | arrow_schema::DataType::Decimal256(precision, scale) = ty
    {
        let int_digits = i32::from(*precision) - i32::from(*scale);
        if *scale < 0 || *scale > 38 || int_digits > 38 {
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "BIGQUERY TABLE VALUES key '{column}' decimal precision/scale ({precision}, \
                     {scale}) exceeds BigQuery BIGNUMERIC bounds (at most 38 integer digits and \
                     38 fractional digits)"
                ),
            }));
        }
    }
    Ok(())
}

/// Checks that the codec a batching emitter encodes through has a container its emitter can publish
/// one batch in.
pub(in crate::registry) fn validate_emitter_batch_container(
    domain: &DomainName,
    identifier: &ModelName,
    emitter: &CreateEmitter,
    codec: &CreateCodec,
) -> Result<(), Report<RegistryError>> {
    let invalid = |reason: String| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason,
        })
    };
    if emitter.batch.is_none() {
        return Ok(());
    }
    let container = codec.wire_format.batch_container();
    if let CodecBatchContainer::Undeclared = container {
        return Err(invalid(format!(
            "a batching emitter requires protobuf codec '{}' to declare a BATCH MESSAGE, because \
             protobuf has no self-delimiting sequence",
            codec.name.as_str()
        )));
    }
    if emitter.connector.requires_batch_transformation() && container.transformation().is_none() {
        return Err(invalid(format!(
            "a batching {} emitter requires codec '{}' to declare an ON EMITTING BATCH \
             transformation, because one envelope carries at most one event",
            emitter.connector.transport_label(),
            codec.name.as_str()
        )));
    }
    Ok(())
}

fn validate_otel_mapping_contract(
    domain: &DomainName,
    identifier: &ModelName,
    connector: &OtelEmitter,
) -> error_stack::Result<(), RegistryError> {
    let signal = match connector {
        OtelEmitter::Logs(_) => OtelMappingSignal::Logs,
        OtelEmitter::Traces(_) => OtelMappingSignal::Traces,
        OtelEmitter::Metrics(OtelMetricsEmitter { metric, .. }) => match metric.kind {
            OtelMetricKind::Gauge => OtelMappingSignal::MetricGauge,
            OtelMetricKind::Sum { .. } => OtelMappingSignal::MetricSum,
            OtelMetricKind::Histogram { .. } => OtelMappingSignal::MetricHistogram,
        },
    };

    let invalid = |issue| {
        Report::new(RegistryError::InvalidOtelMapping {
            domain: domain.clone(),
            identifier: identifier.clone(),
            issue,
        })
    };

    let OtelMappings {
        values,
        attributes,
        resource,
        scope: _,
    } = connector.mappings();
    let types = nervix_models::EmitterEntityBody::mapped_value_types(connector)
        .verified("every OTEL signal declares its mapped field types");
    let mut value_expressions = HashMap::default();
    for mapping in values {
        if types
            .value_type(nervix_models::MappedValueSection::Values, &mapping.column)
            .is_none()
        {
            return Err(invalid(OtelMappingIssue::UnsupportedValue {
                signal,
                key: mapping.column.clone(),
            }));
        }
        if value_expressions
            .insert(mapping.column.as_str(), &mapping.expression)
            .is_some()
        {
            return Err(invalid(OtelMappingIssue::DuplicateValue {
                signal,
                key: mapping.column.clone(),
            }));
        }
    }
    for field in connector.value_fields() {
        if let Some(expression) = value_expressions.get(field.key) {
            if !nervix_models::value_rule_admits_literal(field.rule, expression) {
                return Err(invalid(OtelMappingIssue::LiteralValue {
                    signal,
                    key: field.key,
                    rule: field.rule,
                }));
            }
            continue;
        }
        if !field.presence.is_required(connector.is_delta()) {
            continue;
        }
        let issue = match field.presence {
            nervix_models::ValueFieldPresence::Delta => OtelMappingIssue::MissingDeltaValue {
                signal,
                key: field.key,
            },
            nervix_models::ValueFieldPresence::Required
            | nervix_models::ValueFieldPresence::Optional => OtelMappingIssue::MissingValue {
                signal,
                key: field.key,
            },
        };
        return Err(invalid(issue));
    }

    for (section, mappings) in [
        (OtelMappingSection::Attributes, attributes),
        (OtelMappingSection::Resource, resource),
    ] {
        let mut keys = HashSet::default();
        for mapping in mappings {
            if !keys.insert(mapping.column.as_str()) {
                return Err(invalid(OtelMappingIssue::DuplicateMetadata {
                    signal,
                    section,
                    key: mapping.column.clone(),
                }));
            }
        }
    }

    Ok(())
}

pub(in crate::registry) fn validate_sqs_fifo_group_expression(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    emitter: &CreateEmitter,
    input_schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    let EmitterEntity::Sqs(SqsEmitter::Queue(SqsQueueEmitter {
        fifo_group: Some(expression),
        ..
    })) = emitter.connector.as_ref()
    else {
        return Ok(());
    };

    if !expression.reads_branch_fields() {
        return validate_sqs_fifo_group_value(
            domain,
            identifier,
            models,
            expression,
            input_schema,
            None,
        );
    }
    for relay in emitter.from.relays() {
        let branch = relay_branch_schema(domain, identifier, models, relay)?;
        validate_sqs_fifo_group_value(
            domain,
            identifier,
            models,
            expression,
            input_schema,
            branch,
        )?;
    }
    Ok(())
}

fn validate_sqs_fifo_group_value(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    expression: &Expression,
    input_schema: &CreateSchema,
    branch: Option<&CreateSchema>,
) -> Result<(), Report<RegistryError>> {
    let target = FieldName::parse(EmitterOrderingGroupPlan::FIELD).map_err(|error| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("invalid internal SQS FIFO group target: {error}"),
        })
    })?;
    let output_schema = CreateSchema {
        labels: Default::default(),
        name: SchemaName::parse(EmitterOrderingGroupPlan::FIELD).map_err(|error| {
            Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!("invalid internal SQS FIFO group schema: {error}"),
            })
        })?,
        fields: vec![SchemaField {
            name: target.clone(),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    };
    let input_arrow_schema = arrow_schema_for_internal_schema(input_schema);
    let output_arrow_schema = arrow_schema_for_internal_schema(&output_schema);
    let parsed = lower_transforming_route(
        &RouteConstruction {
            assignments: vec![Assignment {
                target: AssignmentTarget::bare(target.clone()),
                value: expression.clone(),
            }],
            ..RouteConstruction::default()
        },
        input_arrow_schema.as_ref(),
        output_arrow_schema.as_ref(),
    )
    .map_err(|reason| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("SQS FIFO GROUP expression is invalid: {reason}"),
        })
    })?;
    let original_parsed = parsed.clone();
    let LookupHashMapRewriteResult {
        program: parsed,
        fields: lookup_fields,
    } = rewrite_lookup_hash_map_program(domain, identifier, models, &parsed)?;
    let mut bindings = vec![
        readonly_binding_for_internal_schema("input", input_schema),
        writable_binding_for_internal_schema("output", &output_schema),
    ];
    if let Some(schema) = branch {
        bindings.push(readonly_binding_for_internal_schema("branch", schema));
    }
    let mut local_namespaces = HashSet::from_iter(["input".to_string(), "output".to_string()]);
    if expression.reads_branch_fields() {
        local_namespaces.insert("branch".to_string());
    }
    bindings.extend(referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        &original_parsed,
        &local_namespaces,
        "SQS FIFO GROUP expression",
    )?);
    bindings.extend(lookup_hash_map_bindings(lookup_fields));
    {
        let mapping_input = compile_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            output_arrow_schema,
            schema_sensitivity_for_internal_schema(&output_schema),
            bindings,
            udf_compile_options(
                models,
                CompileOptions {
                    output_mode: OutputMode::ExplicitOnly,
                    allow_sensitive_output: false,
                    ..CompileOptions::default()
                },
            ),
        );
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let message = error.current_context().message.clone();
                error.change_context(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!(
                        "SQS FIFO GROUP expression requires an exact non-sensitive STRING value: \
                         {}",
                        message
                    ),
                })
            }),
        }
    }?;

    Ok(())
}

/// Checks that an emitter's entity declares every envelope clause and property the emitter
/// writes, that it sets each property once, and that each duration it writes is one a transport
/// can be given.
fn validate_emitter_envelope_declaration(
    domain: &DomainName,
    identifier: &ModelName,
    emitter: &CreateEmitter,
) -> Result<(), Report<RegistryError>> {
    let node = NodeRef::new(ModelKind::Emitter, identifier.clone());
    if let Some(violation) = emitter
        .envelope
        .declaration_violation(emitter.connector.kind())
    {
        return Err(Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node,
            issue: ConnectorDeclarationIssue::Envelope(violation),
        }));
    }
    if let Some(duration) = &emitter.envelope.deliver_after {
        ConnectorDurationSetting::DeliverAfter.parse(duration, domain, &node)?;
    }
    if let Some(duration) = &emitter.envelope.delay {
        ConnectorDurationSetting::Delay.parse(duration, domain, &node)?;
    }
    Ok(())
}

/// Checks the envelope an SQS QUEUE emitter writes against its queue. SQS delays a standard
/// queue's messages one by one, by whole seconds up to its maximum, and deduplicates a FIFO
/// queue's by the id each message carries, and it refuses each clause on the other kind of queue.
fn validate_sqs_queue_envelope(
    domain: &DomainName,
    identifier: &ModelName,
    queue: &SqsQueueName,
    envelope: &EmitterEnvelope,
) -> Result<(), Report<RegistryError>> {
    let node = NodeRef::new(ModelKind::Emitter, identifier.clone());
    let refused = |issue| {
        Report::new(RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: node.clone(),
            issue,
        })
    };
    if let Some(delay) = &envelope.delay {
        if queue.is_fifo() {
            return Err(refused(ConnectorDeclarationIssue::SqsFifoQueueDelay {
                queue: queue.clone(),
            }));
        }
        let duration = ConnectorDurationSetting::Delay.parse(delay, domain, &node)?;
        if duration.subsec_nanos() != 0 || duration > SQS_DELAY_MAXIMUM {
            return Err(refused(ConnectorDeclarationIssue::SqsDelay {
                value: delay.clone(),
            }));
        }
    }
    if !queue.is_fifo() && envelope.deduplication_id.is_some() {
        return Err(refused(
            ConnectorDeclarationIssue::SqsStandardQueueDeduplication {
                queue: queue.clone(),
            },
        ));
    }
    Ok(())
}

/// One value an emitter's envelope computes for every record: where it is written, the
/// expression that computes it and the exact type it has.
#[derive(Clone)]
struct EnvelopeValue<'a> {
    site: EnvelopeValueSite,
    expression: &'a Expression,
    expected: EnvelopeValueType,
}

/// The values an emitter computes for every record beside its payload, in the order its statement
/// writes them: its destination's routing key, then its envelope's clauses and properties.
///
/// A property its entity does not declare has no type to check against here; the publishing
/// contract refuses it.
fn envelope_values(emitter: &CreateEmitter) -> Vec<EnvelopeValue<'_>> {
    let mut values = Vec::new();
    if let Some(expression) = emitter.connector.routing_key() {
        values.push(EnvelopeValue {
            site: EnvelopeValueSite::RoutingKey,
            expression,
            expected: PropertyType::String.into(),
        });
    }
    for clause in emitter.envelope.clauses() {
        let EnvelopeClauseForm::Expression(expected) = clause.kind().form() else {
            continue;
        };
        let expression = clause
            .expression()
            .assured("a clause whose form is an expression holds the expression it evaluates");
        values.push(EnvelopeValue {
            site: EnvelopeValueSite::Clause(clause.kind()),
            expression,
            expected,
        });
    }
    let kind = emitter.connector.kind();
    let defined_names = nervix_models::defined_names(kind.connector());
    for property in &emitter.envelope.properties {
        let Some(declaration) = defined_names.property(kind, &property.name) else {
            continue;
        };
        values.push(EnvelopeValue {
            site: EnvelopeValueSite::Property(property.name.clone()),
            expression: &property.expression,
            expected: declaration.ty.into(),
        });
    }
    values
}

/// Checks that every expression an emitter's envelope writes computes an exact, non-null,
/// non-sensitive value of the type its clause or property declares.
///
/// An envelope expression reads what a header write reads: the source record as `input`, the
/// record the emitter publishes as `message`, its constructed output as `output` where a route
/// constructs one, and the materialized state and lookups the emitter may reach.
pub(in crate::registry) fn validate_emitter_envelope_expressions(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    emitter: &CreateEmitter,
    input_schema: &CreateSchema,
    output_schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    let values = envelope_values(emitter);
    if emitter.envelope.key.is_none() && !emitter.envelope.partition_from_branch {
        let scopes = EnvelopeScopes {
            input: input_schema,
            output: EmitterExecutionPlan::constructs_output(emitter).then_some(output_schema),
            branch: None,
        };
        for value in values {
            validate_envelope_value(domain, identifier, models, &scopes, value)?;
        }
        return Ok(());
    }

    for relay in emitter.from.relays() {
        let branch = relay_branch_schema(domain, identifier, models, relay)?;
        if emitter.envelope.partition_from_branch && branch.is_none() {
            return Err(Report::new(RegistryError::InvalidConnectorDeclaration {
                domain: domain.clone(),
                node: NodeRef::new(ModelKind::Emitter, identifier.clone()),
                issue: ConnectorDeclarationIssue::PartitionRequiresBranch {
                    relay: relay.clone(),
                },
            }));
        }
        let scopes = EnvelopeScopes {
            input: input_schema,
            output: EmitterExecutionPlan::constructs_output(emitter).then_some(output_schema),
            branch,
        };
        for value in &values {
            validate_envelope_value(domain, identifier, models, &scopes, value.clone())?;
        }
    }
    Ok(())
}

/// The schemas an envelope expression reads.
struct EnvelopeScopes<'a> {
    /// The source record, read as `input`.
    input: &'a CreateSchema,
    branch: Option<&'a CreateSchema>,
    /// The output a route constructs, read as `output` and `message`. Without one, `message` is
    /// the source record.
    output: Option<&'a CreateSchema>,
}

/// The internal namespace an envelope value is written into while it is checked.
const ENVELOPE_NAMESPACE: &str = "envelope";

fn validate_envelope_value(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    scopes: &EnvelopeScopes<'_>,
    value: EnvelopeValue<'_>,
) -> Result<(), Report<RegistryError>> {
    let refused = || RegistryError::InvalidConnectorDeclaration {
        domain: domain.clone(),
        node: NodeRef::new(ModelKind::Emitter, identifier.clone()),
        issue: ConnectorDeclarationIssue::EnvelopeValue {
            site: value.site.clone(),
            expected: value.expected,
        },
    };
    let target = FieldName::parse("value").assured("value is a valid field literal");
    let exact_schema = match value.expected {
        EnvelopeValueType::Exact(ty) => Some(EnvelopeValue::schema(ty.into())),
        EnvelopeValueType::Key => None,
    };
    let parsed = lower_route_construction(
        &RouteConstruction {
            assignments: vec![Assignment {
                target: AssignmentTarget::bare(target),
                value: value.expression.clone(),
            }],
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_write("message", ENVELOPE_NAMESPACE),
    )
    .change_context_lazy(refused)?;
    let original_parsed = parsed.clone();
    let LookupHashMapRewriteResult {
        program: parsed,
        fields: lookup_fields,
    } = rewrite_lookup_hash_map_program(domain, identifier, models, &parsed)?;
    let mut bindings = match &exact_schema {
        Some(schema) => vec![
            readonly_binding_for_internal_schema("input", scopes.input),
            writable_binding_for_internal_schema(ENVELOPE_NAMESPACE, schema),
        ],
        None => vec![readonly_binding_for_internal_schema("input", scopes.input)],
    };
    let message = match scopes.output {
        Some(output) => {
            bindings.push(readonly_binding_for_internal_schema("output", output));
            output
        }
        None => scopes.input,
    };
    bindings.push(readonly_binding_for_internal_schema("message", message));
    if matches!(
        value.site,
        EnvelopeValueSite::Clause(EnvelopeClauseKind::Key)
    ) && let Some(branch) = scopes.branch
    {
        bindings.push(readonly_binding_for_internal_schema("branch", branch));
    }
    let mut local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "message".to_string(),
        "output".to_string(),
        ENVELOPE_NAMESPACE.to_string(),
    ]);
    if exact_schema.is_none() {
        local_namespaces.insert("branch".to_string());
    }
    bindings.extend(referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        &original_parsed,
        &local_namespaces,
        "emitter envelope",
    )?);
    bindings.extend(lookup_hash_map_bindings(lookup_fields));
    let needs_inference = exact_schema.is_none();
    let output_schema = match exact_schema {
        Some(schema) => schema,
        None => {
            let mut inference_bindings = bindings.clone();
            inference_bindings.push(CompileBinding::writeonly(
                ENVELOPE_NAMESPACE,
                StdArc::new(arrow_schema::Schema::empty()),
            ));
            let inferred = infer_set_expr_types_for_bindings_with_udfs(
                &parsed,
                inference_bindings,
                udf_compile_options(models, CompileOptions::default()).udf_signatures,
            )
            .change_context_lazy(refused)?;
            let field = inferred
                .first()
                .assured("one key assignment infers one field");
            if field.nullable || field.sensitive {
                return Err(Report::new(refused()));
            }
            let expected = match field.data_type {
                arrow_schema::DataType::Utf8 => ParseAsType::String,
                arrow_schema::DataType::Binary => ParseAsType::Bytes,
                _ => return Err(Report::new(refused())),
            };
            EnvelopeValue::schema(expected)
        }
    };
    let output_arrow_schema = arrow_schema_for_internal_schema(&output_schema);
    if needs_inference {
        bindings.push(writable_binding_for_internal_schema(
            ENVELOPE_NAMESPACE,
            &output_schema,
        ));
    }
    compile_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        output_arrow_schema,
        schema_sensitivity_for_internal_schema(&output_schema),
        bindings,
        udf_compile_options(
            models,
            CompileOptions {
                output_mode: OutputMode::ExplicitOnly,
                allow_sensitive_output: false,
                ..CompileOptions::default()
            },
        ),
    )
    .change_context_lazy(refused)?;
    Ok(())
}

impl EnvelopeValue<'_> {
    fn schema(ty: ParseAsType) -> CreateSchema {
        CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse(ENVELOPE_NAMESPACE).assured("the namespace is a schema name"),
            fields: vec![SchemaField {
                name: FieldName::parse("value").assured("value is a field name"),
                ty,
                optional: false,
                sensitive: false,
            }],
        }
    }
}

/// The origin accepted by an HTTP emitter, once its client has an explicit, usable request timeout
/// and complete TLS identity settings. The returned URL is safe to use as the base for
/// request-target validation; its credentials, path, query and fragment have been ruled out.
pub(in crate::registry) fn validate_http_emitter_client(
    domain: &DomainName,
    identifier: &ModelName,
    client: &CreateClientHttp,
) -> Result<HttpOrigin, Report<RegistryError>> {
    let invalid = |reason: &str| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: reason.to_string(),
        })
    };
    let entry = |key: &str| {
        client
            .config
            .global
            .iter()
            .find(|entry| entry.key.eq_ignore_ascii_case(key))
            .map(|entry| entry.value.as_str())
    };

    let endpoint = entry("endpoint").ok_or_else(|| invalid("HTTP client requires endpoint"))?;
    let origin = HttpOrigin::parse(endpoint).map_err(|cause| {
        cause.change_context(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: "HTTP client endpoint must be an http or https origin".to_string(),
        })
    })?;

    let kind = <nervix_models::HttpRequestEmitter as nervix_models::EmitterEntityModel>::KIND;
    let timeout = entry("timeout_ms")
        .ok_or_else(|| invalid(&format!("{kind} emitter client requires timeout_ms")))?;
    ClientDeadline::parse(timeout).change_context(RegistryError::InvalidModel {
        domain: domain.as_str().to_string(),
        identifier: identifier.as_str().to_string(),
        reason: format!("{kind} emitter client timeout_ms must be a positive schedulable integer"),
    })?;

    if entry("tls_cert_file").is_some() != entry("tls_key_file").is_some() {
        return Err(invalid(
            "HTTP client TLS requires both tls_cert_file and tls_key_file",
        ));
    }
    Ok(origin)
}

/// Holds an HTTP emitter's fixed request head to what every request it sends can carry, its
/// `METHOD` for the body it selects, its `PATH` on `origin`, the origin of its `client`, and its
/// `HEADERS`, each client secret read from `client`; and its `ON RESPONSE` arms to ones that can
/// judge every answer.
pub(in crate::registry) fn validate_http_request_head(
    domain: &DomainName,
    identifier: &ModelName,
    origin: &HttpOrigin,
    client: &CreateClientHttp,
    emitter: &CreateEmitter,
) -> Result<(), Report<RegistryError>> {
    let EmitterEntity::Http(HttpEmitter::Request(request)) = emitter.connector.as_ref() else {
        return Ok(());
    };
    let invalid = |reason: &str| RegistryError::InvalidModel {
        domain: domain.as_str().to_string(),
        identifier: identifier.as_str().to_string(),
        reason: reason.to_string(),
    };
    let body = match emitter.body {
        nervix_models::EmitterBody::Codec { .. } => HttpBodyMode::Codec,
        nervix_models::EmitterBody::WithoutBody => HttpBodyMode::WithoutBody,
        nervix_models::EmitterBody::Values => {
            return Err(Report::new(invalid(
                "HTTP publish method requires ENCODE USING or WITHOUT BODY",
            )));
        }
        nervix_models::EmitterBody::Client => {
            return Err(Report::new(invalid(
                "HTTP publish method cannot use native CLIENT output",
            )));
        }
    };
    HttpMethod::parse(&request.method, body)
        .map_err(|cause| cause.change_context(invalid("HTTP publish method is invalid")))?;
    origin
        .target(&request.path)
        .map_err(|cause| cause.change_context(invalid("HTTP publish path is invalid")))?;
    request.validate_headers(client).change_context_lazy(|| {
        RegistryError::InvalidHttpEmitterHeaders {
            domain: domain.clone(),
            emitter: identifier.clone(),
        }
    })?;
    request
        .responses
        .validate(HttpResponseReader::Emitter)
        .change_context_lazy(|| RegistryError::InvalidHttpEmitterResponseArms {
            domain: domain.clone(),
            emitter: identifier.clone(),
        })?;
    ensure_response_programs_compile(&request.responses, |clause, arm| {
        RegistryError::InvalidHttpEmitterResponseProgram {
            domain: domain.clone(),
            emitter: identifier.clone(),
            clause,
            arm,
        }
    })
}

/// Holds a polled request to what its `client` can send, its arms can judge and `codec` can read of
/// its answers. It is checked against the client and codec the ingestor reads through now, so
/// changing either is refused too when it leaves the pair unable to read its answers.
pub(in crate::registry) fn ensure_http_poll_is_valid(
    domain: &DomainName,
    identifier: &ModelName,
    polled: &HttpRequestIngestor,
    client: &CreateClientHttp,
    codec: &CreateCodec,
) -> Result<(), Report<RegistryError>> {
    polled.validate_headers(client).change_context_lazy(|| {
        RegistryError::InvalidHttpRequestHeaders {
            domain: domain.clone(),
            ingestor: identifier.clone(),
        }
    })?;
    polled
        .responses
        .validate(HttpResponseReader::PollingIngestor)
        .change_context_lazy(|| RegistryError::InvalidHttpIngestorResponseArms {
            domain: domain.clone(),
            ingestor: identifier.clone(),
        })?;
    ensure_response_programs_compile(&polled.responses, |clause, arm| {
        RegistryError::InvalidHttpIngestorResponseProgram {
            domain: domain.clone(),
            ingestor: identifier.clone(),
            clause,
            arm,
        }
    })?;
    polled
        .validate_answer_reading(client, codec)
        .change_context_lazy(|| RegistryError::InvalidHttpRequestAnswers {
            domain: domain.clone(),
            ingestor: identifier.clone(),
        })
}

/// Compiles every JAQ program `responses` writes, so that none reaches a node that cannot run it.
/// `refusal` names the clause that writes a program that does not compile and its arm, counted from
/// 1 as the statement writes them.
fn ensure_response_programs_compile(
    responses: &HttpResponseRules,
    refusal: impl Fn(&'static str, usize) -> RegistryError,
) -> Result<(), Report<RegistryError>> {
    for (index, arm) in responses.arms.iter().enumerate() {
        let Some(condition) = &arm.condition else {
            continue;
        };
        let mut programs = vec![(HTTP_BODY_CONDITION_CLAUSE, &condition.matcher)];
        if let Some(code) = &condition.code {
            programs.push((HTTP_BODY_CODE_CLAUSE, code));
        }
        for (clause, program) in programs {
            CompiledJaqProgram::compile(program)
                .change_context_lazy(|| refusal(clause, index + 1))?;
        }
    }
    Ok(())
}

pub(in crate::registry) fn ensure_signaling_protocol_is_valid(
    domain: &DomainName,
    identifier: &ModelName,
    protocol: &CreateSignalingProtocol,
) -> Result<(), Report<RegistryError>> {
    let invalid = |reason: String| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason,
        })
    };

    if protocol.on_connect.sends().next().is_none() {
        return Err(invalid(
            "signaling protocol must declare at least one SEND JAQ program".to_string(),
        ));
    }
    if protocol
        .on_connect
        .wait_steps()
        .all(|wait| wait.matchers.is_empty())
    {
        return Err(invalid(
            "signaling protocol must declare at least one WAIT JAQ matcher".to_string(),
        ));
    }
    if let Some(position) = protocol
        .on_connect
        .wait_steps()
        .position(|wait| wait.matchers.is_empty())
    {
        return Err(invalid(format!(
            "signaling protocol WAIT JAQ step #{} declares no matcher",
            position + 1
        )));
    }

    let compile = |clause: &str, index: usize, program: &str| {
        let mapping_input = StatefulJaqProgram::compile(program).map(|_| ());
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err(invalid(format!(
                "signaling protocol {clause} program #{} is invalid: {error}",
                index + 1
            ))),
        }
    };
    for (index, program) in protocol.on_connect.sends().enumerate() {
        compile("SEND JAQ", index, program)?;
    }
    for (index, wait) in protocol.on_connect.wait_steps().enumerate() {
        for matcher in &wait.matchers {
            compile("WAIT JAQ", index, matcher)?;
        }
        if let Some(capture) = wait.capture.as_deref() {
            compile("CAPTURE", index, capture)?;
        }
        for matcher in &wait.fail_matchers {
            compile("FAIL JAQ", index, matcher)?;
        }
        if wait.capture.is_some() && wait.matchers.len() > 1 {
            return Err(invalid(
                "CAPTURE describes one matched frame, so it requires a single WAIT JAQ matcher"
                    .to_string(),
            ));
        }
    }
    for (index, matcher) in protocol.on_connect.fail_matchers.iter().enumerate() {
        compile("FAIL JAQ", index, matcher)?;
    }

    if let SignalingWireFormat::Protobuf(config) = &protocol.format {
        if config.send_message.trim().is_empty() {
            return Err(invalid(
                "protobuf signaling protocol must declare a SEND MESSAGE type".to_string(),
            ));
        }
        if config.wait_message.trim().is_empty() {
            return Err(invalid(
                "protobuf signaling protocol must declare a WAIT MESSAGE type".to_string(),
            ));
        }
    }

    parse_duration_text(&protocol.on_connect.timeout).map_err(|error| {
        invalid(format!(
            "invalid signaling protocol timeout '{}': {error}",
            protocol.on_connect.timeout
        ))
    })?;
    Ok(())
}

/// Refuses a route whose program reads a `metadata.<field>` the entity of the ingestor's input does
/// not declare, naming the field and the fields the entity does declare. The VM would refuse the
/// read too, but only as an unknown input column.
fn refuse_undeclared_metadata_reads(
    domain: &DomainName,
    identifier: &ModelName,
    ingestor: &CreateIngestor,
    output: &ProcessorOutput,
    program: &Program,
) -> Result<(), Report<RegistryError>> {
    let kind = ingestor.input.entity_kind();
    let declared = nervix_models::IngestorEntityCapabilities::of(kind).metadata;
    for (namespace, field) in collect_program_field_refs(program) {
        if namespace != "metadata" || declared.position(&field).is_some() {
            continue;
        }
        let field = FieldName::parse(&field).assured(
            "a field a lowered route reads was written as a field name in the route's Model",
        );
        return Err(Report::new(RegistryError::UndeclaredIngestorMetadata {
            domain: domain.clone(),
            ingestor: identifier.clone(),
            relay: output.relay.clone(),
            field,
            kind,
        }));
    }
    Ok(())
}

/// Refuses `RATE LIMIT` clauses written where the input's entity cannot hold its source back in the
/// delivery mode it names, and clauses that declare no allowance the engine can keep.
fn validate_ingestor_rate_limit_clauses(
    domain: &DomainName,
    identifier: &ModelName,
    input: &IngestorInput,
) -> Result<(), Report<RegistryError>> {
    let refused = |issue| RegistryError::InvalidConnectorDeclaration {
        domain: domain.clone(),
        node: NodeRef::new(ModelKind::Ingestor, identifier.clone()),
        issue,
    };
    if let Some(refusal) = input.rate_limit_refusal() {
        return Err(Report::new(refused(ConnectorDeclarationIssue::RateLimit(
            refusal,
        ))));
    }
    for (index, clause) in input.rate_limits().clauses().iter().enumerate() {
        let position = index
            .checked_add(1)
            .assured("a body's clauses are far fewer than usize::MAX");
        if let Err(refusal) = crate::registry::clause_quota(clause) {
            let issue = ConnectorDeclarationIssue::RateLimitClause {
                clause: position,
                issue: *refusal.current_context(),
            };
            return Err(refusal.change_context(refused(issue)));
        }
    }
    Ok(())
}

/// Refuses a `RATE LIMIT` measure that cannot cost a payload before its codec decodes it: one that
/// reads a field outside the payload and metadata scopes, calls a function the payload does not
/// determine, reads a payload fact or a header the input's entity does not offer, or computes
/// anything but an exact, non-null, non-sensitive `U64`.
pub(in crate::registry) fn validate_ingestor_rate_limit_measures(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    input: &IngestorInput,
) -> Result<(), Report<RegistryError>> {
    for (index, clause) in input.rate_limits().clauses().iter().enumerate() {
        let Some(measure) = &clause.measure else {
            continue;
        };
        let position = index
            .checked_add(1)
            .assured("a body's clauses are far fewer than usize::MAX");
        let refused = |issue| RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Ingestor, identifier.clone()),
            issue: ConnectorDeclarationIssue::RateLimitMeasure {
                clause: position,
                issue,
            },
        };
        let mut reads_another_scope = false;
        let mut batch_payload_refusal = None;
        measure.visit_fields(&mut |field| {
            if !matches!(field.scope, FieldScope::Payload | FieldScope::Metadata) {
                reads_another_scope = true;
            } else if field.scope == FieldScope::Payload && batch_payload_refusal.is_none() {
                batch_payload_refusal = nervix_models::rate_limit_batch_measure_refusal(
                    input.entity_kind(),
                    field.field.as_str(),
                );
            }
        });
        if reads_another_scope {
            return Err(Report::new(refused(RateLimitMeasureIssue::Scope)));
        }
        if let Some(reason) = batch_payload_refusal {
            return Err(Report::new(refused(
                RateLimitMeasureIssue::BatchPayloadField { reason },
            )));
        }
        if expression_contains_nondeterministic_or_side_effect_call(measure, models) {
            return Err(Report::new(refused(
                RateLimitMeasureIssue::Nondeterministic,
            )));
        }
        let lowered = crate::registry::LoweredMeasure::lower(measure)
            .change_context_lazy(|| refused(RateLimitMeasureIssue::Scope))?;
        let program = lowered.program();
        refuse_undeclared_payload_reads(
            domain,
            identifier,
            models,
            input,
            IngestorPayloadReadSite::RateLimit(position),
            &program.inner,
        )?;
        if program_uses_header_reads(&program.inner) && !input.reads_headers() {
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "{} ingestors do not support read_header or read_headers",
                    input.source_phrase()
                ),
            }));
        }
        let schema = measure_schema();
        let capabilities = nervix_models::IngestorEntityCapabilities::of(input.entity_kind());
        let mut bindings = vec![CompileBinding::readonly(
            "payload",
            StdArc::new(capabilities.payload.arrow_schema()),
        )];
        if let Some(metadata) = capabilities.metadata.arrow_schema() {
            bindings.push(CompileBinding::readonly("metadata", StdArc::new(metadata)));
        }
        bindings.push(writable_binding_for_internal_schema(
            crate::registry::LoweredMeasure::NAMESPACE,
            &schema,
        ));
        compile_program_with_options_for_bindings_with_sensitivity(
            program,
            arrow_schema_for_internal_schema(&schema),
            schema_sensitivity_for_internal_schema(&schema),
            bindings,
            udf_compile_options(
                models,
                CompileOptions {
                    output_mode: OutputMode::ExplicitOnly,
                    allow_sensitive_output: false,
                    allow_header_reads: input.reads_headers(),
                    ..CompileOptions::default()
                },
            ),
        )
        .change_context_lazy(|| refused(RateLimitMeasureIssue::Program))?;
    }
    Ok(())
}

/// The one exact, required, non-sensitive `U64` field a measure writes.
fn measure_schema() -> CreateSchema {
    CreateSchema {
        labels: Default::default(),
        name: SchemaName::parse(crate::registry::LoweredMeasure::NAMESPACE)
            .assured("the measure namespace is a schema name"),
        fields: vec![SchemaField {
            name: FieldName::parse(crate::registry::LoweredMeasure::FIELD)
                .assured("the measure's field is a field name"),
            ty: ParseAsType::U64,
            optional: false,
            sensitive: false,
        }],
    }
}

/// Refuses a read of a payload fact the input's entity does not declare, or one its codec
/// withholds because it decodes each payload value by value as it arrives.
fn refuse_undeclared_payload_reads(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    input: &IngestorInput,
    site: IngestorPayloadReadSite,
    program: &Program,
) -> Result<(), Report<RegistryError>> {
    let kind = input.entity_kind();
    let declared = nervix_models::IngestorEntityCapabilities::of(kind).payload;
    for (namespace, field) in collect_program_field_refs(program) {
        if namespace != "payload" {
            continue;
        }
        let Some(fact) = declared.field(&field) else {
            return Err(Report::new(RegistryError::UndeclaredIngestorPayload {
                domain: domain.clone(),
                ingestor: identifier.clone(),
                field: FieldName::parse(&field)
                    .assured("lowered field references carry valid field names"),
                kind,
                site,
            }));
        };
        // A client ingestor names no codec. A codec this domain does not hold is refused where the
        // ingestor's references are resolved.
        let Some(codec) = input.codec() else {
            continue;
        };
        let Some(codec_model) = models.configured::<CreateCodec>(ModelName::from(codec)) else {
            continue;
        };
        if !declared.offers_with(fact, input.decodes_value_by_value(codec_model)) {
            return Err(Report::new(RegistryError::WithheldIngestorPayload {
                domain: domain.clone(),
                ingestor: identifier.clone(),
                field: FieldName::parse(&field)
                    .assured("lowered field references carry valid field names"),
                codec: codec.clone(),
                site,
            }));
        }
    }
    Ok(())
}

pub(in crate::registry) fn ensure_ingestor_timestamp_source(
    domain: &DomainName,
    identifier: &ModelName,
    ingestor: &CreateIngestor,
    schema: &CreateSchema,
) -> Result<(), Report<RegistryError>> {
    match &ingestor.timestamp_source {
        None | Some(IngestTimestampSource::Now) => Ok(()),
        Some(IngestTimestampSource::AtMetadata(field)) => {
            let kind = ingestor.input.entity_kind();
            let Some(declared) = nervix_models::IngestorEntityCapabilities::of(kind)
                .metadata
                .field(field.as_str())
            else {
                return Err(Report::new(
                    RegistryError::UndeclaredIngestorTimestampMetadata {
                        domain: domain.clone(),
                        ingestor: identifier.clone(),
                        field: field.clone(),
                        kind,
                    },
                ));
            };
            if declared.ty() == IngestorMetadataType::Datetime {
                return Ok(());
            }
            Err(Report::new(RegistryError::IngestorTimestampMetadataType {
                domain: domain.clone(),
                ingestor: identifier.clone(),
                field: field.clone(),
                kind,
                declared: declared.ty(),
            }))
        }
        Some(IngestTimestampSource::At(timestamp_field)) => {
            let Some(field) = schema
                .fields
                .iter()
                .find(|field| field.name == *timestamp_field)
            else {
                return Err(Report::new(RegistryError::IncompatibleSchema {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!(
                        "TIMESTAMP field '{}' is missing from schema '{}'",
                        timestamp_field.as_str(),
                        schema.name.as_str()
                    ),
                }));
            };

            if let ParseAsType::Datetime = field.ty {
                return Ok(());
            }

            Err(Report::new(RegistryError::IncompatibleSchema {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "TIMESTAMP field '{}' must use DATETIME in schema '{}'",
                    timestamp_field.as_str(),
                    schema.name.as_str()
                ),
            }))
        }
    }
}

pub(in crate::registry) fn validate_ingestor_filter_where_for_internal_schemas(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    input_schemas: &[(&RelayName, &CreateSchema)],
    branch_schema: Option<&CreateSchema>,
    filter_where: Option<&Expression>,
    input: &IngestorInput,
) -> Result<(), Report<RegistryError>> {
    let Some(filter_where) = filter_where else {
        return Ok(());
    };
    let parsed = lower_route_construction(
        &RouteConstruction {
            where_clause: Some(filter_where.clone()),
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_only("input"),
    )
    .map_err(|reason| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("FILTER WHERE is invalid: {reason}"),
        })
    })?;
    refuse_undeclared_payload_reads(
        domain,
        identifier,
        models,
        input,
        IngestorPayloadReadSite::FilterWhere,
        &parsed.inner,
    )?;
    if program_uses_header_reads(&parsed.inner) && !input.reads_headers() {
        return Err(Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "{} ingestors do not support read_header or read_headers",
                input.source_phrase()
            ),
        }));
    }
    let capabilities = nervix_models::IngestorEntityCapabilities::of(input.entity_kind());
    let mut bindings = vec![CompileBinding::readonly(
        "payload",
        StdArc::new(capabilities.payload.arrow_schema()),
    )];
    if let Some(schema) = capabilities.metadata.arrow_schema() {
        bindings.push(CompileBinding::readonly("metadata", StdArc::new(schema)));
    }
    validate_where_program_for_internal_schemas(
        ModelValidationContext {
            domain,
            identifier,
            models,
        },
        input_schemas,
        branch_schema,
        filter_where,
        "FILTER WHERE",
        CompileOptions {
            allow_header_reads: true,
            ..CompileOptions::default()
        },
        &bindings,
    )
}

pub(in crate::registry) fn effective_ingestor_output_filter_map_schema(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    ingestor: &CreateIngestor,
    input_schema: &CreateSchema,
    output: &ProcessorOutput,
    output_schema: &CreateSchema,
) -> Result<CreateSchema, Report<RegistryError>> {
    let input_arrow_schema = arrow_schema_for_internal_schema(input_schema);
    let output_arrow_schema = arrow_schema_for_internal_schema(output_schema);
    let parsed = lower_transforming_route(
        &output.construction,
        input_arrow_schema.as_ref(),
        output_arrow_schema.as_ref(),
    )
    .map_err(|reason| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("ingestor output route is invalid: {reason}"),
        })
    })?;
    if program_uses_header_reads(&parsed.inner) && !ingestor.input.reads_headers() {
        return Err(Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "{} ingestors do not support read_header or read_headers",
                ingestor.input.source_phrase()
            ),
        }));
    }
    refuse_undeclared_metadata_reads(domain, identifier, ingestor, output, &parsed.inner)?;
    refuse_undeclared_payload_reads(
        domain,
        identifier,
        models,
        &ingestor.input,
        IngestorPayloadReadSite::Route(output.relay.clone()),
        &parsed.inner,
    )?;
    let original_parsed = parsed.clone();
    let LookupHashMapRewriteResult {
        program: parsed,
        fields: lookup_fields,
    } = rewrite_lookup_hash_map_program(domain, identifier, models, &parsed)?;

    let mut bindings = vec![
        readonly_binding_for_internal_schema("input", input_schema),
        writable_binding_for_internal_schema("output", output_schema),
    ];
    let capabilities = nervix_models::IngestorEntityCapabilities::of(ingestor.input.entity_kind());
    let declared_metadata = capabilities.metadata;
    bindings.push(CompileBinding::readonly(
        "payload",
        StdArc::new(capabilities.payload.arrow_schema()),
    ));
    if let Some(metadata_schema) = declared_metadata.arrow_schema() {
        bindings.push(CompileBinding::readonly(
            "metadata",
            StdArc::new(metadata_schema),
        ));
    }
    let local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "output".to_string(),
        "metadata".to_string(),
        "payload".to_string(),
    ]);
    bindings.extend(referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        &original_parsed,
        &local_namespaces,
        "FILTER-MAP",
    )?);
    bindings.extend(lookup_hash_map_bindings(lookup_fields));

    {
        let mapping_input = compile_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            arrow_schema_for_internal_schema(output_schema),
            schema_sensitivity_for_internal_schema(output_schema),
            bindings,
            udf_compile_options(
                models,
                CompileOptions {
                    output_mode: OutputMode::ExplicitOnly,
                    allow_header_reads: true,
                    ..CompileOptions::default()
                },
            ),
        );
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let message = error.current_context().message.clone();
                error.change_context(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!("FILTER-MAP compile failed: {}", message),
                })
            }),
        }
    }?;

    Ok(output_schema.clone())
}

fn emitter_entity_supports_headers(connector: &EmitterEntity) -> bool {
    connector.capabilities().writes_headers()
}

/// Refuses an emitter whose connector keeps one value per header name and whose `INVOKE` clause writes
/// one literal name twice: on every record the later write would replace the earlier one, so the
/// earlier write could never reach a message. Names compare as the emitter's header model records
/// them, and a name an expression computes is left to the emitter at run time.
fn refuse_replaced_header_writes(
    domain: &DomainName,
    identifier: &ModelName,
    emitter: &CreateEmitter,
    program: &SpannedNode<Program>,
) -> Result<(), Report<RegistryError>> {
    let Some(model) = emitter.connector.capabilities().headers else {
        return Ok(());
    };
    let mut writes = Vec::new();
    for (index, invocation) in program.inner.invoke.iter().enumerate() {
        if invocation.inner.function != FunctionName::WriteHeader {
            continue;
        }
        let Some(name) = invocation.inner.args.first() else {
            continue;
        };
        let Expr::Literal(Literal::String(name)) = &name.inner else {
            continue;
        };
        let position = index
            .checked_add(1)
            .assured("an index into an in-memory invocation vector is below usize::MAX");
        writes.push(LiteralHeaderWrite { position, name });
    }
    let Some(replaced) = model.replaced_write(writes) else {
        return Ok(());
    };
    Err(Report::new(RegistryError::ReplacedHeaderWrite {
        domain: domain.clone(),
        emitter: identifier.clone(),
        connector: emitter.connector.kind(),
        header: model.names.recorded(replaced.later.name).into_owned(),
        earlier: replaced.earlier.position,
        later: replaced.later.position,
    }))
}

pub(in crate::registry) fn effective_emitter_filter_map_schema(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    emitter: &nervix_models::CreateEmitter,
    input_schema: &CreateSchema,
    output_schema: &CreateSchema,
) -> Result<CreateSchema, Report<RegistryError>> {
    let codec_route = emitter.body.codec().is_some()
        || matches!(emitter.body, nervix_models::EmitterBody::Client);
    let has_output_construction =
        emitter.construction.inherit.is_some() || !emitter.construction.assignments.is_empty();
    let invalid_direct_construction = match emitter.body {
        nervix_models::EmitterBody::Codec { .. } => false,
        nervix_models::EmitterBody::Client => false,
        nervix_models::EmitterBody::WithoutBody => has_output_construction,
        nervix_models::EmitterBody::Values => {
            has_output_construction || !emitter.construction.invocations.is_empty()
        }
    };
    if invalid_direct_construction {
        return Err(Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: "emitter body selection does not support the retained construction".to_string(),
        }));
    }
    if emitter.construction.is_empty() && !codec_route {
        return Ok(input_schema.clone());
    }
    let input_arrow_schema = arrow_schema_for_internal_schema(input_schema);
    let output_arrow_schema = arrow_schema_for_internal_schema(output_schema);
    let parsed = if codec_route {
        lower_transforming_route(
            &emitter.construction,
            input_arrow_schema.as_ref(),
            output_arrow_schema.as_ref(),
        )
    } else {
        lower_route_construction(
            &emitter.construction,
            SemanticScopePolicy::read_only("input"),
        )
    }
    .map_err(|reason| {
        Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!("emitter route is invalid: {reason}"),
        })
    })?;
    let invokes_write_header = parsed
        .inner
        .invoke
        .iter()
        .any(|invocation| invocation.inner.function == FunctionName::WriteHeader);
    if invokes_write_header && !emitter_entity_supports_headers(&emitter.connector) {
        return Err(Report::new(RegistryError::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.as_str().to_string(),
            reason: format!(
                "{} emitters do not support write_header",
                emitter.connector.transport_label()
            ),
        }));
    }
    refuse_replaced_header_writes(domain, identifier, emitter, &parsed)?;

    let original_parsed = parsed.clone();
    let LookupHashMapRewriteResult {
        program: parsed,
        fields: lookup_fields,
    } = rewrite_lookup_hash_map_program(domain, identifier, models, &parsed)?;
    let mut body_bindings = if codec_route {
        vec![
            readonly_binding_for_internal_schema("input", input_schema),
            writable_binding_for_internal_schema("output", output_schema),
        ]
    } else {
        vec![
            writable_binding_for_internal_schema("input", input_schema),
            readonly_binding_for_internal_schema("message", input_schema),
        ]
    };
    let local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "message".to_string(),
        "output".to_string(),
    ]);
    body_bindings.extend(referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        &original_parsed,
        &local_namespaces,
        "emitter route",
    )?);
    body_bindings.extend(lookup_hash_map_bindings(lookup_fields));
    let output_sensitivity = match (emitter.connector.as_ref(), codec_route) {
        (EmitterEntity::Http(_) | EmitterEntity::Client(_), true) => SchemaSensitivity::default(),
        _ => schema_sensitivity_for_internal_schema(output_schema),
    };
    {
        let mapping_input = compile_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            output_arrow_schema,
            output_sensitivity,
            body_bindings,
            udf_compile_options(
                models,
                CompileOptions {
                    output_mode: if codec_route {
                        OutputMode::ExplicitOnly
                    } else {
                        OutputMode::PassthroughByName
                    },
                    allow_sensitive_output: false,
                    header_writes: emitter
                        .connector
                        .capabilities()
                        .headers
                        .map(|model| model.values),
                    ..CompileOptions::default()
                },
            ),
        );
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let message = error.current_context().message.clone();
                error.change_context(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!("FILTER-MAP compile failed: {}", message),
                })
            }),
        }
    }?;

    Ok(output_schema.clone())
}

pub(in crate::registry) fn validate_vhost_hostnames(
    domain: &DomainName,
    models: &ModelIndex,
) -> Result<(), Report<RegistryError>> {
    let mut owners = HashMap::<String, VhostName>::new();

    for (key, model) in in_node_order(models) {
        let Model::Vhost(vhost) = model else {
            continue;
        };
        let identifier = &key.identifier;

        let mut seen_in_vhost = HashSet::new();
        for hostname in &vhost.hostnames {
            let normalized = hostname.to_ascii_lowercase();
            if !seen_in_vhost.insert(normalized.clone()) {
                return Err(Report::new(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!("hostname '{hostname}' is listed more than once"),
                }));
            }

            if let Some(existing) = owners.insert(normalized, VhostName::from(identifier)) {
                return Err(Report::new(RegistryError::InvalidModel {
                    domain: domain.as_str().to_string(),
                    identifier: identifier.as_str().to_string(),
                    reason: format!(
                        "hostname '{hostname}' is already assigned to vhost '{}'",
                        existing.as_str()
                    ),
                }));
            }
        }
    }

    Ok(())
}

/// Refuses a vhost of `domain` that claims a hostname a vhost of another domain serves, in any
/// letter case. A hostname the domain served in `before` is no claim, so a change that leaves a
/// hostname where it was keeps it. The first claim is reported: the vhosts in name order, and each
/// one's hostnames as it writes them.
pub(in crate::registry) fn validate_vhost_hostname_claims(
    domain: &DomainName,
    before: &ModelIndex,
    after: &ModelIndex,
    owners: &HostnameOwners,
) -> Result<(), Report<RegistryError>> {
    let claim = owners.first_claim(
        nervix_models::vhosts_among(before.models()),
        nervix_models::vhosts_among(after.models()),
    );
    let Some(claim) = claim else {
        return Ok(());
    };
    Err(Report::new(RegistryError::HostnameServedByAnotherDomain {
        domain: domain.clone(),
        vhost: claim.vhost,
        hostname: claim.hostname,
        owner_domain: claim.owner.domain,
        owner_vhost: claim.owner.vhost,
    }))
}

pub(in crate::registry) fn validate_endpoint_paths(
    domain: &DomainName,
    models: &ModelIndex,
) -> Result<(), Report<RegistryError>> {
    let mut routes = HashMap::<(VhostName, String), EndpointName>::new();

    for (key, model) in in_node_order(models) {
        let Model::Endpoint(endpoint) = model else {
            continue;
        };
        let identifier = &key.identifier;

        let key = (endpoint.on_vhost.clone(), endpoint.path.clone());
        if let Some(existing) = routes.insert(key, EndpointName::from(identifier)) {
            return Err(Report::new(RegistryError::InvalidModel {
                domain: domain.as_str().to_string(),
                identifier: identifier.as_str().to_string(),
                reason: format!(
                    "path '{}' is already assigned to endpoint '{}' on vhost '{}'",
                    endpoint.path,
                    existing.as_str(),
                    endpoint.on_vhost.as_str()
                ),
            }));
        }
    }

    Ok(())
}

/// Refuses an Iceberg emitter whose catalog client sets a file I/O property that its storage
/// client supplies, so neither client's value silently replaces the other's. A missing or
/// mistyped catalog client is the catalog reference's own refusal, so only an existing
/// `ICEBERG_REST` client is paired here.
pub(in crate::registry) fn validate_iceberg_client_pairing(
    domain: &DomainName,
    identifier: &ModelName,
    models: &ModelIndex,
    table: &IcebergTableEmitter,
    backend: IcebergStorageBackend,
    storage: &[ClientConfigEntry],
) -> Result<(), Report<RegistryError>> {
    let catalog = table.catalog.client_reference().client;
    let Some(Model::ClientIcebergRest(catalog_model)) =
        models.get(&NodeRef::new(ModelKind::Client, catalog.clone()))
    else {
        return Ok(());
    };
    let catalog_settings = catalog_model.config.entries_for(ClientConfigBlock::Emitter);
    IcebergCatalogProperties::pair(backend, storage, &catalog_settings).change_context_lazy(
        || RegistryError::EmitterClientPairing {
            domain: domain.clone(),
            identifier: identifier.clone(),
            kind: <IcebergTableEmitter as EmitterEntityModel>::KIND,
            storage_client: table.client.clone(),
            catalog_client: catalog.clone(),
        },
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "connector_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "connector_lost_in_flight_tests.rs"]
mod lost_in_flight_tests;

#[cfg(test)]
#[path = "connector_syslog_tests.rs"]
mod syslog_tests;

#[cfg(test)]
#[path = "connector_http_tests.rs"]
mod http_tests;

#[cfg(test)]
#[path = "connector_prometheus_tests.rs"]
mod prometheus_tests;
