//! Complete emitter draft and canonical representation checks.
//!
//! Layer: test harness, outside product layer order.
//! - **Owns.** Independent semantic-to-form fixtures and equality oracles for all emitter entities.
//! - **Depends on.** Current vocabulary generators, visual drafts and canonical Plexus parsing.
//! - **Must not know.** External drivers or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns complete emitter draft representation tests")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::*;
use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};

use super::{
    SelectedReference,
    emitter_destination_draft::{ConflictDraft, EmitterDestinationDraft, MetricChoice, ScopeDraft},
    emitter_draft::{BodyChoice, EmitterDraft, EmitterDraftError},
    emitter_envelope_draft::{EnvelopeValueDraft, ValueDraft},
    emitter_publication_draft::PublicationDraft,
    ingestor_route_draft::{
        AssignmentDraft, FlushDraft, InheritDraft, InheritedFieldDraft, InvocationDraft,
    },
    ingestor_source_draft::RequestHeaderDraft,
    memory_request_field::tests::clauses_filled_for,
    processor_draft::{StateDependencyDraft, StatePolicyDraft},
    processor_input_draft::InputDraft,
    processor_model_tests::error_arms,
    response_arms::ResponseArmsDraft,
};

fn expression(value: &Expression) -> String {
    expression_to_plexus(value).assured("a current generated expression has canonical Plexus")
}

fn assignments(values: &[Assignment]) -> Vec<AssignmentDraft> {
    values
        .iter()
        .map(|value| AssignmentDraft {
            scope: value.target.scope,
            field: Some(SelectedReference::chosen(value.target.field.clone())),
            expression: expression(&value.value),
        })
        .collect()
}

fn mappings(values: &[EmitterValueMapping]) -> Vec<ValueDraft> {
    values
        .iter()
        .map(|value| ValueDraft {
            name: value.column.clone(),
            expression: expression(&value.expression),
        })
        .collect()
}

fn destination(entity: &EmitterEntity) -> EmitterDestinationDraft {
    let mut draft = EmitterDestinationDraft {
        kind: Some(entity.kind()),
        publication: PublicationDraft::from_publication(entity.publishing()),
        ..EmitterDestinationDraft::default()
    };
    match entity.reference() {
        EmitterReference::StorageClient(client) => {
            draft.reference = Some(SelectedReference::chosen(ModelName::from(client)))
        }
        EmitterReference::Client(client) => {
            draft.reference = Some(SelectedReference::chosen(ModelName::from(client.client)))
        }
        EmitterReference::Endpoint(endpoint) => {
            draft.reference = Some(SelectedReference::chosen(ModelName::from(endpoint)))
        }
        EmitterReference::Schema(schema) => {
            draft.reference = Some(SelectedReference::chosen(ModelName::from(schema)))
        }
    }
    match entity {
        EmitterEntity::Client(_) | EmitterEntity::ZeroMq(_) | EmitterEntity::Syslog(_) => {}
        EmitterEntity::Http(HttpEmitter::Request(value)) => {
            draft.method = value.method.clone();
            draft.path = value.path.clone();
            draft.request_headers = value.headers.iter().map(RequestHeaderDraft::from).collect();
            draft.responses = ResponseArmsDraft::from(&value.responses);
        }
        EmitterEntity::Kafka(KafkaEmitter::Topic(value)) => draft.locator = value.topic.to_string(),
        EmitterEntity::Pulsar(PulsarEmitter::Topic(value)) => {
            draft.locator = value.topic.to_string()
        }
        EmitterEntity::RabbitMq(RabbitMqEmitter::Queue(value)) => {
            draft.locator = value.queue.to_string()
        }
        EmitterEntity::RabbitMq(RabbitMqEmitter::Exchange(value)) => {
            draft.locator = value.exchange.to_string();
            draft.routing_key = expression(&value.routing_key);
        }
        EmitterEntity::Redis(RedisEmitter::PubSub(value)) => {
            draft.locator = value.channel.to_string()
        }
        EmitterEntity::Mqtt(MqttEmitter::Topic(value)) => {
            draft.locator = value.topic.to_string();
            draft.qos = Some(value.qos);
        }
        EmitterEntity::Nats(NatsEmitter::Subject(value)) => {
            draft.locator = value.subject.to_string()
        }
        EmitterEntity::Nats(NatsEmitter::Stream(value)) => {
            draft.locator = value.stream.to_string();
            draft.subject = value.subject.to_string();
        }
        EmitterEntity::Sqs(SqsEmitter::Queue(value)) => {
            draft.locator = value.queue.to_string();
            draft.fifo_group = value.fifo_group.as_ref().map(expression);
            draft.send = Some(value.send);
        }
        EmitterEntity::Sentry(SentryEmitter::Event(value)) => {
            draft.platform = value.platform.clone()
        }
        EmitterEntity::Otel(OtelEmitter::Logs(value)) => otel(&mut draft, &value.mappings),
        EmitterEntity::Otel(OtelEmitter::Traces(value)) => otel(&mut draft, &value.mappings),
        EmitterEntity::Otel(OtelEmitter::Metrics(value)) => {
            otel(&mut draft, &value.mappings);
            metric(&mut draft, &value.metric);
        }
        EmitterEntity::ClickHouse(ClickHouseEmitter::Table(value)) => {
            draft.locator = value.table.to_string();
            draft.values = mappings(&value.values);
        }
        EmitterEntity::Elasticsearch(ElasticsearchEmitter::Index(value)) => {
            draft.locator = value.index.to_string();
            draft.document_id = value
                .document_id
                .as_ref()
                .map(|id| expression(id.expression()))
                .unwrap_or_default();
            draft.values = mappings(&value.values);
        }
        EmitterEntity::Elasticsearch(ElasticsearchEmitter::DataStream(value)) => {
            draft.locator = value.stream.to_string();
            draft.document_id = value
                .document_id
                .as_ref()
                .map(|id| expression(id.expression()))
                .unwrap_or_default();
            draft.values = mappings(&value.values);
        }
        EmitterEntity::Postgres(PostgresEmitter::Table(value)) => {
            draft.locator = value.table.to_string();
            draft.values = mappings(&value.values);
            postgres_conflict(&mut draft, &value.conflict_action);
        }
        EmitterEntity::MySql(MySqlEmitter::Table(value)) => {
            draft.locator = value.table.to_string();
            draft.values = mappings(&value.values);
            mysql_conflict(&mut draft, &value.conflict_action);
        }
        EmitterEntity::MongoDb(MongoDbEmitter::Collection(value)) => {
            draft.locator = value.collection.to_string();
            draft.values = mappings(&value.values);
            mongodb_conflict(&mut draft, &value.conflict_action);
        }
        EmitterEntity::Snowflake(SnowflakeEmitter::Table(value)) => {
            draft.locator = value.table.to_string();
            draft.values = mappings(&value.values);
        }
        EmitterEntity::Iceberg(IcebergEmitter::Table(value)) => {
            draft.locator = value.table.to_string();
            draft.values = mappings(&value.values);
            draft.namespace = value.namespace.to_string();
            draft.location = value.location.clone();
            let IcebergCatalog::Rest { client } = &value.catalog;
            draft.catalog = Some(SelectedReference::chosen(client.clone()));
            draft.commit_each = value.commit_each.clone();
            draft.max_commit_size = value.max_commit_size.to_string();
        }
        EmitterEntity::Prometheus(PrometheusEmitter::Exposition(value)) => {
            prometheus_exposition(&mut draft, value);
        }
        EmitterEntity::BigQuery(nervix_models::BigQueryEmitter::Table(value)) => {
            draft.locator = value.table.to_string();
            draft.values = mappings(&value.values);
        }
    }
    draft
}

fn mysql_conflict(draft: &mut EmitterDestinationDraft, value: &MySqlConflictAction) {
    draft.conflict = match value {
        MySqlConflictAction::None => ConflictDraft::None,
        MySqlConflictAction::DoNothing => ConflictDraft::DoNothing,
        MySqlConflictAction::DoUpdate => ConflictDraft::DoUpdate,
    };
}

fn prometheus_exposition(draft: &mut EmitterDestinationDraft, value: &PrometheusExpositionEmitter) {
    draft.metric_name = value.metric.name.to_string();
    draft.metric_help = value.metric.help.clone();
    match &value.metric.kind {
        PrometheusMetricKind::Counter => draft.metric_kind = Some(MetricChoice::Counter),
        PrometheusMetricKind::Gauge => draft.metric_kind = Some(MetricChoice::Gauge),
        PrometheusMetricKind::Histogram { buckets } => {
            draft.metric_kind = Some(MetricChoice::Histogram);
            draft.metric_buckets = buckets.to_canonical_plexus();
        }
    }
    draft.max_series = value.max_series.to_string();
    draft.values = mappings(&value.values);
    draft.labels = mappings(&value.labels);
}

fn postgres_conflict(draft: &mut EmitterDestinationDraft, value: &PostgresConflictAction) {
    match value {
        PostgresConflictAction::None => {}
        PostgresConflictAction::DoNothing { target } => {
            draft.conflict = ConflictDraft::DoNothing;
            draft.conflict_targets = target.clone();
        }
        PostgresConflictAction::DoUpdate { target } => {
            draft.conflict = ConflictDraft::DoUpdate;
            draft.conflict_targets = target.clone();
        }
    }
}

fn mongodb_conflict(draft: &mut EmitterDestinationDraft, value: &MongoDbConflictAction) {
    match value {
        MongoDbConflictAction::None => {}
        MongoDbConflictAction::DoNothing { target } => {
            draft.conflict = ConflictDraft::DoNothing;
            draft.conflict_targets = target.clone();
        }
        MongoDbConflictAction::DoUpdate { target } => {
            draft.conflict = ConflictDraft::DoUpdate;
            draft.conflict_targets = target.clone();
        }
    }
}

fn otel(draft: &mut EmitterDestinationDraft, value: &OtelMappings) {
    draft.values = mappings(&value.values);
    draft.attributes = mappings(&value.attributes);
    draft.resource = mappings(&value.resource);
    draft.scope = value.scope.as_ref().map(|scope| ScopeDraft {
        name: scope.name.clone(),
        version: scope.version.clone(),
    });
}

fn metric(draft: &mut EmitterDestinationDraft, value: &OtelMetric) {
    draft.metric_name = value.name.clone();
    draft.metric_unit = value.unit.clone();
    draft.metric_description = value.description.clone();
    match value.kind {
        OtelMetricKind::Gauge => draft.metric_kind = Some(MetricChoice::Gauge),
        OtelMetricKind::Sum {
            monotonic,
            temporality,
        } => {
            draft.metric_kind = Some(MetricChoice::Sum);
            draft.metric_monotonic = Some(monotonic);
            draft.metric_temporality = Some(temporality);
        }
        OtelMetricKind::Histogram { temporality } => {
            draft.metric_kind = Some(MetricChoice::Histogram);
            draft.metric_temporality = Some(temporality);
        }
    }
}

fn filled(value: &CreateEmitter) -> EmitterDraft {
    let mut draft = EmitterDraft {
        name: value.name.to_string(),
        destination: destination(&value.connector),
        collect: value.from.collect_policy.clone(),
        instances: if value.instances.is_one() {
            String::new()
        } else {
            value.instances.to_string()
        },
        mode: value.mode,
        predicate: match &value.construction.where_clause {
            Some(value) => expression(value),
            None => String::new(),
        },
        assignments: assignments(&value.construction.assignments),
        ..EmitterDraft::default()
    };
    let predicates = value
        .from
        .r#where
        .iter()
        .map(|item| (item.relay.clone(), expression(&item.where_clause)))
        .collect::<std::collections::BTreeMap<_, _>>();
    draft.inputs = value
        .from
        .from
        .iter()
        .map(|relay| InputDraft {
            relay: Some(SelectedReference::chosen(relay.clone())),
            where_clause: predicates.get(relay).cloned().unwrap_or_default(),
        })
        .collect();
    draft.body = Some(match &value.body {
        EmitterBody::Codec { codec } => {
            draft.codec = Some(SelectedReference::chosen(codec.clone()));
            BodyChoice::Codec
        }
        EmitterBody::WithoutBody => BodyChoice::WithoutBody,
        EmitterBody::Values => BodyChoice::Values,
        EmitterBody::Client => BodyChoice::Client,
    });
    draft.inherit = match &value.construction.inherit {
        None => InheritDraft::None,
        Some(Inheritance::All) => InheritDraft::All,
        Some(Inheritance::AllExcept(fields)) => InheritDraft::AllExcept(
            fields
                .iter()
                .cloned()
                .map(SelectedReference::chosen)
                .collect(),
        ),
        Some(Inheritance::Fields(fields)) => InheritDraft::Fields(
            fields
                .iter()
                .map(|field| InheritedFieldDraft {
                    field: SelectedReference::chosen(field.field.clone()),
                    leak_sensitive: field.leak_sensitive,
                })
                .collect(),
        ),
    };
    draft.invocations = value
        .construction
        .invocations
        .iter()
        .map(|call| InvocationDraft {
            function: call.function.to_string(),
            arguments: call.arguments.iter().map(expression).collect(),
        })
        .collect();
    draft.state = value
        .materialized_state
        .iter()
        .map(|state| StateDependencyDraft {
            relay: Some(SelectedReference::chosen(state.relay.clone())),
            policy: match &state.policy {
                MaterializedStatePolicy::RequiredSkip => StatePolicyDraft::RequiredSkip,
                MaterializedStatePolicy::RequiredWait => StatePolicyDraft::RequiredWait,
                MaterializedStatePolicy::Default(values) => {
                    StatePolicyDraft::Default(assignments(values))
                }
            },
        })
        .collect();
    draft.flush = match &value.flush_policy {
        FlushPolicy::Immediate => FlushDraft::Immediate,
        FlushPolicy::Each {
            interval,
            max_batch_size,
        } => FlushDraft::Each {
            interval: interval.clone(),
            max_batch_size: max_batch_size.clone(),
        },
    };
    draft.error_arms = error_arms(&value.error_arms);
    if let Some(batch) = &value.batch {
        draft.batch.enabled = true;
        draft.batch.messages = batch.max_messages.to_string();
        draft.batch.size = batch.max_size.to_string();
    }
    for clause in value.envelope.clauses() {
        let form = match clause {
            EnvelopeClause::Key(v)
            | EnvelopeClause::Timestamp(v)
            | EnvelopeClause::ReplyTo(v)
            | EnvelopeClause::MessageId(v)
            | EnvelopeClause::DeduplicationId(v) => EnvelopeValueDraft::Expression(expression(v)),
            EnvelopeClause::Delay(v) | EnvelopeClause::DeliverAfter(v) => {
                EnvelopeValueDraft::Duration(v.to_string())
            }
            _ => EnvelopeValueDraft::Flag,
        };
        draft.envelope.clauses.insert(clause.kind(), form);
    }
    draft.envelope.properties = value
        .envelope
        .properties
        .iter()
        .map(|property| ValueDraft {
            name: property.name.clone(),
            expression: expression(&property.expression),
        })
        .collect();
    draft
}

/// Fills a draft and the dialog's shared fields from `value` and requires the complete Model and its
/// canonical statement to survive unchanged. An emitter outside its batch contract is refused, and
/// the answer is false.
fn round_trip(value: CreateEmitter, conditional: bool) -> bool {
    let mut draft = filled(&value);
    draft.if_not_exists = conditional;
    if let Err(expected) = value.validate_batch() {
        let Err(actual) = draft.build() else {
            panic!("a draft must refuse an out-of-contract batch");
        };
        assert_eq!(
            actual.current_context(),
            &EmitterDraftError::Invalid("batch policy")
        );
        assert_eq!(
            actual.downcast_ref::<EmitterBatchContractError>(),
            Some(expected.current_context())
        );
        let batch = value
            .batch
            .as_ref()
            .assured("the generated emitter always writes required batching");
        assert_eq!(draft.batch.messages, batch.max_messages.to_string());
        assert_eq!(draft.batch.size, batch.max_size.to_string());
        return false;
    }
    let built = draft
        .build()
        .assured("every complete in-contract emitter is representable by its visual form");
    let entity = value.connector.kind();
    let value = Model::Emitter(value);
    let mut actual = Model::Emitter(built);
    clauses_filled_for(&value).write_into(&mut actual);
    assert_eq!(actual, value, "{entity}");
    let statement = Statement::Create(CreateStatement::new(Box::new(actual), conditional));
    let source = statement
        .to_canonical_plexus()
        .assured("every visual emitter renders canonical Plexus");
    assert_eq!(
        parse_client_statement(&source)
            .assured("canonical emitters reparse without losing a field"),
        ClientStatement::Server(statement),
        "{source}"
    );
    true
}

#[test]
fn bolero_emitter_drafts_preserve_every_complete_entity() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
            for kind in EmitterEntityKind::all() {
                let value = arbitrary.create_emitter_to(kind);
                round_trip(value, arbitrary.entropy().flag());
            }
        });
}

#[test]
fn missing_and_changed_choices_keep_the_draft_editable() {
    let mut draft = EmitterDraft {
        name: "deliver".to_string(),
        ..EmitterDraft::default()
    };
    assert_eq!(
        draft
            .build()
            .err()
            .assured("an entity is required")
            .current_context(),
        &EmitterDraftError::Missing("emitter entity type")
    );
    let mut arbitrary =
        nervix_arbitrary::Arbitrary::new(&[42; 4096], nervix_arbitrary::Domain::Plexus);
    let value = arbitrary.create_emitter_to(EmitterEntityKind::Http(HttpEmitterEntity::Request));
    draft = filled(&value);
    draft.invalidate_references();
    assert_eq!(
        draft
            .build()
            .err()
            .assured("scope changes invalidate the reference")
            .current_context(),
        &EmitterDraftError::Changed("emitter reference")
    );
    assert_eq!(draft.name, value.name.to_string());
    assert_eq!(
        &draft.destination.method,
        match value.connector.as_ref() {
            EmitterEntity::Http(HttpEmitter::Request(value)) => &value.method,
            _ => unreachable!("the fixture selects HTTP"),
        }
    );
}

fn body_choices(form: EmitterBodyForm) -> &'static [BodyChoice] {
    match form {
        EmitterBodyForm::Codec => &[BodyChoice::Codec],
        EmitterBodyForm::CodecOrWithoutBody => &[BodyChoice::Codec, BodyChoice::WithoutBody],
        EmitterBodyForm::Values => &[BodyChoice::Values],
        EmitterBodyForm::Native => &[BodyChoice::Client],
    }
}

fn batch_choices(legality: EmitterBatchLegality) -> &'static [bool] {
    match legality {
        EmitterBatchLegality::Required { .. } => &[true],
        EmitterBatchLegality::Optional { .. } => &[false, true],
        EmitterBatchLegality::Unavailable { .. } => &[false],
    }
}

fn window_choices(mode: EmitterPublishingModeKind) -> &'static [&'static str] {
    match mode {
        EmitterPublishingModeKind::ClientAck | EmitterPublishingModeKind::BrokerAck => {
            &["sequential", "parallel"]
        }
        EmitterPublishingModeKind::NoAck | EmitterPublishingModeKind::RequestAck => &["none"],
    }
}

/// Every action the entity offers in `mode`, and omission where a transport permits it.
fn lost_in_flight_choices(
    declaration: nervix_models::LostInFlightDeclaration,
    mode: EmitterPublishingModeKind,
) -> Vec<Option<nervix_models::LostInFlightAction>> {
    let mut choices = Vec::new();
    if !declaration.requires_in_every_transport(mode) {
        choices.push(None);
    }
    if declaration.offered_in(mode) {
        choices.extend(nervix_models::LostInFlightAction::ALL.map(Some));
    }
    choices
}

fn assert_publication(
    actual: EmitterPublishing<'_>,
    mode: EmitterPublishingModeKind,
    window: &str,
    lost_in_flight: Option<nervix_models::LostInFlightAction>,
) {
    assert_eq!(actual.kind(), Some(mode));
    assert_eq!(
        actual.retry_policy(),
        Some(&EmitterRetryPolicy {
            pacing: RetryPolicy {
                backoff: "1ms".to_string(),
                max_backoff: "1s".to_string()
            },
            give_up_after: Some("10m".to_string()),
            lost_in_flight,
        })
    );
    match actual {
        EmitterPublishing::ClientAck { window: actual, .. }
        | EmitterPublishing::BrokerAck { window: actual, .. } => match (actual, window) {
            (AckWindow::Sequential, "sequential") => {}
            (AckWindow::Parallel { max }, "parallel") => assert_eq!(max.get(), 3),
            _ => panic!("the selected ACK window must retain its shape"),
        },
        EmitterPublishing::NoAck { .. }
        | EmitterPublishing::RequestAck { .. }
        | EmitterPublishing::None => {
            assert_eq!(window, "none")
        }
    }
}

#[test]
fn every_declared_publication_body_and_batch_shape_has_complete_form_coverage() {
    use super::emitter_publication_draft::WindowDraft;
    let mut arbitrary = nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Plexus);
    for kind in EmitterEntityKind::all() {
        let fixture = arbitrary.create_emitter_to(kind);
        let capabilities = EmitterEntityCapabilities::of(kind);
        for publishing in capabilities.publishing_modes {
            for window in window_choices(publishing.kind) {
                for lost_in_flight in
                    lost_in_flight_choices(capabilities.lost_in_flight, publishing.kind)
                {
                    for body in body_choices(capabilities.body) {
                        for batch in batch_choices(capabilities.batch) {
                            let mut draft = filled(&fixture);
                            draft.destination.publication = PublicationDraft {
                                kind: Some(publishing.kind),
                                window: match *window {
                                    "sequential" => WindowDraft::Sequential,
                                    "parallel" => WindowDraft::Parallel("3".to_string()),
                                    _ => WindowDraft::Unselected,
                                },
                                ack_timeout: "5s".to_string(),
                                retry_backoff: "1ms".to_string(),
                                retry_max: "1s".to_string(),
                                give_up_after: "10m".to_string(),
                                lost_in_flight,
                            };
                            for requirement in publishing.requires {
                                let choice = requirement
                                    .choices
                                    .first()
                                    .assured("a declared requirement offers a choice");
                                draft.destination.choose_option(requirement.option, choice);
                            }
                            draft.choose_body(*body);
                            draft.inherit = InheritDraft::None;
                            if *body == BodyChoice::Codec {
                                draft.codec = Some(SelectedReference::chosen(
                                    CodecName::parse("encoder").assured("valid codec name"),
                                ));
                            }
                            draft.batch.enabled = *batch;
                            draft.batch.messages = "1".to_string();
                            draft.batch.size = "1B".to_string();
                            let actual = draft.build().assured(
                                "the explicit declaration matrix uses a valid publication, body \
                                 and batch shape",
                            );
                            assert_eq!(actual.connector.kind(), kind);
                            assert_publication(
                                actual.connector.publishing(),
                                publishing.kind,
                                window,
                                lost_in_flight,
                            );
                            assert_eq!(actual.batch.is_some(), *batch);
                            match (&actual.body, body) {
                                (EmitterBody::Codec { codec }, BodyChoice::Codec) => {
                                    assert_eq!(codec.as_str(), "encoder")
                                }
                                (EmitterBody::WithoutBody, BodyChoice::WithoutBody)
                                | (EmitterBody::Values, BodyChoice::Values)
                                | (EmitterBody::Client, BodyChoice::Client) => {}
                                _ => panic!("the selected body must retain its form"),
                            }
                            assert!(round_trip(actual, true));
                        }
                    }
                }
            }
        }
    }
}

/// The clause is offered only where the entity declares that a transfer can break partway in the
/// selected mode, and a mode that does not take it drops an action chosen earlier.
#[test]
fn on_lost_in_flight_is_offered_only_where_declared() {
    let mut draft = EmitterDraft::default();
    draft.choose_kind(EmitterEntityKind::Syslog(
        nervix_models::SyslogEmitterEntity::Collector,
    ));
    assert!(!draft.destination.lost_in_flight_offered());
    draft
        .destination
        .select_publishing(EmitterPublishingModeKind::NoAck);
    assert!(draft.destination.lost_in_flight_offered());
    draft.destination.publication.lost_in_flight =
        Some(nervix_models::LostInFlightAction::AssumeDelivered);
    draft
        .destination
        .select_publishing(EmitterPublishingModeKind::NoAck);
    assert_eq!(
        draft.destination.publication.lost_in_flight,
        Some(nervix_models::LostInFlightAction::AssumeDelivered)
    );

    draft.choose_kind(EmitterEntityKind::Kafka(
        nervix_models::KafkaEmitterEntity::Topic,
    ));
    draft
        .destination
        .select_publishing(EmitterPublishingModeKind::NoAck);
    assert!(!draft.destination.lost_in_flight_offered());
    draft.destination.publication.lost_in_flight = Some(nervix_models::LostInFlightAction::Resend);
    draft
        .destination
        .select_publishing(EmitterPublishingModeKind::BrokerAck);
    assert_eq!(draft.destination.publication.lost_in_flight, None);
}

#[test]
fn rabbitmq_no_ack_requires_an_explicit_action_in_the_form() {
    for entity in [
        RabbitMqEmitterEntity::Queue,
        RabbitMqEmitterEntity::Exchange,
    ] {
        let mut arbitrary =
            nervix_arbitrary::Arbitrary::new(&[99; 4096], nervix_arbitrary::Domain::Plexus);
        let model = arbitrary.create_emitter_to(EmitterEntityKind::RabbitMq(entity));
        let mut draft = destination(&model.connector);
        draft.select_publishing(EmitterPublishingModeKind::NoAck);
        draft.publication.lost_in_flight = None;

        let Err(error) = draft.build() else {
            panic!("NO ACK requires a lost in-flight action for both RabbitMQ entities");
        };
        assert_eq!(
            error.current_context(),
            &EmitterDraftError::Missing("ON LOST IN FLIGHT action")
        );

        draft.publication.lost_in_flight = Some(LostInFlightAction::Fail);
        let connector = draft.build().assured("the form has an explicit action");
        assert_eq!(
            connector
                .publishing()
                .retry_policy()
                .and_then(|policy| policy.lost_in_flight),
            Some(LostInFlightAction::Fail)
        );
    }
}

#[test]
fn wide_window_limits_and_invalid_policy_fields_keep_exact_values() {
    use super::emitter_publication_draft::WindowDraft;
    let mut arbitrary =
        nervix_arbitrary::Arbitrary::new(&[99; 4096], nervix_arbitrary::Domain::Plexus);
    let model = arbitrary.create_emitter_to(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));
    let mut draft = filled(&model);
    draft.destination.publication.kind = Some(EmitterPublishingModeKind::BrokerAck);
    draft.destination.publication.window = WindowDraft::Parallel(u64::MAX.to_string());
    draft.destination.publication.ack_timeout = "5s".to_string();
    let rebuilt = draft
        .build()
        .assured("the entire nonzero u64 ACK range is representable");
    assert!(
        matches!(rebuilt.connector.publishing(),EmitterPublishing::BrokerAck {window: AckWindow::Parallel {max},..} if max.get() == u64::MAX)
    );
    draft.destination.publication.window = WindowDraft::Parallel("0".to_string());
    let Err(error) = draft.build() else {
        panic!("zero ACK maximum must remain a local draft error");
    };
    assert_eq!(
        error.current_context(),
        &EmitterDraftError::Invalid("ACK maximum")
    );
    assert_eq!(draft.destination.publication.ack_timeout, "5s");
    draft.destination.publication.window = WindowDraft::Sequential;
    draft.destination.publication.retry_backoff.clear();
    let Err(error) = draft.build() else {
        panic!("retry must be explicit");
    };
    assert_eq!(
        error.current_context(),
        &EmitterDraftError::Missing("retry backoff")
    );
}

#[test]
fn a_give_up_after_field_reaches_the_retry_policy_and_an_empty_one_retries_without_a_limit() {
    let mut arbitrary =
        nervix_arbitrary::Arbitrary::new(&[7; 4096], nervix_arbitrary::Domain::Plexus);
    let model = arbitrary.create_emitter_to(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));
    let mut draft = filled(&model);
    draft.destination.publication.kind = Some(EmitterPublishingModeKind::NoAck);
    draft.destination.publication.retry_backoff = "250ms".to_string();
    draft.destination.publication.retry_max = "30s".to_string();
    draft.destination.publication.give_up_after = "10m".to_string();
    let limited = draft
        .build()
        .assured("a NO ACK Kafka emitter with a complete retry policy builds");
    let retry = limited
        .connector
        .publishing()
        .retry_policy()
        .assured("Kafka emitters declare a retry policy")
        .clone();
    assert_eq!(retry.pacing.backoff, "250ms");
    assert_eq!(retry.pacing.max_backoff, "30s");
    assert_eq!(retry.give_up_after.as_deref(), Some("10m"));
    assert!(round_trip(limited, true));

    draft.destination.publication.give_up_after.clear();
    let unlimited = draft
        .build()
        .assured("an empty GIVE UP AFTER leaves the retry policy complete");
    assert_eq!(
        unlimited
            .connector
            .publishing()
            .retry_policy()
            .and_then(|policy| policy.give_up_after.as_deref()),
        None
    );
}

#[test]
fn instances_are_offered_and_built_only_where_the_entity_runs_several() {
    assert!(
        !EmitterDraft::default().offers_instances(),
        "no entity is chosen yet"
    );
    let mut arbitrary =
        nervix_arbitrary::Arbitrary::new(&[42; 4096], nervix_arbitrary::Domain::Plexus);

    let several = arbitrary.create_emitter_to(EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic));
    let mut draft = filled(&several);
    assert!(draft.offers_instances());
    draft.instances = "per partition".to_string();
    let built = draft
        .build()
        .assured("a Kafka topic emitter runs one instance per partition");
    assert_eq!(built.instances, EmitterInstances::PerPartition);

    draft.choose_kind(EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic));
    assert!(!draft.offers_instances());
    assert!(
        draft.instances.is_empty(),
        "choosing an entity that runs one instance clears the count"
    );

    let single = arbitrary.create_emitter_to(EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic));
    let mut draft = filled(&single);
    assert!(!draft.offers_instances());
    draft.instances = "2".to_string();
    let refusal = draft
        .build()
        .err()
        .assured("an MQTT topic emitter runs one instance");
    assert_eq!(
        refusal.current_context(),
        &EmitterDraftError::Invalid("instances")
    );
    assert_eq!(
        refusal.downcast_ref::<SingleInstanceRefusal>(),
        Some(&SingleInstanceRefusal {
            entity: EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic),
            reason: SingleEmitterReason::OneClientIdentifier,
        })
    );
}

#[test]
fn closed_values_previews_render_unquoted_keys_while_open_maps_stay_quoted() {
    use nervix_models::{OtelEmitterEntity, PostgresEmitterEntity, PrometheusEmitterEntity};

    let mut arbitrary =
        nervix_arbitrary::Arbitrary::new(&[7; 4096], nervix_arbitrary::Domain::Plexus);
    for kind in [
        EmitterEntityKind::Otel(OtelEmitterEntity::Logs),
        EmitterEntityKind::Otel(OtelEmitterEntity::Traces),
        EmitterEntityKind::Otel(OtelEmitterEntity::Metrics),
        EmitterEntityKind::Prometheus(PrometheusEmitterEntity::Exposition),
    ] {
        let emitter = arbitrary.create_emitter_to(kind);
        let statement = Statement::Create(CreateStatement::new(
            Box::new(Model::Emitter(emitter.clone())),
            false,
        ));
        let source = statement
            .to_canonical_plexus()
            .assured("closed-VALUES emitter preview renders");
        for mapping in emitter.connector.value_mappings().values {
            let unquoted = format!("{} =", mapping.column);
            let quoted = format!("'{}' =", mapping.column);
            let values_section = source
                .split("VALUES {")
                .nth(1)
                .assured("preview contains VALUES")
                .split('}')
                .next()
                .assured("VALUES closes");
            assert!(
                values_section.contains(&unquoted),
                "{kind}: expected unquoted `{unquoted}` in `{source}`"
            );
            assert!(
                !values_section.contains(&quoted),
                "{kind}: did not expect quoted `{quoted}` in `{source}`"
            );
        }
        assert_eq!(
            parse_client_statement(&source)
                .assured("unquoted closed-VALUES preview parses back cleanly"),
            ClientStatement::Server(statement),
            "{source}"
        );
    }

    let pg = arbitrary.create_emitter_to(EmitterEntityKind::Postgres(PostgresEmitterEntity::Table));
    let pg_source = Statement::Create(CreateStatement::new(
        Box::new(Model::Emitter(pg.clone())),
        false,
    ))
    .to_canonical_plexus()
    .assured("database emitter preview renders");
    let pg_values = pg_source
        .split("VALUES {")
        .nth(1)
        .assured("database preview contains VALUES")
        .split('}')
        .next()
        .assured("VALUES closes");
    for mapping in pg.connector.value_mappings().values {
        assert!(
            pg_values.contains(&format!("'{}' =", mapping.column)),
            "database VALUES must stay quoted in `{pg_source}`"
        );
    }
}

#[test]
fn rabbitmq_and_mqtt_property_drafts_preview_unquoted_lower_case_names() {
    let mut arbitrary =
        nervix_arbitrary::Arbitrary::new(&[11; 4096], nervix_arbitrary::Domain::Plexus);
    for (kind, property_name, expr) in [
        (
            EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Queue),
            "content_type",
            "'application/json'",
        ),
        (
            EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Exchange),
            "message_id",
            "input.id",
        ),
        (
            EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic),
            "response_topic",
            "'replies/orders'",
        ),
    ] {
        let model = arbitrary.create_emitter_to(kind);
        let mut draft = filled(&model);
        draft.envelope.properties = vec![ValueDraft {
            name: property_name.to_owned(),
            expression: expr.to_owned(),
        }];
        let built = draft
            .build()
            .assured("a declared lower-case property builds cleanly");
        let preview =
            Statement::Create(CreateStatement::new(Box::new(Model::Emitter(built)), false))
                .to_canonical_plexus()
                .assured("the console preview renders canonical Plexus");
        assert!(
            preview.contains(&format!("{property_name} = {expr}")),
            "{kind}: {preview}"
        );
        assert!(
            !preview.contains(&format!("'{property_name}' =")),
            "{kind}: {preview}"
        );
        assert!(
            parse_client_statement(&preview).is_ok(),
            "{kind}: {preview}"
        );
    }
}
