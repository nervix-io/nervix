#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "test fixture construction remains outside product execution"
    )
)]
//! Fixtures the registry's unit tests share.
//!
//! A fixture lives here only when tests in more than one registry module build the
//! same value: the Models a batch is assembled from and the schemas they reference. A
//! fixture used by one module belongs in that module's own test module instead.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, Assignment, AssignmentTarget, AssignmentTargetScope, ClientConfigEntry, ClientName,
    ClusterNodeName, CodecEncoding, CodecEncodingRule, CodecJaqFormat, CodecJaqTransformations,
    CodecName, CodecProtobufConfig, CodecWireFormat, CorrelationTimeoutAction,
    CorrelationTimeoutPolicy, CorrelatorMatchPolicy, CreateClientKafka, CreateClientSyslog,
    CreateCodec, CreateCorrelator, CreateDeduplicator, CreateEmitter, CreateInferencer,
    CreateIngestor, CreateJunction, CreateParametrizer, CreatePlacement, CreateReingestor,
    CreateRelay, CreateSchema, CreateSignalingProtocol, CreateVhost, CreateWasmProcessor,
    CreateWindowProcessor, CreateWireSchema, DeduplicatorName, DomainName, EmitterEntity,
    EmitterName, EndpointName, ErrorArm, ErrorArmAction, ErrorArmBody, ErrorArms,
    ErrorClassSelector, Expression, FieldName, FieldReference, FieldScope, FlushPolicy,
    IngestorEntity, Inheritance, JsonType, JunctionName, KafkaConfigEntry, KafkaConsumerGroupName,
    KafkaEmitter, KafkaIngestMode, KafkaIngestor, KafkaOffsetMode, KafkaTopicEmitter,
    KafkaTopicIngestor, KafkaTopicName, MaterializedRelayState, Model, ModelIndex, ModelKind,
    ModelName, NodeParametrization, NodePlacement, NodeRef, NodeSchedule, NodeUnitRef,
    ParametrizerName, ParametrizerPartitionEpoch, ParseAsType, PlacementPolicy, ProcessorInputs,
    ProcessorOutputs, ReingestorName, RelayName, RelayParametrization, ResolvedParametrization,
    ResolvedParametrizerPartitions, RetryPolicy, RouteParametrization, ScheduledDomain,
    SchemaField, SchemaFingerprint, SchemaName, SignalingProtocolOnConnect, SignalingStep,
    SignalingWaitStep, SignalingWireFormat, Unit, UnitKind, VhostName, WindowBound,
    WindowProcessorName, WireSchemaField, WireSchemaName,
};
use nonzero_ext::nonzero;

use crate::registry::{DomainActivationPlan, EntrypointPlanError, EntrypointPlans, view::Registry};

/// Duration text `humantime` panicked on instead of refusing: spans that add up to the last second
/// a duration holds, and fractions of exactly one more second.
pub(in crate::registry) const TOO_LONG_DURATION_TEXT: &str = "18446744073709551615s 1000000000ns";

pub(in crate::registry) fn sample_transport_model(name: &str) -> Model {
    Model::ClientKafka(CreateClientKafka {
        labels: Default::default(),
        name: ClientName::parse(name).expect("valid identifier"),
        mount: None,
        config: vec![KafkaConfigEntry {
            key: "bootstrap.servers".to_string(),
            value: "localhost:9092".to_string(),
        }]
        .into(),
    })
}

/// The domain `sales` of `models`, its units placed on no node.
pub(in crate::registry) fn unplaced_schedule(models: Vec<Model>) -> ScheduledDomain {
    unplaced_domain(named("sales"), models)
}

/// Schedules `models` unplaced as `domain`, resolving each relay's parametrization against the
/// branch and schema Models among them as registry validation would.
pub(in crate::registry) fn unplaced_domain(
    domain: DomainName,
    models: Vec<Model>,
) -> ScheduledDomain {
    let index = models.iter().cloned().collect::<ModelIndex>();
    let mut nodes = Vec::new();
    for model in models {
        let parametrization = if let Model::Relay(relay) = &model {
            let resolved = match relay.parametrization.parametrizer() {
                None => ResolvedParametrization::unparametrized(),
                Some(parametrizer_name) => {
                    let parametrizer = index
                        .configured::<CreateParametrizer>(parametrizer_name)
                        .expect("the fixture declares every parametrizer its relays use");
                    let schema = index
                        .configured::<CreateSchema>(&parametrizer.schema)
                        .expect("the fixture declares every branch schema");
                    ResolvedParametrization::parametrized(
                        parametrizer_name.clone(),
                        schema.clone(),
                        nervix_models::ResolvedParametrizerPartitions::ONE,
                    )
                }
            };
            Some(resolved)
        } else {
            None
        };
        let node = NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
            .with_resolved_parametrization(parametrization);
        nodes.push(node);
    }
    ScheduledDomain::new(domain, nodes, Vec::new())
}

/// Plans the ingestors and reingestors of `models` as the installed schedule would.
pub(in crate::registry) fn planned_entrypoints(
    models: Vec<Model>,
) -> error_stack::Result<EntrypointPlans, EntrypointPlanError> {
    let ScheduledDomain {
        schedule,
        placement,
    } = unplaced_schedule(models);
    let activation = DomainActivationPlan::from_scheduled_nodes(&schedule.domain, &schedule.nodes)
        .expect("the fixture surfaces resolve");
    EntrypointPlans::from_scheduled_nodes(
        &schedule.domain,
        &schedule.nodes,
        &placement,
        &activation,
        &nervix_models::PartitionTopology::default(),
        &std::collections::BTreeMap::new(),
    )
}

/// A predicate whose `to_unix` call names a unit that function does not count in, which lowering
/// rejects before any schema is consulted.
pub(in crate::registry) fn unlowerable_predicate() -> Expression {
    Expression::Call {
        function: named("to_unix"),
        arguments: vec![
            Expression::Literal(nervix_models::Literal::String("year".to_string())),
            Expression::Field(FieldReference::scoped(FieldScope::Input, named("value"))),
        ],
        result_type: None,
    }
}

pub(in crate::registry) fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).expect("valid name")
}

pub(in crate::registry) fn parametrizer_name_for_relay(relay: &str) -> ParametrizerName {
    named(&format!("by_{relay}"))
}

pub(in crate::registry) fn parametrized_by(relay: &str, fields: &[&str]) -> RouteParametrization {
    RouteParametrization::ParametrizedBy {
        parametrizer: parametrizer_name_for_relay(relay),
        assignments: fields
            .iter()
            .map(|field| Assignment {
                target: AssignmentTarget {
                    scope: AssignmentTargetScope::Bare,
                    field: named(field),
                },
                value: Expression::Field(FieldReference::scoped(FieldScope::Message, named(field))),
            })
            .collect(),
    }
}

pub(in crate::registry) fn with_output_parametrization(
    mut outputs: ProcessorOutputs,
    parametrization: RouteParametrization,
) -> ProcessorOutputs {
    for output in &mut outputs.routes {
        output.parametrization = Some(parametrization.clone());
    }
    outputs
}

pub(in crate::registry) fn with_processor_parametrization(mut model: Model) -> Model {
    match &mut model {
        Model::Deduplicator(processor) => {
            let input = processor
                .from
                .relays()
                .first()
                .expect("processor helper requires at least one input");
            processor.parametrized_by =
                NodeParametrization::parametrized_by(parametrizer_name_for_relay(input.as_str()));
        }
        Model::Correlator(processor) => {
            let input = processor
                .left
                .relays()
                .first()
                .expect("processor helper requires at least one input");
            processor.parametrized_by =
                NodeParametrization::parametrized_by(parametrizer_name_for_relay(input.as_str()));
        }
        Model::Junction(processor) => {
            let input = processor
                .from
                .relays()
                .first()
                .expect("processor helper requires at least one input");
            processor.parametrized_by =
                NodeParametrization::parametrized_by(parametrizer_name_for_relay(input.as_str()));
        }
        Model::WindowProcessor(processor) => {
            let input = processor
                .from
                .relays()
                .first()
                .expect("processor helper requires at least one input");
            processor.parametrized_by =
                NodeParametrization::parametrized_by(parametrizer_name_for_relay(input.as_str()));
        }
        _ => panic!("model is not a parametrization-preserving processor"),
    }
    model
}

pub(in crate::registry) fn with_inherit_all(mut outputs: ProcessorOutputs) -> ProcessorOutputs {
    for output in &mut outputs.routes {
        output.construction.inherit = Some(Inheritance::All);
    }
    outputs
}

pub(in crate::registry) fn unparametrized_transforming_outputs(relay: &str) -> ProcessorOutputs {
    with_output_parametrization(
        with_inherit_all(ProcessorOutputs::single(named(relay))).with_flush_policy(
            FlushPolicy::Each {
                interval: "100ms".to_string(),
                max_batch_size: "1MiB".to_string(),
            },
        ),
        RouteParametrization::Unparametrized,
    )
}

pub(in crate::registry) fn branch_schema(name: &str, fields: &[&str]) -> Model {
    Model::Schema(CreateSchema {
        labels: Default::default(),
        name: named(name),
        fields: fields
            .iter()
            .map(|field| SchemaField {
                name: named(field),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            })
            .collect(),
    })
}

pub(in crate::registry) fn parametrizer(name: &str, schema: &str) -> Model {
    Model::Parametrizer(CreateParametrizer {
        labels: Default::default(),
        name: named(name),
        schema: named(schema),
        ttl: "5m".to_string(),
        partitions: nervix_models::ParametrizerPartitions::ONE,
        max_branches: nonzero_ext::nonzero!(1024u64),
    })
}

pub(in crate::registry) fn parametrizer_for_relay(relay: &str, schema: &str) -> Model {
    Model::Parametrizer(CreateParametrizer {
        labels: Default::default(),
        name: parametrizer_name_for_relay(relay),
        schema: named(schema),
        ttl: "5m".to_string(),
        partitions: nervix_models::ParametrizerPartitions::ONE,
        max_branches: nonzero_ext::nonzero!(1024u64),
    })
}

pub(in crate::registry) fn branch_schema_with_types(
    name: &str,
    fields: &[(&str, ParseAsType)],
) -> Model {
    Model::Schema(CreateSchema {
        labels: Default::default(),
        name: named(name),
        fields: fields
            .iter()
            .map(|(field, ty)| SchemaField {
                name: named(field),
                ty: ty.clone(),
                optional: false,
                sensitive: false,
            })
            .collect(),
    })
}

/// The inferencer the Plexus statement `text` declares, pinned to resource version 1 as a committed
/// statement is.
pub(crate) fn inferencer_from_plexus(text: &str) -> CreateInferencer {
    let parsed = nervix_plexus::inferencer::parse_create_inferencer(text)
        .expect("the fixture inferencer parses")
        .body;
    CreateInferencer {
        labels: parsed.labels,
        name: parsed.name,
        from: parsed.from,
        output_routes: parsed.output_routes,
        parametrized_by: parsed.parametrized_by,
        resource: parsed.resource,
        resource_version: 1,
        file: parsed.file,
        working_memory: parsed.working_memory,
        inputs: parsed.inputs,
        state: parsed.state,
        output_schema: parsed.output_schema,
        mode: parsed.mode,
        filter_where: parsed.filter_where,
        materialized_state: parsed.materialized_state,
        error_arms: parsed.error_arms,
    }
}

pub(in crate::registry) fn schema(name: &str) -> Model {
    Model::Schema(CreateSchema {
        labels: Default::default(),
        name: SchemaName::parse(name).expect("valid identifier"),
        fields: vec![SchemaField {
            name: FieldName::parse("value").expect("valid identifier"),
            ty: nervix_models::ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    })
}

pub(in crate::registry) fn wire_schema(name: &str) -> Model {
    Model::WireJsonSchema(CreateWireSchema {
        labels: Default::default(),
        name: WireSchemaName::parse(name).expect("valid identifier"),
        strictness: Default::default(),
        fields: vec![WireSchemaField {
            name: FieldName::parse("value").expect("valid identifier"),
            ty: JsonType::String,
            optional: false,
        }],
    })
}

pub(in crate::registry) fn json_wire_schema_with_type(name: &str, field_type: JsonType) -> Model {
    Model::WireJsonSchema(CreateWireSchema {
        labels: Default::default(),
        name: named(name),
        strictness: Default::default(),
        fields: vec![WireSchemaField {
            name: named("value"),
            ty: field_type,
            optional: false,
        }],
    })
}

pub(in crate::registry) fn avro_wire_schema_with_type(
    name: &str,
    field_type: nervix_models::AvroType,
) -> Model {
    Model::WireAvroSchema(CreateWireSchema {
        labels: Default::default(),
        name: named(name),
        strictness: Default::default(),
        fields: vec![WireSchemaField {
            name: named("value"),
            ty: field_type,
            optional: false,
        }],
    })
}

pub(in crate::registry) fn client_model(name: &str) -> Model {
    sample_transport_model(name)
}

pub(in crate::registry) fn vhost(name: &str, hostnames: &[&str]) -> Model {
    Model::Vhost(CreateVhost {
        labels: Default::default(),
        name: VhostName::parse(name).expect("valid identifier"),
        hostnames: hostnames
            .iter()
            .map(|hostname| (*hostname).to_string())
            .collect(),
        tls: None,
    })
}

pub(in crate::registry) fn endpoint(
    name: &str,
    vhost_name: &str,
    path: &str,
    endpoint_type: nervix_models::EndpointType,
) -> Model {
    Model::Endpoint(nervix_models::CreateEndpoint {
        labels: Default::default(),
        name: EndpointName::parse(name).expect("valid identifier"),
        on_vhost: VhostName::parse(vhost_name).expect("valid identifier"),
        path: path.to_string(),
        kind: match endpoint_type {
            nervix_models::EndpointType::Http => nervix_models::EndpointKind::Http,
            nervix_models::EndpointType::Websockets => nervix_models::EndpointKind::Websockets {
                signaling_protocol: None,
            },
            nervix_models::EndpointType::Prometheus => nervix_models::EndpointKind::Prometheus,
        },
    })
}

pub(in crate::registry) fn codec(name: &str, schema: &str) -> Model {
    Model::Codec(CreateCodec {
        labels: Default::default(),
        name: CodecName::parse(name).expect("valid identifier"),
        wire_format: CodecWireFormat::Json {
            wire_schema: WireSchemaName::parse("event_wire").expect("valid identifier"),
        },
        schema: SchemaName::parse(schema).expect("valid identifier"),
        encoding_rules: Vec::new(),
    })
}

pub(in crate::registry) fn syslog_codec(name: &str, schema: &str) -> Model {
    Model::Codec(CreateCodec {
        labels: Default::default(),
        name: named(name),
        wire_format: CodecWireFormat::Syslog,
        schema: named(schema),
        encoding_rules: Vec::new(),
    })
}

pub(in crate::registry) fn syslog_client(name: &str) -> Model {
    Model::ClientSyslog(CreateClientSyslog {
        labels: Default::default(),
        name: named(name),
        mount: None,
        config: vec![
            ClientConfigEntry {
                key: "addr".to_string(),
                value: "127.0.0.1:514".to_string(),
            },
            ClientConfigEntry {
                key: "protocol".to_string(),
                value: "udp".to_string(),
            },
        ]
        .into(),
    })
}

pub(in crate::registry) fn avro_codec(name: &str, wire_schema: &str, schema: &str) -> Model {
    Model::Codec(CreateCodec {
        labels: Default::default(),
        name: named(name),
        wire_format: CodecWireFormat::Avro {
            wire_schema: named(wire_schema),
        },
        schema: named(schema),
        encoding_rules: Vec::new(),
    })
}

pub(in crate::registry) fn jaq_native_codec(
    name: &str,
    schema: &str,
    on_ingestion: Option<&str>,
    on_emitting: Option<&str>,
) -> Model {
    Model::Codec(CreateCodec {
        labels: Default::default(),
        name: named(name),
        wire_format: CodecWireFormat::JaqNative {
            format: CodecJaqFormat::Json,
            transformations: CodecJaqTransformations {
                on_ingestion: on_ingestion.map(str::to_string),
                on_emitting: on_emitting.map(str::to_string),
                on_emitting_batch: None,
            },
        },
        schema: named(schema),
        encoding_rules: Vec::new(),
    })
}

pub(in crate::registry) fn protobuf_codec(
    name: &str,
    schema: &str,
    on_ingestion: Option<&str>,
    on_emitting: Option<&str>,
) -> Model {
    Model::Codec(CreateCodec {
        labels: Default::default(),
        name: named(name),
        wire_format: CodecWireFormat::Protobuf(CodecProtobufConfig {
            resource: named("proto_bundle"),
            resource_version: 1,
            config: vec![ClientConfigEntry {
                key: "file".to_string(),
                value: "notification.proto".to_string(),
            }],
            message: "nervix.test.Notification".to_string(),
            batch_message: None,
            transformations: CodecJaqTransformations {
                on_ingestion: on_ingestion.map(str::to_string),
                on_emitting: on_emitting.map(str::to_string),
                on_emitting_batch: None,
            },
        }),
        schema: named(schema),
        encoding_rules: Vec::new(),
    })
}

pub(in crate::registry) fn rfc3339_json_codec_for_field(
    name: &str,
    wire_schema: &str,
    schema: &str,
    field: &str,
) -> Model {
    Model::Codec(CreateCodec {
        labels: Default::default(),
        name: named(name),
        wire_format: CodecWireFormat::Json {
            wire_schema: named(wire_schema),
        },
        schema: named(schema),
        encoding_rules: vec![CodecEncodingRule {
            field: named(field),
            encoding: CodecEncoding::Rfc3339,
        }],
    })
}

pub(in crate::registry) fn ingestor(name: &str, into: &str, codec: &str, client: &str) -> Model {
    Model::Ingestor(ingestor_statement(name, into, codec, client, &[]))
}

pub(in crate::registry) fn unparametrized_ingestor(
    name: &str,
    into: &str,
    codec: &str,
    client: &str,
) -> Model {
    ingestor(name, into, codec, client)
}

pub(in crate::registry) fn ingestor_with_params(
    name: &str,
    into: &str,
    codec: &str,
    client: &str,
    branch_fields: &[&str],
) -> Model {
    Model::Ingestor(ingestor_statement(name, into, codec, client, branch_fields))
}

/// A Kafka ingestor writing to `into`, whose route constructs a branch key from `branch_fields`
/// or leaves unparametrized when there are none.
pub(in crate::registry) fn ingestor_statement(
    name: &str,
    into: &str,
    codec: &str,
    client: &str,
    branch_fields: &[&str],
) -> CreateIngestor {
    let parametrization = if branch_fields.is_empty() {
        RouteParametrization::Unparametrized
    } else {
        parametrized_by(into, branch_fields)
    };
    CreateIngestor {
        labels: Default::default(),
        memory_request: None,
        name: named(name),
        output_routes: with_output_parametrization(
            with_inherit_all(ProcessorOutputs::single(named(into))).with_flush_policy(
                FlushPolicy::Each {
                    interval: "100ms".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            ),
            parametrization,
        ),
        input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
            source: IngestorEntity::Kafka(KafkaIngestor::Topic(KafkaTopicIngestor {
                client: ClientName::parse(client).expect("valid identifier"),
                topic: nervix_models::KafkaTopicName::parse("notifications").expect("valid topic"),
                offset_mode: KafkaOffsetMode::ConsumerGroup {
                    group: KafkaConsumerGroupName::parse("cg").expect("valid consumer group"),
                    start_at: nervix_models::IngestStartPosition::Earliest,
                },
                instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                mode: KafkaIngestMode::AckSequential {
                    timeout: "30s".to_string(),
                    retry_policy: nervix_models::RetryPolicy {
                        backoff: "200ms".to_string(),
                        max_backoff: "5s".to_string(),
                    },
                },
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: nervix_models::IngestQuiesceMode::Suspend,
            })),
            codec: named(codec),
        }),
        timestamp_source: None,
        error_arms: nervix_models::ErrorArms::NONE,

        filter_where: None,
    }
}

pub(in crate::registry) fn relay(name: &str, schema: &str) -> Model {
    Model::Relay(CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: RelayName::parse(name).expect("valid identifier"),
        schema: SchemaName::parse(schema).expect("valid identifier"),
        buffer: nonzero!(1usize),
        parametrization: RelayParametrization::unparametrized(),
        materialized_state: None,
    })
}

/// Error arms that send every error to `relay`.
pub(in crate::registry) fn arms_sending_to(relay: &str) -> ErrorArms {
    ErrorArms::new(vec![ErrorArm {
        class: ErrorClassSelector::Any,
        where_clause: None,
        body: ErrorArmBody::Handle(
            ErrorArmAction::SendTo {
                relay: named(relay),
                assignments: Vec::new(),
            }
            .into(),
        ),
    }])
}

pub(in crate::registry) fn relay_parametrized_by(
    name: &str,
    schema: &str,
    parametrizer: &str,
) -> Model {
    let Model::Relay(mut relay) = relay(name, schema) else {
        unreachable!("relay helper must build a relay model")
    };
    relay.parametrization = RelayParametrization::parametrized_by(named(parametrizer));
    Model::Relay(relay)
}

pub(in crate::registry) fn relay_parametrized_by_relay_parametrizer(
    name: &str,
    schema: &str,
) -> Model {
    let Model::Relay(mut relay) = relay(name, schema) else {
        unreachable!("relay helper must build a relay model")
    };
    relay.parametrization =
        RelayParametrization::parametrized_by(parametrizer_name_for_relay(name));
    Model::Relay(relay)
}

pub(in crate::registry) fn relay_parametrized_like(
    name: &str,
    schema: &str,
    source_relay: &str,
) -> Model {
    let Model::Relay(mut relay) = relay(name, schema) else {
        unreachable!("relay helper must build a relay model")
    };
    relay.parametrization =
        RelayParametrization::parametrized_by(parametrizer_name_for_relay(source_relay));
    Model::Relay(relay)
}

pub(in crate::registry) fn materialized_relay(name: &str, schema: &str) -> Model {
    Model::Relay(CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: RelayName::parse(name).expect("valid identifier"),
        schema: SchemaName::parse(schema).expect("valid identifier"),
        buffer: nonzero!(1usize),
        parametrization: RelayParametrization::parametrized_by(parametrizer_name_for_relay(name)),
        materialized_state: Some(MaterializedRelayState::LastByTimestamp),
    })
}

pub(in crate::registry) fn explicitly_unparametrized_relay(name: &str, schema: &str) -> Model {
    let Model::Relay(mut relay) = relay(name, schema) else {
        unreachable!("relay helper must build a relay model")
    };
    relay.parametrization = RelayParametrization::unparametrized();
    Model::Relay(relay)
}

pub(in crate::registry) fn processor(name: &str, from_relay: &str, into_relay: &str) -> Model {
    deduplicator(
        name,
        from_relay,
        into_relay,
        &format!("{from_relay}.value"),
        "10m",
    )
}

pub(in crate::registry) fn wasm_processor(name: &str, from_relay: &str, into_relay: &str) -> Model {
    Model::WasmProcessor(CreateWasmProcessor {
        labels: Default::default(),
        memory_request: None,
        name: named(name),
        from: ProcessorInputs::single(named(from_relay)),
        output_routes: {
            let mut outputs = ProcessorOutputs::single(named(into_relay));
            outputs.routes[0].construction =
                nervix_plexus::parse_route_construction("SET value = value")
                    .expect("generated route construction must parse");
            outputs
        },
        parametrized_by: NodeParametrization::unparametrized(),
        resource: named("wasm_filter"),
        resource_version: 1,
        file: "processors/filter_even.wasm".to_string(),
        limits: nervix_models::WasmProcessorLimits {
            max_fuel: nonzero!(1_000_000_000u64),
            max_memory_bytes: nonzero!(67_108_864u64),
            max_table_elements: 4_096,
        },
        error_arms: nervix_models::ErrorArms::NONE,
        rejected_state_policy: Default::default(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
    })
}

pub(in crate::registry) fn wasm_processor_parametrized_by(
    name: &str,
    from_relay: &str,
    into_relay: &str,
    parametrizer: &str,
) -> Model {
    let Model::WasmProcessor(mut processor) = wasm_processor(name, from_relay, into_relay) else {
        unreachable!("the WASM processor helper must build a WASM processor model")
    };
    processor.parametrized_by = NodeParametrization::parametrized_by(named(parametrizer));
    Model::WasmProcessor(processor)
}

/// The key the correlator fixtures pair by: both sides inherit `value` into the schema
/// `event_schema`, which every [`schema`] fixture declares with that field.
pub(in crate::registry) fn value_correlation_key() -> nervix_models::CorrelationKey {
    let side = || nervix_models::KeyConstruction {
        inherit: Some(nervix_models::Inheritance::Fields(vec![
            nervix_models::InheritedField {
                field: FieldName::parse("value").expect("valid identifier"),
                leak_sensitive: false,
            },
        ])),
        assignments: Vec::new(),
    };
    nervix_models::CorrelationKey {
        schema: SchemaName::parse("event_schema").expect("valid identifier"),
        left: side(),
        right: side(),
    }
}

pub(in crate::registry) fn unparametrized_correlator(
    name: &str,
    left_relay: &str,
    right_relay: &str,
    into_relay: &str,
) -> Model {
    let mut output_routes =
        (ProcessorOutputs::single(named(into_relay))).with_flush_policy(FlushPolicy::Each {
            interval: "100ms".to_string(),
            max_batch_size: "1MiB".to_string(),
        });
    output_routes.routes[0].construction =
        nervix_plexus::parse_route_construction("SET value = left.value")
            .expect("route construction must parse");
    Model::Correlator(CreateCorrelator {
        labels: Default::default(),
        memory_request: None,
        name: named(name),
        left: ProcessorInputs::single(named(left_relay)),
        right: ProcessorInputs::single(named(right_relay)),
        output_routes,
        parametrized_by: NodeParametrization::unparametrized(),
        correlate_by: value_correlation_key(),
        match_policy: CorrelatorMatchPolicy::Earliest,
        max_time: "5s".to_string(),
        timeout_policy: CorrelationTimeoutPolicy {
            left: CorrelationTimeoutAction::Drop,
            right: CorrelationTimeoutAction::Drop,
        },
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: nervix_models::ErrorArms::NONE,
    })
}

pub(in crate::registry) fn window_processor(
    name: &str,
    from_relay: &str,
    into_relay: &str,
    construction: &str,
) -> Model {
    let mut output_routes =
        ProcessorOutputs::single(RelayName::parse(into_relay).expect("valid identifier"));
    output_routes.routes[0].construction = nervix_plexus::parse_route_construction(construction)
        .expect("window route construction must parse");
    Model::WindowProcessor(CreateWindowProcessor {
        labels: Default::default(),
        memory_request: None,
        name: WindowProcessorName::parse(name).expect("valid identifier"),
        from: ProcessorInputs::single(RelayName::parse(from_relay).expect("valid identifier")),
        output_routes,
        parametrized_by: NodeParametrization::parametrized_by(parametrizer_name_for_relay(
            from_relay,
        )),
        width: WindowBound {
            messages: Some(10),
            duration: None,
        },
        step: WindowBound {
            messages: Some(5),
            duration: None,
        },
        state_limit: nervix_models::WindowStateLimit::Unbounded,
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: nervix_models::ErrorArms::NONE,
    })
}

pub(in crate::registry) fn junction(name: &str, from_relays: &[&str], into_relay: &str) -> Model {
    Model::Junction(CreateJunction {
        labels: Default::default(),
        memory_request: None,
        name: JunctionName::parse(name).expect("valid identifier"),
        from: ProcessorInputs::new(
            from_relays
                .iter()
                .map(|stream| RelayName::parse(stream).expect("valid identifier"))
                .collect(),
            Vec::new(),
        ),
        output_routes: with_inherit_all(ProcessorOutputs::single(
            RelayName::parse(into_relay).expect("valid identifier"),
        ))
        .with_flush_policy(FlushPolicy::Each {
            interval: "100ms".to_string(),
            max_batch_size: "1MiB".to_string(),
        }),
        parametrized_by: NodeParametrization::parametrized_by(parametrizer_name_for_relay(
            from_relays
                .first()
                .expect("junction helper requires at least one input"),
        )),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: nervix_models::ErrorArms::NONE,
    })
}

pub(in crate::registry) fn deduplicator(
    name: &str,
    from_relay: &str,
    into_relay: &str,
    field: &str,
    max_time: &str,
) -> Model {
    Model::Deduplicator(CreateDeduplicator {
        labels: Default::default(),
        memory_request: None,
        name: DeduplicatorName::parse(name).expect("valid identifier"),
        from: ProcessorInputs::single(RelayName::parse(from_relay).expect("valid identifier")),
        output_routes: with_inherit_all(ProcessorOutputs::single(
            RelayName::parse(into_relay).expect("valid identifier"),
        ))
        .with_flush_policy(FlushPolicy::Each {
            interval: "100ms".to_string(),
            max_batch_size: "1MiB".to_string(),
        }),
        parametrized_by: NodeParametrization::parametrized_by(parametrizer_name_for_relay(
            from_relay,
        )),
        deduplicate_on: nervix_models::ProcessorKey {
            schema: named("value_branch"),
            inherit: None,
            assignments: vec![nervix_models::Assignment {
                target: nervix_models::AssignmentTarget::bare(named("value")),
                value: nervix_plexus::parse_expression(
                    &field.replace(&format!("{from_relay}."), "input."),
                )
                .expect("deduplicate assignment value must parse"),
            }],
        },
        max_time: max_time.to_string(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: nervix_models::ErrorArms::NONE,
    })
}

pub(in crate::registry) fn reingestor(
    name: &str,
    from_relay: &str,
    into_relay: &str,
    params: &[&str],
) -> Model {
    Model::Reingestor(reingestor_statement(name, from_relay, into_relay, params))
}

/// A reingestor reading `from_relay` into `into_relay`, whose route constructs a branch key from
/// `params` or leaves unparametrized when there are none.
pub(in crate::registry) fn reingestor_statement(
    name: &str,
    from_relay: &str,
    into_relay: &str,
    params: &[&str],
) -> CreateReingestor {
    let parametrization = if params.is_empty() {
        RouteParametrization::Unparametrized
    } else {
        parametrized_by(into_relay, params)
    };
    CreateReingestor {
        labels: Default::default(),
        memory_request: None,
        name: ReingestorName::parse(name).expect("valid identifier"),
        from: ProcessorInputs::single(RelayName::parse(from_relay).expect("valid identifier")),
        output_routes: with_output_parametrization(
            with_inherit_all(ProcessorOutputs::single(
                RelayName::parse(into_relay).expect("valid identifier"),
            ))
            .with_flush_policy(FlushPolicy::Each {
                interval: "100ms".to_string(),
                max_batch_size: "1MiB".to_string(),
            }),
            parametrization,
        ),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: nervix_models::ErrorArms::NONE,
    }
}

pub(in crate::registry) fn emitter_retry_policy(
    backoff: &str,
    max_backoff: &str,
    lost_in_flight: Option<nervix_models::LostInFlightAction>,
) -> nervix_models::EmitterRetryPolicy {
    nervix_models::EmitterRetryPolicy {
        pacing: RetryPolicy {
            backoff: backoff.to_string(),
            max_backoff: max_backoff.to_string(),
        },
        give_up_after: None,
        lost_in_flight,
    }
}

pub(in crate::registry) fn emitter(
    name: &str,
    from_relay: &str,
    codec: &str,
    client: &str,
) -> Model {
    Model::Emitter(CreateEmitter {
        labels: Default::default(),
        memory_request: None,
        instances: nervix_models::EmitterInstances::ONE,
        name: EmitterName::parse(name).expect("valid identifier"),
        from: ProcessorInputs::single(RelayName::parse(from_relay).expect("valid identifier")),
        body: nervix_models::EmitterBody::Codec {
            codec: CodecName::parse(codec).expect("valid identifier"),
        },
        envelope: Box::new(nervix_models::EmitterEnvelope::default()),
        connector: Box::new(EmitterEntity::Kafka(KafkaEmitter::Topic(
            KafkaTopicEmitter {
                mode: nervix_models::KafkaTopicPublishingMode::NoAck {
                    retry_policy: emitter_retry_policy("250ms", "30s", None),
                },
                client: ClientName::parse(client).expect("valid identifier"),
                topic: KafkaTopicName::parse("topic").expect("valid topic identifier"),
            },
        ))),
        batch: None,
        flush_policy: FlushPolicy::Each {
            interval: "100ms".to_string(),
            max_batch_size: "1MiB".to_string(),
        },
        mode: AckMode::Attached,
        error_arms: nervix_models::ErrorArms::NONE,

        construction: nervix_models::RouteConstruction {
            inherit: Some(Inheritance::All),
            ..nervix_models::RouteConstruction::default()
        },
        materialized_state: Vec::new(),
    })
}

pub(in crate::registry) fn signaling_protocol(
    format: SignalingWireFormat,
    send_programs: &[&str],
    wait_matchers: &[&str],
    fail_matchers: &[&str],
) -> CreateSignalingProtocol {
    CreateSignalingProtocol {
        labels: Default::default(),
        name: named("handshake"),
        format,
        on_connect: SignalingProtocolOnConnect {
            accept_data: false,
            steps: vec![
                SignalingStep::Send(send_programs.iter().map(|p| p.to_string()).collect()),
                SignalingStep::Wait(SignalingWaitStep::new(
                    wait_matchers.iter().map(|p| p.to_string()).collect(),
                )),
            ],
            fail_matchers: fail_matchers.iter().map(|p| p.to_string()).collect(),
            timeout: "5s".to_string(),
        },
    }
}

/// Where the units of a node the domain schedules run.
pub(in crate::registry) fn node_placement<'a>(
    scheduled: &'a ScheduledDomain,
    kind: ModelKind,
    identifier: &str,
) -> &'a NodePlacement {
    let identity = NodeRef::new(kind, named::<ModelName>(identifier));
    let Some(placed) = scheduled.node(&identity) else {
        panic!("missing scheduled node {kind:?}:{identifier}");
    };
    placed.placement
}

pub(in crate::registry) fn full_graph_batch() -> Vec<Model> {
    vec![
        schema("event_schema"),
        branch_schema("value_branch", &["value"]),
        parametrizer_for_relay("notifications", "value_branch"),
        wire_schema("event_wire"),
        codec("event_codec", "event_schema"),
        client_model("broker_in"),
        client_model("broker_out"),
        relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
        relay_parametrized_like("p99", "event_schema", "notifications"),
        ingestor_with_params(
            "ing",
            "notifications",
            "event_codec",
            "broker_in",
            &["value"],
        ),
        processor("p99_proc", "notifications", "p99"),
        emitter("emit", "p99", "event_codec", "broker_out"),
    ]
}

pub(in crate::registry) fn placement(
    name: &str,
    from: &[&str],
    to: &[&str],
    policy: PlacementPolicy,
    rank: Option<NonZeroU64>,
) -> Model {
    Model::Placement(
        CreatePlacement::new(
            named(name),
            from.iter().map(|member| named(member)).collect(),
            to.iter().map(|member| named(member)).collect(),
            policy,
            rank,
        )
        .expect("placement helper must build a valid placement"),
    )
}

/// The domain and the models the statements of `source` create. `name` says whose example it is.
pub(crate) fn example_graph_models(
    name: &str,
    source: &str,
) -> (DomainName, Vec<nervix_models::Model>) {
    let statements = nervix_plexus::client_statement::parse_client_statement_sources(source)
        .unwrap_or_else(|error| panic!("{name} example should parse: {error:?}"));
    let mut domain = DomainName::parse("default").expect("valid domain");
    let mut models = Vec::new();

    for parsed in statements {
        match parsed.statement {
            nervix_plexus::client_statement::ClientStatement::UseDomain(next) => {
                domain = next;
            }
            nervix_plexus::client_statement::ClientStatement::UploadResource(_)
            | nervix_plexus::client_statement::ClientStatement::BeginTransaction
            | nervix_plexus::client_statement::ClientStatement::CommitTransaction
            | nervix_plexus::client_statement::ClientStatement::RevertTransaction
            | nervix_plexus::client_statement::ClientStatement::CreateSubscription(_)
            | nervix_plexus::client_statement::ClientStatement::DeleteSubscription(_) => {}
            nervix_plexus::client_statement::ClientStatement::Server(statement) => {
                match statement {
                    nervix_models::Statement::CreateDomain(create) => {
                        domain = create.body.id;
                    }
                    nervix_models::Statement::Create(create) => {
                        models.push(pinned_test_model(*create.body));
                    }
                    nervix_models::Statement::CreateResource(_)
                    | nervix_models::Statement::UploadResource(_)
                    | nervix_models::Statement::StartDomain(_) => {}
                    other => panic!("unexpected {name} example statement: {other:?}"),
                }
            }
            other => panic!("unexpected {name} example client statement: {other:?}"),
        }
    }

    (domain, models)
}

/// Graph nodes whose four partitions follow those of an external topic. The deduplicator
/// `changed` keeps something for every key, and so does the relay `rows`.
const FOLLOWED_TOPIC: &str = "
    CREATE UNPACED DOMAIN followed;
    CREATE SCHEMA rec ( k STRING, v I64 );
    CREATE SCHEMA rec_key ( k STRING );
    CREATE SCHEMA seen ( v I64 );
    CREATE PARAMETRIZER by_key SCHEMA rec_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 16
      EVICT LRU;
    CREATE RELAY arriving SCHEMA rec PARAMETRIZED BY by_key;
    CREATE RELAY input SCHEMA rec PARAMETRIZED BY by_key;
    CREATE RELAY aside SCHEMA rec PARAMETRIZED BY by_key;
    CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_key;
    CREATE RELAY rows SCHEMA rec PARAMETRIZED BY by_key
      WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE JUNCTION feeder FROM arriving PARAMETRIZED BY by_key
      TO input INHERIT ALL FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR changed FROM input DEDUPLICATE ON SCHEMA seen INHERIT v MAX TIME 10m
      PARAMETRIZED BY by_key TO aside INHERIT ALL FLUSH IMMEDIATE;
    CREATE JUNCTION reader FROM aside PARAMETRIZED BY by_key
      TO result INHERIT ALL FLUSH IMMEDIATE;
";

/// A domain that runs `FOLLOWED_TOPIC` and `nodes` in `epoch`, every even partition on node-1 and
/// every odd one on node-2.
pub(in crate::registry) fn followed_topic(
    case: &str,
    nodes: &str,
    epoch: Option<ParametrizerPartitionEpoch>,
) -> ScheduledDomain {
    let (domain, models) = example_graph_models(case, &format!("{FOLLOWED_TOPIC}{nodes}"));
    let partitions = match &epoch {
        Some(epoch) => epoch.partitions,
        None => ResolvedParametrizerPartitions::Inherited(nonzero!(4u16)),
    };
    let by_key = ResolvedParametrization::parametrized(
        named("by_key"),
        CreateSchema {
            labels: Default::default(),
            name: named("rec_key"),
            fields: Vec::new(),
        },
        partitions,
    );
    let instances = (0..partitions.count().get()).map(|instance| {
        Unit::try_instance(u64::from(instance)).assured("four instances are within the range")
    });
    let instances = instances.collect::<Vec<_>>();
    let mut scheduled = Vec::new();
    for model in models {
        let kind = model.kind();
        let node = NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]));
        scheduled.push(match kind {
            ModelKind::Ingestor => node.with_units(&instances),
            ModelKind::Relay | ModelKind::Junction | ModelKind::Deduplicator => {
                node.with_resolved_parametrization(Some(by_key.clone()))
            }
            _ => node,
        });
    }
    let mut running = ScheduledDomain::new(domain, scheduled, Vec::new());
    if let Some(epoch) = epoch {
        running = running.with_partition_epochs(BTreeMap::from([(named("by_key"), epoch)]));
    }
    let units = running.placement.units().map(|(unit, _)| unit);
    for unit in units.collect::<Vec<_>>() {
        let ordinal = match unit.unit.kind() {
            UnitKind::Single => 0,
            UnitKind::Partition(partition) => u64::from(partition),
            UnitKind::Instance(instance) => instance,
        };
        let home: ClusterNodeName = if ordinal.is_multiple_of(2) {
            named("node-1")
        } else {
            named("node-2")
        };
        let placed = running.placement.unit_mut(&unit);
        let placed = placed.assured("the domain just named the unit");
        placed.primary_node = Some(home.clone());
        placed.assigned_nodes = vec![home];
    }
    running
}

/// The units `names` names in `running`: an instance of an ingestor, a partition of every other
/// node.
pub(in crate::registry) fn units_named(
    running: &ScheduledDomain,
    names: &[(&str, u32)],
) -> BTreeSet<NodeUnitRef> {
    let mut units = BTreeSet::new();
    for (name, ordinal) in names {
        let mut nodes = running.schedule.nodes.keys();
        let node = nodes.find(|node| node.identifier.as_str() == *name);
        let node = node.assured("the test names nodes of its own domain");
        let unit = if node.kind == ModelKind::Ingestor {
            Unit::try_instance(u64::from(*ordinal)).assured("the ordinal is within the range")
        } else {
            Unit::partition(*ordinal)
        };
        units.insert(NodeUnitRef::new(node.clone(), unit));
    }
    units
}

/// The error arms `text` writes, as a route declares them.
pub(in crate::registry) fn error_arms(text: &str) -> ErrorArms {
    let (_, models) = example_graph_models(
        "error arms",
        &format!(
            "CREATE JUNCTION routes FROM input UNPARAMETRIZED TO output INHERIT ALL FLUSH \
             IMMEDIATE {text};"
        ),
    );
    let [Model::Junction(junction)] = models.as_slice() else {
        panic!("the error arms are written on one junction");
    };
    junction.output_routes.routes[0].error_arms.clone()
}

/// The single unit of each of `nodes`.
pub(in crate::registry) fn single_units(nodes: &[NodeRef]) -> Vec<NodeUnitRef> {
    nodes
        .iter()
        .map(|node| NodeUnitRef::new(node.clone(), Unit::SINGLE))
        .collect()
}

/// A parsed fixture model with the resource versions its source names. Registry fixtures build
/// graphs without a resource catalog, so a source that writes `VERSION LATEST` is a fixture defect.
pub(in crate::registry) fn pinned_test_model(
    model: nervix_models::Model<nervix_models::RequestedResourceVersion>,
) -> Model {
    let pinned = model.try_map_resource_versions(|resource, requested| match requested {
        nervix_models::RequestedResourceVersion::Number(version) => Ok(version),
        nervix_models::RequestedResourceVersion::Latest => Err(resource.clone()),
    });
    match pinned {
        Ok(model) => model,
        Err(resource) => {
            panic!("fixture sources name explicit versions, but resource '{resource}' is LATEST")
        }
    }
}

pub(in crate::registry) fn assert_example_graph_validates(name: &str, source: &str) {
    let (domain, models) = example_graph_models(name, source);
    let registry = Registry::new();
    registry
        .apply_batch(&domain, models)
        .unwrap_or_else(|error| panic!("{name} example graph should validate: {error:?}"));
}
