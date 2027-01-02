use meticulous::ResultExt as _;
use nonzero_ext::nonzero;

use crate::{
    AckWindow, AlterGenerator, AlterGeneratorError, AlterGeneratorOperation, AlterIngestor,
    AlterIngestorError, AlterIngestorOperation, AlterPlacement, AlterPlacementError,
    AlterPlacementOperation, AlterRelay, AlterRelayError, AlterRelayOperation,
    AlterTransportIngestorOperation, ClientIngestMode, ClientIngestorEntity,
    ClientProducerIngestor, CodecBatchContainer, CodecEncoding, CodecJaqFormat,
    CodecJaqTransformations, CodecProtobufConfig, CodecWireFormat, CreateGenerator, CreateIngestor,
    CreatePlacement, CreateRelay, DurationRounding, EndpointIngestMode, Expression, FlushPolicy,
    HttpEndpointIngestor, HttpIngestorEntity, IngestQuiesceMode, IngestorAlteration,
    IngestorEntityKind, KafkaIngestorEntity, KafkaTopicIngestor, Literal, MaterializedRelayState,
    ModelKind, NodeParametrization, PlacementPolicy, ProcessorOutput, ProcessorOutputs,
    RelayParametrization, RetryPolicy,
};

fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).expect("valid name")
}

/// An HTTP endpoint source that buffers what arrives while its ingestor is quiesced.
fn http_endpoint(endpoint: &str) -> HttpEndpointIngestor {
    HttpEndpointIngestor {
        endpoint: named(endpoint),
        mode: EndpointIngestMode::NoAck,
        quiesce: IngestQuiesceMode::EndpointBuffer {
            max_size: "1MiB".to_string(),
            response: crate::EndpointPauseResponse::Immediate,
        },
    }
}

/// The operations of an `ALTER HTTP ENDPOINT INGESTOR` statement.
fn http_endpoint_alteration(
    operations: Vec<AlterTransportIngestorOperation<HttpEndpointIngestor>>,
) -> IngestorAlteration {
    operations.into()
}

#[test]
fn parametrization_displays_its_named_or_unparametrized_declaration() {
    let name = crate::ParametrizerName::parse("by_tenant")
        .assured("by_tenant is a valid branch identifier");
    assert_eq!(
        NodeParametrization::parametrized_by(name).to_string(),
        "by_tenant"
    );
    assert_eq!(
        NodeParametrization::unparametrized().to_string(),
        "UNPARAMETRIZED"
    );
}

#[test]
fn model_kind_completion_labels_roundtrip() {
    for (kind, label, keyword) in [
        (ModelKind::Schema, "ref:schema", "schema"),
        (
            ModelKind::WireJsonSchema,
            "ref:wire_json_schema",
            "wire_json_schema",
        ),
        (
            ModelKind::WireCborSchema,
            "ref:wire_cbor_schema",
            "wire_cbor_schema",
        ),
        (
            ModelKind::WireAvroSchema,
            "ref:wire_avro_schema",
            "wire_avro_schema",
        ),
        (ModelKind::Codec, "ref:codec", "codec"),
        (ModelKind::Client, "ref:client", "client"),
        (ModelKind::Vhost, "ref:vhost", "vhost"),
        (ModelKind::Endpoint, "ref:endpoint", "endpoint"),
        (
            ModelKind::SignalingProtocol,
            "ref:signaling_protocol",
            "signaling_protocol",
        ),
        (ModelKind::Inferencer, "ref:inferencer", "inferencer"),
        (ModelKind::Ingestor, "ref:ingestor", "ingestor"),
        (ModelKind::Reingestor, "ref:reingestor", "reingestor"),
        (ModelKind::Relay, "ref:relay", "relay"),
        (ModelKind::Junction, "ref:junction", "junction"),
        (ModelKind::Deduplicator, "ref:deduplicator", "deduplicator"),
        (ModelKind::Emitter, "ref:emitter", "emitter"),
        (ModelKind::Placement, "ref:placement", "placement"),
        (ModelKind::Udf, "ref:udf", "udf"),
    ] {
        assert_eq!(kind.completion_label(), label);
        assert_eq!(ModelKind::from_completion_label(label), Some(kind));
        assert_eq!(kind.as_str(), keyword);
    }

    assert_eq!(ModelKind::from_completion_label("ref:unknown"), None);
}

#[test]
fn relay_alter_applies_operations_in_order_and_is_atomic() {
    let mut relay = CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: named("events"),
        schema: named("event_v1"),
        buffer: nonzero!(1usize),
        parametrization: RelayParametrization::unparametrized(),
        materialized_state: None,
    };
    relay
        .apply_alter(&AlterRelay {
            relay: named("events"),
            operations: vec![
                AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(8usize),
                },
                AlterRelayOperation::SetSchema {
                    schema: named("event_v2"),
                },
                AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(16usize),
                },
                AlterRelayOperation::SetMaterializedState,
            ],
        })
        .expect("relay alter should apply");
    assert_eq!(relay.buffer, nonzero!(16usize));
    assert_eq!(relay.schema, named("event_v2"));
    assert_eq!(
        relay.materialized_state,
        Some(MaterializedRelayState::LastByTimestamp)
    );

    let before = relay.clone();
    let error = relay
        .apply_alter(&AlterRelay {
            relay: named("events"),
            operations: vec![
                AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(32usize),
                },
                AlterRelayOperation::DropMaterializedState,
                AlterRelayOperation::DropMaterializedState,
            ],
        })
        .expect_err("the second drop must fail");
    assert_eq!(
        error.current_context(),
        &AlterRelayError::MaterializedStateNotConfigured
    );
    assert_eq!(relay, before, "failed ALTER must not partially apply");
}

#[test]
fn relay_alter_reports_each_typed_error() {
    let relay = CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: named("events"),
        schema: named("event"),
        buffer: nonzero!(1usize),
        parametrization: RelayParametrization::unparametrized(),
        materialized_state: None,
    };
    let cases = [
        (
            AlterRelay {
                relay: named("other"),
                operations: vec![AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(2usize),
                }],
            },
            AlterRelayError::RelayNameMismatch {
                stored: named("events"),
                requested: named("other"),
            },
        ),
        (
            AlterRelay {
                relay: named("events"),
                operations: vec![AlterRelayOperation::DropMaterializedState],
            },
            AlterRelayError::MaterializedStateNotConfigured,
        ),
    ];
    for (alter, expected) in cases {
        let mut candidate = relay.clone();
        assert_eq!(
            candidate
                .apply_alter(&alter)
                .expect_err("the alteration is rejected")
                .current_context(),
            &expected
        );
        assert_eq!(candidate, relay);
    }
}

#[test]
fn codec_batch_containers_name_the_program_and_the_protobuf_message() {
    let transformations = |batch: Option<&str>| CodecJaqTransformations {
        on_ingestion: None,
        on_emitting: Some(".".to_string()),
        on_emitting_batch: batch.map(str::to_string),
    };
    let protobuf = |batch_message: Option<&str>, batch: Option<&str>| {
        CodecWireFormat::Protobuf(CodecProtobufConfig {
            resource: named("bundle"),
            resource_version: 1,
            config: Vec::new(),
            message: "nervix.test.Notification".to_string(),
            batch_message: batch_message.map(str::to_string),
            transformations: transformations(batch),
        })
    };

    assert_eq!(
        CodecWireFormat::Syslog.batch_container(),
        CodecBatchContainer::Format {
            transformation: None
        }
    );
    let jaq = CodecWireFormat::JaqNative {
        format: CodecJaqFormat::Json,
        transformations: transformations(Some("{records: .}")),
    };
    assert_eq!(jaq.batch_container().transformation(), Some("{records: .}"));
    assert_eq!(
        protobuf(None, None).batch_container(),
        CodecBatchContainer::Undeclared
    );
    assert_eq!(
        protobuf(Some("nervix.test.Batch"), Some("{items: .}")).batch_container(),
        CodecBatchContainer::ProtobufMessage {
            message: "nervix.test.Batch",
            transformation: Some("{items: .}"),
        }
    );
    assert_eq!(CodecBatchContainer::Undeclared.transformation(), None);
}

#[test]
fn ingestor_alter_applies_operations_in_order_and_is_atomic() {
    let route = ProcessorOutput {
        relay: named("events"),
        construction: crate::RouteConstruction::default(),
        flush_policy: Some(FlushPolicy::Each {
            interval: "1s".to_string(),
            max_batch_size: "1MiB".to_string(),
        }),
        error_arms: crate::ErrorArms::NONE,
        parametrization: Some(crate::RouteParametrization::Unparametrized),
    };
    let mut ingestor = CreateIngestor {
        labels: Default::default(),
        memory_request: None,
        name: named("event_source"),
        output_routes: ProcessorOutputs::new(vec![route.clone()]),
        input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
            source: http_endpoint("ingress_a").into(),
            codec: named("event_codec"),
        }),
        timestamp_source: None,
        error_arms: crate::ErrorArms::NONE,
        filter_where: None,
    };
    ingestor
        .apply_alter(&AlterIngestor {
            ingestor: named("event_source"),
            alteration: http_endpoint_alteration(vec![
                AlterIngestorOperation::SetSource {
                    source: http_endpoint("ingress_b"),
                }
                .into(),
                AlterTransportIngestorOperation::SetDecodeUsing {
                    codec: named("next_codec"),
                },
                AlterIngestorOperation::SetTimestamp {
                    source: super::IngestTimestampSource::Now,
                }
                .into(),
                AlterIngestorOperation::SetFilterWhere {
                    where_clause: Expression::Literal(Literal::Bool(true)),
                }
                .into(),
                AlterIngestorOperation::ReplaceRoute {
                    route: ProcessorOutput {
                        relay: named("events"),
                        flush_policy: Some(FlushPolicy::Immediate),
                        ..route.clone()
                    },
                }
                .into(),
                AlterIngestorOperation::AddRoute {
                    route: ProcessorOutput {
                        relay: named("audit"),
                        ..route.clone()
                    },
                }
                .into(),
                AlterIngestorOperation::AlterErrorArms {
                    alteration: add_any_error_drop(),
                }
                .into(),
            ]),
        })
        .expect("ingestor alter should apply");

    assert_eq!(
        ingestor.input,
        crate::IngestorInput::Transport(crate::TransportIngestorInput {
            source: http_endpoint("ingress_b").into(),
            codec: named("next_codec"),
        })
    );
    assert_eq!(
        ingestor.timestamp_source,
        Some(super::IngestTimestampSource::Now)
    );
    assert_eq!(ingestor.output_routes.routes.len(), 2);
    assert_eq!(ingestor.error_arms.len(), 1);

    let before = ingestor.clone();
    let error = ingestor
        .apply_alter(&AlterIngestor {
            ingestor: named("event_source"),
            alteration: http_endpoint_alteration(vec![
                AlterTransportIngestorOperation::SetDecodeUsing {
                    codec: named("last_codec"),
                },
                AlterIngestorOperation::DropRoute {
                    relay: named("missing"),
                }
                .into(),
            ]),
        })
        .expect_err("missing route target should fail");
    assert_eq!(
        error.current_context(),
        &AlterIngestorError::RouteTargetNotFound {
            relay: named("missing")
        }
    );
    assert_eq!(ingestor, before, "failed ALTER must not partially apply");
}

#[test]
fn ingestor_alter_reports_name_ambiguity_and_last_route_errors() {
    let route = ProcessorOutput::new(named("events"));
    let base = CreateIngestor {
        labels: Default::default(),
        memory_request: None,
        name: named("event_source"),
        output_routes: ProcessorOutputs::new(vec![route.clone()]),
        input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
            source: http_endpoint("ingress").into(),
            codec: named("event_codec"),
        }),
        timestamp_source: None,
        error_arms: crate::ErrorArms::NONE,
        filter_where: None,
    };

    let mut candidate = base.clone();
    assert_eq!(
        candidate
            .apply_alter(&AlterIngestor {
                ingestor: named("other"),
                alteration: http_endpoint_alteration(Vec::new()),
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterIngestorError::IngestorNameMismatch {
            stored: named("event_source"),
            requested: named("other"),
        }
    );
    assert_eq!(candidate, base);

    let mut candidate = base.clone();
    assert_eq!(
        candidate
            .apply_alter(&AlterIngestor {
                ingestor: named("event_source"),
                alteration: http_endpoint_alteration(vec![
                    AlterIngestorOperation::DropRoute {
                        relay: named("events"),
                    }
                    .into(),
                ]),
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterIngestorError::CannotDropLastRoute
    );
    assert_eq!(candidate, base);

    let mut ambiguous = base.clone();
    ambiguous.output_routes.routes.push(route);
    let before = ambiguous.clone();
    assert_eq!(
        ambiguous
            .apply_alter(&AlterIngestor {
                ingestor: named("event_source"),
                alteration: http_endpoint_alteration(vec![
                    AlterIngestorOperation::DropRoute {
                        relay: named("events"),
                    }
                    .into(),
                ]),
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterIngestorError::RouteTargetAmbiguous {
            relay: named("events"),
        }
    );
    assert_eq!(ambiguous, before);
}

#[test]
fn ingestor_alter_sets_and_drops_the_memory_it_is_planned_with() {
    let base = CreateIngestor {
        labels: Default::default(),
        memory_request: None,
        name: named("event_source"),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("events"))]),
        input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
            source: http_endpoint("ingress").into(),
            codec: named("event_codec"),
        }),
        timestamp_source: None,
        error_arms: crate::ErrorArms::NONE,
        filter_where: None,
    };
    let request = crate::MemoryRequest::new(nonzero_ext::nonzero!(1_048_576u64));
    let mut ingestor = base.clone();
    for (alteration, expected) in [
        (
            crate::MemoryRequestAlteration::Set { request },
            Some(request),
        ),
        (crate::MemoryRequestAlteration::Drop, None),
        (crate::MemoryRequestAlteration::Drop, None),
    ] {
        ingestor
            .apply_alter(&AlterIngestor {
                ingestor: named("event_source"),
                alteration: http_endpoint_alteration(vec![
                    AlterIngestorOperation::AlterMemoryRequest { alteration }.into(),
                ]),
            })
            .expect("a memory request can always be set and dropped");
        assert_eq!(ingestor.memory_request, expected, "{alteration}");
    }
    assert_eq!(ingestor, base);
}

#[test]
fn ingestor_alter_applies_only_under_the_head_of_the_stored_pair() {
    let base = CreateIngestor {
        labels: Default::default(),
        memory_request: None,
        name: named("event_source"),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("events"))]),
        input: crate::IngestorInput::Transport(crate::TransportIngestorInput {
            source: http_endpoint("ingress").into(),
            codec: named("event_codec"),
        }),
        timestamp_source: None,
        error_arms: crate::ErrorArms::NONE,
        filter_where: None,
    };
    let kafka_alteration: IngestorAlteration =
        vec![AlterTransportIngestorOperation::<KafkaTopicIngestor>::from(
            AlterIngestorOperation::AlterErrorArms {
                alteration: add_any_error_drop(),
            },
        )]
        .into();

    let mut candidate = base.clone();
    let error = candidate
        .apply_alter(&AlterIngestor {
            ingestor: named("event_source"),
            alteration: kafka_alteration,
        })
        .expect_err("a Kafka topic alteration cannot alter an HTTP endpoint ingestor");
    assert_eq!(
        error.current_context(),
        &AlterIngestorError::KindMismatch {
            stored: IngestorEntityKind::Http(HttpIngestorEntity::Endpoint),
            requested: IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic),
        }
    );
    assert_eq!(
        error.current_context().to_string(),
        "the stored ingestor reads HTTP ENDPOINT, so ALTER KAFKA TOPIC INGESTOR cannot alter it"
    );
    assert_eq!(candidate, base);

    // Whether a source honors its quiesce mode is a question for the complete result, after every
    // operation applied: the mode is written, and the ingestor it makes reports a mode its pair
    // does not honor, which validation of the final candidate refuses.
    let mut candidate = base.clone();
    candidate
        .apply_alter(&AlterIngestor {
            ingestor: named("event_source"),
            alteration: http_endpoint_alteration(vec![
                AlterIngestorOperation::SetQuiesce {
                    quiesce: IngestQuiesceMode::Suspend,
                }
                .into(),
            ]),
        })
        .expect("SET QUIESCE writes the mode, whose pairing the complete result answers");
    assert_eq!(candidate.input.quiesce(), &IngestQuiesceMode::Suspend);
    assert!(!candidate.input.supports_quiesce(candidate.input.quiesce()));

    let mut candidate = base.clone();
    candidate
        .apply_alter(&AlterIngestor {
            ingestor: named("event_source"),
            alteration: http_endpoint_alteration(vec![
                AlterIngestorOperation::SetQuiesce {
                    quiesce: IngestQuiesceMode::Reject {
                        retry_after: "3s".to_string(),
                    },
                }
                .into(),
            ]),
        })
        .expect("an endpoint can refuse its callers while quiesced");
    assert_eq!(
        candidate.input.quiesce(),
        &IngestQuiesceMode::Reject {
            retry_after: "3s".to_string(),
        }
    );
}

#[test]
fn client_producer_alter_sets_its_source_and_honors_only_suspension() {
    let mode = ClientIngestMode {
        window: AckWindow::Sequential,
        ack_timeout: "5s".to_string(),
        retry_policy: RetryPolicy {
            backoff: "100ms".to_string(),
            max_backoff: "1s".to_string(),
        },
    };
    let base = CreateIngestor {
        labels: Default::default(),
        memory_request: None,
        name: named("orders_in"),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("orders"))]),
        input: crate::IngestorInput::Client(ClientProducerIngestor {
            schema: named("order"),
            mode: mode.clone(),
            rate_limits: crate::RateLimits::NONE,
        }),
        timestamp_source: None,
        error_arms: crate::ErrorArms::NONE,
        filter_where: None,
    };
    let replacement = ClientProducerIngestor {
        schema: named("order_next"),
        mode,
        rate_limits: crate::RateLimits::NONE,
    };

    let mut candidate = base.clone();
    candidate
        .apply_alter(&AlterIngestor {
            ingestor: named("orders_in"),
            alteration: vec![
                AlterIngestorOperation::SetSource {
                    source: replacement.clone(),
                },
                AlterIngestorOperation::SetQuiesce {
                    quiesce: IngestQuiesceMode::Suspend,
                },
            ]
            .into(),
        })
        .expect("a client producer alteration applies to a client producer ingestor");
    assert_eq!(candidate.input, crate::IngestorInput::Client(replacement));
    assert_eq!(
        candidate.input.entity_kind(),
        IngestorEntityKind::Client(ClientIngestorEntity::Producer)
    );

    let mut candidate = base.clone();
    let error = candidate
        .apply_alter(&AlterIngestor {
            ingestor: named("orders_in"),
            alteration: vec![
                AlterIngestorOperation::<ClientProducerIngestor>::SetQuiesce {
                    quiesce: IngestQuiesceMode::Drop,
                },
            ]
            .into(),
        })
        .expect_err("a client producer keeps unsent batches with its producer");
    assert_eq!(
        error.current_context().to_string(),
        "CLIENT PRODUCER ingestors do not support ON QUIESCE DROP"
    );
    assert_eq!(candidate, base);
}

#[test]
fn generator_alter_is_ordered_atomic_and_reports_route_errors() {
    let route = ProcessorOutput::new(named("outgoing"));
    let mut generator = CreateGenerator {
        labels: Default::default(),
        memory_request: None,
        name: named("synth"),
        materialized_relay: named("state"),
        parametrized_by: NodeParametrization::unparametrized(),
        each: "1s"
            .parse()
            .assured("the fixture cadence is a positive duration"),
        output_routes: ProcessorOutputs::new(vec![route.clone()]),
    };
    generator
        .apply_alter(&AlterGenerator {
            generator: named("synth"),
            operations: vec![
                AlterGeneratorOperation::SetEach {
                    each: "500ms"
                        .parse()
                        .assured("the fixture cadence is a positive duration"),
                },
                AlterGeneratorOperation::SetEach {
                    each: "250ms"
                        .parse()
                        .assured("the fixture cadence is a positive duration"),
                },
                AlterGeneratorOperation::SetMaterializedState {
                    relay: named("state_v2"),
                },
                AlterGeneratorOperation::AddRoute {
                    route: ProcessorOutput::new(named("audit")),
                },
            ],
        })
        .expect("generator alter should apply");
    assert_eq!(generator.each.to_string(), "250ms");
    assert_eq!(generator.materialized_relay, named("state_v2"));
    assert_eq!(generator.output_routes.routes.len(), 2);

    let before = generator.clone();
    assert_eq!(
        generator
            .apply_alter(&AlterGenerator {
                generator: named("synth"),
                operations: vec![
                    AlterGeneratorOperation::SetEach {
                        each: "10ms"
                            .parse()
                            .assured("the fixture cadence is a positive duration"),
                    },
                    AlterGeneratorOperation::DropRoute {
                        relay: named("missing"),
                    },
                ],
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterGeneratorError::RouteTargetNotFound {
            relay: named("missing")
        }
    );
    assert_eq!(generator, before, "failed ALTER must not partially apply");
    assert_eq!(
        generator
            .apply_alter(&AlterGenerator {
                generator: named("other"),
                operations: Vec::new(),
            })
            .expect_err("the alteration names another generator")
            .current_context(),
        &AlterGeneratorError::GeneratorNameMismatch {
            stored: named("synth"),
            requested: named("other"),
        }
    );

    let mut single = CreateGenerator {
        output_routes: ProcessorOutputs::new(vec![route.clone()]),
        ..generator
    };
    assert_eq!(
        single
            .apply_alter(&AlterGenerator {
                generator: named("synth"),
                operations: vec![AlterGeneratorOperation::DropRoute {
                    relay: named("outgoing"),
                }],
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterGeneratorError::CannotDropLastRoute
    );

    single.output_routes.routes.push(route);
    assert_eq!(
        single
            .apply_alter(&AlterGenerator {
                generator: named("synth"),
                operations: vec![AlterGeneratorOperation::DropRoute {
                    relay: named("outgoing"),
                }],
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterGeneratorError::RouteTargetAmbiguous {
            relay: named("outgoing")
        }
    );
}

/// The statement that creates `model` with the versions of the resources it names.
fn creation(model: crate::Model) -> crate::Statement {
    let requested = model
        .try_map_resource_versions(|_, version| {
            Ok::<_, std::convert::Infallible>(crate::RequestedResourceVersion::Number(version))
        })
        .assured("asking for an exact version cannot fail");
    crate::Statement::Create(crate::CreateStatement::new(Box::new(requested), false))
}

#[test]
fn only_a_statement_that_can_give_a_server_more_to_hold_can_add_memory() {
    let relay: crate::RelayName = named("orders");
    let placement = CreatePlacement::new(
        named("corridor"),
        vec![named("ingest")],
        vec![named("emit")],
        PlacementPolicy::PreferColocation,
        None,
    )
    .assured("the test placement names both sides");
    let schema = crate::CreateSchema {
        labels: crate::EntityLabels::default(),
        name: named("order"),
        fields: Vec::new(),
    };
    let parametrizer = crate::CreateParametrizer {
        labels: crate::EntityLabels::default(),
        name: named("by_tenant"),
        schema: named("tenant"),
        ttl: "1h".to_string(),
        partitions: crate::ParametrizerPartitions::ONE,
        max_branches: nonzero!(100u64),
    };
    for adds in [
        creation(crate::Model::Placement(placement)),
        creation(crate::Model::Parametrizer(parametrizer)),
        crate::Statement::AlterRelay(AlterRelay {
            relay: relay.clone(),
            operations: Vec::new(),
        }),
        crate::Statement::AlterParametrizer(crate::AlterParametrizer {
            parametrizer: named("by_tenant"),
            operations: Vec::new(),
        }),
        crate::Statement::AlterPlacement(AlterPlacement {
            placement: named("corridor"),
            operations: Vec::new(),
        }),
    ] {
        assert!(adds.can_add_memory(), "{adds:?}");
    }
    for adds_nothing in [
        creation(crate::Model::Schema(schema)),
        crate::Statement::AlterSchema(crate::AlterSchema {
            schema: named("order"),
            operations: Vec::new(),
        }),
        crate::Statement::Drop(crate::DropModel {
            kind: ModelKind::Relay,
            name: crate::ModelName::from(&relay),
        }),
        label_edit(ModelKind::Relay, &relay),
    ] {
        assert!(!adds_nothing.can_add_memory(), "{adds_nothing:?}");
    }
}

/// The statement that drops the label `owner` of a Model.
fn label_edit(kind: ModelKind, name: &crate::RelayName) -> crate::Statement {
    crate::Statement::MutateEntityLabels(crate::MutateEntityLabels {
        entity: crate::EntityLabelTarget::Model(crate::NodeRef::new(
            kind,
            crate::ModelName::from(name),
        )),
        mutation: crate::EntityLabelMutation::try_from(vec![crate::LabelEdit {
            key: crate::LabelKey::try_from("owner".to_string())
                .assured("the test label is an accepted literal"),
            change: crate::LabelChange::Drop,
        }])
        .assured("the test edit changes one label"),
    })
}

#[test]
fn every_change_of_a_model_but_one_of_its_labels_asks_placement() {
    let relay: crate::RelayName = named("orders");
    for asks in [
        crate::Statement::Drop(crate::DropModel {
            kind: ModelKind::Placement,
            name: named("corridor"),
        }),
        crate::Statement::Drop(crate::DropModel {
            kind: ModelKind::Relay,
            name: crate::ModelName::from(&relay),
        }),
        crate::Statement::AlterSchema(crate::AlterSchema {
            schema: named("order"),
            operations: Vec::new(),
        }),
    ] {
        assert!(asks.asks_placement(), "{asks:?}");
    }
    for leaves_every_unit in [
        label_edit(ModelKind::Relay, &relay),
        crate::Statement::CreateResource(crate::CreateStatement::new(
            crate::CreateResource {
                labels: crate::EntityLabels::default(),
                identifier: named("notes"),
            },
            false,
        )),
    ] {
        assert!(!leaves_every_unit.asks_placement(), "{leaves_every_unit:?}");
    }
}

#[test]
fn placement_creation_collapses_duplicate_members() {
    let placement = CreatePlacement::new(
        named("corridor"),
        vec![named("ingest"), named("ingest")],
        vec![named("emit"), named("emit")],
        PlacementPolicy::PreferColocation,
        None,
    )
    .expect("placement should be valid");

    assert_eq!(
        placement.rule,
        crate::PlacementRule::Colocation {
            scope: crate::PlacementScope::Corridor {
                from: vec![named("ingest")],
                to: vec![named("emit")]
            },
            policy: PlacementPolicy::PreferColocation,
        }
    );
}

#[test]
fn placement_alter_applies_operations_in_order_and_is_atomic() {
    let mut placement = CreatePlacement::new(
        named("corridor"),
        vec![named("ingest")],
        vec![named("emit")],
        PlacementPolicy::PreferColocation,
        None,
    )
    .expect("placement should be valid");
    placement
        .apply_alter(&AlterPlacement {
            placement: named("corridor"),
            operations: vec![
                AlterPlacementOperation::SetRank {
                    rank: nonzero!(3u64),
                },
                AlterPlacementOperation::SetRank {
                    rank: nonzero!(1u64),
                },
                AlterPlacementOperation::SetPolicy {
                    policy: PlacementPolicy::RequireColocation,
                },
                AlterPlacementOperation::SetMembers {
                    from: vec![named("source"), named("source")],
                    to: vec![named("emitter")],
                },
                AlterPlacementOperation::RenameTo {
                    name: named("critical"),
                },
            ],
        })
        .expect("placement alter should apply");

    assert_eq!(placement.name, named("critical"));
    assert_eq!(placement.rank, Some(nonzero!(1u64)));
    assert_eq!(
        placement.rule,
        crate::PlacementRule::Colocation {
            scope: crate::PlacementScope::Corridor {
                from: vec![named("source")],
                to: vec![named("emitter")]
            },
            policy: PlacementPolicy::RequireColocation,
        }
    );

    let before = placement.clone();
    assert_eq!(
        placement
            .apply_alter(&AlterPlacement {
                placement: named("other"),
                operations: vec![AlterPlacementOperation::SetPolicy {
                    policy: PlacementPolicy::Neutral,
                }],
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterPlacementError::PlacementNameMismatch {
            stored: named("critical"),
            requested: named("other"),
        }
    );
    assert_eq!(placement, before, "failed ALTER must not partially apply");
}

#[test]
fn a_placement_without_members_on_either_side_is_refused() {
    let error = CreatePlacement::new(
        named("corridor"),
        Vec::new(),
        vec![named("emit")],
        PlacementPolicy::Neutral,
        None,
    )
    .expect_err("a placement needs a FROM member");
    assert_eq!(error.current_context(), &AlterPlacementError::EmptyFrom);

    let error = CreatePlacement::new(
        named("corridor"),
        vec![named("ingest")],
        Vec::new(),
        PlacementPolicy::Neutral,
        None,
    )
    .expect_err("a placement needs a TO member");
    assert_eq!(error.current_context(), &AlterPlacementError::EmptyTo);

    let mut placement = CreatePlacement::new(
        named("corridor"),
        vec![named("ingest")],
        vec![named("emit")],
        PlacementPolicy::Neutral,
        None,
    )
    .expect("placement should be valid");
    let before = placement.clone();
    let error = placement
        .apply_alter(&AlterPlacement {
            placement: named("corridor"),
            operations: vec![
                AlterPlacementOperation::SetPolicy {
                    policy: PlacementPolicy::RequireColocation,
                },
                AlterPlacementOperation::SetMembers {
                    from: vec![named("source")],
                    to: Vec::new(),
                },
            ],
        })
        .expect_err("an alteration may not empty the TO members");
    assert_eq!(error.current_context(), &AlterPlacementError::EmptyTo);
    assert_eq!(placement, before, "failed ALTER must not partially apply");
}

fn node_selector(zone: &str) -> crate::Expression {
    crate::Expression::Binary {
        operator: crate::BinaryOperator::Equal,
        left: Box::new(crate::Expression::Call {
            function: crate::BuiltinFunctionName::parse(crate::NODE_TAG_FUNCTION)
                .expect("tag is a builtin function name"),
            arguments: vec![crate::Expression::Literal(crate::Literal::String(
                "zone".to_owned(),
            ))],
            result_type: None,
        }),
        right: Box::new(crate::Expression::Literal(crate::Literal::String(
            zone.to_owned(),
        ))),
    }
}

#[test]
fn a_node_property_renders_as_the_node_scope_documents_it() {
    let property = |name: &str| {
        Expression::Field(crate::FieldReference::scoped(
            crate::FieldScope::Node,
            crate::FieldName::parse(name).assured("the fixture names a valid field"),
        ))
    };
    let rendered = |name: &str| {
        crate::expression_to_plexus(&property(name)).assured("a node field renders canonically")
    };
    assert_eq!(rendered("cuda.available"), "node.cuda.available");
    assert_eq!(rendered("name"), "node.name");
    // A name two plain segments cannot carry keeps its quoting, which Plexus reads back as it.
    assert_eq!(rendered("gpu.models.first"), "node.`gpu.models.first`");
    assert_eq!(rendered("gpu.memory-mib"), "node.`gpu.memory-mib`");
}

#[test]
fn node_rule_alter_keeps_its_form_and_collapses_duplicate_members() {
    let mut placement = CreatePlacement::node_rule(
        named("eu_only"),
        crate::NodeRuleScope::Members(vec![named("scorer"), named("scorer"), named("enrich")]),
        crate::NodePolicy::Require(node_selector("eu")),
        None,
    )
    .expect("node rule should be valid");
    assert_eq!(
        placement.rule,
        crate::PlacementRule::Nodes {
            scope: crate::NodeRuleScope::Members(vec![named("scorer"), named("enrich")]),
            policy: crate::NodePolicy::Require(node_selector("eu")),
        }
    );

    placement
        .apply_alter(&AlterPlacement {
            placement: named("eu_only"),
            operations: vec![
                AlterPlacementOperation::SetNodePolicy {
                    policy: crate::NodePolicy::Prefer(node_selector("uk")),
                },
                AlterPlacementOperation::SetDomainWide,
                AlterPlacementOperation::SetNodeMembers {
                    members: vec![named("archiver"), named("archiver")],
                },
                AlterPlacementOperation::SetRank {
                    rank: nonzero!(2u64),
                },
            ],
        })
        .expect("node rule alter should apply");
    assert_eq!(
        placement.rule,
        crate::PlacementRule::Nodes {
            scope: crate::NodeRuleScope::Members(vec![named("archiver")]),
            policy: crate::NodePolicy::Prefer(node_selector("uk")),
        }
    );
    assert_eq!(placement.rank, Some(nonzero!(2u64)));
}

#[test]
fn placement_alter_refuses_an_operation_of_the_other_form_without_applying_any() {
    let mut node_rule = CreatePlacement::node_rule(
        named("named_node"),
        crate::NodeRuleScope::DomainWide,
        crate::NodePolicy::Any,
        Some(nonzero!(1u64)),
    )
    .expect("node rule should be valid");
    let before = node_rule.clone();
    for (operation, expected) in [
        (
            AlterPlacementOperation::SetPolicy {
                policy: PlacementPolicy::PreferColocation,
            },
            AlterPlacementError::ColocationPolicyOnNodeRule {
                placement: named("named_node"),
            },
        ),
        (
            AlterPlacementOperation::SetMembers {
                from: vec![named("a")],
                to: vec![named("b")],
            },
            AlterPlacementError::ColocationOperationOnNodeRule {
                placement: named("named_node"),
                operation: "SET FROM ... TO ...",
            },
        ),
    ] {
        let error = node_rule
            .apply_alter(&AlterPlacement {
                placement: named("named_node"),
                operations: vec![AlterPlacementOperation::DropRank, operation],
            })
            .expect_err("a colocation operation on a node rule is refused");
        assert_eq!(error.current_context(), &expected);
        assert_eq!(
            node_rule, before,
            "a refused ALTER applies none of its operations"
        );
    }

    let mut colocation =
        CreatePlacement::domain_wide(named("local"), PlacementPolicy::PreferColocation, None);
    for (operation, expected) in [
        (
            AlterPlacementOperation::SetNodePolicy {
                policy: crate::NodePolicy::Any,
            },
            AlterPlacementError::NodePolicyOnColocationRule {
                placement: named("local"),
            },
        ),
        (
            AlterPlacementOperation::SetNodeMembers {
                members: vec![named("a")],
            },
            AlterPlacementError::NodeOperationOnColocationRule {
                placement: named("local"),
                operation: "SET FOR",
            },
        ),
    ] {
        let error = colocation
            .apply_alter(&AlterPlacement {
                placement: named("local"),
                operations: vec![operation],
            })
            .expect_err("a node operation on a colocation rule is refused");
        assert_eq!(error.current_context(), &expected);
    }
    assert_eq!(
        CreatePlacement::node_rule(
            named("empty"),
            crate::NodeRuleScope::Members(Vec::new()),
            crate::NodePolicy::Any,
            None,
        )
        .expect_err("a member list must not be empty")
        .current_context(),
        &AlterPlacementError::EmptyMembers
    );
}

#[test]
fn inherited_topology_retains_the_key_contract_without_inventing_execution_units() {
    let schema = crate::CreateSchema {
        labels: Default::default(),
        name: named("tenant_key"),
        fields: vec![crate::SchemaField {
            name: named("tenant"),
            ty: crate::ParseAsType::String,
            optional: false,
            sensitive: false,
        }],
    };
    let waiting =
        crate::ResolvedParametrization::awaiting_topology(named("by_tenant"), schema.clone());
    assert!(!waiting.is_unparametrized());
    assert!(waiting.is_awaiting_topology());
    assert_eq!(waiting.fields(), schema.fields.as_slice());
    assert_eq!(waiting.partitions(), None);
    assert!(waiting.units().is_empty());
    let resolved =
        waiting
            .clone()
            .with_partitions(crate::ResolvedParametrizerPartitions::Inherited(nonzero!(
                12u16
            )));
    assert!(waiting.same_key_as(&resolved));
    assert_eq!(
        resolved.units(),
        (0..12).map(crate::Unit::partition).collect::<Vec<_>>()
    );
}

#[test]
fn inherited_declarations_keep_discovered_and_declared_counts_distinct() {
    assert_eq!(
        crate::ParametrizerPartitions::Inherited.declared_count(),
        None
    );
    let grouped = crate::ParametrizerPartitions::InheritedGrouped(nonzero!(16u16));
    assert_eq!(grouped.declared_count(), Some(nonzero!(16u16)));
    assert_eq!(grouped.direct_layout(), None);
    assert_eq!(
        crate::ParametrizerPartitions::ONE.direct_layout(),
        Some(crate::ResolvedParametrizerPartitions::ONE)
    );
}

/// Only the coarse duration units take a rounding word: each keeps the word it is given, writes it
/// after its keyword, and every other rule refuses one.
#[test]
fn only_a_coarse_duration_unit_takes_a_rounding_word() {
    use strum::IntoEnumIterator as _;

    for encoding in CodecEncoding::iter() {
        let coarse = matches!(
            encoding,
            CodecEncoding::Micros { .. }
                | CodecEncoding::Millis { .. }
                | CodecEncoding::Seconds { .. }
        );
        assert_eq!(encoding.takes_rounding(), coarse, "{encoding}");
        for rounding in [
            None,
            Some(DurationRounding::Round),
            Some(DurationRounding::Floor),
        ] {
            let rounded = encoding.with_rounding(rounding);
            assert_eq!(rounded.is_some(), coarse, "{encoding} {rounding:?}");
            if let Some(rounded) = rounded {
                assert_eq!(rounded.rounding(), rounding, "{encoding}");
                assert_eq!(rounded.as_ref(), encoding.as_ref());
            }
        }
        assert_eq!(
            encoding.is_duration(),
            !matches!(
                encoding,
                CodecEncoding::Rfc3339 | CodecEncoding::Base64 | CodecEncoding::FixedPoint { .. }
            ),
            "{encoding}"
        );
    }
    let scale = crate::FixedPointScale::new(1).assured("scale 1 is valid");
    assert_eq!(
        CodecEncoding::FixedPoint { scale }.to_string(),
        "FIXED POINT 1"
    );
    assert!(CodecEncoding::FixedPoint { scale }.takes_fixed_point_scale());
    assert!(CodecEncoding::FixedPoint { scale }.matches_internal_type(
        &crate::ParseAsType::Decimal(
            crate::DecimalType::new(6, 2).assured("DECIMAL<6, 2> is valid")
        )
    ));
    assert_eq!(
        CodecEncoding::Seconds {
            rounding: Some(DurationRounding::Ceil)
        }
        .to_string(),
        "SECONDS CEIL"
    );
    assert_eq!(CodecEncoding::Iso8601.to_string(), "ISO8601");
    assert!(CodecEncoding::Nanos.counts_units() && !CodecEncoding::Iso8601.counts_units());
}

#[test]
fn alter_codec_updates_schema_wire_schema_and_encoding_rules_and_rejects_kind_mismatch() {
    let mut codec = crate::CreateCodec::<u64> {
        labels: Default::default(),
        name: crate::CodecName::parse("meter_codec").assured("valid name"),
        wire_format: crate::CodecWireFormat::Json {
            wire_schema: crate::WireSchemaName::parse("meter_wire").assured("valid name"),
        },
        schema: crate::SchemaName::parse("meter").assured("valid name"),
        encoding_rules: vec![crate::CodecEncodingRule {
            field: crate::FieldName::parse("voltage").assured("valid name"),
            encoding: CodecEncoding::FixedPoint {
                scale: crate::FixedPointScale::new(1).assured("scale 1"),
            },
        }],
    };
    let alter = crate::AlterCodec {
        kind: crate::WireCodecKind::Json,
        codec: codec.name.clone(),
        operations: vec![
            crate::AlterCodecOperation::SetWireSchema {
                wire_schema: crate::WireSchemaName::parse("meter_wire_v2").assured("valid name"),
            },
            crate::AlterCodecOperation::SetSchema {
                schema: crate::SchemaName::parse("meter_v2").assured("valid name"),
            },
            crate::AlterCodecOperation::SetEncode {
                rule: crate::CodecEncodingRule {
                    field: crate::FieldName::parse("voltage").assured("valid name"),
                    encoding: CodecEncoding::FixedPoint {
                        scale: crate::FixedPointScale::new(2).assured("scale 2"),
                    },
                },
            },
            crate::AlterCodecOperation::SetEncode {
                rule: crate::CodecEncodingRule {
                    field: crate::FieldName::parse("created_at").assured("valid name"),
                    encoding: CodecEncoding::Rfc3339,
                },
            },
            crate::AlterCodecOperation::DropEncode {
                field: crate::FieldName::parse("voltage").assured("valid name"),
            },
        ],
    };
    codec.apply_alter(&alter).assured("matching kind applies");
    assert_eq!(
        codec.wire_format,
        crate::CodecWireFormat::Json {
            wire_schema: crate::WireSchemaName::parse("meter_wire_v2").assured("valid name"),
        }
    );
    assert_eq!(codec.schema.as_str(), "meter_v2");
    assert_eq!(codec.encoding_rules.len(), 1);
    assert_eq!(codec.encoding_rules[0].field.as_str(), "created_at");

    let wrong_kind = crate::AlterCodec {
        kind: crate::WireCodecKind::Cbor,
        codec: codec.name.clone(),
        operations: vec![crate::AlterCodecOperation::DropEncode {
            field: crate::FieldName::parse("created_at").assured("valid name"),
        }],
    };
    assert!(matches!(
        codec
            .apply_alter(&wrong_kind)
            .expect_err("wrong kind rejected")
            .current_context(),
        crate::AlterCodecError::KindMismatch {
            requested: crate::WireCodecKind::Cbor,
            stored: "WIRE JSON"
        }
    ));
}

/// An endpoint's requests and messages are named by the connector of its transport, which the
/// vocabulary spells as it spells the endpoint's type.
#[test]
fn an_endpoint_type_names_the_connector_of_its_transport() {
    assert_eq!(
        crate::EndpointType::Http.connector(),
        crate::ConnectorKind::Http
    );
    assert_eq!(
        crate::EndpointType::Websockets.connector(),
        crate::ConnectorKind::Websockets
    );
    for endpoint_type in [crate::EndpointType::Http, crate::EndpointType::Websockets] {
        assert_eq!(
            endpoint_type.connector().to_string(),
            endpoint_type.to_string()
        );
    }
}

/// `ADD ON ANY ERROR DROP`: the alteration that appends one arm to a node's own list.
fn add_any_error_drop() -> crate::ErrorArmsAlteration {
    crate::ErrorArmsAlteration::Add {
        arm: crate::ErrorArm {
            class: crate::ErrorClassSelector::Any,
            where_clause: None,
            body: crate::ErrorArmBody::new(vec![crate::ErrorArmAction::Drop], false)
                .expect("one action makes an arm body"),
        },
        position: None,
    }
}
