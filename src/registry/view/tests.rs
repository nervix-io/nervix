//! Registry view and mutation owner tests.
//!
//! Layer: test harness.
//! - **Owns.** Assertions on the view built from one committed revision, its publication order,
//!   the domains a stage rebuilds or keeps, and atomic mutation planning.
//! - **Depends on.** The registry view owner and graph fixtures.
//! - **Must not know.** Production task scheduling or external connector behavior.

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_models::{
    AckMode, AlterEmitter, AlterJunction, AlterProcessorOperation, AlterRelay, AlterRelayOperation,
    AlterReorderer, AlterReordererOperation, AlterSchema, AlterSchemaError, AlterSchemaOperation,
    AlterWireSchema, AlterWireSchemaOperation, ClientName, CodecWireFormat, CreateIngestor,
    CreateJunction, CreateRelay, CreateSchema, CreateWireSchema, DropModel, EmitterName,
    FlushPolicy, IngestorName, JsonType, ModelName, NodeParametrization, ParseAsType,
    ProcessorInputs, ProcessorOutputs, QuiesceLevel, RelayName, SchemaField, SchemaName,
    WireSchemaField,
};
use nonzero_ext::nonzero;

use super::*;
use crate::registry::test_fixtures::{
    assert_example_graph_validates, branch_schema, client_model, codec, emitter, error_arms,
    full_graph_batch, ingestor, ingestor_with_params, named, parametrizer_for_relay, processor,
    relay, relay_parametrized_by_relay_parametrizer, relay_parametrized_like,
    sample_transport_model, schema, window_processor, wire_schema, with_inherit_all,
};

#[test]
fn runnable_example_graphs_validate() {
    assert_example_graph_validates("iot", include_str!("../../../examples/iot/iot.plexus"));
    assert_example_graph_validates(
        "nats_factory_windows",
        include_str!("../../../examples/nats-factory-windows/nats_factory_windows.plexus"),
    );
    assert_example_graph_validates(
        "datalake",
        include_str!("../../../examples/datalake/datalake.plexus"),
    );
    assert_example_graph_validates(
        "wasm_dual",
        include_str!("../../../examples/wasm-processors/wasm-dual.plexus"),
    );
    assert_example_graph_validates(
        "binance_websocket",
        include_str!("../../../examples/binance-websocket/binance_websocket.plexus"),
    );
    assert_example_graph_validates(
        "onnx_batched",
        include_str!("../../../examples/onnx-inference/batched.plexus"),
    );
    assert_example_graph_validates(
        "onnx_per_message",
        include_str!("../../../examples/onnx-inference/per-message.plexus"),
    );
}

#[test]
fn create_fails_when_model_already_exists() {
    let registry = Registry::new();
    let ns = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(&ns, vec![sample_transport_model("kafka_main")])
        .expect("partial graph should succeed");
    let err = registry
        .apply_batch(&ns, vec![sample_transport_model("kafka_main")])
        .expect_err("duplicate create must fail");

    assert!(matches!(
        err.current_context(),
        RegistryError::AlreadyExists { .. }
    ));
}

#[test]
fn emitter_configuration_reads_the_emitter_and_its_codec_from_the_view() {
    let registry = Registry::new();
    let domain = named::<DomainName>("inspection");
    let identifier = named::<ModelName>("emit");
    registry
        .apply_batch(&domain, full_graph_batch())
        .assured("the complete emitter graph validates");
    let (emitter, payload) = registry
        .emitter_configuration(&domain, &identifier)
        .assured("the published view resolves the codec the emitter names")
        .assured("the fixture graph contains emit");
    assert!(emitter.batch.is_none());
    assert_eq!(payload.to_string(), "JSON record");
    assert!(
        registry
            .emitter_configuration(&domain, named::<ModelName>("missing"))
            .assured("an absent name is an ordinary lookup")
            .is_none()
    );
}

#[test]
fn create_allows_same_identifier_for_different_kinds() {
    let registry = Registry::new();
    let ns = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(
            &ns,
            vec![schema("shared_name"), client_model("shared_name")],
        )
        .expect("different kinds should be allowed to share an identifier");

    let view = registry.view().expect("the batch published a view");
    assert!(
        view.get::<CreateSchema>(
            &ns,
            ModelName::parse("shared_name").expect("valid model name"),
        )
        .is_some()
    );
    assert!(
        view.get_of_kind(
            &ns,
            ModelKind::Client,
            ModelName::parse("shared_name").expect("valid model name"),
        )
        .is_some()
    );
}

#[test]
fn list_identifiers_filters_by_kind_and_prefix() {
    let registry = Registry::new();
    let ns = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(
            &ns,
            vec![
                sample_transport_model("kafka_main"),
                sample_transport_model("other_main"),
                schema("kafka_schema"),
            ],
        )
        .expect("partial graph should succeed");

    let transports = registry.list_identifiers(&ns, ModelKind::Client, "kafka_");
    assert_eq!(
        transports
            .iter()
            .map(|name| name.as_str())
            .collect::<Vec<_>>(),
        vec!["kafka_main"]
    );
}

#[test]
fn get_of_kind_returns_the_published_model() {
    let registry = Registry::new();
    let ns = DomainName::parse("default").expect("valid domain");
    let id = ClientName::parse("kafka_main").expect("valid client name");
    let model = sample_transport_model("kafka_main");

    registry
        .apply_batch(&ns, vec![model.clone()])
        .expect("create should succeed");
    let loaded = registry
        .view()
        .expect("the batch published a view")
        .get_of_kind(&ns, ModelKind::Client, &id)
        .expect("model should exist");

    assert_eq!(loaded, model);
}

/// The domain `domain` of `models` as a committed schedule holds it, its units placed on no node.
fn scheduled(domain: &DomainName, models: Vec<Model>) -> nervix_models::ScheduledDomain {
    nervix_models::ScheduledDomain::new(
        domain.clone(),
        models.into_iter().map(|model| {
            nervix_models::NodeSchedule::new(
                model,
                nervix_models::SchemaFingerprint::from_digest([1; 32]),
            )
        }),
        Vec::new(),
    )
}

fn revision(runtime: u64) -> RegistryRevision {
    RegistryRevision::new(runtime, NonZeroU64::MIN)
}

/// Builds and publishes the view of `schedule` at `revision`, as an installation does.
fn install(
    registry: &Registry,
    revision: RegistryRevision,
    schedule: &ClusterSchedule,
) -> StagedView {
    let mut stage = registry.stage(revision, &ClusterParameterValues::default(), schedule);
    while stage
        .build_next()
        .assured("every domain of the fixture schedule builds")
    {}
    stage.finish()
}

fn relay_graph(relay_name: &str) -> Vec<Model> {
    vec![schema("event_schema"), relay(relay_name, "event_schema")]
}

#[test]
fn a_stage_projects_every_domain_of_a_committed_revision_into_one_view() {
    let registry = Registry::new();
    let orders = named::<DomainName>("orders");
    let billing = named::<DomainName>("billing");
    let schedule = ClusterSchedule::from_iter([
        scheduled(&orders, full_graph_batch()),
        scheduled(&billing, relay_graph("invoices")),
    ]);

    let staged = install(&registry, revision(7), &schedule);
    assert_eq!(staged.rebuilt, vec![billing.clone(), orders.clone()]);
    assert_eq!(staged.reused, 0);
    assert_eq!(registry.publish(staged.view), ViewPublication::Published);

    let view = registry.view().expect("the stage published its view");
    assert_eq!(view.revision(), revision(7));
    assert_eq!(view.domain_count(), 2);
    for (domain, scheduled) in &schedule.domains {
        let committed = scheduled
            .schedule
            .nodes
            .values()
            .map(|node| node.config.as_ref().clone())
            .collect::<ModelIndex>();
        assert_eq!(view.domain_models(domain), committed);
    }
}

#[test]
fn a_stage_keeps_the_built_state_of_every_unchanged_domain() {
    let registry = Registry::new();
    let orders = named::<DomainName>("orders");
    let billing = named::<DomainName>("billing");
    let first = install(
        &registry,
        revision(1),
        &ClusterSchedule::from_iter([
            scheduled(&orders, full_graph_batch()),
            scheduled(&billing, relay_graph("invoices")),
        ]),
    );
    assert_eq!(registry.publish(first.view), ViewPublication::Published);
    let before = registry.view().expect("the first view is published");

    let second = install(
        &registry,
        revision(2),
        &ClusterSchedule::from_iter([
            scheduled(&orders, full_graph_batch()),
            scheduled(&billing, relay_graph("refunds")),
        ]),
    );
    assert_eq!(second.rebuilt, vec![billing.clone()]);
    assert_eq!(second.reused, 1);
    assert_eq!(registry.publish(second.view), ViewPublication::Published);
    let after = registry.view().expect("the second view is published");
    assert!(Arc::ptr_eq(
        &before.domains[&orders],
        &after.domains[&orders]
    ));
    assert!(
        after
            .get::<CreateRelay>(&billing, named::<ModelName>("refunds"))
            .is_some()
    );
    assert!(
        after
            .get::<CreateRelay>(&billing, named::<ModelName>("invoices"))
            .is_none()
    );
}

#[test]
fn a_stage_leaves_out_every_domain_its_revision_no_longer_holds() {
    let registry = Registry::new();
    let orders = named::<DomainName>("orders");
    let billing = named::<DomainName>("billing");
    let first = install(
        &registry,
        revision(1),
        &ClusterSchedule::from_iter([
            scheduled(&orders, full_graph_batch()),
            scheduled(&billing, relay_graph("invoices")),
        ]),
    );
    assert_eq!(registry.publish(first.view), ViewPublication::Published);

    let second = install(
        &registry,
        revision(2),
        &ClusterSchedule::from_iter([scheduled(&orders, full_graph_batch())]),
    );
    assert_eq!(registry.publish(second.view), ViewPublication::Published);
    let view = registry.view().expect("the second view is published");
    assert_eq!(view.domain_count(), 1);
    assert!(view.active_graph(&billing).is_none());
    assert!(view.domain_models(&billing).is_empty());

    // A domain the revision still schedules, with every one of its Models dropped, is left out as
    // well: it has no graph to build.
    let emptied = install(
        &registry,
        revision(3),
        &ClusterSchedule::from_iter([
            scheduled(&orders, full_graph_batch()),
            scheduled(&billing, Vec::new()),
        ]),
    );
    assert_eq!(emptied.rebuilt, Vec::<DomainName>::new());
    assert_eq!(registry.publish(emptied.view), ViewPublication::Published);
    let view = registry.view().expect("the third view is published");
    assert_eq!(view.domain_count(), 1);
    assert!(view.active_graph(&billing).is_none());
    assert!(view.domain_models(&billing).is_empty());
}

#[test]
fn a_view_of_an_older_or_the_same_revision_never_replaces_the_published_one() {
    let registry = Registry::new();
    let orders = named::<DomainName>("orders");
    let newer = install(
        &registry,
        revision(5),
        &ClusterSchedule::from_iter([scheduled(&orders, relay_graph("current"))]),
    );
    let older = install(
        &registry,
        revision(4),
        &ClusterSchedule::from_iter([scheduled(&orders, relay_graph("stale"))]),
    );
    let same = install(
        &registry,
        revision(5),
        &ClusterSchedule::from_iter([scheduled(&orders, relay_graph("current"))]),
    );
    assert_eq!(registry.publish(newer.view), ViewPublication::Published);
    assert_eq!(
        registry.publish(older.view),
        ViewPublication::Superseded {
            published: revision(5)
        }
    );
    assert_eq!(
        registry.publish(same.view),
        ViewPublication::Superseded {
            published: revision(5)
        }
    );
    let view = registry.view().expect("the newer view stays published");
    assert_eq!(view.revision(), revision(5));
    assert!(
        view.get::<CreateRelay>(&orders, named::<ModelName>("current"))
            .is_some()
    );

    let parameters_only = install(
        &registry,
        RegistryRevision::new(5, NonZeroU64::new(2).assured("two is not zero")),
        &ClusterSchedule::from_iter([scheduled(&orders, relay_graph("current"))]),
    );
    assert_eq!(parameters_only.reused, 1);
    assert_eq!(
        registry.publish(parameters_only.view),
        ViewPublication::Published
    );
}

#[test]
fn revisions_supersede_only_when_newer_in_one_part_and_older_in_neither() {
    let maximum = RegistryRevision::new(u64::MAX, NonZeroU64::MAX);
    let minimum = RegistryRevision::new(0, NonZeroU64::MIN);
    assert!(maximum.supersedes(minimum));
    assert!(!minimum.supersedes(maximum));
    assert!(!maximum.supersedes(maximum));
    assert!(!minimum.supersedes(minimum));
    let later_log = RegistryRevision::new(u64::MAX, NonZeroU64::MIN);
    let later_parameters = RegistryRevision::new(0, NonZeroU64::MAX);
    assert!(later_log.supersedes(minimum));
    assert!(later_parameters.supersedes(minimum));
    // Two reads of one log never disagree like this; neither replaces the other if they did.
    assert!(!later_log.supersedes(later_parameters));
    assert!(!later_parameters.supersedes(later_log));
}

#[test]
fn committed_models_that_do_not_build_fail_the_stage_naming_the_domain_and_the_cause() {
    let registry = Registry::new();
    let orders = named::<DomainName>("orders");
    let published = install(
        &registry,
        revision(1),
        &ClusterSchedule::from_iter([scheduled(&orders, relay_graph("current"))]),
    );
    assert_eq!(registry.publish(published.view), ViewPublication::Published);

    let broken = named::<DomainName>("broken");
    let schedule = ClusterSchedule::from_iter([
        scheduled(&orders, relay_graph("current")),
        scheduled(&broken, vec![relay("orphan", "missing_schema")]),
    ]);
    let mut stage = registry.stage(revision(2), &ClusterParameterValues::default(), &schedule);
    let refused = loop {
        match stage.build_next() {
            Ok(true) => {}
            Ok(false) => panic!("a domain whose relay names a missing schema must not build"),
            Err(refused) => break refused,
        }
    };
    assert_eq!(refused.domain, broken);
    assert!(
        format!("{:#}", refused.cause).contains("missing_schema"),
        "the cause does not name the missing schema: {:#}",
        refused.cause
    );
    assert_eq!(
        registry
            .view()
            .expect("the earlier view stays published")
            .revision(),
        revision(1)
    );
}

#[test]
fn apply_batch_accepts_partial_graphs() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(
            &domain,
            vec![schema("event_schema"), client_model("kafka_main")],
        )
        .expect("partial graph should succeed");

    let graph = registry
        .active_graph(&domain)
        .expect("graph should be installed");
    assert_eq!(graph.node_count(), 2);
    assert_eq!(graph.edge_count(), 0);
}

#[test]
fn alter_relay_set_capacity_updates_stored_model_and_active_graph() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                relay("notifications", "event_schema"),
            ],
        )
        .expect("create should succeed");

    let changes = registry
        .alter_relay(
            &domain,
            AlterRelay {
                relay: named("notifications"),
                operations: vec![AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(5usize),
                }],
            },
        )
        .expect("alter should succeed");
    assert!(changes.graph.is_some());

    let stored_relay = registry
        .get::<CreateRelay>(&domain, named::<ModelName>("notifications"))
        .expect("relay should exist");
    assert_eq!(stored_relay.buffer, nonzero!(5usize));

    let graph = registry
        .active_graph(&domain)
        .expect("graph should be installed");
    let node = graph
        .node(ModelKind::Relay, &named("notifications"))
        .expect("relay node should exist");
    let Model::Relay(graph_relay) = node.config.as_ref() else {
        panic!("graph node should contain relay config");
    };
    assert_eq!(graph_relay.buffer, nonzero!(5usize));
}

#[test]
fn mutation_plan_classifies_no_op_and_relay_capacity_from_the_model_diff() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                relay("notifications", "event_schema"),
            ],
        )
        .expect("initial graph should succeed");

    let noop = registry
        .plan_mutations(
            &domain,
            &[RegistryMutation::AlterRelay(AlterRelay {
                relay: named("notifications"),
                operations: vec![AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(1usize),
                }],
            })],
        )
        .expect("no-op alter should plan");
    assert!(noop.is_noop());
    assert_eq!(noop.quiesce().level(), QuiesceLevel::Dynamic);
    assert!(noop.quiesce().affected_entities().is_empty());

    let capacity = registry
        .plan_mutations(
            &domain,
            &[RegistryMutation::AlterRelay(AlterRelay {
                relay: named("notifications"),
                operations: vec![AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(5usize),
                }],
            })],
        )
        .expect("capacity alter should plan");
    assert!(!capacity.is_noop());
    assert_eq!(capacity.quiesce().level(), QuiesceLevel::Dynamic);
    assert!(capacity.quiesce().affected_entities().is_empty());
}

#[test]
fn junction_alter_is_applied_before_diff_based_quiesce_classification() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                relay("incoming", "event_schema"),
                relay("outgoing", "event_schema"),
                Model::Junction(CreateJunction {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("route_events"),
                    from: ProcessorInputs::single(named("incoming")),
                    output_routes: with_inherit_all(ProcessorOutputs::single(named("outgoing")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: NodeParametrization::unparametrized(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            ],
        )
        .expect("initial graph should succeed");

    let dynamic = registry
        .plan_mutations(
            &domain,
            &[RegistryMutation::AlterJunction(AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::SetFilterWhere {
                    where_clause: nervix_plexus::parse_expression("input.value != ''")
                        .expect("valid expression"),
                }],
            })],
        )
        .expect("filter alter should plan");
    assert_eq!(dynamic.quiesce().level(), QuiesceLevel::Dynamic);

    let entity_pause = registry
        .plan_mutations(
            &domain,
            &[RegistryMutation::AlterJunction(AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::SetMode {
                    mode: AckMode::Detached,
                }],
            })],
        )
        .expect("mode alter should plan");
    assert_eq!(entity_pause.quiesce().level(), QuiesceLevel::EntityPause);
}

#[test]
fn emitter_alter_is_applied_before_diff_based_quiesce_classification() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                wire_schema("event_wire"),
                codec("event_codec", "event_schema"),
                client_model("emitter_a"),
                client_model("emitter_b"),
                relay("outgoing", "event_schema"),
                emitter("event_emitter", "outgoing", "event_codec", "emitter_a"),
            ],
        )
        .expect("initial graph should succeed");

    let dynamic = registry
        .plan_mutations(
            &domain,
            &[RegistryMutation::AlterEmitter(AlterEmitter {
                kind: nervix_models::EmitterEntityKind::Kafka(
                    nervix_models::KafkaEmitterEntity::Topic,
                ),
                emitter: named("event_emitter"),
                operations: vec![nervix_models::AlterEmitterOperation::SetFlush {
                    flush_policy: FlushPolicy::Immediate,
                }],
            })],
        )
        .expect("flush alter should plan");
    assert_eq!(dynamic.quiesce().level(), QuiesceLevel::Dynamic);

    let entity_pause = registry
        .plan_mutations(
            &domain,
            &[RegistryMutation::AlterEmitter(AlterEmitter {
                kind: nervix_models::EmitterEntityKind::Kafka(
                    nervix_models::KafkaEmitterEntity::Topic,
                ),
                emitter: named("event_emitter"),
                operations: vec![nervix_models::AlterEmitterOperation::SetClient {
                    client: named("emitter_b"),
                }],
            })],
        )
        .expect("client alter should plan");
    assert_eq!(entity_pause.quiesce().level(), QuiesceLevel::EntityPause);
    assert_eq!(
        entity_pause.quiesce().affected_entities(),
        &[super::NodeRef {
            kind: ModelKind::Emitter,
            identifier: named("event_emitter"),
        }]
    );
}

/// A change names the processors that still have something to send although their state ends with
/// it. A window goes on from its state when only its error arms change or another entity joins the
/// graph; dropped, or created again with another width, it doesn't. A reorderer's rows were admitted
/// under its ordering key, so only another key ends them.
#[test]
fn a_change_names_the_processors_whose_state_it_ends() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    let totals = || {
        window_processor(
            "totals",
            "notifications",
            "summaries",
            "SET value = FIRST(input.value)",
        )
    };
    let sorting_by = |order: &str| {
        nervix_plexus::reorderer::parse_create_reorderer(&format!(
            "CREATE REORDERER sorted FROM summaries BY SCHEMA value_branch SET value = {order} \
             MAX TIME 1h PARAMETRIZED BY by_notifications TO released INHERIT ALL FLUSH IMMEDIATE;"
        ))
        .expect("the fixture reorderer parses")
        .body
    };
    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
                relay_parametrized_like("summaries", "event_schema", "notifications"),
                relay_parametrized_like("released", "event_schema", "notifications"),
                branch_schema("value_branch", &["value"]),
                parametrizer_for_relay("notifications", "value_branch"),
                totals(),
                Model::Reorderer(sorting_by("input.value")),
            ],
        )
        .expect("initial graph should succeed");
    let ending = |mutations: &[RegistryMutation]| {
        registry
            .plan_mutations(&domain, mutations)
            .expect("the change should plan")
            .ending_processors()
    };
    let window = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("totals"));
    let sorted = NodeRef::new(ModelKind::Reorderer, named::<ModelName>("sorted"));
    let drop_window = || {
        RegistryMutation::Drop(DropModel {
            kind: ModelKind::WindowProcessor,
            name: named("totals"),
        })
    };

    let mut logging = totals();
    let Model::WindowProcessor(processor) = &mut logging else {
        unreachable!("the fixture constructs a window processor");
    };
    processor.error_arms = error_arms("ON ANY ERROR LOG");
    assert_eq!(
        ending(&[
            drop_window(),
            RegistryMutation::Create(Box::new(logging)),
            RegistryMutation::Create(Box::new(relay("joined", "event_schema"))),
        ]),
        Vec::new()
    );

    assert_eq!(ending(&[drop_window()]), vec![window.clone()]);
    let mut wider = totals();
    let Model::WindowProcessor(processor) = &mut wider else {
        unreachable!("the fixture constructs a window processor");
    };
    processor.width.messages = Some(12);
    assert_eq!(
        ending(&[drop_window(), RegistryMutation::Create(Box::new(wider)),]),
        vec![window]
    );

    let alter_reorderer = |operation| {
        RegistryMutation::AlterReorderer(AlterReorderer {
            reorderer: named("sorted"),
            operations: vec![operation],
        })
    };
    assert_eq!(
        ending(&[alter_reorderer(AlterReordererOperation::SetMaxTime {
            max_time: "2h".to_string(),
        })]),
        Vec::new()
    );
    assert_eq!(
        ending(&[alter_reorderer(AlterReordererOperation::SetOrderBy {
            key: sorting_by("upper(input.value)").order_by,
        })]),
        vec![sorted]
    );
}

#[test]
fn relay_drop_create_same_key_is_classified_as_a_model_change() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                schema("event_schema_v2"),
                relay("notifications", "event_schema"),
            ],
        )
        .expect("initial graph should succeed");

    let planned = registry
        .plan_mutations(
            &domain,
            &[
                RegistryMutation::Drop(DropModel {
                    kind: ModelKind::Relay,
                    name: named("notifications"),
                }),
                RegistryMutation::Create(Box::new(relay("notifications", "event_schema_v2"))),
            ],
        )
        .expect("relay recreation should plan");

    assert_eq!(planned.quiesce().level(), QuiesceLevel::DomainPause);
    assert_eq!(
        planned.quiesce().affected_entities(),
        &[super::NodeRef {
            kind: ModelKind::Relay,
            identifier: named("notifications"),
        }]
    );
}

#[test]
fn referenced_codec_drop_create_same_key_is_classified_as_domain_pause() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    let mut models = full_graph_batch();
    models.push(Model::WireJsonSchema(CreateWireSchema {
        labels: Default::default(),
        name: named("event_wire_v2"),
        strictness: Default::default(),
        fields: vec![WireSchemaField {
            name: named("value"),
            ty: JsonType::String,
            optional: false,
        }],
    }));
    registry
        .apply_batch(&domain, models)
        .expect("initial graph should succeed");

    let Model::Codec(mut replacement) = codec("event_codec", "event_schema") else {
        unreachable!("codec helper must build a codec model");
    };
    replacement.wire_format = CodecWireFormat::Json {
        wire_schema: named("event_wire_v2"),
    };
    let planned = registry
        .plan_mutations(
            &domain,
            &[
                RegistryMutation::Drop(DropModel {
                    kind: ModelKind::Codec,
                    name: named("event_codec"),
                }),
                RegistryMutation::Create(Box::new(Model::Codec(replacement))),
            ],
        )
        .expect("referenced codec recreation should plan");

    assert_eq!(planned.quiesce().level(), QuiesceLevel::DomainPause);
    let expected = planned
        .base_graph()
        .whole_impact()
        .nodes
        .into_iter()
        .filter(|coverage| coverage.branches.is_some())
        .map(|coverage| coverage.node)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        planned
            .quiesce()
            .affected_entities()
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        expected
    );
}

#[test]
fn alter_relay_rejects_missing_relay_without_persisting() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    let result = registry.alter_relay(
        &domain,
        AlterRelay {
            relay: named("notifications"),
            operations: vec![AlterRelayOperation::SetCapacity {
                capacity: nonzero!(5usize),
            }],
        },
    );
    assert!(matches!(
        result
            .expect_err("missing relay should be rejected")
            .current_context(),
        RegistryError::NotFound { .. }
    ));
    assert!(
        registry
            .get::<CreateRelay>(&domain, named::<ModelName>("notifications"),)
            .is_none()
    );
}

#[test]
fn apply_batch_rejects_missing_references_without_persisting() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    let err = registry
        .apply_batch(
            &domain,
            vec![ingestor(
                "kafka_ingestor",
                "raw_events",
                "event_codec",
                "kafka_main",
            )],
        )
        .expect_err("missing dependencies must fail");

    assert!(matches!(
        err.current_context(),
        RegistryError::MissingReference { .. }
    ));
    assert!(
        registry
            .get::<CreateIngestor>(
                &domain,
                IngestorName::parse("kafka_ingestor").expect("valid ingestor name"),
            )
            .is_none()
    );
}

#[test]
fn apply_batch_is_order_independent() {
    let domain = DomainName::parse("default").expect("valid domain");

    let registry_a = Registry::new();
    registry_a
        .apply_batch(&domain, full_graph_batch())
        .expect("ordered batch should succeed");
    let graph_a = registry_a
        .active_graph(&domain)
        .expect("graph should be installed");

    let registry_b = Registry::new();
    let batch_b = vec![
        schema("event_schema"),
        wire_schema("event_wire"),
        codec("event_codec", "event_schema"),
        client_model("broker_out"),
        relay_parametrized_like("p99", "event_schema", "notifications"),
        relay_parametrized_by_relay_parametrizer("notifications", "event_schema"),
        emitter("emit", "p99", "event_codec", "broker_out"),
        branch_schema("value_branch", &["value"]),
        parametrizer_for_relay("notifications", "value_branch"),
        ingestor_with_params(
            "ing",
            "notifications",
            "event_codec",
            "broker_in",
            &["value"],
        ),
        processor("p99_proc", "notifications", "p99"),
        client_model("broker_in"),
    ];

    registry_b
        .apply_batch(&domain, batch_b)
        .expect("reordered batch should also succeed");
    let graph_b = registry_b
        .active_graph(&domain)
        .expect("graph should be installed");

    assert_eq!(graph_a.node_count(), 12);
    assert_eq!(graph_a.edge_count(), 22);
    assert_eq!(graph_a.node_count(), graph_b.node_count());
    assert_eq!(graph_a.edge_count(), graph_b.edge_count());
}

#[test]
fn failed_batch_does_not_mutate_registry_state() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    let err = registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                wire_schema("event_wire"),
                codec("event_codec", "event_schema"),
                client_model("broker_out"),
                emitter("emit", "missing_stream", "event_codec", "broker_out"),
            ],
        )
        .expect_err("invalid batch must fail");

    assert!(matches!(
        err.current_context(),
        RegistryError::MissingReference { .. }
    ));
    assert!(
        registry.active_graph(&domain).is_none(),
        "failed batch must not install a graph"
    );
    assert!(
        registry
            .get::<CreateSchema>(
                &domain,
                SchemaName::parse("event_schema").expect("valid schema name"),
            )
            .is_none()
    );
    assert!(
        registry
            .get_of_kind(
                &domain,
                ModelKind::Client,
                RelayName::parse("broker_out").expect("valid relay name")
            )
            .is_none()
    );
    assert!(
        registry
            .get::<CreateEmitter>(
                &domain,
                EmitterName::parse("emit").expect("valid emitter name"),
            )
            .is_none()
    );
}

#[test]
fn planned_schema_alters_do_not_mutate_until_committed() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                wire_schema("event_wire"),
                codec("event_codec", "event_schema"),
            ],
        )
        .expect("create should succeed");
    let planned = registry
        .plan_mutations(
            &domain,
            &[
                RegistryMutation::AlterSchema(AlterSchema {
                    schema: named("event_schema"),
                    operations: vec![AlterSchemaOperation::AddField {
                        field: SchemaField {
                            name: named("note"),
                            ty: ParseAsType::String,
                            optional: true,
                            sensitive: false,
                        },
                    }],
                }),
                RegistryMutation::AlterWireJsonSchema(AlterWireSchema {
                    schema: named("event_wire"),
                    operations: vec![AlterWireSchemaOperation::AddField {
                        field: WireSchemaField {
                            name: named("note"),
                            ty: JsonType::String,
                            optional: true,
                        },
                    }],
                }),
            ],
        )
        .expect("planning should succeed");

    let before = registry
        .get::<CreateSchema>(&domain, named::<ModelName>("event_schema"))
        .expect("schema should exist");
    assert_eq!(before.fields.len(), 1, "planning must not persist");

    registry.publish_planned(&domain, &planned);

    let after = registry
        .get::<CreateSchema>(&domain, named::<ModelName>("event_schema"))
        .expect("schema should exist");
    assert_eq!(after.fields.len(), 2);
}

#[test]
fn failed_mixed_schema_alter_batch_applies_nothing() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(&domain, vec![schema("event_schema")])
        .expect("create should succeed");

    let error = registry
        .apply_mutation_batch(
            &domain,
            vec![
                RegistryMutation::Create(Box::new(schema("new_schema"))),
                RegistryMutation::AlterSchema(AlterSchema {
                    schema: named("event_schema"),
                    operations: vec![
                        AlterSchemaOperation::AddField {
                            field: SchemaField {
                                name: named("note"),
                                ty: ParseAsType::String,
                                optional: true,
                                sensitive: false,
                            },
                        },
                        AlterSchemaOperation::DropField {
                            field: named("missing"),
                        },
                    ],
                }),
            ],
        )
        .expect_err("invalid ALTER should reject the whole batch");

    assert_eq!(
        error.current_context(),
        &RegistryError::InvalidModel {
            domain: "default".to_string(),
            identifier: "event_schema".to_string(),
            reason: "field `missing` does not exist".to_string(),
        }
    );
    assert_eq!(
        error.downcast_ref::<AlterSchemaError>(),
        Some(&AlterSchemaError::FieldNotFound {
            field: named("missing"),
        }),
        "the refusal keeps the vocabulary's rejection beneath it"
    );
    assert!(
        registry
            .get::<CreateSchema>(&domain, named::<ModelName>("new_schema"))
            .is_none()
    );
    let schema = registry
        .get::<CreateSchema>(&domain, named::<ModelName>("event_schema"))
        .expect("schema should exist");
    assert_eq!(schema.fields.len(), 1);
}

#[test]
fn deduplicator_dependencies_participate_in_candidate_graph_validation() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    let err = registry
        .apply_batch(
            &domain,
            vec![
                schema("my_schema"),
                wire_schema("event_wire"),
                codec("event_codec", "my_schema"),
                client_model("broker_in"),
                relay_parametrized_by_relay_parametrizer("input", "my_schema"),
                branch_schema("value_branch", &["value"]),
                parametrizer_for_relay("input", "value_branch"),
                ingestor_with_params("ing", "input", "event_codec", "broker_in", &["value"]),
                processor("p99_proc", "input", "missing_output"),
            ],
        )
        .expect_err("missing deduplicator output relay must fail");

    assert!(matches!(
        err.current_context(),
        RegistryError::MissingReference { .. }
    ));
}

#[test]
fn drop_batch_removes_unused_model() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(
            &domain,
            vec![schema("event_schema"), client_model("broker_in")],
        )
        .expect("partial graph should succeed");
    registry
        .drop_batch(
            &domain,
            vec![DropModel {
                kind: ModelKind::Client,
                name: ModelName::parse("broker_in").expect("valid identifier"),
            }],
        )
        .expect("drop should succeed");

    assert!(
        registry
            .get_of_kind(
                &domain,
                ModelKind::Client,
                RelayName::parse("broker_in").expect("valid relay name")
            )
            .is_none()
    );
    let graph = registry
        .active_graph(&domain)
        .expect("graph should still exist");
    assert_eq!(graph.node_count(), 1);
    assert_eq!(graph.edge_count(), 0);
}

#[test]
fn drop_batch_rejects_delete_when_model_is_in_use() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(&domain, full_graph_batch())
        .expect("full graph batch should succeed");

    let err = registry
        .drop_batch(
            &domain,
            vec![DropModel {
                kind: ModelKind::Schema,
                name: ModelName::parse("event_schema").expect("valid identifier"),
            }],
        )
        .expect_err("drop should be rejected while schema is in use");

    assert!(matches!(
        err.current_context(),
        RegistryError::DeleteInUse { .. }
    ));
    assert!(
        registry
            .get::<CreateSchema>(
                &domain,
                SchemaName::parse("event_schema").expect("valid schema name"),
            )
            .is_some()
    );
}

#[test]
fn drop_batch_allows_delete_of_emitter() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(&domain, full_graph_batch())
        .expect("full graph batch should succeed");

    registry
        .drop_batch(
            &domain,
            vec![DropModel {
                kind: ModelKind::Emitter,
                name: ModelName::parse("emit").expect("valid identifier"),
            }],
        )
        .expect("emitter should be droppable");

    assert!(
        registry
            .get::<CreateEmitter>(
                &domain,
                EmitterName::parse("emit").expect("valid emitter name"),
            )
            .is_none()
    );
}

#[test]
fn drop_batch_rejects_delete_of_deduplicator_output_stream() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");

    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                wire_schema("event_wire"),
                codec("event_codec", "event_schema"),
                client_model("broker_in"),
                relay_parametrized_by_relay_parametrizer("input", "event_schema"),
                relay_parametrized_like("output", "event_schema", "input"),
                branch_schema("value_branch", &["value"]),
                parametrizer_for_relay("input", "value_branch"),
                ingestor_with_params("ing", "input", "event_codec", "broker_in", &["value"]),
                processor("p99_proc", "input", "output"),
            ],
        )
        .expect("deduplicator graph should succeed");

    let err = registry
        .drop_batch(
            &domain,
            vec![DropModel {
                kind: ModelKind::Relay,
                name: ModelName::parse("output").expect("valid identifier"),
            }],
        )
        .expect_err("deduplicator output relay should be blocked");

    assert!(matches!(
        err.current_context(),
        RegistryError::DeleteInUse { .. }
    ));
}

#[test]
fn a_drop_of_a_parametrizer_a_relay_still_names_is_refused_and_succeeds_once_nothing_names_it() {
    let registry = Registry::new();
    let domain = DomainName::parse("default").expect("valid domain");
    registry
        .apply_batch(
            &domain,
            vec![
                schema("event_schema"),
                branch_schema("tenant_key", &["tenant"]),
                crate::registry::test_fixtures::parametrizer("by_tenant", "tenant_key"),
                crate::registry::test_fixtures::relay_parametrized_by(
                    "events",
                    "event_schema",
                    "by_tenant",
                ),
            ],
        )
        .expect("the parametrized graph should build");
    let drop_parametrizer = DropModel {
        kind: ModelKind::Parametrizer,
        name: named("by_tenant"),
    };

    let refused = registry
        .drop_batch(&domain, vec![drop_parametrizer.clone()])
        .expect_err("a relay is still parametrized by the parametrizer");
    assert!(matches!(
        refused.current_context(),
        RegistryError::DeleteInUse { .. }
    ));

    registry
        .drop_batch(
            &domain,
            vec![
                DropModel {
                    kind: ModelKind::Relay,
                    name: named("events"),
                },
                drop_parametrizer,
            ],
        )
        .expect("the parametrizer drops with the relay that named it");
    let graph = registry
        .active_graph(&domain)
        .expect("the graph keeps its schemas");
    assert_eq!(graph.node_count(), 2);
}

/// One domain's Models in a generated revision: none, or one of three valid graphs. Equal choices
/// give equal Models, so a domain whose choice repeats between two revisions is unchanged.
fn generated_domain_models(choice: usize) -> Option<ModelIndex> {
    let models = match choice {
        0 => return None,
        1 => relay_graph("first"),
        2 => relay_graph("second"),
        _ => vec![
            schema("event_schema"),
            relay("first", "event_schema"),
            relay("second", "event_schema"),
        ],
    };
    Some(models.into_iter().collect())
}

#[test]
fn bolero_a_view_projects_its_whole_revision_and_rebuilds_only_changed_domains() {
    let domains = [
        named::<DomainName>("alpha"),
        named::<DomainName>("beta"),
        named::<DomainName>("gamma"),
    ];
    bolero::check!()
        .with_iterations(128)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
            let registry = Registry::new();
            let mut published = BTreeMap::<DomainName, ModelIndex>::new();
            let revisions = arbitrary.entropy().count(4);
            for runtime in 1..=revisions + 1 {
                let mut committed = BTreeMap::new();
                for domain in &domains {
                    if let Some(models) = generated_domain_models(arbitrary.entropy().count(3)) {
                        committed.insert(domain.clone(), models);
                    }
                }
                let schedule =
                    ClusterSchedule::from_iter(committed.iter().map(|(domain, models)| {
                        scheduled(domain, models.models().cloned().collect())
                    }));
                let staged = install(
                    &registry,
                    revision(
                        u64::try_from(runtime).assured("at most five revisions are generated"),
                    ),
                    &schedule,
                );
                let mut unchanged = 0_usize;
                let mut changed = Vec::new();
                for (domain, models) in &committed {
                    if published.get(domain) == Some(models) {
                        unchanged += 1;
                    } else {
                        changed.push(domain.clone());
                    }
                }
                assert_eq!(
                    staged.reused, unchanged,
                    "every unchanged domain keeps its graph"
                );
                assert_eq!(
                    staged.rebuilt, changed,
                    "exactly the changed domains are rebuilt"
                );
                assert_eq!(registry.publish(staged.view), ViewPublication::Published);
                let view = registry.view().assured("the view was just published");
                assert_eq!(view.domain_count(), committed.len());
                for domain in &domains {
                    match committed.get(domain) {
                        Some(models) => {
                            assert_eq!(&view.domain_models(domain), models);
                            assert!(view.active_graph(domain).is_some());
                        }
                        None => {
                            assert!(view.domain_models(domain).is_empty());
                            assert!(view.active_graph(domain).is_none());
                        }
                    }
                }
                published = committed;
            }
        });
}
