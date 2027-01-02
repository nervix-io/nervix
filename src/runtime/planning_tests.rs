//! Direct tests for the data-plane processor plan materializer and binder.
//!
//! Layer: test harness outside the product layer order.
//!
//! Owns: planner fixtures and assertions for typed runtime plans.
//! May depend on: the parent planning module and test-only model constructors.
//! Must not know: live control-plane state or external connector implementations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests typed processor plan construction and binding"
    )
)]

use std::num::NonZeroU32;

use nervix_models::{
    CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy, CreateDeduplicator,
    CreateInferencer, CreateJunction, CreateSchema, CreateWindowProcessor, DurationTextError,
    EmitterEntity, InferencerExecutionMode, InferencerTensorDeclaration, InferencerTensorDimension,
    InferencerTensorElementType, InferencerTensorMapping, InferencerTensorRepresentation,
    InferencerTensorSchema, NodeParametrization, ParseAsType, ProcessorOutput, ProcessorOutputs,
    RelayParametrization, RetryPolicy, SchemaField, WasmProcessorLimits, WasmRejectedStatePolicy,
    WindowBound, ZeroMqEmitter, ZeroMqIngestMode, ZeroMqIngestor, ZeroMqPullIngestor,
    ZeroMqPushEmitter,
};
use nervix_primitives::sync::Arc;
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    parametrizer_partition::transition_tests::{changed_epoch, direct, first_epoch},
    test_fixtures::scheduled_domains::tenant_window,
};

fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).assured("the test uses valid model names")
}

fn planned_key_schema(field: &str, ty: ParseAsType) -> PlannedModel {
    let schema = named::<nervix_models::SchemaName>(&format!("{field}_key"));
    PlannedModel {
        kind: ModelKind::Schema,
        identifier: ModelName::from(&schema),
        model: Model::Schema(CreateSchema {
            labels: Default::default(),
            name: schema,
            fields: vec![SchemaField {
                name: named(field),
                ty,
                optional: false,
                sensitive: false,
            }],
        }),
    }
}

fn inferencer_tensor_schema(size: NonZeroU32) -> InferencerTensorSchema {
    InferencerTensorSchema {
        representation: InferencerTensorRepresentation::Dense,
        element_type: InferencerTensorElementType::F32,
        dimensions: vec![InferencerTensorDimension::Fixed(size)],
    }
}

fn inferencer_node(input_relays: Vec<RelayName>) -> ParametrizedProcessorSpec {
    ParametrizedProcessorSpec {
        kind: ModelKind::Inferencer,
        processor: named("score_model"),
        input_relays,
        input_collect_policies: HashMap::default(),
        mode: AckMode::Attached,
        from_where: HashMap::default(),
        filter_where: None,
        materialized_state: Vec::new(),
        operation: ParametrizedProcessorOperationSpec::Inferencer {
            output_routes: ParametrizedProcessorOutputsSpec {
                routes: vec![ParametrizedProcessorOutputSpec {
                    relay: named("scores"),
                    construction: RouteConstruction::default(),
                    flush_policy: Some(FlushPolicy::Immediate),
                }],
            },
            resource: named("fraud_model"),
            resource_version: 1,
            file: "models/fraud.onnx".to_string(),
            working_memory: nervix_models::InferencerWorkingMemory::Released,
            inputs: Vec::new(),
            state: None,
            output_schema: Vec::new(),
            mode: InferencerExecutionMode::PerMessage,
        },
    }
}

fn window_node(output_routes: ParametrizedProcessorOutputsSpec) -> ParametrizedProcessorSpec {
    ParametrizedProcessorSpec {
        kind: ModelKind::WindowProcessor,
        processor: named("metric_window"),
        input_relays: vec![named("metrics")],
        input_collect_policies: HashMap::default(),
        mode: AckMode::Attached,
        from_where: HashMap::default(),
        filter_where: None,
        materialized_state: Vec::new(),
        operation: ParametrizedProcessorOperationSpec::WindowProcessor {
            output_routes,
            width: WindowBound::of_messages(10),
            step: WindowBound::of_messages(5),
            state_limit: nervix_models::WindowStateLimit::Unbounded,
        },
    }
}

fn output_spec(
    relay: &str,
    construction_text: &str,
    flush_policy: Option<FlushPolicy>,
) -> ParametrizedProcessorOutputSpec {
    ParametrizedProcessorOutputSpec {
        relay: named(relay),
        construction: construction(construction_text),
        flush_policy,
    }
}

fn processor_spec(
    kind: ModelKind,
    processor: &str,
    input_relays: Vec<RelayName>,
    operation: ParametrizedProcessorOperationSpec,
) -> ParametrizedProcessorSpec {
    ParametrizedProcessorSpec {
        kind,
        processor: named(processor),
        input_relays,
        input_collect_policies: HashMap::default(),
        mode: AckMode::Attached,
        from_where: HashMap::default(),
        filter_where: None,
        materialized_state: Vec::new(),
        operation,
    }
}

#[test]
fn eager_binding_prepares_every_processor_family_before_publication() {
    let input = named::<RelayName>("incoming");
    let left = named::<RelayName>("left_events");
    let right = named::<RelayName>("right_events");
    let features = named::<RelayName>("features");
    let generic_schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("event"),
        fields: vec![
            SchemaField {
                name: named("id"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("value"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("key"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("vector"),
                ty: ParseAsType::Array {
                    element: Box::new(ParseAsType::F32),
                    len: nonzero!(2u32),
                },
                optional: false,
                sensitive: false,
            },
        ],
    }));
    let window_schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("window_result"),
        fields: vec![SchemaField {
            name: named("value"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }));
    let score_schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("score_result"),
        fields: vec![SchemaField {
            name: named("score"),
            ty: ParseAsType::Array {
                element: Box::new(ParseAsType::F32),
                len: nonzero!(1u32),
            },
            optional: false,
            sensitive: false,
        }],
    }));
    let generic_output = |relay| ParametrizedProcessorOutputsSpec {
        routes: vec![output_spec(
            relay,
            "INHERIT ALL WHERE value > 0",
            Some(FlushPolicy::Immediate),
        )],
    };

    let mut junction = processor_spec(
        ModelKind::Junction,
        "route_events",
        vec![input.clone()],
        ParametrizedProcessorOperationSpec::Junction {
            output_routes: generic_output("junction_events"),
        },
    );
    junction
        .from_where
        .insert(input.clone(), expression("input.value > 0"));
    junction.filter_where = Some(expression("input.value >= 0"));
    let deduplicator = processor_spec(
        ModelKind::Deduplicator,
        "deduplicate_events",
        vec![input.clone()],
        ParametrizedProcessorOperationSpec::Deduplicator {
            output_routes: generic_output("unique_events"),
            deduplicate_on: test_inherited_key_plan("key", ParseAsType::String),
            max_time: "1m".to_string(),
        },
    );
    let reorderer = processor_spec(
        ModelKind::Reorderer,
        "reorder_events",
        vec![input.clone()],
        ParametrizedProcessorOperationSpec::Reorderer {
            output_routes: generic_output("ordered_events"),
            order_by: test_inherited_key_plan("value", ParseAsType::I64),
            max_time: "1m".to_string(),
        },
    );
    let window = processor_spec(
        ModelKind::WindowProcessor,
        "window_events",
        vec![input.clone()],
        ParametrizedProcessorOperationSpec::WindowProcessor {
            output_routes: ParametrizedProcessorOutputsSpec {
                routes: vec![output_spec(
                    "window_events_out",
                    "SET value = SUM(input.value) WHERE value > 0",
                    None,
                )],
            },
            width: WindowBound::of_messages(2),
            step: WindowBound::of_messages(2),
            state_limit: nervix_models::WindowStateLimit::Unbounded,
        },
    );
    let inferencer = processor_spec(
        ModelKind::Inferencer,
        "score_events",
        vec![features.clone()],
        ParametrizedProcessorOperationSpec::Inferencer {
            output_routes: ParametrizedProcessorOutputsSpec {
                routes: vec![output_spec(
                    "scored_events",
                    "SET score = score",
                    Some(FlushPolicy::Immediate),
                )],
            },
            resource: named("score_model"),
            resource_version: 1,
            file: "models/score.onnx".to_string(),
            working_memory: nervix_models::InferencerWorkingMemory::Released,
            inputs: vec![crate::registry::InferencerMessageInputPlan {
                tensor: "features".to_string(),
                schema: inferencer_tensor_schema(nonzero!(2u32)),
                expression: expression("input.vector"),
            }],
            state: None,
            output_schema: vec![InferencerTensorDeclaration {
                tensor: "score".to_string(),
                schema: inferencer_tensor_schema(nonzero!(1u32)),
            }],
            mode: InferencerExecutionMode::PerMessage,
        },
    );
    let wasm = processor_spec(
        ModelKind::WasmProcessor,
        "transform_events",
        vec![input.clone()],
        ParametrizedProcessorOperationSpec::WasmProcessor {
            output_routes: ParametrizedProcessorOutputsSpec {
                routes: vec![output_spec(
                    "transformed_events",
                    "SET id = id, value = value, key = key, vector = vector WHERE value > 0",
                    None,
                )],
            },
            resource: named("event_transform"),
            resource_version: 1,
            file: "processors/transform.wasm".to_string(),
            limits: WasmProcessorLimits {
                max_fuel: nonzero!(1_000_000u64),
                max_memory_bytes: nonzero!(1_048_576u64),
                max_table_elements: 4_096,
            },
            rejected_state_policy: WasmRejectedStatePolicy::Preserve,
        },
    );
    let mut correlator = processor_spec(
        ModelKind::Correlator,
        "correlate_events",
        vec![left.clone(), right.clone()],
        ParametrizedProcessorOperationSpec::Correlator {
            output_routes: ParametrizedProcessorOutputsSpec {
                routes: vec![output_spec(
                    "correlated_events",
                    "SET id = left.id, value = right.value, key = left.key, vector = left.vector \
                     WHERE output.value > 0",
                    Some(FlushPolicy::Immediate),
                )],
            },
            left_relays: vec![left.clone()],
            right_relays: vec![right.clone()],
            correlate_by: test_correlation_key_plan(
                "INHERIT id",
                "INHERIT id",
                &[OptionalTestField {
                    name: "id",
                    ty: ParseAsType::I64,
                    optional: false,
                }],
            ),
            match_policy: CorrelatorMatchPolicy::Earliest,
            max_time: "1m".to_string(),
            timeout_policy: CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::Drop,
                right: CorrelationTimeoutAction::Drop,
            },
        },
    );
    correlator
        .from_where
        .insert(left.clone(), expression("left.value > 0"));
    correlator
        .from_where
        .insert(right.clone(), expression("right.value > 0"));

    let output_relays = [
        "junction_events",
        "unique_events",
        "ordered_events",
        "transformed_events",
        "correlated_events",
    ];
    let mut relay_schemas = [
        (input.clone(), generic_schema.clone()),
        (left.clone(), generic_schema.clone()),
        (right.clone(), generic_schema.clone()),
        (features.clone(), generic_schema.clone()),
        (named("window_events_out"), window_schema),
        (named("scored_events"), score_schema),
    ]
    .into_iter()
    .collect::<HashMap<_, _>>();
    for relay in output_relays {
        relay_schemas.insert(named(relay), generic_schema.clone());
    }
    let relay_parametrizations = relay_schemas
        .keys()
        .cloned()
        .map(|relay| (relay, ResolvedParametrization::unparametrized()))
        .collect::<HashMap<_, _>>();
    let nodes = [
        junction,
        deduplicator,
        reorderer,
        window,
        inferencer,
        wasm,
        correlator,
    ];
    let processors = materialize_nodes(
        &nodes,
        &relay_schemas,
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .assured("all processor fixtures use exact compatible schemas")
    .into_iter()
    .map(|processor| (processor.processor.clone(), processor))
    .collect();
    let mut template = junction_branch_template("published_revision", "incoming");
    template.processors = processors;

    bind_processor_template_programs(
        &mut template,
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .assured("every processor program binds before the revision is published");

    let route_programs_are_bound = |routes: &RelayProcessorOutputsTemplate| {
        routes
            .routes
            .iter()
            .all(|route| route.compiled_program.is_some())
    };
    let junction = template
        .processors
        .get("route_events")
        .assured("the fixture contains its junction");
    assert_eq!(junction.compiled_from_where.len(), 1);
    assert_eq!(junction.compiled_filter_where.len(), 1);
    assert!(matches!(
        &junction.operation,
        RelayProcessorOperationTemplate::Junction { output_routes }
            if route_programs_are_bound(output_routes)
    ));
    assert!(matches!(
        &template
            .processors
            .get("deduplicate_events")
            .assured("the fixture contains its deduplicator")
            .operation,
        RelayProcessorOperationTemplate::Deduplicator {
            output_routes,
            compiled_key_program: Some(_),
            ..
        } if route_programs_are_bound(output_routes)
    ));
    assert!(matches!(
        &template
            .processors
            .get("reorder_events")
            .assured("the fixture contains its reorderer")
            .operation,
        RelayProcessorOperationTemplate::Reorderer {
            output_routes,
            compiled_program: Some(_),
            ..
        } if route_programs_are_bound(output_routes)
    ));
    assert!(matches!(
        &template
            .processors
            .get("window_events")
            .assured("the fixture contains its window processor")
            .operation,
        RelayProcessorOperationTemplate::WindowProcessor { output_routes, .. }
            if route_programs_are_bound(output_routes)
    ));
    assert!(matches!(
        &template
            .processors
            .get("score_events")
            .assured("the fixture contains its inferencer")
            .operation,
        RelayProcessorOperationTemplate::Inferencer { output_routes, .. }
            if route_programs_are_bound(output_routes)
    ));
    assert!(matches!(
        &template
            .processors
            .get("transform_events")
            .assured("the fixture contains its WASM processor")
            .operation,
        RelayProcessorOperationTemplate::WasmProcessor { output_routes, .. }
            if route_programs_are_bound(output_routes)
    ));
    let correlator = template
        .processors
        .get("correlate_events")
        .assured("the fixture contains its correlator");
    assert_eq!(correlator.compiled_from_where.len(), 2);
    assert!(matches!(
        &correlator.operation,
        RelayProcessorOperationTemplate::Correlator {
            compiled_key_programs: Some(_),
            compiled_output_programs,
            state_layout: Some(_),
            ..
        } if compiled_output_programs.iter().all(Option::is_some)
    ));
}

#[test]
fn eager_binding_classifies_incomplete_published_inputs() {
    let input = named::<RelayName>("incoming");
    let output = named::<RelayName>("outgoing");
    let mut template = junction_branch_template("route_events", "incoming");
    let processor = template
        .processors
        .get_mut("route_events")
        .assured("the junction fixture contains its processor");
    assert!(matches!(
        &processor.operation,
        RelayProcessorOperationTemplate::Junction { .. }
    ));
    if let RelayProcessorOperationTemplate::Junction { output_routes } = &mut processor.operation {
        output_routes.routes.push(RelayProcessorOutputTemplate {
            output_relay: output.clone(),
            construction: construction("INHERIT ALL"),
            flush_policy: Some(RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            }),
            compiled_program: None,
        });
    }
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let relay_schemas = [(input.clone(), schema)].into_iter().collect();
    let relay_parametrizations = [(input.clone(), ResolvedParametrization::unparametrized())]
        .into_iter()
        .collect();

    let missing_input_schema = bind_processor_template_programs(
        &mut template.clone(),
        &HashMap::default(),
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("an input relay without its compiled schema must fail binding");
    assert!(matches!(
        missing_input_schema.current_context(),
        PlanningError::MissingInputSchema { relay, .. } if relay == &input
    ));

    let missing_parametrization = bind_processor_template_programs(
        &mut template.clone(),
        &relay_schemas,
        &HashMap::default(),
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("an input relay without resolved parametrization must fail binding");
    assert!(matches!(
        missing_parametrization.current_context(),
        PlanningError::MissingInputParametrization { relay, .. } if relay == &input
    ));

    let secondary = named::<RelayName>("secondary");
    let mut secondary_template = template.clone();
    secondary_template
        .processors
        .get_mut("route_events")
        .assured("the junction fixture contains its processor")
        .input_relays
        .push(secondary.clone());
    let missing_secondary_schema = bind_processor_template_programs(
        &mut secondary_template.clone(),
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("every additional input relay must have a compiled schema");
    assert!(matches!(
        missing_secondary_schema.current_context(),
        PlanningError::MissingInputSchema { relay, .. } if relay == &secondary
    ));

    let mut secondary_schemas = relay_schemas.clone();
    secondary_schemas.insert(
        secondary.clone(),
        relay_schemas
            .get(&input)
            .assured("the primary input schema was installed")
            .clone(),
    );
    let missing_secondary_parametrization = bind_processor_template_programs(
        &mut secondary_template,
        &secondary_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("every additional input relay must have resolved parametrization");
    assert!(matches!(
        missing_secondary_parametrization.current_context(),
        PlanningError::MissingInputParametrization { relay, .. } if relay == &secondary
    ));

    let correlator_template = |left_relays: Vec<RelayName>, right_relays: Vec<RelayName>| {
        let mut template = junction_branch_template("correlate_events", "incoming");
        let processor = template
            .processors
            .get_mut("correlate_events")
            .assured("the correlator fixture contains its processor");
        processor.kind = ModelKind::Correlator;
        processor.operation = RelayProcessorOperationTemplate::Correlator {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            left_relays,
            right_relays,
            correlate_by: test_correlation_key_plan(
                "INHERIT value",
                "INHERIT value",
                &[OptionalTestField {
                    name: "value",
                    ty: ParseAsType::I64,
                    optional: false,
                }],
            ),
            match_policy: CorrelatorMatchPolicy::Earliest,
            max_time: Duration::from_secs(60),
            timeout_policy: CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::Drop,
                right: CorrelationTimeoutAction::Drop,
            },
            compiled_key_programs: None,
            compiled_output_programs: Vec::new(),
            state_layout: None,
        };
        template
    };
    let missing = named::<RelayName>("missing");

    let missing_left_relay = bind_processor_template_programs(
        &mut correlator_template(Vec::new(), vec![input.clone()]),
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("a correlator must publish a left input relay");
    assert!(matches!(
        missing_left_relay.current_context(),
        PlanningError::MissingInputRelay { .. }
    ));

    let missing_right_relay = bind_processor_template_programs(
        &mut correlator_template(vec![input.clone()], Vec::new()),
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("a correlator must publish a right input relay");
    assert!(matches!(
        missing_right_relay.current_context(),
        PlanningError::MissingInputRelay { .. }
    ));

    let missing_left_schema = bind_processor_template_programs(
        &mut correlator_template(vec![missing.clone()], vec![input.clone()]),
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("a correlator left relay must have a compiled schema");
    assert!(matches!(
        missing_left_schema.current_context(),
        PlanningError::MissingInputSchema { relay, .. } if relay == &missing
    ));

    let missing_right_schema = bind_processor_template_programs(
        &mut correlator_template(vec![input.clone()], vec![missing.clone()]),
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("a correlator right relay must have a compiled schema");
    assert!(matches!(
        missing_right_schema.current_context(),
        PlanningError::MissingInputSchema { relay, .. } if relay == &missing
    ));

    let missing_output_schema = bind_processor_template_programs(
        &mut template.clone(),
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("an output relay without its compiled schema must fail binding");
    assert!(matches!(
        missing_output_schema.current_context(),
        PlanningError::MissingOutputSchema { relay, .. } if relay == &output
    ));

    template
        .processors
        .get_mut("route_events")
        .assured("the junction fixture contains its processor")
        .input_relays
        .clear();
    let missing_input = bind_processor_template_programs(
        &mut template,
        &relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("a processor without an input relay must fail binding");
    assert!(matches!(
        missing_input.current_context(),
        PlanningError::MissingInputRelay { node, .. } if node.as_str() == "route_events"
    ));
}

#[test]
fn planning_parsers_preserve_typed_contract_failures() {
    let processor = named::<ModelName>("orders_processor");
    let relay = named::<RelayName>("orders");

    let window_duration = parse_optional_window_duration(
        &processor,
        WindowDurationSetting::Width,
        Some("not-a-duration"),
    )
    .expect_err("an invalid window width must fail");
    assert!(matches!(
        window_duration.current_context(),
        PlanningError::InvalidWindowDuration {
            node,
            setting: WindowDurationSetting::Width,
        } if node == &processor
    ));

    let output = ParametrizedProcessorOutputSpec {
        relay: relay.clone(),
        construction: RouteConstruction::default(),
        flush_policy: Some(FlushPolicy::Each {
            interval: "1s".to_string(),
            max_batch_size: "not-a-size".to_string(),
        }),
    };
    let flush_size = materialize_output(
        ModelKind::Deduplicator,
        &processor,
        &output,
        FlushPolicyRequirement::Required,
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("an invalid flush batch size must fail");
    assert!(matches!(
        flush_size.current_context(),
        PlanningError::InvalidFlushMaxBatchSize {
            kind: ModelKind::Deduplicator,
            node,
            route,
        } if node == &processor && route == &relay
    ));

    let collect_interval = parse_input_collect_policy(
        ModelKind::Junction,
        &processor,
        &relay,
        &nervix_models::InputCollectPolicy {
            collect_for: "not-a-duration".to_string(),
            max_batch_size: None,
        },
    )
    .expect_err("an invalid collection interval must fail");
    assert!(matches!(
        collect_interval.current_context(),
        PlanningError::InvalidCollectInterval {
            kind: ModelKind::Junction,
            node,
            relay: error_relay,
        } if node == &processor && error_relay == &relay
    ));

    let collect_size = parse_input_collect_policy(
        ModelKind::Junction,
        &processor,
        &relay,
        &nervix_models::InputCollectPolicy {
            collect_for: "1s".to_string(),
            max_batch_size: Some("not-a-size".to_string()),
        },
    )
    .expect_err("an invalid collection batch size must fail");
    assert!(matches!(
        collect_size.current_context(),
        PlanningError::InvalidCollectMaxBatchSize {
            kind: ModelKind::Junction,
            node,
            relay: error_relay,
        } if node == &processor && error_relay == &relay
    ));

    let unbounded_collection = parse_input_collect_policy(
        ModelKind::Junction,
        &processor,
        &relay,
        &nervix_models::InputCollectPolicy {
            collect_for: "1s".to_string(),
            max_batch_size: None,
        },
    )
    .expect("a collection policy may omit its byte bound");
    assert_eq!(unbounded_collection.max_batch_size, None);

    let max_time = parse_max_time(ModelKind::Deduplicator, &processor, "not-a-duration")
        .expect_err("an invalid maximum retention time must fail");
    assert!(matches!(
        max_time.current_context(),
        PlanningError::InvalidMaxTime {
            kind: ModelKind::Deduplicator,
            node,
        } if node == &processor
    ));

    let branch_ttl =
        parse_branch_ttl_setting(Some("not-a-duration"), ModelKind::Deduplicator, &processor)
            .expect_err("an invalid branch TTL must fail");
    assert!(matches!(
        branch_ttl.current_context(),
        PlanningError::InvalidBranchTtl {
            kind: ModelKind::Deduplicator,
            node,
        } if node == &processor
    ));
}

#[test]
fn planning_parsers_keep_why_duration_text_is_too_long() {
    let processor = named::<ModelName>("orders_processor");
    let relay = named::<RelayName>("orders");
    let too_long = Some(&DurationTextError::TooLong);

    let window_duration = parse_optional_window_duration(
        &processor,
        WindowDurationSetting::Width,
        Some(TOO_LONG_DURATION_TEXT),
    )
    .expect_err("a window width longer than a duration must fail");
    assert!(matches!(
        window_duration.current_context(),
        PlanningError::InvalidWindowDuration {
            node,
            setting: WindowDurationSetting::Width,
        } if node == &processor
    ));
    assert_eq!(
        window_duration.downcast_ref::<DurationTextError>(),
        too_long
    );

    let output = ParametrizedProcessorOutputSpec {
        relay: relay.clone(),
        construction: RouteConstruction::default(),
        flush_policy: Some(FlushPolicy::Each {
            interval: TOO_LONG_DURATION_TEXT.to_string(),
            max_batch_size: "1MiB".to_string(),
        }),
    };
    let flush_interval = materialize_output(
        ModelKind::Deduplicator,
        &processor,
        &output,
        FlushPolicyRequirement::Required,
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("a flush interval longer than a duration must fail");
    assert!(matches!(
        flush_interval.current_context(),
        PlanningError::InvalidFlushInterval {
            kind: ModelKind::Deduplicator,
            node,
            route,
        } if node == &processor && route == &relay
    ));
    assert_eq!(flush_interval.downcast_ref::<DurationTextError>(), too_long);

    let collect_interval = parse_input_collect_policy(
        ModelKind::Junction,
        &processor,
        &relay,
        &nervix_models::InputCollectPolicy {
            collect_for: TOO_LONG_DURATION_TEXT.to_string(),
            max_batch_size: None,
        },
    )
    .expect_err("a collection interval longer than a duration must fail");
    assert!(matches!(
        collect_interval.current_context(),
        PlanningError::InvalidCollectInterval {
            kind: ModelKind::Junction,
            node,
            relay: error_relay,
        } if node == &processor && error_relay == &relay
    ));
    assert_eq!(
        collect_interval.downcast_ref::<DurationTextError>(),
        too_long
    );

    let max_time = parse_max_time(ModelKind::Deduplicator, &processor, TOO_LONG_DURATION_TEXT)
        .expect_err("a retention time longer than a duration must fail");
    assert!(matches!(
        max_time.current_context(),
        PlanningError::InvalidMaxTime {
            kind: ModelKind::Deduplicator,
            node,
        } if node == &processor
    ));
    assert_eq!(max_time.downcast_ref::<DurationTextError>(), too_long);

    let branch_ttl = parse_branch_ttl_setting(
        Some(TOO_LONG_DURATION_TEXT),
        ModelKind::Deduplicator,
        &processor,
    )
    .expect_err("a branch TTL longer than a duration must fail");
    assert!(matches!(
        branch_ttl.current_context(),
        PlanningError::InvalidBranchTtl {
            kind: ModelKind::Deduplicator,
            node,
        } if node == &processor
    ));
    assert_eq!(branch_ttl.downcast_ref::<DurationTextError>(), too_long);
}

#[test]
fn window_materialization_classifies_output_contract_failures() {
    let missing_output = materialize_nodes(
        &[window_node(ParametrizedProcessorOutputsSpec {
            routes: Vec::new(),
        })],
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("a window processor without an output must fail");
    assert!(matches!(
        missing_output.current_context(),
        PlanningError::MissingWindowOutput { node } if node.as_str() == "metric_window"
    ));

    let inherited = RouteConstruction {
        inherit: Some(nervix_models::Inheritance::All),
        ..RouteConstruction::default()
    };
    let invalid_construction = materialize_nodes(
        &[window_node(ParametrizedProcessorOutputsSpec {
            routes: vec![ParametrizedProcessorOutputSpec {
                relay: named("metric_summary"),
                construction: inherited,
                flush_policy: None,
            }],
        })],
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("window output inheritance must fail lowering");
    assert!(matches!(
        invalid_construction.current_context(),
        PlanningError::InvalidWindowConstruction { node, route }
            if node.as_str() == "metric_window" && route.as_str() == "metric_summary"
    ));

    let compilation = materialize_nodes(
        &[window_node(ParametrizedProcessorOutputsSpec {
            routes: vec![ParametrizedProcessorOutputSpec {
                relay: named("metric_summary"),
                construction: construction("SET count = COUNT(input.value)"),
                flush_policy: None,
            }],
        })],
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("window output without runtime schemas must fail compilation");
    assert!(matches!(
        compilation.current_context(),
        PlanningError::WindowOutputCompilation { node, route }
            if node.as_str() == "metric_window" && route.as_str() == "metric_summary"
    ));
}

#[test]
fn inferencer_materialization_requires_an_input_and_schema() {
    let missing_input = materialize_nodes(
        &[inferencer_node(Vec::new())],
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("an inferencer without input must fail");
    assert!(matches!(
        missing_input.current_context(),
        PlanningError::MissingInputRelay {
            kind: ModelKind::Inferencer,
            node,
        } if node.as_str() == "score_model"
    ));

    let missing_schema = materialize_nodes(
        &[inferencer_node(vec![named("features")])],
        &HashMap::default(),
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("an inferencer input without a runtime schema must fail");
    assert!(matches!(
        missing_schema.current_context(),
        PlanningError::MissingInputSchema {
            kind: ModelKind::Inferencer,
            node,
            relay,
        } if node.as_str() == "score_model" && relay.as_str() == "features"
    ));
}

#[test]
fn relay_template_resolution_fails_for_a_relay_without_boundary_services() {
    let node = named::<ModelName>("orders_junction");
    let relay = named::<RelayName>("orders");
    let relay_ids = std::iter::once(relay.clone()).collect();

    let missing_services =
        resolve_branch_relay_templates(ModelKind::Junction, &node, relay_ids, &HashMap::default())
            .expect_err("a relay without boundary services must fail planning");
    assert!(matches!(
        missing_services.current_context(),
        PlanningError::MissingRelayServices {
            kind: ModelKind::Junction,
            node: error_node,
            route,
        } if error_node == &node && route == &relay
    ));
}

#[test]
fn processor_instance_materialization_requires_an_input_relay() {
    let node = ParametrizedProcessorNodeSpec {
        spec: ParametrizedProcessorSpec {
            kind: ModelKind::Junction,
            processor: named("orders_junction"),
            input_relays: Vec::new(),
            input_collect_policies: HashMap::default(),
            mode: AckMode::Attached,
            from_where: HashMap::default(),
            filter_where: None,
            materialized_state: Vec::new(),
            operation: ParametrizedProcessorOperationSpec::Junction {
                output_routes: ParametrizedProcessorOutputsSpec { routes: Vec::new() },
            },
        },
        branch_policy: None,
        binding: Default::default(),
    };
    let error = materialize_processor_instance_template(
        &node,
        ProcessorUnitBinding {
            unit: Unit::SINGLE,
            revision: &ProcessorUnitRevision::Stateless,
            branch_share: None,
        },
        &HashMap::default(),
        &HashMap::default(),
        None,
        ProcessorTemplateSettings {
            vm: nervix_vm::VmSettings::default(),
            immediate_flush_minimum: nervix_models::DataPlaneSettings::default()
                .immediate_flush_minimum(),
        },
    )
    .expect_err("a processor instance without input must fail planning");

    assert!(matches!(
        error.current_context(),
        PlanningError::MissingInputRelay {
            kind: ModelKind::Junction,
            node,
        } if node.as_str() == "orders_junction"
    ));
}

#[test]
fn inferencer_input_mappings_compile_when_template_is_materialized() {
    let input_relay = named::<RelayName>("features");
    let processor = named::<ModelName>("score_model");
    let input_schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("feature_schema"),
        fields: vec![SchemaField {
            name: named("vector"),
            ty: ParseAsType::Array {
                element: Box::new(ParseAsType::F32),
                len: nonzero!(2u32),
            },
            optional: false,
            sensitive: false,
        }],
    }));
    let node = ParametrizedProcessorSpec {
        kind: ModelKind::Inferencer,
        processor: processor.clone(),
        input_relays: vec![input_relay.clone()],
        input_collect_policies: HashMap::default(),
        mode: AckMode::Attached,
        from_where: HashMap::default(),
        filter_where: None,
        materialized_state: Vec::new(),
        operation: ParametrizedProcessorOperationSpec::Inferencer {
            output_routes: ParametrizedProcessorOutputsSpec {
                routes: vec![ParametrizedProcessorOutputSpec {
                    relay: named("scores"),
                    construction: RouteConstruction::default(),
                    flush_policy: Some(FlushPolicy::Immediate),
                }],
            },
            resource: named("fraud_model"),
            resource_version: 1,
            file: "models/fraud.onnx".to_string(),
            working_memory: nervix_models::InferencerWorkingMemory::Released,
            inputs: vec![crate::registry::InferencerMessageInputPlan {
                tensor: "features".to_string(),
                schema: inferencer_tensor_schema(nonzero!(2u32)),
                expression: nervix_plexus::parse_expression("input.missing")
                    .expect("test expression must parse"),
            }],
            state: None,
            output_schema: vec![InferencerTensorDeclaration {
                tensor: "score".to_string(),
                schema: inferencer_tensor_schema(nonzero!(1u32)),
            }],
            mode: InferencerExecutionMode::PerMessage,
        },
    };
    let mut relay_schemas = HashMap::default();
    relay_schemas.insert(input_relay, input_schema);

    let error = materialize_nodes(
        &[node],
        &relay_schemas,
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("invalid INPUTS mapping must fail template materialization");

    assert!(matches!(
        error.current_context(),
        PlanningError::InferencerInputCompilation { node, relay }
            if node == &processor && relay.as_str() == "features"
    ));
}

#[test]
fn missing_flush_policy_identifies_the_node_and_route() {
    let processor = named::<ModelName>("orders_deduplicator");
    let route = named::<RelayName>("deduplicated_orders");
    let output = ParametrizedProcessorOutputSpec {
        relay: route.clone(),
        construction: RouteConstruction::default(),
        flush_policy: None,
    };

    let error = materialize_output(
        ModelKind::Deduplicator,
        &processor,
        &output,
        FlushPolicyRequirement::Required,
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("a flush-based route must declare its flush policy");

    assert!(matches!(
        error.current_context(),
        PlanningError::MissingFlushPolicy {
            kind,
            node,
            route: error_route,
        } if *kind == ModelKind::Deduplicator
            && node == &processor
            && error_route == &route
    ));
}

#[test]
fn invalid_flush_interval_identifies_the_node_and_route() {
    let processor = named::<ModelName>("orders_reorderer");
    let route = named::<RelayName>("ordered_orders");
    let output = ParametrizedProcessorOutputSpec {
        relay: route.clone(),
        construction: RouteConstruction::default(),
        flush_policy: Some(FlushPolicy::Each {
            interval: "not-a-duration".to_string(),
            max_batch_size: "1MiB".to_string(),
        }),
    };

    let error = materialize_output(
        ModelKind::Reorderer,
        &processor,
        &output,
        FlushPolicyRequirement::Required,
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect_err("an invalid flush interval must fail planning");

    assert!(matches!(
        error.current_context(),
        PlanningError::InvalidFlushInterval {
            kind,
            node,
            route: error_route,
        } if *kind == ModelKind::Reorderer
            && node == &processor
            && error_route == &route
    ));
}

#[test]
fn parametrized_node_specs_capture_downstream_processing_tree() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("order_id", ParseAsType::I64),
            parametrizer_model("tenant", "orders", &["tenant"]),
            parametrizer_model("tenant", "projected_orders", &["tenant"]),
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("orders_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("orders_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(parametrized_by("orders", &["tenant"])),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("orders_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,
                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_orders"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_orders"),
                    from: ProcessorInputs::single(named("orders"))
                        .with_collect_policy("25ms".to_string(), Some("2MiB".to_string())),
                    output_routes: (ProcessorOutputs::single(named("projected_orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_projected_orders"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_projected_orders"),
                    from: ProcessorInputs::single(named("projected_orders")),
                    output_routes: (ProcessorOutputs::single(named("aggregated_orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("projected_orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Emitter,
                identifier: named("orders_emitter"),
                model: nervix_models::Model::Emitter(CreateEmitter {
                    labels: Default::default(),
                    memory_request: None,
                    instances: nervix_models::EmitterInstances::ONE,
                    name: named("orders_emitter"),
                    from: ProcessorInputs::single(named("aggregated_orders")),
                    body: nervix_models::EmitterBody::Codec {
                        codec: named("orders_codec"),
                    },
                    envelope: Box::new(nervix_models::EmitterEnvelope::default()),
                    connector: Box::new(EmitterEntity::ZeroMq(ZeroMqEmitter::Push(
                        ZeroMqPushEmitter {
                            mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                                retry_policy: nervix_models::EmitterRetryPolicy {
                                    pacing: RetryPolicy {
                                        backoff: "250ms".to_string(),
                                        max_backoff: "30s".to_string(),
                                    },
                                    give_up_after: None,
                                    lost_in_flight: None,
                                },
                            },
                            client: named("zmq_client"),
                        },
                    ))),
                    batch: None,
                    flush_policy: FlushPolicy::Each {
                        interval: "100ms".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    },
                    mode: AckMode::Attached,
                    error_arms: nervix_models::ErrorArms::NONE,
                    construction: nervix_models::RouteConstruction::default(),
                    materialized_state: Vec::new(),
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(specs.processors.len(), 2);
    let dedup_orders = &specs.processors[0];
    assert_eq!(dedup_orders.spec.processor, named("dedup_orders"));
    assert_eq!(dedup_orders.spec.input_relays, vec![named("orders")]);
    let collect_policy = dedup_orders
        .spec
        .input_collect_policies
        .get(&RelayName::from(&named::<ModelName>("orders")))
        .expect("input collection policy must be planned for its source relay");
    assert_eq!(collect_policy.collect_for, "25ms");
    assert_eq!(collect_policy.max_batch_size.as_deref(), Some("2MiB"));
    let retention = dedup_orders
        .branch_policy
        .as_ref()
        .verified("the orders processor is parametrized");
    assert_eq!(retention.parametrizer, named("by_orders"));
    assert_eq!(retention.ttl, "5m");
    assert_eq!(retention.max_branches, nonzero_ext::nonzero!(1024u64));
    let ParametrizedProcessorOperationSpec::Deduplicator { output_routes, .. } =
        &dedup_orders.spec.operation
    else {
        panic!("expected deduplicator output");
    };
    let output = output_routes
        .routes
        .first()
        .expect("deduplicator should have output route");
    assert_eq!(output.relay, named("projected_orders"));
    let dedup_projected = &specs.processors[1];
    assert_eq!(
        dedup_projected.spec.processor,
        named("dedup_projected_orders")
    );
    assert_eq!(
        dedup_projected.spec.input_relays,
        vec![named("projected_orders")]
    );
    let retention = dedup_projected
        .branch_policy
        .as_ref()
        .verified("the projected orders processor is parametrized");
    assert_eq!(retention.ttl, "5m");
}

#[test]
fn parametrized_node_specs_capture_window_processor_as_branch_node() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("count", ParseAsType::I64),
            parametrizer_model("host", "metrics", &["host"]),
            parametrizer_model("host", "metric_summary", &["host"]),
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("metrics_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("metrics_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("metrics")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(parametrized_by("metrics", &["host"])),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("metrics_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,
                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::WindowProcessor,
                identifier: named("metric_window"),
                model: nervix_models::Model::WindowProcessor(CreateWindowProcessor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("metric_window"),
                    from: ProcessorInputs::single(named("metrics")),
                    output_routes: window_outputs(
                        "metric_summary",
                        "SET count = COUNT(input.latency)",
                    ),
                    parametrized_by: processor_parametrized_by("metrics", &["host"]),
                    width: WindowBound {
                        messages: Some(100),
                        duration: None,
                    },
                    step: WindowBound {
                        messages: Some(10),
                        duration: None,
                    },
                    state_limit: nervix_models::WindowStateLimit::Unbounded,
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_summary"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_summary"),
                    from: ProcessorInputs::single(named("metric_summary")),
                    output_routes: (ProcessorOutputs::single(named("projected_summary")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("metric_summary", &["host"]),
                    deduplicate_on: test_key_declaration("count_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(specs.processors.len(), 2);
    let window = specs
        .processors
        .iter()
        .find(|node| node.spec.processor == named("metric_window"))
        .expect("window processor spec must exist");
    let ParametrizedProcessorOperationSpec::WindowProcessor {
        output_routes,
        width,
        step,
        ..
    } = &window.spec.operation
    else {
        panic!("expected window processor branch node");
    };
    let output = output_routes
        .routes
        .first()
        .expect("window processor should have output route");
    assert_eq!(output.relay, named("metric_summary"));
    assert_eq!(width.messages, Some(100));
    assert_eq!(step.messages, Some(10));
    assert_eq!(output.construction.assignments.len(), 1);
    assert!(
        specs
            .processors
            .iter()
            .any(|node| node.spec.processor == named("dedup_summary")
                && node.spec.input_relays == vec![named("metric_summary")])
    );
}

#[test]
fn parametrized_node_specs_capture_inferencer_as_branch_node() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("score", ParseAsType::F32),
            parametrizer_model("tenant", "features", &["tenant"]),
            parametrizer_model("tenant", "scores", &["tenant"]),
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("features_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("features_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("features")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(parametrized_by("features", &["tenant"])),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("features_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,
                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Inferencer,
                identifier: named("score_model"),
                model: nervix_models::Model::Inferencer(CreateInferencer {
                    labels: Default::default(),
                    name: named("score_model"),
                    from: ProcessorInputs::single(named("features")),
                    output_routes: (ProcessorOutputs::single(named("scores")))
                        .with_flush_policy(FlushPolicy::Immediate),
                    parametrized_by: processor_parametrized_by("features", &["tenant"]),
                    resource: named("fraud_model"),
                    resource_version: 3,
                    file: "models/fraud.onnx".to_string(),
                    working_memory: nervix_models::InferencerWorkingMemory::Released,
                    inputs: vec![InferencerTensorMapping {
                        tensor: "features".to_string(),
                        schema: inferencer_tensor_schema(nonzero!(2u32)),
                        source: nervix_models::InferencerInputSource::Expression(expression(
                            "input.vector",
                        )),
                    }],
                    state: None,
                    output_schema: vec![InferencerTensorDeclaration {
                        tensor: "score".to_string(),
                        schema: inferencer_tensor_schema(nonzero!(1u32)),
                    }],
                    mode: AckMode::Attached,
                    filter_where: Some(expression("input.active")),
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_scores"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_scores"),
                    from: ProcessorInputs::single(named("scores")),
                    output_routes: (ProcessorOutputs::single(named("projected_scores")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("scores", &["tenant"]),
                    deduplicate_on: test_key_declaration("score_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(specs.processors.len(), 2);
    let inferencer = specs
        .processors
        .iter()
        .find(|node| node.spec.processor == named("score_model"))
        .expect("inferencer spec must exist");
    let ParametrizedProcessorOperationSpec::Inferencer {
        output_routes,
        resource,
        resource_version,
        file,
        inputs,
        state,
        output_schema,
        ..
    } = &inferencer.spec.operation
    else {
        panic!("expected inferencer branch node");
    };
    assert!(state.is_none());
    let output = output_routes
        .routes
        .first()
        .expect("inferencer should have output route");
    assert_eq!(output.relay, named("scores"));
    assert_eq!(resource, &named("fraud_model"));
    assert_eq!(*resource_version, 3);
    assert_eq!(file, "models/fraud.onnx");
    assert_eq!(inputs.len(), 1);
    assert_eq!(output_schema.len(), 1);
    assert_eq!(output.flush_policy, Some(FlushPolicy::Immediate));
    assert_eq!(
        inferencer.spec.filter_where,
        Some(expression("input.active"))
    );
    assert!(
        specs
            .processors
            .iter()
            .any(|node| node.spec.processor == named("dedup_scores")
                && node.spec.input_relays == vec![named("scores")])
    );
}

#[test]
fn parametrized_node_specs_capture_the_processor_behind_a_reingestor() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("order_id", ParseAsType::I64),
            parametrizer_model("tenant", "tenant_orders", &["tenant"]),
            PlannedModel {
                kind: ModelKind::Reingestor,
                identifier: named("tenant_partition"),
                model: nervix_models::Model::Reingestor(CreateReingestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("tenant_partition"),
                    from: ProcessorInputs::single(named("orders")),
                    output_routes: with_inherit_all(ProcessorOutputs::single(named(
                        "tenant_orders",
                    )))
                    .with_flush_policy(FlushPolicy::Each {
                        interval: "100ms".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    })
                    .with_parametrization(parametrized_by("tenant_orders", &["tenant"])),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_orders"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_orders"),
                    from: ProcessorInputs::single(named("tenant_orders")),
                    output_routes: (ProcessorOutputs::single(named("projected_orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("tenant_orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(specs.processors.len(), 1);
    assert_eq!(specs.processors[0].spec.processor, named("dedup_orders"));
    assert_eq!(
        specs.processors[0].spec.input_relays,
        vec![named("tenant_orders")]
    );
    let retention = specs.processors[0]
        .branch_policy
        .as_ref()
        .verified("the tenant orders processor is parametrized");
    assert_eq!(retention.parametrizer, named("by_tenant_orders"));
    assert_eq!(retention.ttl, "5m");
}

#[test]
fn parametrized_node_specs_capture_processor_output_route_tree() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("order_id", ParseAsType::I64),
            parametrizer_model("tenant", "orders", &["tenant"]),
            parametrizer_model("tenant", "urgent_orders", &["tenant"]),
            parametrizer_model("tenant", "default_orders", &["tenant"]),
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("orders_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("orders_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(parametrized_by("orders", &["tenant"])),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("orders_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,
                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("orders_splitter"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("orders_splitter"),
                    from: ProcessorInputs::single(named("orders")),
                    output_routes: (ProcessorOutputs::new(vec![
                        ProcessorOutput {
                            relay: named("urgent_orders"),
                            construction: nervix_plexus::parse_route_construction(
                                "WHERE output.urgent",
                            )
                            .expect("route construction must parse"),
                            flush_policy: None,
                            error_arms: nervix_models::ErrorArms::NONE,
                            parametrization: None,
                        },
                        ProcessorOutput {
                            relay: named("default_orders"),
                            construction: nervix_models::RouteConstruction::default(),
                            flush_policy: None,
                            error_arms: nervix_models::ErrorArms::NONE,
                            parametrization: None,
                        },
                    ]))
                    .with_flush_policy(FlushPolicy::Each {
                        interval: "100ms".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    }),
                    parametrized_by: processor_parametrized_by("orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: Some(expression("input.active")),
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_urgent"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_urgent"),
                    from: ProcessorInputs::single(named("urgent_orders")),
                    output_routes: (ProcessorOutputs::single(named("urgent_projected")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("urgent_orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_default"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_default"),
                    from: ProcessorInputs::single(named("default_orders")),
                    output_routes: (ProcessorOutputs::single(named("default_projected")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("default_orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(specs.processors.len(), 3);
    let splitter = specs
        .processors
        .iter()
        .find(|node| node.spec.processor == named("orders_splitter"))
        .expect("splitter spec must exist");
    let ParametrizedProcessorOperationSpec::Deduplicator { output_routes, .. } =
        &splitter.spec.operation
    else {
        panic!("expected deduplicator output routes");
    };
    assert_eq!(splitter.spec.filter_where, Some(expression("input.active")));
    assert_eq!(output_routes.routes.len(), 2);
    assert_eq!(
        output_routes.routes[0].construction.where_clause,
        Some(expression("output.urgent"))
    );
    assert_eq!(output_routes.routes[0].relay, named("urgent_orders"));
    assert_eq!(output_routes.routes[1].relay, named("default_orders"));
    assert!(
        specs
            .processors
            .iter()
            .any(|node| node.spec.processor == named("dedup_urgent")
                && node.spec.input_relays == vec![named("urgent_orders")])
    );
    assert!(
        specs
            .processors
            .iter()
            .any(|node| node.spec.processor == named("dedup_default")
                && node.spec.input_relays == vec![named("default_orders")])
    );
}

#[test]
fn parametrized_node_specs_capture_junction_as_single_branch_processor() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("tenant", ParseAsType::String),
            parametrizer_model("tenant", "left_stream", &["tenant"]),
            parametrizer_model("tenant", "right_stream", &["tenant"]),
            parametrizer_model("tenant", "joined_stream", &["tenant"]),
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("left_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("left_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("left_stream")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(parametrized_by("left_stream", &["tenant"])),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("notification_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,

                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("right_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("right_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("right_stream")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(parametrized_by("right_stream", &["tenant"])),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("notification_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,

                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Junction,
                identifier: named("join_streams"),
                model: nervix_models::Model::Junction(CreateJunction {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("join_streams"),
                    from: ProcessorInputs::new(
                        vec![named("left_stream"), named("right_stream")],
                        Vec::new(),
                    ),
                    output_routes: (ProcessorOutputs::single(named("joined_stream")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("left_stream", &["tenant"]),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_joined"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_joined"),
                    from: ProcessorInputs::single(named("joined_stream")),
                    output_routes: (ProcessorOutputs::single(named("projected_joined")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("joined_stream", &["tenant"]),
                    deduplicate_on: test_key_declaration("tenant_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(
        specs
            .processors
            .iter()
            .filter(|node| node.spec.processor == named("join_streams"))
            .count(),
        1
    );
    let junction = specs
        .processors
        .iter()
        .find(|node| node.spec.processor == named("join_streams"))
        .expect("junction spec must exist");
    assert_eq!(
        junction.spec.input_relays,
        vec![named("left_stream"), named("right_stream")]
    );
    let ParametrizedProcessorOperationSpec::Junction { output_routes, .. } =
        &junction.spec.operation
    else {
        panic!("expected junction processor");
    };
    let output = output_routes
        .routes
        .first()
        .expect("junction should have output route");
    assert_eq!(output.relay, named("joined_stream"));
    assert!(
        specs
            .processors
            .iter()
            .any(|node| node.spec.processor == named("dedup_joined"))
    );
}

#[test]
fn parametrized_node_specs_capture_single_processor_output_route_tree() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("order_id", ParseAsType::I64),
            parametrizer_model("tenant", "orders", &["tenant"]),
            parametrizer_model("tenant", "projected_orders", &["tenant"]),
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("orders_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("orders_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(parametrized_by("orders", &["tenant"])),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("orders_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,

                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("orders_filter"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("orders_filter"),
                    from: ProcessorInputs::new(
                        vec![named("orders")],
                        vec![ProcessorInputWhere {
                            relay: named("orders"),
                            where_clause: expression("input.active"),
                        }],
                    ),
                    output_routes: (ProcessorOutputs::single(named("projected_orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: Some(expression("input.active")),
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_projected"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_projected"),
                    from: ProcessorInputs::single(named("projected_orders")),
                    output_routes: (ProcessorOutputs::single(named("aggregated_orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("projected_orders", &["tenant"]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    let orders_filter = specs
        .processors
        .iter()
        .find(|node| node.spec.processor == named("orders_filter"))
        .expect("orders filter spec must exist");
    assert_eq!(
        orders_filter
            .spec
            .from_where
            .get(&RelayName::from(&named::<ModelName>("orders"))),
        Some(&expression("input.active"))
    );
    let ParametrizedProcessorOperationSpec::Deduplicator { output_routes, .. } =
        &orders_filter.spec.operation
    else {
        panic!("expected processor output routes");
    };
    assert_eq!(
        orders_filter.spec.filter_where,
        Some(expression("input.active"))
    );
    assert_eq!(output_routes.routes.len(), 1);
    assert_eq!(output_routes.routes[0].relay, named("projected_orders"));
    assert!(
        specs
            .processors
            .iter()
            .any(|node| node.spec.processor == named("dedup_projected")
                && node.spec.input_relays == vec![named("projected_orders")])
    );
}

#[test]
fn parametrized_node_specs_include_singleton_branch_for_empty_parametrization() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("order_id", ParseAsType::I64),
            PlannedModel {
                kind: ModelKind::Ingestor,
                identifier: named("orders_ingestor"),
                model: nervix_models::Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("orders_ingestor"),
                    output_routes: (ProcessorOutputs::single(named("orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        })
                        .with_parametrization(RouteParametrization::Unparametrized),
                    input: nervix_models::IngestorInput::Transport(
                        nervix_models::TransportIngestorInput {
                            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                ZeroMqPullIngestor {
                                    client: named("zmq_client"),
                                    mode: ZeroMqIngestMode::NoAck,
                                    rate_limits: nervix_models::RateLimits::NONE,
                                    quiesce: nervix_models::IngestQuiesceMode::Suspend,
                                },
                            )),
                            codec: named("orders_codec"),
                        },
                    ),
                    timestamp_source: None,
                    error_arms: nervix_models::ErrorArms::NONE,

                    filter_where: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_orders"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_orders"),
                    from: ProcessorInputs::single(named("orders")),
                    output_routes: (ProcessorOutputs::single(named("projected_orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: processor_parametrized_by("orders", &[]),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(specs.processors.len(), 1);
    assert_eq!(specs.processors[0].spec.processor, named("dedup_orders"));
    assert_eq!(specs.processors[0].branch_policy, None);
}

#[test]
fn parametrized_processor_specs_do_not_require_an_entrypoint() {
    let specs = parametrized_node_specs_from_models(
        [
            planned_key_schema("order_id", ParseAsType::I64),
            PlannedModel {
                kind: ModelKind::Relay,
                identifier: named("orders"),
                model: nervix_models::Model::Relay(CreateRelay {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("orders"),
                    schema: named("order_event"),
                    buffer: nonzero!(1usize),
                    parametrization: RelayParametrization::unparametrized(),
                    materialized_state: None,
                }),
            },
            PlannedModel {
                kind: ModelKind::Deduplicator,
                identifier: named("dedup_orders"),
                model: nervix_models::Model::Deduplicator(CreateDeduplicator {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("dedup_orders"),
                    from: ProcessorInputs::single(named("orders")),
                    output_routes: (ProcessorOutputs::single(named("projected_orders")))
                        .with_flush_policy(FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        }),
                    parametrized_by: NodeParametrization::unparametrized(),
                    deduplicate_on: test_key_declaration("order_id_key", "INHERIT ALL"),
                    max_time: "10m".to_string(),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                    error_arms: nervix_models::ErrorArms::NONE,
                }),
            },
        ]
        .into_iter(),
    );

    assert_eq!(specs.processors.len(), 1);
    assert_eq!(specs.processors[0].spec.processor, named("dedup_orders"));
    assert_eq!(specs.processors[0].spec.input_relays, vec![named("orders")]);
    assert_eq!(specs.processors[0].branch_policy, None);
}

#[test]
fn window_route_demands_are_offset_by_the_routes_written_before_them() {
    let input_relay = named::<RelayName>("metrics");
    let totals_relay = named::<RelayName>("metric_totals");
    let extremes_relay = named::<RelayName>("metric_extremes");
    let metric_schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("metric"),
        fields: vec![
            SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("latency"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
        ],
    }));
    let totals_schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("metric_total"),
        fields: vec![
            SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("sample_count"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("first_latency"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("total_latency"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
        ],
    }));
    let extremes_schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("metric_extreme"),
        fields: vec![
            SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("max_latency"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("min_latency"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            },
        ],
    }));
    let totals_set = "SET tenant = FIRST(input.tenant), sample_count = COUNT(input.latency), \
                      first_latency = FIRST(input.latency), total_latency = SUM(input.latency)";
    let extremes_set = "SET tenant = LAST(input.tenant), max_latency = MAX(input.latency), \
                        min_latency = MIN(input.latency)";
    let node = ParametrizedProcessorSpec {
        kind: ModelKind::WindowProcessor,
        processor: named("route_scoped_latency"),
        input_relays: vec![input_relay.clone()],
        input_collect_policies: HashMap::default(),
        mode: AckMode::Attached,
        from_where: HashMap::default(),
        filter_where: None,
        materialized_state: Vec::new(),
        operation: ParametrizedProcessorOperationSpec::WindowProcessor {
            output_routes: ParametrizedProcessorOutputsSpec {
                routes: vec![
                    ParametrizedProcessorOutputSpec {
                        relay: totals_relay.clone(),
                        construction: construction(totals_set),
                        flush_policy: Some(FlushPolicy::Immediate),
                    },
                    ParametrizedProcessorOutputSpec {
                        relay: extremes_relay.clone(),
                        construction: construction(extremes_set),
                        flush_policy: Some(FlushPolicy::Immediate),
                    },
                ],
            },
            width: WindowBound::of_messages(3),
            step: WindowBound::of_messages(3),
            state_limit: nervix_models::WindowStateLimit::Unbounded,
        },
    };
    let mut relay_schemas = HashMap::default();
    relay_schemas.insert(input_relay, metric_schema.clone());
    relay_schemas.insert(totals_relay.clone(), totals_schema);
    relay_schemas.insert(extremes_relay.clone(), extremes_schema);

    let mut templates = materialize_nodes(
        &[node],
        &relay_schemas,
        None,
        nervix_vm::VmSettings::default(),
        nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
    )
    .expect("two-route window processor must materialize");

    let template = templates.pop().expect("one template per spec");
    let RelayProcessorOperationTemplate::WindowProcessor {
        output_routes,
        input_schema,
        aggregate,
        compiled_aggregates,
        ..
    } = &template.operation
    else {
        panic!("expected a window processor template");
    };

    // The plan carries the input schema the routes compiled against, so a branch restores its
    // retained rows without reading the domain's routing.
    assert!(Arc::ptr_eq(input_schema, &metric_schema));

    // The routes keep their written order, and each compiled program stays aligned with the
    // route it was compiled for.
    let route_relays: Vec<_> = output_routes
        .routes
        .iter()
        .map(|route| route.output_relay.clone())
        .collect();
    assert_eq!(route_relays, vec![totals_relay, extremes_relay]);
    assert_eq!(compiled_aggregates.len(), 2);

    // `FIRST(input.tenant)`, `COUNT(input.latency)`, `FIRST(input.latency)` and
    // `SUM(input.latency)` need four separate structures; `MAX` and `MIN` over the same input
    // deduplicate into one, so the second route claims two.
    assert_eq!(compiled_aggregates[0].demand_offset, 0);
    assert_eq!(compiled_aggregates[1].demand_offset, 4);
    assert_eq!(aggregate.demands().len(), 6);

    // The compiled programs own the assignments once compilation has run.
    for route in &output_routes.routes {
        assert!(route.construction.assignments.is_empty());
    }
}

/// A node that runs every partition of the window `counts`, which runs once for each tenant.
struct WindowNode {
    name: ClusterNodeName,
    runtime: Runtime,
    domain: DomainName,
}

impl WindowNode {
    fn new() -> Self {
        Self {
            name: named("node-1"),
            runtime: Runtime::default(),
            domain: domain("default"),
        }
    }

    /// The revision in which the partition count of the window is what `epoch` says.
    fn revision(
        &self,
        epoch: &nervix_models::ParametrizerPartitionEpoch,
    ) -> Arc<ExecutionRevision> {
        let window_and_its_relays = [
            test_tenant_relay("incoming", None),
            test_tenant_relay("totals", None),
            tenant_window(),
        ];
        test_repartitioning_revision(&self.domain, epoch, window_and_its_relays)
    }

    /// Binds the plan of `unit` for `revision` on this node, which has the plans `previous`, as a
    /// change does when it replaces the unit.
    async fn bind(
        &self,
        revision: &ExecutionRevision,
        unit: Unit,
        previous: &HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>,
    ) -> StdArc<PublishedProcessorPlan> {
        let mut relay_schemas = HashMap::default();
        let mut relay_services = HashMap::default();
        let mut relay_parametrizations = HashMap::default();
        for (relay, planned) in &revision.activation.relays {
            relay_schemas.insert(relay.clone(), planned.schema.clone());
            relay_services.insert(relay.clone(), test_relay_boundary_services());
            relay_parametrizations.insert(relay.clone(), planned.parametrization.clone());
        }
        let mut plans = bind_published_processor_plans(
            &revision.processors.processors,
            ProcessorPlanBindingContext {
                runtime: &self.runtime,
                domain: &self.domain,
                local_node_id: Some(&self.name),
                relay_schemas: &relay_schemas,
                relay_services: &relay_services,
                relay_parametrizations: &relay_parametrizations,
                materialized_stream_specs: &HashMap::default(),
                lookups: &HashMap::default(),
                udfs: None,
                nodes: &revision.nodes,
                unit: Some(unit),
                previous,
            },
        )
        .await
        .assured("the fixture's window binds");
        plans
            .remove(&window_unit(unit))
            .assured("the revision runs the unit")
    }
}

fn window_unit(unit: Unit) -> NodeUnitRef {
    let window = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("counts"));
    NodeUnitRef::new(window, unit)
}

/// The compiled program of the window's one route.
fn window_program(plan: &PublishedProcessorPlan) -> &Arc<VmCompiledProgram> {
    let window = plan
        .template
        .processors
        .get(&named::<ModelName>("counts"))
        .assured("the plan is one of the window's");
    let RelayProcessorOperationTemplate::WindowProcessor {
        compiled_aggregates,
        ..
    } = &window.operation
    else {
        panic!("the fixture's processor is a window");
    };
    let [route] = compiled_aggregates.as_slice() else {
        panic!("the fixture's window has one route");
    };
    &route.route.argument_program
}

/// Whether the units of `one` and `other` run the same programs, which the node prepared once.
fn share_programs(one: &PublishedProcessorPlan, other: &PublishedProcessorPlan) -> bool {
    Arc::ptr_eq(window_program(one), window_program(other))
}

/// The table of `plans` that a walk begins at the plan of `first`. Each process draws the order of
/// its hash tables anew, so a walk can begin at any plan.
fn table_beginning_at(
    first: &NodeUnitRef,
    plans: &BTreeMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>,
) -> HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>> {
    for seed in 0..1024 {
        let mut table = HashMap::with_hasher(RandomState::with_seeds(seed, 0, 0, 0));
        for (owner, plan) in plans {
            table.insert(owner.clone(), plan.clone());
        }
        if table.keys().next() == Some(first) {
            return table;
        }
    }
    panic!("one of many orders of a small table begins at each of its plans");
}

/// A change replaces the units of a processor one at a time. Until it has replaced the last one,
/// the node has plans of the new definition beside plans of the one that ends. It still prepares
/// the new definition only once: every later unit takes the programs of the first, at whichever
/// plan a walk of the table begins.
#[nervix_primitives::test]
async fn a_change_prepares_a_processor_once_for_all_units_it_replaces() {
    let node = WindowNode::new();
    let installed = node.revision(&first_epoch(direct(4)));
    let desired = node.revision(&changed_epoch(direct(4), direct(8)));
    let first = Unit::partition(0);

    let ending = node.bind(&installed, first, &HashMap::default()).await;
    let mut plans = BTreeMap::from([(window_unit(first), ending.clone())]);
    for index in 1..4 {
        let unit = Unit::partition(index);
        let table = table_beginning_at(&window_unit(first), &plans);
        let plan = node.bind(&installed, unit, &table).await;
        assert!(share_programs(&plan, &ending));
        plans.insert(window_unit(unit), plan);
    }

    let table = table_beginning_at(&window_unit(first), &plans);
    let prepared = node.bind(&desired, first, &table).await;
    assert!(
        !share_programs(&prepared, &ending),
        "the programs of the definition that ends are not those of the new one"
    );
    plans.insert(window_unit(first), prepared.clone());

    for index in 1..8 {
        let unit = Unit::partition(index);
        let mut replaced = None;
        for beginning in plans.keys() {
            let table = table_beginning_at(beginning, &plans);
            let plan = node.bind(&desired, unit, &table).await;
            assert!(
                share_programs(&plan, &prepared),
                "{unit:?} takes what the first unit prepared when a walk begins at {beginning:?}"
            );
            replaced = Some(plan);
        }
        plans.insert(
            window_unit(unit),
            replaced.assured("the node has the plans of the installed revision"),
        );
    }
}

/// While a smaller count takes effect, a processor keeps the units that still hold keys. Once those
/// have moved, the processor has these units no more, and its definition is still the same. A unit
/// that comes to a node then takes what the node prepared for the unit that ended there.
#[nervix_primitives::test]
async fn a_unit_takes_the_programs_of_a_unit_its_processor_no_longer_has() {
    let node = WindowNode::new();
    let shrinking = changed_epoch(direct(4), direct(2));
    let mut shrunk = shrinking.clone();
    shrunk.transition = None;
    let ended = Unit::partition(3);

    let held = node
        .bind(&node.revision(&shrinking), ended, &HashMap::default())
        .await;
    let plans = BTreeMap::from([(window_unit(ended), held.clone())]);
    let table = table_beginning_at(&window_unit(ended), &plans);
    let arrived = node
        .bind(&node.revision(&shrunk), Unit::partition(0), &table)
        .await;

    assert!(share_programs(&arrived, &held));
}

/// When a change of the partition count ends, its units get new plans, and the definition is still
/// the same. Each unit keeps the programs it has, whatever plans the node has for other units.
#[nervix_primitives::test]
async fn a_unit_keeps_its_programs_when_a_change_of_the_count_ends() {
    let node = WindowNode::new();
    let changing = changed_epoch(direct(4), direct(8));
    let mut changed = changing.clone();
    changed.transition = None;
    let changing = node.revision(&changing);
    let first = Unit::partition(0);
    let unit = Unit::partition(1);

    let of_first = node.bind(&changing, first, &HashMap::default()).await;
    let during = node.bind(&changing, unit, &HashMap::default()).await;
    assert!(during.template.partition_transition.is_some());
    assert!(!share_programs(&during, &of_first));

    let plans = BTreeMap::from([
        (window_unit(first), of_first),
        (window_unit(unit), during.clone()),
    ]);
    let table = table_beginning_at(&window_unit(first), &plans);
    let after = node.bind(&node.revision(&changed), unit, &table).await;

    assert!(after.template.partition_transition.is_none());
    assert!(share_programs(&after, &during));
}
