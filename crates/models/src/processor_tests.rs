use nonzero_ext::nonzero;

#[test]
fn fixed_message_width_is_present_only_for_a_positive_count_only_bound() {
    use crate::WindowBound;
    assert_eq!(
        WindowBound::of_messages(3).fixed_message_width(),
        std::num::NonZeroU64::new(3)
    );
    assert!(WindowBound::of_messages(0).fixed_message_width().is_none());
    assert!(
        WindowBound::of_duration("1s".to_string())
            .fixed_message_width()
            .is_none()
    );
    assert!(
        WindowBound {
            messages: Some(3),
            duration: Some("1s".to_string())
        }
        .fixed_message_width()
        .is_none()
    );
}

use crate::{
    AckMode, AlterDeduplicator, AlterDeduplicatorError, AlterDeduplicatorOperation, AlterJunction,
    AlterJunctionError, AlterProcessorError, AlterProcessorOperation, AlterReingestor,
    AlterReingestorError, AlterReorderer, AlterReordererError, AlterReordererOperation,
    CreateDeduplicator, CreateInferencer, CreateJunction, CreateReingestor, CreateReorderer,
    Expression, FlushPolicy, InferencerExecutionMode, InferencerInputSource,
    InferencerStateDeclaration, InferencerStateInitial, InferencerStateInitialization,
    InferencerStateSave, InferencerTensorDeclaration, InferencerTensorDimension,
    InferencerTensorElementType, InferencerTensorMapping, InferencerTensorRepresentation,
    InferencerTensorSchema, InferencerTensorSchemaError, InferencerWorkingMemory, Literal,
    MaterializedStateDependency, MaterializedStatePolicy, NodeParametrization, ParseAsType,
    ProcessorInputs, ProcessorOutput, ProcessorOutputs, SchemaField, processor_key_metadata_field,
};

fn named<N>(raw: &str) -> N
where
    N: for<'a> TryFrom<&'a str>,
    for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    N::try_from(raw).expect("valid name")
}

#[test]
fn deduplicator_metadata_uses_the_first_free_name() {
    let declared = ["seen_at_1", "seen_at", "seen_at_3"].map(|name| SchemaField {
        name: named(name),
        ty: ParseAsType::I16,
        optional: true,
        sensitive: true,
    });
    let metadata = processor_key_metadata_field(&declared, "seen_at", ParseAsType::Datetime);
    assert_eq!(
        metadata,
        SchemaField {
            name: named("seen_at_2"),
            ty: ParseAsType::Datetime,
            optional: false,
            sensitive: false,
        }
    );
    assert_eq!(
        processor_key_metadata_field(&[], "seen_at", ParseAsType::Datetime).name,
        named("seen_at")
    );
}

#[test]
fn inferencer_tensor_schema_requires_exact_array_axis_structure() {
    let schema = InferencerTensorSchema {
        representation: InferencerTensorRepresentation::Dense,
        element_type: InferencerTensorElementType::F32,
        dimensions: vec![
            InferencerTensorDimension::Fixed(nonzero!(2u32)),
            InferencerTensorDimension::Dynamic,
            InferencerTensorDimension::Fixed(nonzero!(3u32)),
        ],
    };
    let exact = ParseAsType::Array {
        len: nonzero!(2u32),
        element: Box::new(ParseAsType::Vec {
            element: Box::new(ParseAsType::Array {
                len: nonzero!(3u32),
                element: Box::new(ParseAsType::F32),
            }),
        }),
    };
    let flattened = ParseAsType::Array {
        len: nonzero!(6u32),
        element: Box::new(ParseAsType::F32),
    };

    assert!(schema.is_compatible_with_field_type(&exact));
    assert!(!schema.is_compatible_with_field_type(&flattened));
    assert_eq!(schema.message_type(), exact);
}

#[test]
fn junction_alter_preserves_order_and_rejects_ambiguous_routes_atomically() {
    let mut junction = CreateJunction {
        labels: Default::default(),
        memory_request: None,
        name: named("route_events"),
        from: ProcessorInputs::new(vec![named("incoming")], Vec::new()),
        output_routes: ProcessorOutputs::new(vec![
            ProcessorOutput::with_flush_policy(
                named("accepted"),
                FlushPolicy::Each {
                    interval: "100ms".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
            ),
            ProcessorOutput::with_flush_policy(
                named("accepted"),
                FlushPolicy::Each {
                    interval: "200ms".to_string(),
                    max_batch_size: "2MiB".to_string(),
                },
            ),
        ]),
        parametrized_by: NodeParametrization::unparametrized(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: crate::ErrorArms::NONE,
    };
    let before = junction.clone();
    let error = junction
        .apply_alter(&AlterJunction {
            junction: named("route_events"),
            operations: vec![
                AlterProcessorOperation::SetMode {
                    mode: AckMode::Detached,
                },
                AlterProcessorOperation::DropRoute {
                    relay: named("accepted"),
                },
            ],
        })
        .expect_err("duplicate route targets must be ambiguous");
    assert_eq!(
        error.current_context(),
        &AlterJunctionError::Processor(AlterProcessorError::RouteTargetAmbiguous {
            relay: named("accepted"),
        })
    );
    assert_eq!(junction, before, "failed ALTER must not partially apply");
}

#[test]
fn junction_alter_applies_ordered_collection_filter_dependency_and_route_updates() {
    let mut junction = CreateJunction {
        labels: Default::default(),
        memory_request: None,
        name: named("route_events"),
        from: ProcessorInputs::single(named("incoming_a")),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
            named("accepted"),
            FlushPolicy::Each {
                interval: "100ms".to_string(),
                max_batch_size: "1MiB".to_string(),
            },
        )]),
        parametrized_by: NodeParametrization::unparametrized(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: crate::ErrorArms::NONE,
    };
    let true_expression = Expression::Literal(Literal::Bool(true));
    let false_expression = Expression::Literal(Literal::Bool(false));
    let replacement = ProcessorOutput::with_flush_policy(
        named("accepted"),
        FlushPolicy::Each {
            interval: "250ms".to_string(),
            max_batch_size: "2MiB".to_string(),
        },
    );
    junction
        .apply_alter(&AlterJunction {
            junction: named("route_events"),
            operations: vec![
                AlterProcessorOperation::AddFrom {
                    relay: named("incoming_b"),
                    where_clause: Some(true_expression.clone()),
                },
                AlterProcessorOperation::AlterFromSetWhere {
                    relay: named("incoming_b"),
                    where_clause: false_expression.clone(),
                },
                AlterProcessorOperation::SetFilterWhere {
                    where_clause: true_expression.clone(),
                },
                AlterProcessorOperation::SetFilterWhere {
                    where_clause: false_expression.clone(),
                },
                AlterProcessorOperation::AddMaterializedState {
                    dependency: MaterializedStateDependency {
                        relay: named("profiles"),
                        policy: MaterializedStatePolicy::RequiredWait,
                    },
                },
                AlterProcessorOperation::AddMaterializedState {
                    dependency: MaterializedStateDependency {
                        relay: named("accounts"),
                        policy: MaterializedStatePolicy::RequiredSkip,
                    },
                },
                AlterProcessorOperation::AlterMaterializedState {
                    relay: named("profiles"),
                    policy: MaterializedStatePolicy::RequiredSkip,
                },
                AlterProcessorOperation::AddRoute {
                    route: ProcessorOutput::with_flush_policy(
                        named("audit"),
                        FlushPolicy::Each {
                            interval: "100ms".to_string(),
                            max_batch_size: "1MiB".to_string(),
                        },
                    ),
                },
                AlterProcessorOperation::ReplaceRoute {
                    route: replacement.clone(),
                },
                AlterProcessorOperation::SetMode {
                    mode: AckMode::Detached,
                },
            ],
        })
        .expect("ordered junction alter should apply");

    assert_eq!(
        junction.from.from,
        vec![named("incoming_a"), named("incoming_b")]
    );
    assert_eq!(junction.from.r#where[0].where_clause, false_expression);
    assert_eq!(
        junction.filter_where,
        Some(Expression::Literal(Literal::Bool(false)))
    );
    assert_eq!(
        junction
            .materialized_state
            .iter()
            .map(|dependency| dependency.relay.clone())
            .collect::<Vec<_>>(),
        vec![named("profiles"), named("accounts")]
    );
    assert_eq!(
        junction.materialized_state[0].policy,
        MaterializedStatePolicy::RequiredSkip
    );
    assert_eq!(
        junction
            .output_routes
            .routes
            .iter()
            .map(|route| route.relay.clone())
            .collect::<Vec<_>>(),
        vec![named("accepted"), named("audit")]
    );
    assert_eq!(junction.output_routes.routes[0], replacement);
    assert_eq!(junction.mode, AckMode::Detached);
}

#[test]
fn junction_alter_reports_each_typed_lookup_and_last_element_error() {
    let base = CreateJunction {
        labels: Default::default(),
        memory_request: None,
        name: named("route_events"),
        from: ProcessorInputs::single(named("incoming")),
        output_routes: ProcessorOutputs::single(named("accepted")),
        parametrized_by: NodeParametrization::unparametrized(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: vec![MaterializedStateDependency {
            relay: named("profiles"),
            policy: MaterializedStatePolicy::RequiredWait,
        }],
        error_arms: crate::ErrorArms::NONE,
    };
    let true_expression = Expression::Literal(Literal::Bool(true));
    let cases = vec![
        (
            AlterJunction {
                junction: named("other"),
                operations: Vec::new(),
            },
            AlterJunctionError::JunctionNameMismatch {
                stored: named("route_events"),
                requested: named("other"),
            },
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::AddFrom {
                    relay: named("incoming"),
                    where_clause: None,
                }],
            },
            AlterJunctionError::Processor(AlterProcessorError::InputAlreadyExists {
                relay: named("incoming"),
            }),
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::DropFrom {
                    relay: named("missing"),
                }],
            },
            AlterJunctionError::Processor(AlterProcessorError::InputNotFound {
                relay: named("missing"),
            }),
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::AlterFromDropWhere {
                    relay: named("incoming"),
                }],
            },
            AlterJunctionError::Processor(AlterProcessorError::InputWhereNotConfigured {
                relay: named("incoming"),
            }),
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::DropFrom {
                    relay: named("incoming"),
                }],
            },
            AlterJunctionError::Processor(AlterProcessorError::CannotDropLastInput),
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::AddMaterializedState {
                    dependency: MaterializedStateDependency {
                        relay: named("profiles"),
                        policy: MaterializedStatePolicy::RequiredSkip,
                    },
                }],
            },
            AlterJunctionError::Processor(
                AlterProcessorError::MaterializedStateAlreadyConfigured {
                    relay: named("profiles"),
                },
            ),
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::AlterMaterializedState {
                    relay: named("missing"),
                    policy: MaterializedStatePolicy::RequiredSkip,
                }],
            },
            AlterJunctionError::Processor(AlterProcessorError::MaterializedStateNotConfigured {
                relay: named("missing"),
            }),
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::ReplaceRoute {
                    route: ProcessorOutput::new(named("missing")),
                }],
            },
            AlterJunctionError::Processor(AlterProcessorError::RouteTargetNotFound {
                relay: named("missing"),
            }),
        ),
        (
            AlterJunction {
                junction: named("route_events"),
                operations: vec![AlterProcessorOperation::DropRoute {
                    relay: named("accepted"),
                }],
            },
            AlterJunctionError::Processor(AlterProcessorError::CannotDropLastRoute),
        ),
    ];

    for (alter, expected) in cases {
        let mut candidate = base.clone();
        assert_eq!(
            candidate
                .apply_alter(&alter)
                .expect_err("the alteration is rejected")
                .current_context(),
            &expected
        );
        assert_eq!(candidate, base);
    }

    let mut with_where = base.clone();
    with_where
        .apply_alter(&AlterJunction {
            junction: named("route_events"),
            operations: vec![AlterProcessorOperation::AlterFromSetWhere {
                relay: named("incoming"),
                where_clause: true_expression,
            }],
        })
        .expect("set WHERE should succeed");
}

fn key_with_id(value: i64) -> crate::ProcessorKey {
    crate::ProcessorKey {
        schema: named("event_key"),
        inherit: None,
        assignments: vec![crate::Assignment {
            target: crate::AssignmentTarget::bare(named("id")),
            value: Expression::Literal(Literal::I64(value)),
        }],
    }
}

fn deduplicator() -> CreateDeduplicator {
    CreateDeduplicator {
        labels: Default::default(),
        memory_request: None,
        name: named("dedup_events"),
        from: ProcessorInputs::single(named("incoming")),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("outgoing"))]),
        parametrized_by: NodeParametrization::unparametrized(),
        deduplicate_on: key_with_id(1),
        max_time: "10m".to_string(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: crate::ErrorArms::NONE,
    }
}

fn reorderer() -> CreateReorderer {
    CreateReorderer {
        labels: Default::default(),
        memory_request: None,
        name: named("order_events"),
        from: ProcessorInputs::single(named("incoming")),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("outgoing"))]),
        parametrized_by: NodeParametrization::unparametrized(),
        order_by: key_with_id(1),
        max_time: "10m".to_string(),
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: crate::ErrorArms::NONE,
    }
}

#[test]
fn deduplicator_alter_applies_common_and_specific_operations_in_written_order() {
    let mut candidate = deduplicator();
    candidate
        .apply_alter(&AlterDeduplicator {
            deduplicator: named("dedup_events"),
            operations: vec![
                AlterDeduplicatorOperation::Processor(Box::new(AlterProcessorOperation::AddFrom {
                    relay: named("secondary"),
                    where_clause: Some(Expression::Literal(Literal::Bool(true))),
                })),
                AlterDeduplicatorOperation::SetDeduplicateOn {
                    key: key_with_id(2),
                },
                AlterDeduplicatorOperation::SetDeduplicateOn {
                    key: key_with_id(3),
                },
                AlterDeduplicatorOperation::SetMaxTime {
                    max_time: "1m".to_string(),
                },
                AlterDeduplicatorOperation::SetMaxTime {
                    max_time: "2m".to_string(),
                },
                AlterDeduplicatorOperation::Processor(Box::new(AlterProcessorOperation::SetMode {
                    mode: AckMode::Detached,
                })),
            ],
        })
        .expect("deduplicator ALTER should apply");

    assert_eq!(
        candidate.from.from,
        vec![named("incoming"), named("secondary")]
    );
    assert_eq!(candidate.deduplicate_on, key_with_id(3));
    assert_eq!(candidate.max_time, "2m");
    assert_eq!(candidate.mode, AckMode::Detached);
}

#[test]
fn reorderer_alter_applies_common_and_specific_operations_in_written_order() {
    let mut candidate = reorderer();
    candidate
        .apply_alter(&AlterReorderer {
            reorderer: named("order_events"),
            operations: vec![
                AlterReordererOperation::SetOrderBy {
                    key: key_with_id(2),
                },
                AlterReordererOperation::SetOrderBy {
                    key: key_with_id(3),
                },
                AlterReordererOperation::SetMaxTime {
                    max_time: "1m".to_string(),
                },
                AlterReordererOperation::SetMaxTime {
                    max_time: "2m".to_string(),
                },
                AlterReordererOperation::Processor(Box::new(
                    AlterProcessorOperation::SetFilterWhere {
                        where_clause: Expression::Literal(Literal::Bool(true)),
                    },
                )),
            ],
        })
        .expect("reorderer ALTER should apply");

    assert_eq!(candidate.order_by, key_with_id(3));
    assert_eq!(candidate.max_time, "2m");
    assert_eq!(
        candidate.filter_where,
        Some(Expression::Literal(Literal::Bool(true)))
    );
}

#[test]
fn processor_alters_are_atomic_and_report_typed_target_errors() {
    let mut deduplicator = deduplicator();
    let original = deduplicator.clone();
    assert_eq!(
        deduplicator
            .apply_alter(&AlterDeduplicator {
                deduplicator: named("dedup_events"),
                operations: vec![
                    AlterDeduplicatorOperation::SetMaxTime {
                        max_time: "1s".to_string(),
                    },
                    AlterDeduplicatorOperation::Processor(Box::new(
                        AlterProcessorOperation::DropRoute {
                            relay: named("missing"),
                        },
                    )),
                ],
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterDeduplicatorError::Processor(AlterProcessorError::RouteTargetNotFound {
            relay: named("missing"),
        })
    );
    assert_eq!(deduplicator, original);
    assert_eq!(
        deduplicator
            .apply_alter(&AlterDeduplicator {
                deduplicator: named("other"),
                operations: Vec::new(),
            })
            .expect_err("the alteration names another deduplicator")
            .current_context(),
        &AlterDeduplicatorError::DeduplicatorNameMismatch {
            stored: named("dedup_events"),
            requested: named("other"),
        }
    );

    let mut reorderer = reorderer();
    let original = reorderer.clone();
    assert_eq!(
        reorderer
            .apply_alter(&AlterReorderer {
                reorderer: named("other"),
                operations: Vec::new(),
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterReordererError::ReordererNameMismatch {
            stored: named("order_events"),
            requested: named("other"),
        }
    );
    assert_eq!(reorderer, original);
}

#[test]
fn reingestor_alter_is_ordered_atomic_and_rejects_node_parametrization() {
    let mut reingestor = CreateReingestor {
        labels: Default::default(),
        memory_request: None,
        name: named("repartition"),
        from: ProcessorInputs::single(named("incoming")),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("outgoing"))]),
        mode: AckMode::Attached,
        materialized_state: Vec::new(),
        filter_where: None,
        error_arms: crate::ErrorArms::NONE,
    };
    reingestor
        .apply_alter(&AlterReingestor {
            reingestor: named("repartition"),
            operations: vec![
                AlterProcessorOperation::SetMode {
                    mode: AckMode::Detached,
                },
                AlterProcessorOperation::AddFrom {
                    relay: named("secondary"),
                    where_clause: Some(Expression::Literal(Literal::Bool(true))),
                },
                AlterProcessorOperation::SetFilterWhere {
                    where_clause: Expression::Literal(Literal::Bool(true)),
                },
            ],
        })
        .expect("reingestor alter should apply");
    assert_eq!(reingestor.mode, AckMode::Detached);
    assert_eq!(reingestor.from.from.len(), 2);
    assert!(reingestor.filter_where.is_some());

    let before = reingestor.clone();
    assert_eq!(
        reingestor
            .apply_alter(&AlterReingestor {
                reingestor: named("repartition"),
                operations: vec![
                    AlterProcessorOperation::SetMode {
                        mode: AckMode::Attached,
                    },
                    AlterProcessorOperation::SetParametrization {
                        parametrization: NodeParametrization::unparametrized(),
                    },
                ],
            })
            .expect_err("the alteration is rejected")
            .current_context(),
        &AlterReingestorError::Processor(AlterProcessorError::ParametrizationUnsupported)
    );
    assert_eq!(reingestor, before, "failed ALTER must not partially apply");
    assert_eq!(
        reingestor
            .apply_alter(&AlterReingestor {
                reingestor: named("other"),
                operations: Vec::new(),
            })
            .expect_err("the alteration names another reingestor")
            .current_context(),
        &AlterReingestorError::ReingestorNameMismatch {
            stored: named("repartition"),
            requested: named("other"),
        }
    );
}

fn tensor(dimensions: Vec<InferencerTensorDimension>) -> InferencerTensorSchema {
    InferencerTensorSchema {
        representation: InferencerTensorRepresentation::Dense,
        element_type: InferencerTensorElementType::F32,
        dimensions,
    }
}

fn inferencer(
    input: Vec<InferencerTensorDimension>,
    output: Vec<InferencerTensorDimension>,
) -> CreateInferencer {
    CreateInferencer {
        labels: Default::default(),
        name: named("scorer"),
        from: ProcessorInputs::single(named("features")),
        output_routes: ProcessorOutputs::new(vec![ProcessorOutput::new(named("scores"))]),
        parametrized_by: NodeParametrization::unparametrized(),
        resource: named("models"),
        resource_version: 1,
        file: "score.onnx".to_string(),
        working_memory: InferencerWorkingMemory::Released,
        inputs: vec![InferencerTensorMapping {
            tensor: "input".to_string(),
            schema: tensor(input),
            source: InferencerInputSource::Expression(Expression::Literal(Literal::Bool(true))),
        }],
        state: None,
        output_schema: vec![InferencerTensorDeclaration {
            tensor: "output".to_string(),
            schema: tensor(output),
        }],
        mode: AckMode::Attached,
        filter_where: None,
        materialized_state: Vec::new(),
        error_arms: crate::ErrorArms::NONE,
    }
}

#[test]
fn inferencer_execution_mode_follows_the_batch_axes_of_every_tensor() {
    let one = InferencerTensorDimension::Fixed(nonzero!(1u32));
    let batch = InferencerTensorDimension::Batch;

    let per_message = inferencer(vec![one], vec![one]);
    assert_eq!(
        per_message
            .execution_mode()
            .expect("no tensor declares a batch axis"),
        InferencerExecutionMode::PerMessage
    );
    let batched = inferencer(vec![batch, one], vec![batch, one]);
    assert_eq!(
        batched
            .execution_mode()
            .expect("every tensor declares one batch axis"),
        InferencerExecutionMode::Batched
    );

    let widest = InferencerTensorDimension::Fixed(nonzero!(4_294_967_295u32));
    let cases = [
        (
            inferencer(vec![batch, batch], vec![one]),
            InferencerTensorSchemaError::MultipleBatchAxes {
                tensor: "input".to_string(),
            },
        ),
        (
            inferencer(vec![one], vec![widest, widest, widest]),
            InferencerTensorSchemaError::ElementCountOverflow {
                tensor: "output".to_string(),
            },
        ),
        (
            inferencer(vec![batch, one], vec![one]),
            InferencerTensorSchemaError::MixedExecutionModes,
        ),
    ];
    for (processor, expected) in cases {
        let error = processor
            .execution_mode()
            .expect_err("the tensor schemas admit no execution mode");
        assert_eq!(error.current_context(), &expected);
    }
}

/// `processor` carrying one state field `total`, read whole by the model input `state_in` and
/// saved from the model output `state_out`, both of `dimensions`, starting from `initial`.
fn with_state(
    mut processor: CreateInferencer,
    dimensions: Vec<InferencerTensorDimension>,
    initial: InferencerStateInitial,
) -> CreateInferencer {
    processor.inputs.push(InferencerTensorMapping {
        tensor: "state_in".to_string(),
        schema: tensor(dimensions.clone()),
        source: InferencerInputSource::State(named("total")),
    });
    processor.state = Some(InferencerStateDeclaration {
        schema: named("running_state"),
        initialize: vec![InferencerStateInitialization {
            field: named("total"),
            value: initial,
        }],
        save: vec![InferencerStateSave {
            field: named("total"),
            output: InferencerTensorDeclaration {
                tensor: "state_out".to_string(),
                schema: tensor(dimensions),
            },
        }],
    });
    processor
}

#[test]
fn stateful_inferencer_refuses_batch_axes_in_each_tensor_family() {
    let one = InferencerTensorDimension::Fixed(nonzero!(1u32));
    let batch = InferencerTensorDimension::Batch;
    for (input, output, state_dimensions, port) in [
        (vec![batch, one], vec![one], vec![one], "input"),
        (vec![one], vec![batch, one], vec![one], "output"),
        (vec![one], vec![one], vec![batch, one], "state_in"),
    ] {
        let processor = with_state(
            inferencer(input, output),
            state_dimensions,
            InferencerStateInitial::Zeros,
        );
        let error = processor
            .execution_mode()
            .expect_err("carried state requires one invocation per row");
        assert_eq!(
            error.current_context(),
            &InferencerTensorSchemaError::BatchWithState {
                tensor: port.to_string()
            },
        );
    }
    // A saved output alone with a BATCH axis is refused as well.
    let mut processor = with_state(
        inferencer(vec![one], vec![one]),
        vec![one],
        InferencerStateInitial::Zeros,
    );
    processor.state.as_mut().expect("state is declared").save[0]
        .output
        .schema = tensor(vec![batch, one]);
    let error = processor
        .execution_mode()
        .expect_err("a saved output cannot declare BATCH");
    assert_eq!(
        error.current_context(),
        &InferencerTensorSchemaError::BatchWithState {
            tensor: "state_out".to_string()
        },
    );
    let processor = with_state(
        inferencer(vec![one], vec![one]),
        vec![one],
        InferencerStateInitial::Zeros,
    );
    assert_eq!(
        processor
            .execution_mode()
            .expect("fixed state is per-message"),
        InferencerExecutionMode::PerMessage
    );
}

#[test]
fn stateful_inferencer_serialization_preserves_both_initial_forms_and_every_binding() {
    let one = InferencerTensorDimension::Fixed(nonzero!(1u32));
    for initial in [
        InferencerStateInitial::Zeros,
        InferencerStateInitial::Constant(Expression::Array(vec![Expression::Conversion {
            expression: Box::new(Expression::Literal(Literal::I64(3))),
            function: crate::ConversionFunction::Cast,
            target: Some(ParseAsType::F32),
        }])),
    ] {
        let processor = with_state(inferencer(vec![one], vec![one]), vec![one], initial);
        let encoded =
            serde_json::to_vec(&processor).expect("the complete current Model serializes");
        let decoded: CreateInferencer =
            serde_json::from_slice(&encoded).expect("the complete current Model decodes");
        assert_eq!(decoded, processor);
        assert_eq!(
            decoded.inputs[1].state_field(),
            Some(&named::<crate::FieldName>("total"))
        );
        assert_eq!(decoded.inputs[1].expression(), None);
    }
}

#[test]
fn a_state_field_type_fixes_the_tensor_it_is_carried_as() {
    let fixed = |size| {
        InferencerTensorDimension::Fixed(std::num::NonZeroU32::new(size).expect("a positive axis"))
    };
    let array = |element: ParseAsType, len: u32| ParseAsType::Array {
        element: Box::new(element),
        len: std::num::NonZeroU32::new(len).expect("a positive length"),
    };
    for (field, dimensions) in [
        (ParseAsType::F32, Vec::new()),
        (array(ParseAsType::F32, 2), vec![fixed(2)]),
        (
            array(array(ParseAsType::F32, 3), 2),
            vec![fixed(2), fixed(3)],
        ),
    ] {
        let carried = InferencerTensorSchema::of_state_field(&field)
            .expect("an F32 or fixed ARRAY of F32 is carried");
        assert_eq!(carried, tensor(dimensions));
        assert_eq!(carried.message_type(), field);
    }
    for field in [
        ParseAsType::F64,
        ParseAsType::I64,
        array(ParseAsType::F64, 2),
        ParseAsType::Vec {
            element: Box::new(ParseAsType::F32),
        },
        array(
            ParseAsType::Vec {
                element: Box::new(ParseAsType::F32),
            },
            2,
        ),
    ] {
        assert_eq!(
            InferencerTensorSchema::of_state_field(&field),
            None,
            "{field}"
        );
    }
}

#[test]
fn an_inferencer_keeps_state_per_key_exactly_when_it_declares_state() {
    let one = InferencerTensorDimension::Fixed(nonzero!(1u32));
    let stateless = inferencer(vec![one], vec![one]);
    assert!(
        !crate::Model::Inferencer(stateless.clone()).keeps_state_per_key(),
        "an inferencer without STATE keeps nothing a partition count change moves"
    );
    let stateful = with_state(stateless, vec![one], InferencerStateInitial::Zeros);
    assert!(
        crate::Model::Inferencer(stateful).keeps_state_per_key(),
        "an inferencer's declared state is kept per branch key and moves with its key"
    );
}
