//! Node-local binding of executable plans.
//!
//! Layer: data plane.
//! - **Owns.** Binding typed plans to schemas, relay handles and shared compiled engine artifacts.
//! - **Depends on.** Decision-layer plans, vocabulary and node-local execution engines.
//! - **Must not know.** Semantic Models, Plexus parsing or placement policy.

use std::cell::Cell;

use error_stack::ResultExt as _;
use nervix_models::{ModelName, parse_duration_text};
#[cfg(test)]
use nervix_models::{ProcessorInputWhere, ProcessorInputs};
use nervix_vm::{AssignmentTypes, FrontendError, FrontendErrorKind, FrontendResult, program::Span};

use super::{branch_key::RelayPartitioning, *};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum WindowDurationSetting {
    Width,
    Step,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum FlushPolicyRequirement {
    Required,
    NotUsed,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub(in crate::runtime) enum PlanningError {
    #[error("processor execution unit {owner:?} is absent from its installed plan")]
    MissingProcessorUnit { owner: NodeUnitRef },
    #[error("WASM processor execution unit {owner:?} has no guest-state generations")]
    MissingWasmUnitGenerations { owner: NodeUnitRef },
    #[error("window processor '{node}' has an invalid {setting:?} duration")]
    InvalidWindowDuration {
        node: ModelName,
        setting: WindowDurationSetting,
    },
    #[error("{kind:?} '{node}' output route '{route}' must declare a flush policy")]
    MissingFlushPolicy {
        kind: ModelKind,
        node: ModelName,
        route: RelayName,
    },
    #[error("{kind:?} '{node}' output route '{route}' has an invalid flush interval")]
    InvalidFlushInterval {
        kind: ModelKind,
        node: ModelName,
        route: RelayName,
    },
    #[error("{kind:?} '{node}' output route '{route}' has an invalid maximum batch size")]
    InvalidFlushMaxBatchSize {
        kind: ModelKind,
        node: ModelName,
        route: RelayName,
    },
    #[error("{kind:?} '{node}' input relay '{relay}' has an invalid collection interval")]
    InvalidCollectInterval {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' input relay '{relay}' has an invalid collection batch size")]
    InvalidCollectMaxBatchSize {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' has an invalid maximum retention time")]
    InvalidMaxTime { kind: ModelKind, node: ModelName },
    #[error("window processor '{node}' must declare an output route")]
    MissingWindowOutput { node: ModelName },
    #[error("window processor '{node}' output route '{route}' has invalid construction")]
    InvalidWindowConstruction { node: ModelName, route: RelayName },
    #[error("window processor '{node}' output route '{route}' could not be compiled")]
    WindowOutputCompilation { node: ModelName, route: RelayName },
    #[error("{kind:?} '{node}' must declare an input relay")]
    MissingInputRelay { kind: ModelKind, node: ModelName },
    #[error("{kind:?} '{node}' input relay '{relay}' has no runtime schema")]
    MissingInputSchema {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("inferencer '{node}' input mappings could not be compiled for relay '{relay}'")]
    InferencerInputCompilation { node: ModelName, relay: RelayName },
    #[error("{kind:?} '{node}' has an invalid branch TTL")]
    InvalidBranchTtl { kind: ModelKind, node: ModelName },
    #[error("{kind:?} '{node}' output route '{route}' has no relay services")]
    MissingRelayServices {
        kind: ModelKind,
        node: ModelName,
        route: RelayName,
    },
    #[error("failed to prepare the bound WASM module for processor '{node}'")]
    PrepareWasmProcessor { node: ModelName },
    #[error("failed to prepare inferencer '{node}'")]
    PrepareInferencer { node: ModelName },
    #[error("{kind:?} '{node}' input relay '{relay}' has no resolved parametrization")]
    MissingInputParametrization {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' output relay '{relay}' has no runtime schema")]
    MissingOutputSchema {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("{kind:?} '{node}' materialized relay '{relay}' has no runtime schema")]
    MissingMaterializedSchema {
        kind: ModelKind,
        node: ModelName,
        relay: RelayName,
    },
    #[error("failed to bind prepared VM programs for {kind:?} '{node}'")]
    ProcessorProgramCompilation { kind: ModelKind, node: ModelName },
}

fn parse_optional_window_duration(
    processor: &ModelName,
    setting: WindowDurationSetting,
    value: Option<&str>,
) -> error_stack::Result<Option<Duration>, PlanningError> {
    let Some(raw) = value else {
        return Ok(None);
    };
    let duration =
        parse_duration_text(raw).change_context_lazy(|| PlanningError::InvalidWindowDuration {
            node: processor.clone(),
            setting,
        })?;
    Ok(Some(duration))
}

pub(in crate::runtime) fn materialize_output(
    kind: ModelKind,
    processor: &ModelName,
    output: &ParametrizedProcessorOutputSpec,
    requirement: FlushPolicyRequirement,
    immediate_minimum: Duration,
) -> error_stack::Result<RelayProcessorOutputTemplate, PlanningError> {
    let flush_policy = match output.flush_policy.as_ref() {
        Some(policy) => Some(parse_branch_flush_policy(
            kind,
            processor,
            &output.relay,
            policy,
            immediate_minimum,
        )?),
        None if requirement == FlushPolicyRequirement::Required => {
            return Err(Report::new(PlanningError::MissingFlushPolicy {
                kind,
                node: processor.clone(),
                route: output.relay.clone(),
            }));
        }
        None => None,
    };
    Ok(RelayProcessorOutputTemplate {
        output_relay: output.relay.clone(),
        construction: output.construction.clone(),
        flush_policy,
        compiled_program: None,
    })
}

fn materialize_outputs(
    kind: ModelKind,
    processor: &ModelName,
    outputs: &ParametrizedProcessorOutputsSpec,
    requirement: FlushPolicyRequirement,
    immediate_minimum: Duration,
) -> error_stack::Result<RelayProcessorOutputsTemplate, PlanningError> {
    let mut routes = Vec::with_capacity(outputs.routes.len());
    for output in &outputs.routes {
        routes.push(materialize_output(
            kind,
            processor,
            output,
            requirement,
            immediate_minimum,
        )?);
    }
    Ok(RelayProcessorOutputsTemplate { routes })
}

pub(in crate::runtime) fn parse_branch_flush_policy(
    kind: ModelKind,
    processor: &ModelName,
    route: &RelayName,
    policy: &FlushPolicy,
    immediate_minimum: Duration,
) -> error_stack::Result<RuntimeFlushPolicy, PlanningError> {
    let FlushPolicy::Each {
        interval,
        max_batch_size,
    } = policy
    else {
        return Ok(RuntimeFlushPolicy::Immediate {
            minimum: immediate_minimum,
        });
    };
    let parsed_interval = parse_duration_text(interval).change_context_lazy(|| {
        PlanningError::InvalidFlushInterval {
            kind,
            node: processor.clone(),
            route: route.clone(),
        }
    })?;
    let parsed_max_batch_size = max_batch_size.parse::<ubyte::ByteUnit>().map_err(|error| {
        Report::new(PlanningError::InvalidFlushMaxBatchSize {
            kind,
            node: processor.clone(),
            route: route.clone(),
        })
        .attach_printable(error)
    })?;
    Ok(RuntimeFlushPolicy::Each {
        interval: parsed_interval,
        max_batch_size: parsed_max_batch_size.as_u64(),
    })
}

pub(in crate::runtime) fn parse_input_collect_policy(
    kind: ModelKind,
    processor: &ModelName,
    relay: &RelayName,
    policy: &nervix_models::InputCollectPolicy,
) -> error_stack::Result<RuntimeInputCollectPolicy, PlanningError> {
    let interval = parse_duration_text(&policy.collect_for).change_context_lazy(|| {
        PlanningError::InvalidCollectInterval {
            kind,
            node: processor.clone(),
            relay: relay.clone(),
        }
    })?;
    let max_batch_size = if let Some(max_batch_size) = policy.max_batch_size.as_deref() {
        let size = max_batch_size.parse::<ubyte::ByteUnit>().map_err(|error| {
            Report::new(PlanningError::InvalidCollectMaxBatchSize {
                kind,
                node: processor.clone(),
                relay: relay.clone(),
            })
            .attach_printable(error)
        })?;
        Some(size.as_u64())
    } else {
        None
    };
    Ok(RuntimeInputCollectPolicy {
        interval,
        max_batch_size,
    })
}

fn parse_max_time(
    kind: ModelKind,
    processor: &ModelName,
    value: &str,
) -> error_stack::Result<Duration, PlanningError> {
    parse_duration_text(value).change_context_lazy(|| PlanningError::InvalidMaxTime {
        kind,
        node: processor.clone(),
    })
}

/// The route keeps its schema for compilation and resolves it during lowering only when an
/// assignment takes its conversion type from that schema.
struct WindowOutputTypes<'a> {
    relay: &'a RelayName,
    schemas: &'a HashMap<RelayName, Arc<CompiledSchema>>,
    resolved: Cell<Option<&'a CompiledSchema>>,
}

impl<'a> WindowOutputTypes<'a> {
    fn resolve(&self) -> error_stack::Result<&'a CompiledSchema, ProcessorCompileError> {
        if let Some(schema) = self.resolved.get() {
            return Ok(schema);
        }
        let schema = CompiledWindowAggregateProgram::output_schema(self.relay, self.schemas)?;
        self.resolved.set(Some(schema));
        Ok(schema)
    }

    fn lower(
        &self,
        node: &ModelName,
        construction: &RouteConstruction,
    ) -> error_stack::Result<WindowAggregateProgram, PlanningError> {
        match lower_window_assignments(construction, self) {
            Ok(program) => Ok(program.inner),
            Err(error) => {
                let node = node.clone();
                let route = self.relay.clone();
                let context = if let Some(ProcessorCompileError::WindowOutputSchema { .. }) =
                    error.downcast_ref::<ProcessorCompileError>()
                {
                    PlanningError::WindowOutputCompilation { node, route }
                } else {
                    PlanningError::InvalidWindowConstruction { node, route }
                };
                Err(error.change_context(context))
            }
        }
    }
}

impl AssignmentTypes for WindowOutputTypes<'_> {
    fn field_type(&self, field: &FieldName, span: Span) -> FrontendResult<arrow_schema::DataType> {
        let schema = self.resolve().change_context_lazy(|| FrontendError {
            span,
            kind: FrontendErrorKind::DeclaredTypeUnavailable {
                field: field.clone(),
            },
        })?;
        schema.field_type(field, span)
    }
}

fn materialize_nodes(
    nodes: &[ParametrizedProcessorSpec],
    relay_schemas: &HashMap<RelayName, Arc<CompiledSchema>>,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
    immediate_minimum: Duration,
) -> error_stack::Result<Vec<RelayProcessorTemplate>, PlanningError> {
    let mut out = Vec::new();
    for node in nodes {
        let mut input_collect_policies = HashMap::with_capacity(node.input_collect_policies.len());
        for (relay, policy) in &node.input_collect_policies {
            let parsed = parse_input_collect_policy(node.kind, &node.processor, relay, policy)?;
            input_collect_policies.insert(relay.clone(), parsed);
        }
        out.push(RelayProcessorTemplate {
            kind: node.kind,
            processor: node.processor.clone(),
            input_relays: node.input_relays.clone(),
            input_collect_policies,
            from_where: node.from_where.clone(),
            compiled_from_where: HashMap::default(),
            filter_where: node.filter_where.clone(),
            compiled_filter_where: HashMap::default(),
            materialized_state: node.materialized_state.clone(),
            operation: match &node.operation {
                ParametrizedProcessorOperationSpec::Deduplicator {
                    output_routes,
                    deduplicate_on,
                    max_time,
                } => RelayProcessorOperationTemplate::Deduplicator {
                    output_routes: materialize_outputs(
                        node.kind,
                        &node.processor,
                        output_routes,
                        FlushPolicyRequirement::Required,
                        immediate_minimum,
                    )?,
                    deduplicate_on: deduplicate_on.clone(),
                    max_time: parse_max_time(node.kind, &node.processor, max_time)?,
                    compiled_key_program: None,
                },
                ParametrizedProcessorOperationSpec::WindowProcessor {
                    output_routes,
                    width,
                    step,
                    state_limit,
                } => {
                    if output_routes.outputs().next().is_none() {
                        return Err(Report::new(PlanningError::MissingWindowOutput {
                            node: node.processor.clone(),
                        }));
                    }
                    // Lower each written route's construction into its own aggregate program.
                    // Written route order is the order every later step counts in.
                    struct LoweredWindowRoute<'a> {
                        output: WindowOutputTypes<'a>,
                        aggregate: WindowAggregateProgram,
                    }
                    let mut route_aggregates = Vec::with_capacity(output_routes.routes.len());
                    for output in output_routes.outputs() {
                        let types = WindowOutputTypes {
                            relay: &output.relay,
                            schemas: relay_schemas,
                            resolved: Cell::new(None),
                        };
                        let aggregate = types.lower(&node.processor, &output.construction)?;
                        route_aggregates.push(LoweredWindowRoute {
                            output: types,
                            aggregate,
                        });
                    }

                    // Compile the routes in that same order. Each route's demands land in the
                    // shared accumulator plan after the demands of every route written before it,
                    // so a route's offset is the number of demands those routes already claimed.
                    let mut compiled_aggregates = Vec::with_capacity(route_aggregates.len());
                    let mut demand_offset = 0;
                    for route in &route_aggregates {
                        let compilation_failure = || PlanningError::WindowOutputCompilation {
                            node: node.processor.clone(),
                            route: route.output.relay.clone(),
                        };
                        let output_schema = route
                            .output
                            .resolve()
                            .change_context_lazy(compilation_failure)?;
                        let compiled = CompiledWindowAggregateProgram::compile_for_output(
                            &route.aggregate,
                            &node.input_relays,
                            route.output.relay,
                            output_schema,
                            relay_schemas,
                            udfs,
                            nervix_vm::CompileOptions {
                                settings: vm_settings,
                                window_message_width: width.fixed_message_width(),
                                ..nervix_vm::CompileOptions::default()
                            },
                        )
                        .change_context_lazy(compilation_failure)?;
                        compiled_aggregates.push(compiled.with_demand_offset(demand_offset));
                        demand_offset += route.aggregate.demands().len();
                    }

                    // Every input relay shares the schema each route above compiled against. A
                    // restored branch reads the rows its open window retains under it.
                    let input_relay = node.input_relays.first().verified(
                        "each route compiled above read the processor's first input relay",
                    );
                    let input_schema = relay_schemas.get(input_relay).verified(
                        "each route compiled above read the schema of the first input relay",
                    );

                    // The shared accumulator plan the branch-local window state is built from,
                    // whose demands follow the same written route order as the offsets above.
                    let aggregate = WindowAggregateProgram::combine_route_programs(
                        route_aggregates.iter().map(|route| &route.aggregate),
                    );

                    // Compilation is done, so the compiled programs now own the assignments and
                    // the materialized routes keep only their relay, flush, and error contracts.
                    let mut materialized_outputs = materialize_outputs(
                        node.kind,
                        &node.processor,
                        output_routes,
                        FlushPolicyRequirement::NotUsed,
                        immediate_minimum,
                    )?;
                    for output in &mut materialized_outputs.routes {
                        output.construction.assignments.clear();
                    }

                    let width_messages = width.messages.map(|messages| messages.arch_into());
                    let step_messages = step.messages.map(|messages| messages.arch_into());
                    let width_duration = parse_optional_window_duration(
                        &node.processor,
                        WindowDurationSetting::Width,
                        width.duration.as_deref(),
                    )?;
                    let step_duration = parse_optional_window_duration(
                        &node.processor,
                        WindowDurationSetting::Step,
                        step.duration.as_deref(),
                    )?;
                    let sketch_layout = match (width_duration, step_duration) {
                        (Some(width), Some(step))
                            if aggregate
                                .demands()
                                .iter()
                                .any(|demand| demand.sketch.is_some()) =>
                        {
                            WindowPaneLayout::for_width_and_step(width, step)
                        }
                        _ => None,
                    };
                    let max_state_bytes = match state_limit {
                        nervix_models::WindowStateLimit::Unbounded => None,
                        nervix_models::WindowStateLimit::MaxBytes(bytes) => Some(*bytes),
                    };
                    let plan = WindowAccumulatorPlan::new(
                        compiled_aggregates.iter().map(|compiled| &compiled.route),
                        sketch_layout,
                        max_state_bytes,
                    );

                    RelayProcessorOperationTemplate::WindowProcessor {
                        output_routes: materialized_outputs,
                        input_schema: input_schema.clone(),
                        width_messages,
                        step_messages,
                        width_duration,
                        step_duration,
                        aggregate,
                        plan,
                        compiled_aggregates,
                    }
                }
                ParametrizedProcessorOperationSpec::Reorderer {
                    output_routes,
                    order_by,
                    max_time,
                } => {
                    // Every input relay has this schema, so the rows a branch holds and the copy
                    // it keeps of them do.
                    let input_relay = node.input_relays.first().ok_or_else(|| {
                        Report::new(PlanningError::MissingInputRelay {
                            kind: node.kind,
                            node: node.processor.clone(),
                        })
                    })?;
                    let input_schema = relay_schemas.get(input_relay).ok_or_else(|| {
                        Report::new(PlanningError::MissingInputSchema {
                            kind: node.kind,
                            node: node.processor.clone(),
                            relay: input_relay.clone(),
                        })
                    })?;
                    RelayProcessorOperationTemplate::Reorderer {
                        output_routes: materialize_outputs(
                            node.kind,
                            &node.processor,
                            output_routes,
                            FlushPolicyRequirement::Required,
                            immediate_minimum,
                        )?,
                        order_by: order_by.clone(),
                        held_schemas: Arc::new(HeldRowSchemas::new(input_schema.clone(), order_by)),
                        max_time: parse_max_time(node.kind, &node.processor, max_time)?,
                        compiled_program: None,
                    }
                }
                ParametrizedProcessorOperationSpec::Correlator {
                    output_routes,
                    left_relays,
                    right_relays,
                    correlate_by,
                    match_policy,
                    max_time,
                    timeout_policy,
                } => RelayProcessorOperationTemplate::Correlator {
                    output_routes: materialize_outputs(
                        node.kind,
                        &node.processor,
                        output_routes,
                        FlushPolicyRequirement::Required,
                        immediate_minimum,
                    )?,
                    left_relays: left_relays.clone(),
                    right_relays: right_relays.clone(),
                    correlate_by: correlate_by.clone(),
                    match_policy: *match_policy,
                    max_time: parse_max_time(node.kind, &node.processor, max_time)?,
                    timeout_policy: timeout_policy.clone(),
                    compiled_key_programs: None,
                    compiled_output_programs: (0..output_routes.routes.len())
                        .map(|_| None)
                        .collect(),
                    state_layout: None,
                },
                ParametrizedProcessorOperationSpec::Junction { output_routes } => {
                    RelayProcessorOperationTemplate::Junction {
                        output_routes: materialize_outputs(
                            node.kind,
                            &node.processor,
                            output_routes,
                            FlushPolicyRequirement::Required,
                            immediate_minimum,
                        )?,
                    }
                }
                ParametrizedProcessorOperationSpec::Inferencer {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    working_memory,
                    inputs,
                    state,
                    output_schema,
                    mode,
                } => {
                    let Some(input_relay) = node.input_relays.first() else {
                        return Err(Report::new(PlanningError::MissingInputRelay {
                            kind: node.kind,
                            node: node.processor.clone(),
                        }));
                    };
                    let Some(input_schema) = relay_schemas.get(input_relay) else {
                        return Err(Report::new(PlanningError::MissingInputSchema {
                            kind: node.kind,
                            node: node.processor.clone(),
                            relay: input_relay.clone(),
                        }));
                    };
                    let compiled_input_program = CompiledInferencerInputProgram::compile(
                        &node.processor,
                        inputs,
                        input_schema,
                        udfs,
                        vm_settings,
                    )
                    .change_context_lazy(|| {
                        PlanningError::InferencerInputCompilation {
                            node: node.processor.clone(),
                            relay: input_relay.clone(),
                        }
                    })?;
                    RelayProcessorOperationTemplate::Inferencer {
                        output_routes: materialize_outputs(
                            node.kind,
                            &node.processor,
                            output_routes,
                            FlushPolicyRequirement::Required,
                            immediate_minimum,
                        )?,
                        resource: resource.clone(),
                        resource_version: *resource_version,
                        file: file.clone(),
                        inputs: inputs.clone(),
                        output_schema: output_schema.clone(),
                        mode: *mode,
                        working_memory: *working_memory,
                        state: state.clone(),
                        compiled_input_program: Box::new(compiled_input_program),
                        prepared: None,
                    }
                }
                ParametrizedProcessorOperationSpec::WasmProcessor {
                    output_routes,
                    resource,
                    resource_version,
                    file,
                    limits,
                    rejected_state_policy,
                } => RelayProcessorOperationTemplate::WasmProcessor {
                    output_routes: materialize_outputs(
                        node.kind,
                        &node.processor,
                        output_routes,
                        FlushPolicyRequirement::NotUsed,
                        immediate_minimum,
                    )?,
                    resource: resource.clone(),
                    resource_version: *resource_version,
                    file: file.clone(),
                    limits: *limits,
                    rejected_state_policy: *rejected_state_policy,
                    compiled: None,
                },
            },
        });
    }
    Ok(out)
}

fn parse_branch_ttl_setting(
    ttl: Option<&str>,
    kind: ModelKind,
    identifier: &ModelName,
) -> error_stack::Result<Option<Duration>, PlanningError> {
    let Some(ttl) = ttl else {
        return Ok(None);
    };
    let duration =
        parse_duration_text(ttl).change_context_lazy(|| PlanningError::InvalidBranchTtl {
            kind,
            node: identifier.clone(),
        })?;
    Ok(Some(duration))
}

fn resolve_branch_relay_templates(
    kind: ModelKind,
    node: &ModelName,
    branch_relay_ids: HashSet<RelayName>,
    relay_services: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
) -> error_stack::Result<HashMap<RelayName, RelayProcessorRelayTemplate>, PlanningError> {
    let mut templates = HashMap::with_capacity(branch_relay_ids.len());
    for relay in branch_relay_ids {
        let Some(services) = relay_services.get(&relay).cloned() else {
            return Err(Report::new(PlanningError::MissingRelayServices {
                kind,
                node: node.clone(),
                route: relay,
            }));
        };
        templates.insert(relay, RelayProcessorRelayTemplate { services });
    }
    Ok(templates)
}

/// The template of the parametrized entrypoint one planned route of the ingestor or reingestor `kind`
/// `identifier` feeds, bound to the services of the relay its records publish through.
pub(in crate::runtime) fn materialize_ingestor_route_template(
    kind: ModelKind,
    identifier: &ModelName,
    unit: Unit,
    route: &PlannedEntryRoute,
    relay_services: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
    immediate_minimum: Duration,
) -> error_stack::Result<IngestorRouteTemplate, PlanningError> {
    let Some(services) = relay_services.get(&route.relay).cloned() else {
        return Err(Report::new(PlanningError::MissingRelayServices {
            kind,
            node: identifier.clone(),
            route: route.relay.clone(),
        }));
    };
    let mut relays = HashMap::default();
    relays.insert(
        route.relay.clone(),
        RelayProcessorRelayTemplate { services },
    );
    let flush_policy = parse_branch_flush_policy(
        kind,
        identifier,
        &route.relay,
        &route.flush_policy,
        immediate_minimum,
    )?;
    let mut branch = BranchTemplate {
        revision: ProcessorPlanRevision::new(),
        owner: NodeUnitRef::new(NodeRef::new(kind, identifier), unit),
        root_relay: route.relay.clone(),
        parametrizer: None,
        branch_ttl: None,
        branch_max_branches: None,
        relays,
        processors: HashMap::default(),
        wasm_state_reset: None,
        partition_transition: None,
    };
    if let Some(retention) = route.parametrization.retention() {
        branch.parametrizer = Some(retention.parametrizer.clone());
        branch.branch_ttl = Some(retention.ttl);
    }
    Ok(IngestorRouteTemplate {
        branch,
        ack_boundary: route.ack_boundary,
        flush_policy,
    })
}

/// Resolved local execution capacities used while materializing one processor template.
#[derive(Clone, Copy)]
pub(in crate::runtime) struct ProcessorTemplateSettings {
    pub vm: nervix_vm::VmSettings,
    pub immediate_flush_minimum: Duration,
}

/// The most branches `unit` of the processor `spec` describes keeps: its partition's share of its
/// parametrizer's `MAX BRANCHES` under the count that schedules it, current or, while keys move,
/// previous. An unparametrized processor keeps no branch limit.
fn processor_unit_branch_share(
    spec: &ParametrizedProcessorNodeSpec,
    node: &ExecutionNode,
    unit: Unit,
) -> Option<NonZeroUsize> {
    let policy = spec.branch_policy.as_ref()?;
    let current = RelayPartitioning::of(node.resolved_parametrization.as_ref());
    let previous = node
        .partition_transition
        .as_ref()
        .map(|transition| RelayPartitioning::of_partitions(transition.previous));
    current.unit_branch_share(previous, policy.max_branches, unit)
}

/// The unit a processor's branch template is materialized for: the unit, the revision of the state
/// it keeps, and the most branches it holds, its partition's share of the parametrizer's
/// `MAX BRANCHES`.
pub(in crate::runtime) struct ProcessorUnitBinding<'a> {
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) revision: &'a ProcessorUnitRevision,
    pub(in crate::runtime) branch_share: Option<NonZeroUsize>,
}

pub(in crate::runtime) fn materialize_processor_instance_template(
    node: &ParametrizedProcessorNodeSpec,
    binding: ProcessorUnitBinding<'_>,
    relay_schemas: &HashMap<RelayName, Arc<CompiledSchema>>,
    relay_services: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
    udfs: Option<&UdfExecutor>,
    settings: ProcessorTemplateSettings,
) -> error_stack::Result<BranchTemplate, PlanningError> {
    let spec = &node.spec;
    let Some(root_relay) = spec.input_relays.first().cloned() else {
        return Err(Report::new(PlanningError::MissingInputRelay {
            kind: spec.kind,
            node: spec.processor.clone(),
        }));
    };
    let relays = resolve_branch_relay_templates(
        spec.kind,
        &spec.processor,
        spec.output_relays(),
        relay_services,
    )?;
    let template = materialize_nodes(
        std::slice::from_ref(spec),
        relay_schemas,
        udfs,
        settings.vm,
        settings.immediate_flush_minimum,
    )?
    .pop()
    .verified("materialize_nodes answers one template per spec and this call passes one spec");
    let mut processors = HashMap::default();
    processors.insert(spec.processor.clone(), template);
    let branch_policy = node.branch_policy.as_ref();
    Ok(BranchTemplate {
        revision: ProcessorPlanRevision::new(),
        owner: NodeUnitRef::new(
            NodeRef::new(spec.kind, RelayName::from(&spec.processor)),
            binding.unit,
        ),
        root_relay,
        parametrizer: branch_policy.map(|policy| policy.parametrizer.clone()),
        branch_ttl: parse_branch_ttl_setting(
            branch_policy.map(|policy| policy.ttl.as_str()),
            spec.kind,
            &spec.processor,
        )?,
        branch_max_branches: binding.branch_share,
        relays,
        processors,
        wasm_state_reset: binding.revision.reset().cloned(),
        partition_transition: None,
    })
}

/// Materializes, binds and prepares the branch template of `node` as a published plan revision
/// does, with immediate routes due at once, for owner tests and benchmarks that drive one concrete
/// branch without a schedule.
#[cfg(any(test, feature = "benchmarks"))]
pub(in crate::runtime) async fn bound_test_template(
    runtime: &Runtime,
    node: &ParametrizedProcessorNodeSpec,
    relay_schemas: &HashMap<RelayName, Arc<CompiledSchema>>,
    relay_services: &HashMap<RelayName, Arc<RelayBoundaryServices>>,
) -> error_stack::Result<BranchTemplate, PlanningError> {
    let mut template = materialize_processor_instance_template(
        node,
        ProcessorUnitBinding {
            unit: Unit::SINGLE,
            revision: &ProcessorUnitRevision::Stateless,
            // The one unit of a parametrizer of one partition keeps the whole maximum.
            branch_share: node
                .branch_policy
                .as_ref()
                .map(|policy| addressable_count(policy.max_branches)),
        },
        relay_schemas,
        relay_services,
        None,
        ProcessorTemplateSettings {
            vm: runtime.inner.vm_settings,
            immediate_flush_minimum: Duration::ZERO,
        },
    )?;
    // The fixture graph declares every relay unparametrized.
    let mut relay_parametrizations = HashMap::default();
    for relay in relay_schemas.keys() {
        relay_parametrizations.insert(relay.clone(), ResolvedParametrization::Unparametrized);
    }
    bind_processor_template_programs(
        &mut template,
        relay_schemas,
        &relay_parametrizations,
        &HashMap::default(),
        &HashMap::default(),
        None,
        runtime.inner.vm_settings,
    )?;
    template
        .prepare_inferencers(runtime.executor(), None, runtime.inner.vm_settings)
        .await?;
    Ok(template)
}

fn bind_processor_template_programs(
    template: &mut BranchTemplate,
    relay_schemas: &HashMap<RelayName, Arc<CompiledSchema>>,
    relay_parametrizations: &HashMap<RelayName, ResolvedParametrization>,
    materialized_stream_specs: &HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    lookups: &HashMap<LookupName, Arc<LookupRuntime>>,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
) -> error_stack::Result<(), PlanningError> {
    for processor in template.processors.values_mut() {
        let compilation_error = || PlanningError::ProcessorProgramCompilation {
            kind: processor.kind,
            node: processor.processor.clone(),
        };
        let primary_input = processor.input_relays.first().ok_or_else(|| {
            Report::new(PlanningError::MissingInputRelay {
                kind: processor.kind,
                node: processor.processor.clone(),
            })
        })?;
        let primary_schema = relay_schemas.get(primary_input).ok_or_else(|| {
            Report::new(PlanningError::MissingInputSchema {
                kind: processor.kind,
                node: processor.processor.clone(),
                relay: primary_input.clone(),
            })
        })?;
        let primary_parametrization =
            relay_parametrizations.get(primary_input).ok_or_else(|| {
                Report::new(PlanningError::MissingInputParametrization {
                    kind: processor.kind,
                    node: processor.processor.clone(),
                    relay: primary_input.clone(),
                })
            })?;

        processor.compiled_from_where.clear();
        processor.compiled_filter_where.clear();
        for input_relay in &processor.input_relays {
            let input_schema = relay_schemas.get(input_relay).ok_or_else(|| {
                Report::new(PlanningError::MissingInputSchema {
                    kind: processor.kind,
                    node: processor.processor.clone(),
                    relay: input_relay.clone(),
                })
            })?;
            let input_parametrization =
                relay_parametrizations.get(input_relay).ok_or_else(|| {
                    Report::new(PlanningError::MissingInputParametrization {
                        kind: processor.kind,
                        node: processor.processor.clone(),
                        relay: input_relay.clone(),
                    })
                })?;
            let source_scope = match &processor.operation {
                RelayProcessorOperationTemplate::Correlator {
                    left_relays,
                    right_relays,
                    ..
                } if left_relays.contains(input_relay) => RuntimeFilterScope::Source {
                    namespace: "left",
                    allow_header_reads: false,
                    allow_metadata: false,
                },
                RelayProcessorOperationTemplate::Correlator { right_relays, .. }
                    if right_relays.contains(input_relay) =>
                {
                    RuntimeFilterScope::Source {
                        namespace: "right",
                        allow_header_reads: false,
                        allow_metadata: false,
                    }
                }
                _ => RuntimeFilterScope::Source {
                    namespace: "input",
                    allow_header_reads: false,
                    allow_metadata: false,
                },
            };
            let context = || RuntimeVmCompileContext {
                settings: vm_settings,
                available_materialized_streams: materialized_stream_specs,
                available_lookups: lookups,
                current_parametrization: input_parametrization,
                udfs,
            };
            if let Some(expression) = processor.from_where.get(input_relay)
                && let Some(program) = compile_scoped_filter_program(
                    &processor.processor,
                    Some(expression),
                    RuntimeVmSchema {
                        schema: input_schema.arrow_schema(),
                        sensitivity: input_schema.vm_sensitivity(),
                    },
                    MessageErrorOperation::SourceWhere,
                    context(),
                    source_scope,
                )
                .change_context_lazy(compilation_error)?
            {
                processor
                    .compiled_from_where
                    .insert(input_relay.clone(), program);
            }
            if let Some(expression) = processor.filter_where.as_ref()
                && let Some(program) = compile_scoped_filter_program(
                    &processor.processor,
                    Some(expression),
                    RuntimeVmSchema {
                        schema: input_schema.arrow_schema(),
                        sensitivity: input_schema.vm_sensitivity(),
                    },
                    MessageErrorOperation::FilterWhere,
                    context(),
                    RuntimeFilterScope::Source {
                        namespace: "input",
                        allow_header_reads: false,
                        allow_metadata: false,
                    },
                )
                .change_context_lazy(compilation_error)?
            {
                processor
                    .compiled_filter_where
                    .insert(input_relay.clone(), program);
            }
        }

        let output_context = || RuntimeVmCompileContext {
            settings: vm_settings,
            available_materialized_streams: materialized_stream_specs,
            available_lookups: lookups,
            current_parametrization: primary_parametrization,
            udfs,
        };
        match &mut processor.operation {
            RelayProcessorOperationTemplate::Deduplicator {
                output_routes,
                deduplicate_on,
                compiled_key_program,
                ..
            } => {
                *compiled_key_program = Some(
                    compile_deduplicator_key_program(
                        &processor.processor,
                        deduplicate_on,
                        primary_schema,
                        udfs,
                        vm_settings,
                    )
                    .change_context_lazy(compilation_error)?,
                );
                bind_transforming_output_programs(
                    TransformingOutputProgramBinding {
                        kind: processor.kind,
                        processor: &processor.processor,
                        input_relays: &processor.input_relays,
                        input_schema: primary_schema,
                        relay_schemas,
                        generated_input_sensitivity: None,
                    },
                    output_routes,
                    output_context,
                    None,
                )?;
            }
            RelayProcessorOperationTemplate::Reorderer {
                output_routes,
                order_by,
                compiled_program,
                ..
            } => {
                *compiled_program = Some(
                    compile_reorderer_program(
                        &processor.processor,
                        order_by,
                        primary_schema,
                        udfs,
                        vm_settings,
                    )
                    .change_context_lazy(compilation_error)?,
                );
                bind_transforming_output_programs(
                    TransformingOutputProgramBinding {
                        kind: processor.kind,
                        processor: &processor.processor,
                        input_relays: &processor.input_relays,
                        input_schema: primary_schema,
                        relay_schemas,
                        generated_input_sensitivity: None,
                    },
                    output_routes,
                    output_context,
                    None,
                )?;
            }
            RelayProcessorOperationTemplate::Junction { output_routes } => {
                bind_transforming_output_programs(
                    TransformingOutputProgramBinding {
                        kind: processor.kind,
                        processor: &processor.processor,
                        input_relays: &processor.input_relays,
                        input_schema: primary_schema,
                        relay_schemas,
                        generated_input_sensitivity: None,
                    },
                    output_routes,
                    output_context,
                    None,
                )?;
            }
            RelayProcessorOperationTemplate::WindowProcessor { output_routes, .. } => {
                for output in &mut output_routes.routes {
                    let output_schema =
                        relay_schemas.get(&output.output_relay).ok_or_else(|| {
                            Report::new(PlanningError::MissingOutputSchema {
                                kind: processor.kind,
                                node: processor.processor.clone(),
                                relay: output.output_relay.clone(),
                            })
                        })?;
                    output.compiled_program = compile_finalized_output_filter_program(
                        &processor.processor,
                        output.construction.where_clause.as_ref(),
                        output_schema.arrow_schema(),
                        output_schema.vm_sensitivity(),
                        output_context(),
                    )
                    .change_context_lazy(compilation_error)?;
                }
            }
            RelayProcessorOperationTemplate::Inferencer {
                output_routes,
                inputs,
                output_schema,
                state,
                ..
            } => {
                let tensors = InferencerFilterMapTensors { output_schema };
                let source_sensitivity = primary_schema.vm_sensitivity();
                // A model output derives from every value the model reads, a carried state field
                // declared sensitive included.
                let sensitive = state
                    .iter()
                    .flat_map(|state| &state.bindings)
                    .any(|binding| binding.sensitive)
                    || inputs.iter().any(|input| {
                        expression_reads_sensitive_source(&input.expression, &source_sensitivity)
                    });
                let generated_sensitivity = nervix_vm::SchemaSensitivity::from_sensitive_fields(
                    output_schema
                        .iter()
                        .filter(|_| sensitive)
                        .map(|port| port.tensor.clone()),
                );
                bind_transforming_output_programs(
                    TransformingOutputProgramBinding {
                        kind: processor.kind,
                        processor: &processor.processor,
                        input_relays: &processor.input_relays,
                        input_schema: primary_schema,
                        relay_schemas,
                        generated_input_sensitivity: Some(&generated_sensitivity),
                    },
                    output_routes,
                    output_context,
                    Some(tensors),
                )?;
            }
            RelayProcessorOperationTemplate::WasmProcessor { output_routes, .. } => {
                for output in &mut output_routes.routes {
                    let output_schema =
                        relay_schemas.get(&output.output_relay).ok_or_else(|| {
                            Report::new(PlanningError::MissingOutputSchema {
                                kind: processor.kind,
                                node: processor.processor.clone(),
                                relay: output.output_relay.clone(),
                            })
                        })?;
                    output.compiled_program = compile_wasm_output_filter_map_program(
                        &processor.processor,
                        &output.construction,
                        output_schema.arrow_schema(),
                        output_schema.vm_sensitivity(),
                        output_context(),
                    )
                    .change_context_lazy(compilation_error)?;
                }
            }
            RelayProcessorOperationTemplate::Correlator {
                output_routes,
                left_relays,
                right_relays,
                correlate_by,
                compiled_key_programs,
                compiled_output_programs,
                state_layout,
                ..
            } => {
                let left_relay = left_relays.first().ok_or_else(|| {
                    Report::new(PlanningError::MissingInputRelay {
                        kind: processor.kind,
                        node: processor.processor.clone(),
                    })
                })?;
                let right_relay = right_relays.first().ok_or_else(|| {
                    Report::new(PlanningError::MissingInputRelay {
                        kind: processor.kind,
                        node: processor.processor.clone(),
                    })
                })?;
                let left_schema = relay_schemas.get(left_relay).ok_or_else(|| {
                    Report::new(PlanningError::MissingInputSchema {
                        kind: processor.kind,
                        node: processor.processor.clone(),
                        relay: left_relay.clone(),
                    })
                })?;
                let right_schema = relay_schemas.get(right_relay).ok_or_else(|| {
                    Report::new(PlanningError::MissingInputSchema {
                        kind: processor.kind,
                        node: processor.processor.clone(),
                        relay: right_relay.clone(),
                    })
                })?;
                *compiled_key_programs = Some(
                    compile_correlator_key_programs(
                        &processor.processor,
                        correlate_by,
                        left_schema,
                        right_schema,
                        udfs,
                        vm_settings,
                    )
                    .change_context_lazy(compilation_error)?,
                );
                let mut observed = Vec::with_capacity(processor.materialized_state.len());
                for dependency in &processor.materialized_state {
                    let spec = materialized_stream_specs
                        .get(&dependency.relay)
                        .ok_or_else(|| {
                            Report::new(PlanningError::MissingMaterializedSchema {
                                kind: processor.kind,
                                node: processor.processor.clone(),
                                relay: dependency.relay.clone(),
                            })
                        })?;
                    observed.push(ObservedRelay {
                        relay: &dependency.relay,
                        schema: &spec.schema,
                    });
                }
                *state_layout = Some(Arc::new(CorrelatorStateLayout::new(
                    left_schema,
                    right_schema,
                    &compile_schema(correlate_by.schema.as_ref()),
                    observed,
                )));
                compiled_output_programs.clear();
                for output in &output_routes.routes {
                    let output_schema =
                        relay_schemas.get(&output.output_relay).ok_or_else(|| {
                            Report::new(PlanningError::MissingOutputSchema {
                                kind: processor.kind,
                                node: processor.processor.clone(),
                                relay: output.output_relay.clone(),
                            })
                        })?;
                    let program = CorrelatorOutputCompileContext {
                        processor: &processor.processor,
                        left_schema: left_schema.arrow_schema(),
                        left_sensitivity: left_schema.vm_sensitivity(),
                        right_schema: right_schema.arrow_schema(),
                        right_sensitivity: right_schema.vm_sensitivity(),
                        output_relay: &output.output_relay,
                        output_schema: output_schema.arrow_schema(),
                        output_sensitivity: output_schema.vm_sensitivity(),
                        construction: &output.construction,
                        runtime: output_context(),
                    }
                    .compile()
                    .change_context_lazy(compilation_error)?;
                    compiled_output_programs.push(Some(program));
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct TransformingOutputProgramBinding<'a> {
    kind: ModelKind,
    processor: &'a ModelName,
    input_relays: &'a [RelayName],
    input_schema: &'a CompiledSchema,
    relay_schemas: &'a HashMap<RelayName, Arc<CompiledSchema>>,
    generated_input_sensitivity: Option<&'a nervix_vm::SchemaSensitivity>,
}

fn bind_transforming_output_programs<'a>(
    binding: TransformingOutputProgramBinding<'_>,
    outputs: &mut RelayProcessorOutputsTemplate,
    context: impl Fn() -> RuntimeVmCompileContext<'a>,
    inferencer_tensors: Option<InferencerFilterMapTensors<'_>>,
) -> error_stack::Result<(), PlanningError> {
    for output in &mut outputs.routes {
        let output_schema = binding
            .relay_schemas
            .get(&output.output_relay)
            .ok_or_else(|| {
                Report::new(PlanningError::MissingOutputSchema {
                    kind: binding.kind,
                    node: binding.processor.clone(),
                    relay: output.output_relay.clone(),
                })
            })?;
        let carrier_schema = match inferencer_tensors {
            Some(tensors) => tensors.output_arrow_schema(),
            None => binding.input_schema.arrow_schema(),
        };
        output.compiled_program = compile_processor_output_filter_map_program(
            binding.processor,
            binding.input_relays,
            &output.output_relay,
            &output.construction,
            RuntimeVmSchemaPair {
                input: carrier_schema,
                input_sensitivity: binding
                    .generated_input_sensitivity
                    .cloned()
                    .unwrap_or_else(|| binding.input_schema.vm_sensitivity()),
                output: output_schema.arrow_schema(),
                output_sensitivity: output_schema.vm_sensitivity(),
            },
            inferencer_tensors,
            context(),
        )
        .change_context_lazy(|| PlanningError::ProcessorProgramCompilation {
            kind: binding.kind,
            node: binding.processor.clone(),
        })?;
    }
    Ok(())
}

/// Inputs required to bind one complete node-local processor-plan revision.
pub(in crate::runtime) struct ProcessorPlanBindingContext<'a> {
    pub runtime: &'a Runtime,
    pub domain: &'a DomainName,
    /// The same node identity used to select inputs, or an unplaced execution.
    pub local_node_id: Option<&'a ClusterNodeName>,
    pub relay_schemas: &'a HashMap<RelayName, Arc<CompiledSchema>>,
    pub relay_services: &'a HashMap<RelayName, Arc<RelayBoundaryServices>>,
    pub relay_parametrizations: &'a HashMap<RelayName, ResolvedParametrization>,
    pub materialized_stream_specs: &'a HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    pub lookups: &'a HashMap<LookupName, Arc<LookupRuntime>>,
    pub udfs: Option<&'a UdfExecutor>,
    pub nodes: &'a indexmap::IndexMap<NodeRef, ExecutionNode>,
    pub unit: Option<Unit>,
    pub previous: &'a HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>,
}

/// The plans a node has published for some of its processors.
///
/// A change replaces the units of a processor one at a time. Until it has replaced the last one,
/// the node has plans of the new definition beside plans of the one that ends. The table they come
/// from has another order in every process, and that order must not decide what the node prepares.
struct EarlierPlans<'a> {
    by_processor: HashMap<NodeRef, Vec<&'a StdArc<PublishedProcessorPlan>>>,
}

impl<'a> EarlierPlans<'a> {
    /// The plans among `published` of the processors that `specs` define.
    fn of(
        specs: &[Arc<ParametrizedProcessorNodeSpec>],
        published: &'a HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>,
    ) -> Self {
        let mut by_processor = HashMap::with_capacity(specs.len());
        for spec in specs {
            let processor = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
            by_processor.insert(processor, Vec::new());
        }
        for (owner, plan) in published {
            if let Some(plans) = by_processor.get_mut(&owner.node) {
                plans.push(plan);
            }
        }
        Self { by_processor }
    }

    /// The first plan of `processor`, in the order of the units, that was prepared for the
    /// definition `spec`. Its unit may be one that the processor no longer has.
    fn prepared_for(
        &mut self,
        processor: &NodeRef,
        spec: &ParametrizedProcessorNodeSpec,
    ) -> Option<&'a StdArc<PublishedProcessorPlan>> {
        let plans = self.by_processor.get_mut(processor)?;
        plans.sort_unstable_by_key(|plan| plan.template.owner.unit);
        plans
            .iter()
            .copied()
            .find(|plan| spec.reuses_prepared_revision(Some(&plan.source)))
    }
}

/// Binds the node-local artifacts for every locally installed processor before their complete map
/// is published. An unchanged specification reuses the exact published allocation, including all
/// prepared VM and WASM artifacts it owns. The units of a processor share what was prepared for
/// their definition, so a node prepares a definition once, also when it binds each unit by a call
/// of its own.
pub(in crate::runtime) async fn bind_published_processor_plans(
    specs: &[Arc<ParametrizedProcessorNodeSpec>],
    context: ProcessorPlanBindingContext<'_>,
) -> error_stack::Result<HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>, PlanningError> {
    let ProcessorPlanBindingContext {
        runtime,
        domain,
        local_node_id,
        relay_schemas,
        relay_services,
        relay_parametrizations,
        materialized_stream_specs,
        lookups,
        udfs,
        nodes,
        unit: selected_unit,
        previous,
    } = context;
    let mut earlier = None;
    let mut plans = HashMap::with_capacity(specs.len());
    for spec in specs {
        nervix_primitives::task::consume_budget().await;
        let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
        let node = nodes.get(&identity).verified(
            "processor definitions and node placements come from the same execution revision",
        );
        let mut prepared = None;
        for unit in node.units.keys().copied() {
            nervix_primitives::task::consume_budget().await;
            if selected_unit.is_some_and(|selected| selected != unit)
                || !Runtime::scheduled_unit_executes_locally(node, unit, local_node_id)
            {
                continue;
            }
            let owner = NodeUnitRef::new(identity.clone(), unit);
            let unit_revision = ProcessorUnitRevision::of(node, unit)?;
            let partition_transition = partition_claims::UnitPartitionTransition::of(node, unit);
            let branch_share = processor_unit_branch_share(spec, node, unit);
            let own = match previous.get(&owner) {
                Some(published) if spec.reuses_prepared_revision(Some(&published.source)) => {
                    Some(published)
                }
                _ => None,
            };
            if let Some(published) = own
                && published.unit_revision == unit_revision
                && published.template.partition_transition == partition_transition
                && published.template.branch_max_branches == branch_share
            {
                plans.insert(owner, published.clone());
                continue;
            }
            if prepared.is_none() {
                prepared = match own {
                    Some(published) => Some(published.clone()),
                    None => {
                        let earlier =
                            earlier.get_or_insert_with(|| EarlierPlans::of(specs, previous));
                        earlier.prepared_for(&identity, spec).cloned()
                    }
                };
            }
            let template = if let Some(programs) = &prepared {
                let mut template = programs.template.as_ref().clone();
                template.owner = owner.clone();
                template.revision = ProcessorPlanRevision::new();
                template.wasm_state_reset = unit_revision.reset().cloned();
                template.partition_transition = partition_transition;
                template.branch_max_branches = branch_share;
                template
            } else {
                let mut template = materialize_processor_instance_template(
                    spec,
                    ProcessorUnitBinding {
                        unit,
                        revision: &unit_revision,
                        branch_share,
                    },
                    relay_schemas,
                    relay_services,
                    udfs,
                    ProcessorTemplateSettings {
                        vm: runtime.inner.vm_settings,
                        immediate_flush_minimum: runtime
                            .data_plane_settings()
                            .immediate_flush_minimum(),
                    },
                )?;
                bind_processor_template_programs(
                    &mut template,
                    relay_schemas,
                    relay_parametrizations,
                    materialized_stream_specs,
                    lookups,
                    udfs,
                    runtime.inner.vm_settings,
                )?;
                // Later units and revisions reuse what is prepared here. It counts for the unit it
                // was prepared for first, so once for the graph node.
                let preparing = DomainNodeUnitRef::new(identity.in_domain(domain), unit);
                template
                    .prepare_inferencers(
                        &runtime.executor_for_unit(&preparing),
                        udfs,
                        runtime.inner.vm_settings,
                    )
                    .await?;
                template
                    .prepare_wasm_processors(runtime, domain)
                    .await
                    .change_context_lazy(|| PlanningError::PrepareWasmProcessor {
                        node: spec.spec.processor.clone(),
                    })?;
                template.partition_transition = partition_transition;
                template
            };
            let published = StdArc::new(PublishedProcessorPlan {
                source: spec.clone(),
                unit_revision,
                template: StdArc::new(template),
            });
            prepared = Some(published.clone());
            plans.insert(owner, published);
        }
    }
    Ok(plans)
}

#[cfg(test)]
#[path = "planning_tests.rs"]
mod tests;
