//! Pure processor planning from validated Models into typed execution specifications.
//!
//! Layer: decisions.
//!
//! - **Owns.** Processor topology, branch policy and ordered route decisions derived from a
//!   validated schedule.
//! - **Depends on.** Vocabulary Models and the guarantees established by registry validation.
//! - **Must not know.** Runtime tasks, Arrow batches, relay services or node-local resources.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::num::NonZeroU64;

use ahash::{HashMap, HashSet};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy,
    CreateParametrizer, ErrorPolicies, FlushPolicy, GeneralErrorPolicy, InferencerExecutionMode,
    InferencerTensorDeclaration, InferencerTensorMapping, MessageErrorPolicy, Model, ModelKind,
    ModelName, NodeRef, ParametrizerName, ProcessorInputWhere, ProcessorInputs,
    ProcessorOutput as ModelProcessorOutput, ProcessorOutputs as ModelProcessorOutputs, RelayName,
    ResolvedParametrization, ResourceName, ScheduledNodes, SchemaFingerprint, WindowBound,
};
use nervix_primitives::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParametrizedProcessorNodeSpec {
    pub(crate) spec: ParametrizedProcessorSpec,
    pub(crate) parametrizer: Option<ParametrizerName>,
    pub(crate) branch_ttl: Option<String>,
    pub(crate) branch_max_branches: Option<NonZeroU64>,
    pub(crate) binding: ProcessorPlanBinding,
}

/// Schedule residue that changes lowering even when the semantic processor Model is equal.
/// Model-only test planning carries no residue; every installed schedule supplies both values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ProcessorPlanBinding {
    schema_fingerprint: Option<SchemaFingerprint>,
    resolved_parametrization: Option<ResolvedParametrization>,
}

impl ParametrizedProcessorNodeSpec {
    /// Whether an already prepared plan represents this exact installed node revision.
    pub(crate) fn reuses_prepared_revision(
        &self,
        previous: Option<&ParametrizedProcessorNodeSpec>,
    ) -> bool {
        previous == Some(self)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParametrizedNodeSpecs {
    pub(crate) processors: Vec<Arc<ParametrizedProcessorNodeSpec>>,
}

impl ParametrizedNodeSpecs {
    pub(crate) fn processor(
        &self,
        kind: ModelKind,
        identifier: &ModelName,
    ) -> Option<&Arc<ParametrizedProcessorNodeSpec>> {
        self.processors
            .iter()
            .find(|node| node.spec.kind == kind && &node.spec.processor == identifier)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParametrizedProcessorSpec {
    pub(crate) kind: ModelKind,
    pub(crate) processor: ModelName,
    pub(crate) input_relays: Vec<RelayName>,
    pub(crate) input_collect_policies: HashMap<RelayName, nervix_models::InputCollectPolicy>,
    pub(crate) mode: AckMode,
    pub(crate) error_policies: ErrorPolicies,
    pub(crate) from_where: HashMap<RelayName, nervix_models::Expression>,
    pub(crate) filter_where: Option<nervix_models::Expression>,
    pub(crate) materialized_state: Vec<nervix_models::MaterializedStateDependency>,
    pub(crate) operation: ParametrizedProcessorOperationSpec,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ParametrizedProcessorOperationSpec {
    Deduplicator {
        output_routes: ParametrizedProcessorOutputsSpec,
        deduplicate_on: Vec<nervix_models::Expression>,
        max_time: String,
    },
    WindowProcessor {
        output_routes: ParametrizedProcessorOutputsSpec,
        width: WindowBound,
        step: WindowBound,
        state_limit: nervix_models::WindowStateLimit,
    },
    Reorderer {
        output_routes: ParametrizedProcessorOutputsSpec,
        order_by: Vec<nervix_models::Expression>,
        max_time: String,
    },
    Correlator {
        output_routes: ParametrizedProcessorOutputsSpec,
        left_relays: Vec<RelayName>,
        right_relays: Vec<RelayName>,
        correlate_where: nervix_models::Expression,
        match_policy: CorrelatorMatchPolicy,
        max_time: String,
        timeout_policy: CorrelationTimeoutPolicy,
    },
    Junction {
        output_routes: ParametrizedProcessorOutputsSpec,
    },
    Inferencer {
        output_routes: ParametrizedProcessorOutputsSpec,
        resource: ResourceName,
        resource_version: u64,
        file: String,
        /// What every branch's session keeps of a model run's working memory, as the inferencer
        /// states it.
        working_memory: nervix_models::InferencerWorkingMemory,
        inputs: Vec<InferencerTensorMapping>,
        state: Option<InferencerStatePlan>,
        output_schema: Vec<InferencerTensorDeclaration>,
        /// One message at a time, or one call per group of messages when the tensors declare
        /// `BATCH`, as validation derived it from the tensor declarations.
        mode: InferencerExecutionMode,
    },
    WasmProcessor {
        output_routes: ParametrizedProcessorOutputsSpec,
        resource: ResourceName,
        resource_version: u64,
        file: String,
        limits: nervix_models::WasmProcessorLimits,
        rejected_state_policy: nervix_models::WasmRejectedStatePolicy,
    },
}

/// A validated fixed state port pair. Initial expressions are materialized during node binding.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct InferencerStatePortPlan {
    pub(crate) input: String,
    pub(crate) output: String,
    pub(crate) schema: nervix_models::InferencerTensorSchema,
    pub(crate) elements: usize,
    pub(crate) initial: nervix_models::InferencerStateInitial,
}

/// The static state footprint and ordered port pairs of one concrete inferencer branch.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct InferencerStatePlan {
    pub(crate) bindings: Vec<InferencerStatePortPlan>,
    pub(crate) bytes_per_branch: u64,
}

impl InferencerStatePlan {
    pub(crate) fn snapshot_bytes(
        &self,
    ) -> error_stack::Result<u64, crate::inferencer_state_snapshot::SnapshotError> {
        crate::inferencer_state_snapshot::footprint(self.bindings.iter().map(|binding| {
            (
                u64::try_from(binding.schema.dimensions.len())
                    .verified("a fixed tensor rank fits u64"),
                u64::try_from(binding.elements).verified("a fixed tensor count fits u64"),
            )
        }))
    }

    /// Read the declared footprint without cloning INITIAL expressions or constructing a plan.
    pub(crate) fn bytes_from_validated(bindings: &[nervix_models::InferencerStateBinding]) -> u64 {
        let mut bytes_per_branch = 0u64;
        for binding in bindings {
            let (_, bytes) = Self::port_layout(&binding.schema);
            bytes_per_branch = bytes_per_branch
                .checked_add(bytes)
                .verified("registry state validation checked the combined branch state byte count");
        }
        bytes_per_branch
    }

    fn port_layout(schema: &nervix_models::InferencerTensorSchema) -> (usize, u64) {
        let elements = schema
            .fixed_element_count()
            .verified("registry state validation proved every fixed tensor element count fits");
        let bytes = u64::try_from(elements)
            .verified("the supported native usize widths fit in u64")
            .checked_mul(
                u64::try_from(std::mem::size_of::<f32>()).assured("the size of f32 fits in u64"),
            )
            .verified("registry state validation checked the tensor byte count");
        (elements, bytes)
    }

    fn from_validated(bindings: &[nervix_models::InferencerStateBinding]) -> Option<Self> {
        if bindings.is_empty() {
            return None;
        }
        let mut bytes_per_branch = 0u64;
        let bindings = bindings
            .iter()
            .map(|binding| {
                let (elements, bytes) = Self::port_layout(&binding.schema);
                bytes_per_branch = bytes_per_branch.checked_add(bytes).verified(
                    "registry state validation checked the combined branch state byte count",
                );
                InferencerStatePortPlan {
                    input: binding.input.clone(),
                    output: binding.output.clone(),
                    schema: binding.schema.clone(),
                    elements,
                    initial: binding.initial.clone(),
                }
            })
            .collect();
        Some(Self {
            bindings,
            bytes_per_branch,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParametrizedProcessorOutputsSpec {
    pub(crate) routes: Vec<ParametrizedProcessorOutputSpec>,
}

impl ParametrizedProcessorOutputsSpec {
    pub(crate) fn outputs(&self) -> impl Iterator<Item = &ParametrizedProcessorOutputSpec> {
        self.routes.iter()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParametrizedProcessorOutputSpec {
    pub(crate) relay: RelayName,
    pub(crate) construction: nervix_models::RouteConstruction,
    pub(crate) flush_policy: Option<FlushPolicy>,
    pub(crate) message_error_policy: MessageErrorPolicy,
}

impl ParametrizedProcessorSpec {
    pub(crate) fn output_relays(&self) -> HashSet<RelayName> {
        let mut relays = HashSet::default();
        match &self.operation {
            ParametrizedProcessorOperationSpec::Deduplicator { output_routes, .. }
            | ParametrizedProcessorOperationSpec::Reorderer { output_routes, .. }
            | ParametrizedProcessorOperationSpec::WindowProcessor { output_routes, .. }
            | ParametrizedProcessorOperationSpec::Junction { output_routes, .. }
            | ParametrizedProcessorOperationSpec::Inferencer { output_routes, .. }
            | ParametrizedProcessorOperationSpec::WasmProcessor { output_routes, .. } => {
                relays.extend(output_routes.outputs().map(|output| output.relay.clone()));
            }
            ParametrizedProcessorOperationSpec::Correlator {
                output_routes,
                timeout_policy,
                ..
            } => {
                relays.extend(output_routes.outputs().map(|output| output.relay.clone()));
                if let CorrelationTimeoutAction::SendTo { relay } = &timeout_policy.left {
                    relays.insert(relay.clone());
                }
                if let CorrelationTimeoutAction::SendTo { relay } = &timeout_policy.right {
                    relays.insert(relay.clone());
                }
            }
        }
        relays
    }

    pub(crate) fn relay_ids(&self) -> HashSet<RelayName> {
        let mut relays = self.output_relays();
        relays.extend(self.input_relays.iter().cloned());
        relays
    }
}

/// Every branch one set of validated Models declares, keyed by its name.
fn branch_declarations<'a>(
    models: impl Iterator<Item = &'a Model>,
) -> HashMap<ParametrizerName, CreateParametrizer> {
    let mut parametrizers = HashMap::default();
    for model in models {
        if let Model::Parametrizer(parametrizer) = model {
            parametrizers.insert(parametrizer.name.clone(), parametrizer.clone());
        }
    }
    parametrizers
}

fn internal_processor_error_policies(general: GeneralErrorPolicy) -> ErrorPolicies {
    ErrorPolicies {
        message: MessageErrorPolicy::Log,
        general,
    }
}

fn parametrized_output(output: &ModelProcessorOutput) -> ParametrizedProcessorOutputSpec {
    ParametrizedProcessorOutputSpec {
        relay: output.relay.clone(),
        construction: output.construction.clone(),
        flush_policy: output.flush_policy.clone(),
        message_error_policy: output.message_error_policy.clone(),
    }
}

fn parametrized_outputs(outputs: &ModelProcessorOutputs) -> ParametrizedProcessorOutputsSpec {
    ParametrizedProcessorOutputsSpec {
        routes: outputs.routes.iter().map(parametrized_output).collect(),
    }
}

pub(crate) fn processor_input_where_by_relay(
    from_where: &[ProcessorInputWhere],
) -> HashMap<RelayName, nervix_models::Expression> {
    from_where
        .iter()
        .map(|source_filter| {
            (
                source_filter.relay.clone(),
                source_filter.where_clause.clone(),
            )
        })
        .collect()
}

fn processor_input_where_by_inputs(
    inputs: &ProcessorInputs,
) -> HashMap<RelayName, nervix_models::Expression> {
    processor_input_where_by_relay(inputs.where_clauses())
}

fn processor_input_collect_policies(
    inputs: &ProcessorInputs,
) -> HashMap<RelayName, nervix_models::InputCollectPolicy> {
    let Some(policy) = inputs.collect_policy.as_ref() else {
        return HashMap::default();
    };
    inputs
        .relays()
        .iter()
        .cloned()
        .map(|relay| (relay, policy.clone()))
        .collect()
}

struct BranchPolicy {
    parametrizer: Option<ParametrizerName>,
    ttl: Option<String>,
    max_branches: Option<NonZeroU64>,
}

fn branch_policy(
    parametrizer_ref: Option<&ParametrizerName>,
    branches: &HashMap<ParametrizerName, CreateParametrizer>,
) -> BranchPolicy {
    let Some(branch_ref) = parametrizer_ref else {
        return BranchPolicy {
            parametrizer: None,
            ttl: None,
            max_branches: None,
        };
    };
    let branch = branches.get(branch_ref).verified(
        "the registry resolved every branch reference before the schedule reached planning",
    );
    BranchPolicy {
        parametrizer: Some(branch_ref.clone()),
        ttl: Some(branch.ttl.clone()),
        max_branches: branch
            .eviction
            .as_ref()
            .map(|eviction| eviction.max_branches()),
    }
}

fn processor_node_spec(
    spec: ParametrizedProcessorSpec,
    parametrized_by: &nervix_models::NodeParametrization,
    branches: &HashMap<ParametrizerName, CreateParametrizer>,
) -> ParametrizedProcessorNodeSpec {
    let policy = branch_policy(parametrized_by.parametrizer(), branches);
    ParametrizedProcessorNodeSpec {
        spec,
        parametrizer: policy.parametrizer,
        branch_ttl: policy.ttl,
        branch_max_branches: policy.max_branches,
        binding: ProcessorPlanBinding::default(),
    }
}

/// One validated model the planner turns into node specs, named as it was registered.
pub(crate) struct PlannedModel {
    pub(crate) kind: ModelKind,
    pub(crate) identifier: ModelName,
    pub(crate) model: Model,
}

pub(crate) fn parametrized_node_specs_from_scheduled_nodes(
    nodes: &ScheduledNodes,
) -> ParametrizedNodeSpecs {
    let mut specs = parametrized_node_specs_from_models(nodes.values().map(|node| PlannedModel {
        kind: node.kind(),
        identifier: node.identifier.clone(),
        model: (*node.config).clone(),
    }));
    for processor in &mut specs.processors {
        let processor = Arc::make_mut(processor);
        let identity = NodeRef::new(processor.spec.kind, processor.spec.processor.clone());
        let scheduled = nodes.get(&identity).verified(
            "the processor specification came from this same validated scheduled-node map",
        );
        processor.binding = ProcessorPlanBinding {
            schema_fingerprint: Some(scheduled.schema_fingerprint),
            resolved_parametrization: scheduled.resolved_parametrization.clone(),
        };
    }
    specs
}

pub(crate) fn parametrized_node_specs_from_models(
    nodes: impl Iterator<Item = PlannedModel>,
) -> ParametrizedNodeSpecs {
    let nodes = nodes.collect::<Vec<_>>();
    let branches = branch_declarations(nodes.iter().map(|planned| &planned.model));
    let mut processors = Vec::new();

    for PlannedModel {
        kind,
        identifier,
        model,
    } in nodes
    {
        match &model {
            Model::Deduplicator(deduplicator) => {
                if deduplicator.from.first().is_none() {
                    continue;
                }
                let spec = ParametrizedProcessorSpec {
                    kind,
                    processor: identifier,
                    input_relays: deduplicator.from.relays().to_vec(),
                    input_collect_policies: processor_input_collect_policies(&deduplicator.from),
                    mode: deduplicator.mode,
                    error_policies: internal_processor_error_policies(GeneralErrorPolicy::Log),
                    from_where: processor_input_where_by_inputs(&deduplicator.from),
                    filter_where: deduplicator.filter_where.clone(),
                    materialized_state: deduplicator.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Deduplicator {
                        output_routes: parametrized_outputs(&deduplicator.output_routes),
                        deduplicate_on: deduplicator.deduplicate_on.clone(),
                        max_time: deduplicator.max_time.clone(),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &deduplicator.parametrized_by,
                    &branches,
                ));
            }
            Model::Reorderer(reorderer) => {
                if reorderer.from.first().is_none() {
                    continue;
                }
                let spec = ParametrizedProcessorSpec {
                    kind,
                    processor: identifier,
                    input_relays: reorderer.from.relays().to_vec(),
                    input_collect_policies: processor_input_collect_policies(&reorderer.from),
                    mode: reorderer.mode,
                    error_policies: internal_processor_error_policies(GeneralErrorPolicy::Log),
                    from_where: processor_input_where_by_inputs(&reorderer.from),
                    filter_where: reorderer.filter_where.clone(),
                    materialized_state: reorderer.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Reorderer {
                        output_routes: parametrized_outputs(&reorderer.output_routes),
                        order_by: reorderer.order_by.clone(),
                        max_time: reorderer.max_time.clone(),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &reorderer.parametrized_by,
                    &branches,
                ));
            }
            Model::Correlator(correlator) => {
                let mut input_relays = Vec::with_capacity(
                    correlator.left.relays().len() + correlator.right.relays().len(),
                );
                input_relays.extend(correlator.left.relays().iter().cloned());
                input_relays.extend(correlator.right.relays().iter().cloned());
                let mut from_where = processor_input_where_by_inputs(&correlator.left);
                from_where.extend(processor_input_where_by_inputs(&correlator.right));
                let mut input_collect_policies = processor_input_collect_policies(&correlator.left);
                input_collect_policies.extend(processor_input_collect_policies(&correlator.right));
                let spec = ParametrizedProcessorSpec {
                    kind,
                    processor: identifier,
                    input_relays,
                    input_collect_policies,
                    mode: correlator.mode,
                    error_policies: internal_processor_error_policies(GeneralErrorPolicy::Log),
                    from_where,
                    filter_where: correlator.filter_where.clone(),
                    materialized_state: correlator.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Correlator {
                        output_routes: parametrized_outputs(&correlator.output_routes),
                        left_relays: correlator.left.relays().to_vec(),
                        right_relays: correlator.right.relays().to_vec(),
                        correlate_where: correlator.correlate_where.clone(),
                        match_policy: correlator.match_policy,
                        max_time: correlator.max_time.clone(),
                        timeout_policy: correlator.timeout_policy.clone(),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &correlator.parametrized_by,
                    &branches,
                ));
            }
            Model::WindowProcessor(window_processor) => {
                if window_processor.from.first().is_none() {
                    continue;
                }
                let spec = ParametrizedProcessorSpec {
                    kind,
                    processor: identifier,
                    input_relays: window_processor.from.relays().to_vec(),
                    input_collect_policies: processor_input_collect_policies(
                        &window_processor.from,
                    ),
                    mode: window_processor.mode,
                    error_policies: internal_processor_error_policies(GeneralErrorPolicy::Log),
                    from_where: processor_input_where_by_inputs(&window_processor.from),
                    filter_where: window_processor.filter_where.clone(),
                    materialized_state: window_processor.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::WindowProcessor {
                        output_routes: parametrized_outputs(&window_processor.output_routes),
                        width: window_processor.width.clone(),
                        step: window_processor.step.clone(),
                        state_limit: window_processor.state_limit,
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &window_processor.parametrized_by,
                    &branches,
                ));
            }
            Model::Junction(junction) => {
                if junction.from.first().is_none() {
                    continue;
                }
                let spec = ParametrizedProcessorSpec {
                    kind,
                    processor: identifier,
                    input_relays: junction.from.relays().to_vec(),
                    input_collect_policies: processor_input_collect_policies(&junction.from),
                    mode: junction.mode,
                    error_policies: internal_processor_error_policies(GeneralErrorPolicy::Log),
                    from_where: processor_input_where_by_inputs(&junction.from),
                    filter_where: junction.filter_where.clone(),
                    materialized_state: junction.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Junction {
                        output_routes: parametrized_outputs(&junction.output_routes),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &junction.parametrized_by,
                    &branches,
                ));
            }
            Model::Inferencer(inferencer) => {
                if inferencer.from.first().is_none() {
                    continue;
                }
                let spec = ParametrizedProcessorSpec {
                    kind,
                    processor: identifier,
                    input_relays: inferencer.from.relays().to_vec(),
                    input_collect_policies: processor_input_collect_policies(&inferencer.from),
                    mode: inferencer.mode,
                    error_policies: internal_processor_error_policies(GeneralErrorPolicy::Log),
                    from_where: processor_input_where_by_inputs(&inferencer.from),
                    filter_where: inferencer.filter_where.clone(),
                    materialized_state: inferencer.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Inferencer {
                        output_routes: parametrized_outputs(&inferencer.output_routes),
                        resource: inferencer.resource.clone(),
                        resource_version: inferencer.resource_version,
                        file: inferencer.file.clone(),
                        working_memory: inferencer.working_memory,
                        inputs: inferencer.inputs.clone(),
                        state: InferencerStatePlan::from_validated(&inferencer.state),
                        output_schema: inferencer.output_schema.clone(),
                        mode: inferencer.execution_mode().verified(
                            "registry validation refuses an inferencer whose tensors derive no \
                             execution mode",
                        ),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &inferencer.parametrized_by,
                    &branches,
                ));
            }
            Model::WasmProcessor(processor) => {
                if processor.from.first().is_none() {
                    continue;
                }
                let spec = ParametrizedProcessorSpec {
                    kind,
                    processor: identifier,
                    input_relays: processor.from.relays().to_vec(),
                    input_collect_policies: processor_input_collect_policies(&processor.from),
                    mode: processor.mode,
                    error_policies: internal_processor_error_policies(
                        processor.global_error_policy.clone(),
                    ),
                    from_where: processor_input_where_by_inputs(&processor.from),
                    filter_where: processor.filter_where.clone(),
                    materialized_state: processor.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::WasmProcessor {
                        output_routes: parametrized_outputs(&processor.output_routes),
                        resource: processor.resource.clone(),
                        resource_version: processor.resource_version,
                        file: processor.file.clone(),
                        limits: processor.limits,
                        rejected_state_policy: processor.rejected_state_policy,
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &processor.parametrized_by,
                    &branches,
                ));
            }
            _ => {}
        }
    }

    processors.sort_by(|left, right| left.spec.processor.cmp(&right.spec.processor));

    ParametrizedNodeSpecs {
        processors: processors.into_iter().map(Arc::new).collect(),
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        CreateJunction, CreateSchema, NodeParametrization, ParametrizerEviction, ParseAsType,
        ProcessorOutput, ProcessorOutputs, ScheduledNode, SchemaField,
    };

    use super::*;

    fn named<N>(raw: &str) -> N
    where
        N: for<'a> TryFrom<&'a str>,
        for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
    {
        N::try_from(raw).assured("the test uses valid model names")
    }

    fn scheduled_junction(schema_byte: u8, input: &str, branch_ttl: &str) -> ScheduledNodes {
        let parametrizer_name = named::<ParametrizerName>("by_tenant");
        let branch_schema = CreateSchema {
            labels: Default::default(),
            name: named("tenant_key"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        };
        let parametrizer = ScheduledNode::new(
            Model::Parametrizer(CreateParametrizer {
                labels: Default::default(),
                name: parametrizer_name.clone(),
                schema: branch_schema.name.clone(),
                ttl: branch_ttl.to_string(),
                partitions: nervix_models::ParametrizerPartitions::ONE,
                eviction: Some(ParametrizerEviction::Lru {
                    max_branches: NonZeroU64::new(8)
                        .assured("the fixture's branch capacity is a nonzero literal"),
                }),
            }),
            SchemaFingerprint::from_digest([schema_byte; 32]),
        );
        let junction = ScheduledNode::new(
            Model::Junction(CreateJunction {
                labels: Default::default(),
                name: named("route_events"),
                from: ProcessorInputs::single(named(input)),
                output_routes: ProcessorOutputs::new(vec![
                    ProcessorOutput::with_flush_policy(
                        named("primary_events"),
                        FlushPolicy::Immediate,
                    ),
                    ProcessorOutput::with_flush_policy(
                        named("audit_events"),
                        FlushPolicy::Immediate,
                    ),
                ]),
                parametrized_by: NodeParametrization::parametrized_by(parametrizer_name.clone()),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
            }),
            SchemaFingerprint::from_digest([schema_byte; 32]),
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            parametrizer_name,
            branch_schema,
            nervix_models::ResolvedParametrizerPartitions::ONE,
        )));
        [parametrizer, junction]
            .into_iter()
            .map(|node| (node.identity(), node))
            .collect()
    }

    #[test]
    fn scheduled_planner_preserves_topology_schema_and_branch_policy() {
        let nodes = scheduled_junction(7, "incoming", "5m");
        let specs = parametrized_node_specs_from_scheduled_nodes(&nodes);
        let plan = specs
            .processor(ModelKind::Junction, &named("route_events"))
            .assured("the scheduled junction produces a processor plan by construction");

        assert_eq!(plan.spec.input_relays, vec![named("incoming")]);
        let ParametrizedProcessorOperationSpec::Junction { output_routes } = &plan.spec.operation
        else {
            panic!("the planned node should remain a junction");
        };
        assert_eq!(
            output_routes
                .routes
                .iter()
                .map(|route| route.relay.clone())
                .collect::<Vec<_>>(),
            vec![named("primary_events"), named("audit_events")]
        );
        assert_eq!(plan.parametrizer.as_ref(), Some(&named("by_tenant")));
        assert_eq!(plan.branch_ttl.as_deref(), Some("5m"));
        assert_eq!(plan.branch_max_branches, NonZeroU64::new(8));
        assert_eq!(
            plan.binding.schema_fingerprint,
            Some(SchemaFingerprint::from_digest([7; 32]))
        );
        assert!(matches!(
            plan.binding.resolved_parametrization,
            Some(ResolvedParametrization::Parametrized { .. })
        ));
    }

    #[test]
    fn prepared_revision_reuse_requires_equal_topology_schema_and_branch_decisions() {
        let current =
            parametrized_node_specs_from_scheduled_nodes(&scheduled_junction(1, "incoming", "5m"));
        let current = current
            .processor(ModelKind::Junction, &named("route_events"))
            .assured("the fixture contains the current junction plan");

        let unchanged =
            parametrized_node_specs_from_scheduled_nodes(&scheduled_junction(1, "incoming", "5m"));
        let changed_topology =
            parametrized_node_specs_from_scheduled_nodes(&scheduled_junction(1, "alternate", "5m"));
        let changed_schema =
            parametrized_node_specs_from_scheduled_nodes(&scheduled_junction(2, "incoming", "5m"));
        let changed_branch =
            parametrized_node_specs_from_scheduled_nodes(&scheduled_junction(1, "incoming", "10m"));

        assert!(
            unchanged
                .processor(ModelKind::Junction, &named("route_events"))
                .assured("the fixture contains the unchanged junction plan")
                .reuses_prepared_revision(Some(current))
        );
        for changed in [&changed_topology, &changed_schema, &changed_branch] {
            assert!(
                !changed
                    .processor(ModelKind::Junction, &named("route_events"))
                    .assured("each fixture contains a changed junction plan")
                    .reuses_prepared_revision(Some(current))
            );
        }
        assert!(!current.reuses_prepared_revision(None));
    }

    #[test]
    fn unit_generations_leave_the_processor_program_definition_unchanged() {
        let nodes = crate::registry::test_fixtures::unplaced_schedule(vec![
            crate::registry::test_fixtures::wasm_processor("filter", "incoming", "outgoing"),
        ]);
        let mut changed = nodes.clone();
        changed
            .values_mut()
            .find(|node| node.kind() == ModelKind::WasmProcessor)
            .assured("the fixture contains a WASM processor")
            .begin_wasm_state_generation();

        let current = parametrized_node_specs_from_scheduled_nodes(&nodes);
        let current = current
            .processor(ModelKind::WasmProcessor, &named("filter"))
            .assured("the scheduled WASM processor has a plan");
        let changed = parametrized_node_specs_from_scheduled_nodes(&changed);
        let changed = changed
            .processor(ModelKind::WasmProcessor, &named("filter"))
            .assured("the changed WASM processor has a plan");

        assert!(changed.reuses_prepared_revision(Some(current)));
    }
}
