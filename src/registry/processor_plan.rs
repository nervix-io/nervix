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

use std::{collections::BTreeMap, num::NonZeroU64};

use ahash::{HashMap, HashSet};
use arch_into::ArchInto as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckMode, CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy,
    CreateInferencer, CreateParametrizer, FieldName, FlushPolicy, InferencerExecutionMode,
    InferencerTensorDeclaration, LimitedResource, Model, ModelKind, ModelName, NodeRef,
    ParametrizerName, ProcessorInputWhere, ProcessorInputs, ProcessorKey,
    ProcessorOutput as ModelProcessorOutput, ProcessorOutputs as ModelProcessorOutputs, RelayName,
    ResolvedParametrization, ResourceName, ScheduledNodes, SchemaDefinition, SchemaFingerprint,
    SchemaName, WindowBound, WindowStateLimit,
};
use nervix_primitives::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParametrizedProcessorNodeSpec {
    pub(crate) spec: ParametrizedProcessorSpec,
    pub(crate) branch_policy: Option<BranchPolicy>,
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

    pub(crate) fn changed_deduplicator_keys<'a>(
        &'a self,
        candidate: &'a Self,
    ) -> impl Iterator<Item = &'a ModelName> {
        self.processors.iter().filter_map(move |node| {
            let ParametrizedProcessorOperationSpec::Deduplicator { deduplicate_on, .. } =
                &node.spec.operation
            else {
                return None;
            };
            let after = candidate.processor(ModelKind::Deduplicator, &node.spec.processor)?;
            let ParametrizedProcessorOperationSpec::Deduplicator {
                deduplicate_on: changed,
                ..
            } = &after.spec.operation
            else {
                return None;
            };
            (deduplicate_on != changed).then_some(&node.spec.processor)
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParametrizedProcessorSpec {
    pub(crate) kind: ModelKind,
    pub(crate) processor: ModelName,
    pub(crate) input_relays: Vec<RelayName>,
    pub(crate) input_collect_policies: HashMap<RelayName, nervix_models::InputCollectPolicy>,
    pub(crate) mode: AckMode,
    pub(crate) from_where: HashMap<RelayName, nervix_models::Expression>,
    pub(crate) filter_where: Option<nervix_models::Expression>,
    pub(crate) materialized_state: Vec<nervix_models::MaterializedStateDependency>,
    pub(crate) operation: ParametrizedProcessorOperationSpec,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ParametrizedProcessorOperationSpec {
    Deduplicator {
        output_routes: ParametrizedProcessorOutputsSpec,
        deduplicate_on: ProcessorKeyPlan,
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
        order_by: ProcessorKeyPlan,
        max_time: String,
    },
    Correlator {
        output_routes: ParametrizedProcessorOutputsSpec,
        left_relays: Vec<RelayName>,
        right_relays: Vec<RelayName>,
        correlate_by: CorrelationKeyPlan,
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
        /// The model inputs the VM evaluates for every message, in written order; a model input
        /// that reads a state field whole is a port of `state`.
        inputs: Vec<InferencerMessageInputPlan>,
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

impl ParametrizedProcessorOperationSpec {
    /// The most one running copy of the processor may take of each resource its statement limits.
    /// These are the limits the copy enforces, so a figure held against one tells how close the
    /// copy is to refusing a row or ending a guest.
    pub(crate) fn memory_limits(&self) -> BTreeMap<LimitedResource, u64> {
        let mut limits = BTreeMap::new();
        match self {
            Self::WindowProcessor { state_limit, .. } => match state_limit {
                WindowStateLimit::MaxBytes(bytes) => {
                    limits.insert(LimitedResource::WindowState, bytes.get());
                }
                WindowStateLimit::Unbounded => {}
            },
            Self::Inferencer { state, .. } => {
                if let Some(state) = state {
                    limits.insert(LimitedResource::CarriedState, state.bytes_per_branch);
                }
            }
            Self::WasmProcessor {
                limits: declared, ..
            } => {
                limits.insert(
                    LimitedResource::GuestMemory,
                    declared.max_memory_bytes.get(),
                );
                // Without an element the guest has no table to take memory for.
                if declared.max_table_elements > 0 {
                    let slot: u64 = nervix_wasm::TABLE_SLOT_BYTES.arch_into();
                    let tables = nervix_primitives::expect_lint!(
                        nervix::clamped_arithmetic,
                        "the statement may allow more elements than any address space holds, and \
                         such a limit is one no guest can reach",
                        declared.max_table_elements.saturating_mul(slot)
                    );
                    limits.insert(LimitedResource::GuestTables, tables);
                }
            }
            // No statement limits what these keep.
            Self::Deduplicator { .. }
            | Self::Reorderer { .. }
            | Self::Correlator { .. }
            | Self::Junction { .. } => {}
        }
        limits
    }
}

/// One model input the VM evaluates for every admitted message.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct InferencerMessageInputPlan {
    pub(crate) tensor: String,
    pub(crate) schema: nervix_models::InferencerTensorSchema,
    pub(crate) expression: nervix_models::Expression,
}

/// A processor's key construction with its resolved schema definition and no entity labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProcessorKeyPlan {
    pub(crate) declaration: ProcessorKey,
    pub(crate) schema: Arc<SchemaDefinition>,
}

/// A correlator's key, the construction of each side and their shared schema's resolved definition,
/// with no entity labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CorrelationKeyPlan {
    pub(crate) declaration: nervix_models::CorrelationKey,
    pub(crate) schema: Arc<SchemaDefinition>,
}

impl CorrelationKeyPlan {
    /// The key `side` constructs, as a processor key plan of the shared schema.
    pub(crate) fn side(&self, side: nervix_models::CorrelatorSide) -> ProcessorKeyPlan {
        ProcessorKeyPlan {
            declaration: self.declaration.side_key(side),
            schema: self.schema.clone(),
        }
    }
}

/// One validated state field: the model input that reads it whole, the model output `SAVE` takes
/// its next value from, its fixed tensor and its `INITIALIZE` value. Initial expressions are
/// materialized during node binding.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct InferencerStatePortPlan {
    pub(crate) field: FieldName,
    /// Whether the state schema declares the field sensitive.
    pub(crate) sensitive: bool,
    pub(crate) input: String,
    pub(crate) output: String,
    pub(crate) schema: nervix_models::InferencerTensorSchema,
    pub(crate) elements: usize,
    pub(crate) initial: nervix_models::InferencerStateInitial,
}

/// The static state footprint and the fields of one concrete inferencer branch, in the state
/// schema's field order.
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

    /// Read the declared footprint without cloning INITIALIZE expressions or constructing a plan.
    /// Validation proved every `SAVE` output carries exactly its field's tensor.
    pub(crate) fn bytes_from_validated(
        state: Option<&nervix_models::InferencerStateDeclaration>,
    ) -> u64 {
        let mut bytes_per_branch = 0u64;
        for save in state.iter().flat_map(|state| &state.save) {
            let (_, bytes) = Self::port_layout(&save.output.schema);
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

    /// The plan of `inferencer`'s validated state, its fields in the declared order of the state
    /// schema among `schemas`: registry validation proved every field is initialized, saved and
    /// read exactly once at exactly its tensor type.
    fn from_validated(
        inferencer: &CreateInferencer,
        schemas: &HashMap<SchemaName, Arc<SchemaDefinition>>,
    ) -> Option<Self> {
        let state = inferencer.state.as_ref()?;
        let schema = schemas
            .get(&state.schema)
            .verified("registry validation requires the state schema an inferencer names");
        let saves = state
            .save
            .iter()
            .map(|save| (&save.field, save))
            .collect::<HashMap<_, _>>();
        let initials = state
            .initialize
            .iter()
            .map(|entry| (&entry.field, entry))
            .collect::<HashMap<_, _>>();
        let readers = inferencer
            .inputs
            .iter()
            .filter_map(|input| input.state_field().map(|field| (field, input)))
            .collect::<HashMap<_, _>>();
        let mut bytes_per_branch = 0u64;
        let bindings = schema
            .fields
            .iter()
            .map(|field| {
                let save = saves
                    .get(&field.name)
                    .verified("registry validation proved SAVE sets every state field");
                let initial = initials
                    .get(&field.name)
                    .verified("registry validation proved INITIALIZE sets every state field");
                let input = readers
                    .get(&field.name)
                    .verified("registry validation proved one model input reads every state field");
                let (elements, bytes) = Self::port_layout(&save.output.schema);
                bytes_per_branch = bytes_per_branch.checked_add(bytes).verified(
                    "registry state validation checked the combined branch state byte count",
                );
                InferencerStatePortPlan {
                    field: field.name.clone(),
                    sensitive: field.sensitive,
                    input: input.tensor.clone(),
                    output: save.output.tensor.clone(),
                    schema: save.output.schema.clone(),
                    elements,
                    initial: initial.value.clone(),
                }
            })
            .collect();
        Some(Self {
            bindings,
            bytes_per_branch,
        })
    }
}

impl InferencerMessageInputPlan {
    /// The model inputs of `inferencer` the VM evaluates, in written order.
    fn of_validated(inferencer: &CreateInferencer) -> Vec<Self> {
        inferencer
            .inputs
            .iter()
            .filter_map(|input| {
                input.expression().map(|expression| Self {
                    tensor: input.tensor.clone(),
                    schema: input.schema.clone(),
                    expression: expression.clone(),
                })
            })
            .collect()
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
}

/// Every parametrizer one set of validated Models declares, keyed by its name.
fn parametrizer_declarations<'a>(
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

fn parametrized_output(output: &ModelProcessorOutput) -> ParametrizedProcessorOutputSpec {
    ParametrizedProcessorOutputSpec {
        relay: output.relay.clone(),
        construction: output.construction.clone(),
        flush_policy: output.flush_policy.clone(),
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BranchPolicy {
    pub(crate) parametrizer: ParametrizerName,
    pub(crate) ttl: String,
    pub(crate) max_branches: NonZeroU64,
}

fn processor_node_spec(
    spec: ParametrizedProcessorSpec,
    parametrized_by: &nervix_models::NodeParametrization,
    parametrizers: &HashMap<ParametrizerName, CreateParametrizer>,
) -> ParametrizedProcessorNodeSpec {
    let branch_policy = match parametrized_by.parametrizer() {
        None => None,
        Some(parametrizer) => {
            let declaration = parametrizers.get(parametrizer).verified(
                "the registry resolved every parametrizer reference before the schedule reached \
                 planning",
            );
            Some(BranchPolicy {
                parametrizer: parametrizer.clone(),
                ttl: declaration.ttl.clone(),
                max_branches: declaration.max_branches,
            })
        }
    };
    ParametrizedProcessorNodeSpec {
        spec,
        branch_policy,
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
    let parametrizers = parametrizer_declarations(nodes.iter().map(|planned| &planned.model));
    let schemas = nodes
        .iter()
        .filter_map(|node| match &node.model {
            Model::Schema(schema) => Some((
                schema.name.clone(),
                Arc::new(schema.definition().to_owned()),
            )),
            _ => None,
        })
        .collect::<HashMap<_, _>>();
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
                    from_where: processor_input_where_by_inputs(&deduplicator.from),
                    filter_where: deduplicator.filter_where.clone(),
                    materialized_state: deduplicator.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Deduplicator {
                        output_routes: parametrized_outputs(&deduplicator.output_routes),
                        deduplicate_on: ProcessorKeyPlan {
                            declaration: deduplicator.deduplicate_on.clone(),
                            schema: schemas
                                .get(&deduplicator.deduplicate_on.schema)
                                .verified(
                                    "deduplicator key schemas were resolved during validation",
                                )
                                .clone(),
                        },
                        max_time: deduplicator.max_time.clone(),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &deduplicator.parametrized_by,
                    &parametrizers,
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
                    from_where: processor_input_where_by_inputs(&reorderer.from),
                    filter_where: reorderer.filter_where.clone(),
                    materialized_state: reorderer.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Reorderer {
                        output_routes: parametrized_outputs(&reorderer.output_routes),
                        order_by: ProcessorKeyPlan {
                            declaration: reorderer.order_by.clone(),
                            schema: schemas
                                .get(&reorderer.order_by.schema)
                                .verified("reorderer key schemas were resolved during validation")
                                .clone(),
                        },
                        max_time: reorderer.max_time.clone(),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &reorderer.parametrized_by,
                    &parametrizers,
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
                    from_where,
                    filter_where: correlator.filter_where.clone(),
                    materialized_state: correlator.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Correlator {
                        output_routes: parametrized_outputs(&correlator.output_routes),
                        left_relays: correlator.left.relays().to_vec(),
                        right_relays: correlator.right.relays().to_vec(),
                        correlate_by: CorrelationKeyPlan {
                            declaration: correlator.correlate_by.clone(),
                            schema: schemas
                                .get(&correlator.correlate_by.schema)
                                .verified("correlator key schemas were resolved during validation")
                                .clone(),
                        },
                        match_policy: correlator.match_policy,
                        max_time: correlator.max_time.clone(),
                        timeout_policy: correlator.timeout_policy.clone(),
                    },
                };
                processors.push(processor_node_spec(
                    spec,
                    &correlator.parametrized_by,
                    &parametrizers,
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
                    &parametrizers,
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
                    &parametrizers,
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
                    from_where: processor_input_where_by_inputs(&inferencer.from),
                    filter_where: inferencer.filter_where.clone(),
                    materialized_state: inferencer.materialized_state.clone(),
                    operation: ParametrizedProcessorOperationSpec::Inferencer {
                        output_routes: parametrized_outputs(&inferencer.output_routes),
                        resource: inferencer.resource.clone(),
                        resource_version: inferencer.resource_version,
                        file: inferencer.file.clone(),
                        working_memory: inferencer.working_memory,
                        inputs: InferencerMessageInputPlan::of_validated(inferencer),
                        state: InferencerStatePlan::from_validated(inferencer, &schemas),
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
                    &parametrizers,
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
                    &parametrizers,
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
        CreateJunction, CreateSchema, NodeParametrization, ParseAsType, ProcessorOutput,
        ProcessorOutputs, ScheduledNode, SchemaField,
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
                max_branches: NonZeroU64::new(8)
                    .assured("the fixture's branch capacity is a nonzero literal"),
            }),
            SchemaFingerprint::from_digest([schema_byte; 32]),
        );
        let junction = ScheduledNode::new(
            Model::Junction(CreateJunction {
                labels: Default::default(),
                memory_request: None,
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
                error_arms: nervix_models::ErrorArms::NONE,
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
        let policy = plan
            .branch_policy
            .as_ref()
            .verified("the fixture processor is parametrized");
        assert_eq!(policy.parametrizer, named("by_tenant"));
        assert_eq!(policy.ttl, "5m");
        assert_eq!(policy.max_branches, nonzero_ext::nonzero!(8u64));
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
        let changed_ttl =
            parametrized_node_specs_from_scheduled_nodes(&scheduled_junction(1, "incoming", "10m"));

        assert!(
            unchanged
                .processor(ModelKind::Junction, &named("route_events"))
                .assured("the fixture contains the unchanged junction plan")
                .reuses_prepared_revision(Some(current))
        );
        for changed in [&changed_topology, &changed_schema, &changed_ttl] {
            assert!(
                !changed
                    .processor(ModelKind::Junction, &named("route_events"))
                    .assured("each fixture contains a changed junction plan")
                    .reuses_prepared_revision(Some(current))
            );
        }
        assert!(!current.reuses_prepared_revision(None));
    }
}
