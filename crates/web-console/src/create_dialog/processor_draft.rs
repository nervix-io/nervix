//! Incomplete visual junction, deduplicator, reorderer, window processor, correlator,
//! reingestor, generator, inferencer and WASM processor state until it becomes a semantic Model.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser drafts for processor keys, node parametrizations, state
//!   dependencies, routes, and parametrization choices, composed with their ordered input lists and
//!   family stages, the scoped references their pickers insert, every reference they require again
//!   after a changed domain, an inferencer's state schema and fields included, the refusals that
//!   name what a family's draft still lacks, and their conversion to current semantic Models.
//! - **Depends on.** Typed vocabulary, expression parsing, and the shared input list, window,
//!   correlator, generator, inferencer, WASM processor and route drafts.
//! - **Must not know.** Registry state, runtime execution, or session transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{collections::BTreeSet, num::NonZeroU64};

use error_stack::{Report, ResultExt as _};
use nervix_models::{
    AckMode, CorrelatorName, CreateCorrelator, CreateDeduplicator, CreateGenerator,
    CreateInferencer, CreateJunction, CreateReingestor, CreateReorderer, CreateWasmProcessor,
    CreateWindowProcessor, DeduplicatorName, ErrorArms, Expression, FieldName, FieldReference,
    FieldScope, GeneratorName, InferencerName, JunctionName, MaterializedStateDependency,
    MaterializedStatePolicy, Model, ModelKind, NodeParametrization, NodeRef, ParametrizerName,
    ProcessorInputs, ProcessorKey, ProcessorOutputs, ReingestorName, RelayName, ReordererName,
    RequestedResourceVersion, RouteConstruction, SchemaName, WasmProcessorName,
    WindowProcessorName,
};
use nervix_plexus::{parse_expression, parse_route_construction};
use strum::Display;
use thiserror::Error;

use super::{
    SelectedReference,
    error_arms_draft::{ErrorArmsDraft, ErrorArmsList},
    ingestor_route_draft::{
        AssignmentDraft, IngestRouteDraft, IngestRouteDraftError, SetOnlyEmission,
    },
    inserted_reference::InsertedReference,
    processor_binding_draft::ProcessorBindingDraft,
    processor_correlator_draft::{CorrelationSide, CorrelatorDraft},
    processor_generator_draft::GeneratorDraft,
    processor_inferencer_draft::{InferencerDraft, TensorList, TensorPosition},
    processor_input_draft::{InputList, InputListDraft},
    processor_wasm_draft::WasmDraft,
    processor_window_draft::{WindowBoundClause, WindowDraft},
    resource_pin_draft::ResourcePinError,
};

/// The processor kinds the shared visual processor form creates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Display)]
#[strum(serialize_all = "lowercase")]
pub(super) enum ProcessorFamily {
    Junction,
    Deduplicator,
    Reorderer,
    #[strum(serialize = "window processor")]
    Window,
    Correlator,
    Reingestor,
    Generator,
    Inferencer,
    #[strum(serialize = "WASM processor")]
    Wasm,
}

impl ProcessorFamily {
    /// Whether the family writes error arms of its own, which handle the failures before its
    /// routes. A generator reads no input whose failure such an arm could handle.
    pub(super) fn has_node_error_arms(self) -> bool {
        match self {
            Self::Junction
            | Self::Deduplicator
            | Self::Reorderer
            | Self::Window
            | Self::Correlator
            | Self::Reingestor
            | Self::Inferencer
            | Self::Wasm => true,
            Self::Generator => false,
        }
    }

    /// Whether one node-wide `PARAMETRIZED BY` or `UNPARAMETRIZED` declaration governs every input and
    /// route. Each reingestor route chooses an unparametrized or named destination.
    pub(super) fn declares_node_parametrization(self) -> bool {
        match self {
            Self::Junction
            | Self::Deduplicator
            | Self::Reorderer
            | Self::Window
            | Self::Correlator
            | Self::Generator
            | Self::Inferencer
            | Self::Wasm => true,
            Self::Reingestor => false,
        }
    }

    /// Whether the family reads relay inputs, with their acknowledgement mode. A generator reads
    /// the materialized state of one relay instead, on its own cadence.
    pub(super) fn reads_inputs(self) -> bool {
        match self {
            Self::Junction
            | Self::Deduplicator
            | Self::Reorderer
            | Self::Window
            | Self::Correlator
            | Self::Reingestor
            | Self::Inferencer
            | Self::Wasm => true,
            Self::Generator => false,
        }
    }

    /// Whether the family declares an ordered list of materialized dependencies. A generator's
    /// one materialized relay is its source instead.
    pub(super) fn declares_state_dependencies(self) -> bool {
        self.reads_inputs()
    }

    /// Whether the family's routes offer the branch's key fields to assign beside the
    /// fields they generate, as generator, inferencer and WASM processor routes do.
    pub(super) fn offers_branch_key_references(self) -> bool {
        match self {
            Self::Generator | Self::Inferencer | Self::Wasm => true,
            Self::Junction
            | Self::Deduplicator
            | Self::Reorderer
            | Self::Window
            | Self::Correlator
            | Self::Reingestor => false,
        }
    }

    /// The ordered expression clause the family writes before its `MAX TIME`, when it keys or
    /// orders its branch-local state by one.
    pub(super) fn key_clause(self) -> Option<KeyClause> {
        match self {
            Self::Deduplicator => Some(KeyClause::DeduplicateOn),
            Self::Reorderer => Some(KeyClause::By),
            Self::Junction
            | Self::Window
            | Self::Correlator
            | Self::Reingestor
            | Self::Generator
            | Self::Inferencer
            | Self::Wasm => None,
        }
    }

    pub(super) fn name_label(self) -> &'static str {
        match self {
            Self::Junction => "Junction name",
            Self::Deduplicator => "Deduplicator name",
            Self::Reorderer => "Reorderer name",
            Self::Window => "Window processor name",
            Self::Correlator => "Correlator name",
            Self::Reingestor => "Reingestor name",
            Self::Generator => "Generator name",
            Self::Inferencer => "Inferencer name",
            Self::Wasm => "WASM processor name",
        }
    }

    /// The label of the node-wide parametrizer choice, for the families that declare one.
    pub(super) fn node_parametrization_label(self) -> Option<&'static str> {
        match self {
            Self::Junction => Some("Junction parametrization"),
            Self::Deduplicator => Some("Deduplicator parametrization"),
            Self::Reorderer => Some("Reorderer parametrization"),
            Self::Window => Some("Window processor parametrization"),
            Self::Correlator => Some("Correlator parametrization"),
            Self::Reingestor => None,
            Self::Generator => Some("Generator parametrization"),
            Self::Inferencer => Some("Inferencer parametrization"),
            Self::Wasm => Some("WASM processor parametrization"),
        }
    }

    /// The input list the draft's primary relays form: a correlator's left side, and the `FROM`
    /// list of every other family that reads inputs.
    pub(super) fn primary_input_list(self) -> InputList {
        match self {
            Self::Correlator => InputList::Left,
            Self::Junction
            | Self::Deduplicator
            | Self::Reorderer
            | Self::Window
            | Self::Reingestor
            | Self::Generator
            | Self::Inferencer
            | Self::Wasm => InputList::From,
        }
    }

    /// Whether the family also reads a `RIGHT FROM` list, which only a correlator does.
    pub(super) fn reads_right_side(self) -> bool {
        match self {
            Self::Correlator => true,
            Self::Junction
            | Self::Deduplicator
            | Self::Reorderer
            | Self::Window
            | Self::Reingestor
            | Self::Generator
            | Self::Inferencer
            | Self::Wasm => false,
        }
    }

    /// Whether the family declares a node-wide `FILTER WHERE`. A correlator filters each side on
    /// its own, and a generator reads no input to filter.
    pub(super) fn filters_input(self) -> bool {
        match self {
            Self::Junction
            | Self::Deduplicator
            | Self::Reorderer
            | Self::Window
            | Self::Reingestor
            | Self::Inferencer
            | Self::Wasm => true,
            Self::Correlator | Self::Generator => false,
        }
    }

    pub(super) fn route_contract(self) -> RouteContract {
        match self {
            Self::Junction | Self::Deduplicator | Self::Reorderer | Self::Reingestor => {
                RouteContract::Transforming
            }
            Self::Window => RouteContract::WindowSetOnly,
            Self::Correlator | Self::Generator | Self::Inferencer => RouteContract::FlushedSetOnly,
            Self::Wasm => RouteContract::GuestSetOnly,
        }
    }
}

/// What a processor family's routes construct, and when they emit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RouteContract {
    /// Ordered `INHERIT`, `SET`, `WHERE` and `INVOKE`, emitted on the route's flush policy.
    Transforming,
    /// `SET` and `WHERE` alone, emitted on the route's flush policy.
    FlushedSetOnly,
    /// `SET` and `WHERE` alone, emitted on the window's `WIDTH` and `STEP`.
    WindowSetOnly,
    /// `SET` and `WHERE` alone, emitted when the WASM guest returns output.
    GuestSetOnly,
}

impl RouteContract {
    /// Whether a route inherits fields and invokes functions besides its `SET` and `WHERE`.
    pub(super) fn transforms(self) -> bool {
        match self {
            Self::Transforming => true,
            Self::FlushedSetOnly | Self::WindowSetOnly | Self::GuestSetOnly => false,
        }
    }

    /// Whether a route declares its own flush policy.
    pub(super) fn flushes(self) -> bool {
        match self {
            Self::Transforming | Self::FlushedSetOnly => true,
            Self::WindowSetOnly | Self::GuestSetOnly => false,
        }
    }
}

/// The ordered expression clause of a keyed processor, spelled as Plexus writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Display)]
pub(super) enum KeyClause {
    #[strum(serialize = "DEDUPLICATE ON")]
    DeduplicateOn,
    #[strum(serialize = "BY")]
    By,
}

/// The ordered key or ordering expressions and the holding time of a deduplicator or reorderer,
/// kept exactly as typed until the draft builds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct KeyedDraft {
    pub(super) schema: Option<SelectedReference<SchemaName>>,
    pub(super) inherit: String,
    pub(super) expressions: Vec<String>,
    pub(super) active: usize,
    pub(super) max_time: String,
}

impl Default for KeyedDraft {
    /// One empty expression to type into, as a keyed processor needs at least one.
    fn default() -> Self {
        Self {
            schema: None,
            inherit: String::new(),
            expressions: vec![String::new()],
            active: 0,
            max_time: String::new(),
        }
    }
}

impl KeyedDraft {
    pub(super) fn select_schema(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::Schema {
            self.schema = Some(SelectedReference::chosen(SchemaName::from(
                &node.identifier,
            )));
        }
    }

    pub(super) fn active_expression(&self) -> Option<&String> {
        self.expressions.get(self.active)
    }

    pub(super) fn active_expression_mut(&mut self) -> Option<&mut String> {
        self.expressions.get_mut(self.active)
    }

    pub(super) fn add(&mut self) {
        self.expressions.push(String::new());
        self.active = self.expressions.len() - 1;
    }

    /// Removes the active expression unless it is the only one.
    pub(super) fn remove_active(&mut self) {
        if self.expressions.len() > 1 {
            self.expressions.remove(self.active);
            self.active = self.active.min(self.expressions.len() - 1);
        }
    }

    pub(super) fn move_active(&mut self, up: bool) {
        let other = if up {
            self.active.checked_sub(1)
        } else if self.active + 1 < self.expressions.len() {
            Some(self.active + 1)
        } else {
            None
        };
        if let Some(other) = other {
            self.expressions.swap(self.active, other);
            self.active = other;
        }
    }

    fn build(&self, clause: KeyClause) -> error_stack::Result<KeyedParts, ProcessorDraftError> {
        if self.expressions.is_empty() {
            return Err(Report::new(ProcessorDraftError::Keys { clause }));
        }
        let mut expressions = Vec::with_capacity(self.expressions.len());
        for (index, text) in self.expressions.iter().enumerate() {
            let expression = parse_expression(text.trim()).change_context(
                ProcessorDraftError::KeyExpression {
                    clause,
                    index: index + 1,
                },
            )?;
            expressions.push(expression);
        }
        Ok(KeyedParts {
            expressions,
            max_time: self.build_max_time()?,
        })
    }

    fn build_max_time(&self) -> error_stack::Result<String, ProcessorDraftError> {
        let max_time = self.max_time.trim();
        if max_time.is_empty() {
            return Err(Report::new(ProcessorDraftError::MaxTime));
        }
        Ok(max_time.to_string())
    }

    fn build_named_key(&self) -> error_stack::Result<ProcessorKey, ProcessorDraftError> {
        let selected = self
            .schema
            .as_ref()
            .ok_or_else(|| Report::new(ProcessorDraftError::KeySchema))?;
        let schema = selected
            .current_name()
            .ok_or_else(|| Report::new(ProcessorDraftError::KeySchema))?;
        let inherit_text = self.inherit.trim();
        let inherit = if inherit_text.is_empty() {
            None
        } else {
            let parsed = parse_route_construction(&format!("INHERIT {inherit_text}"))
                .change_context(ProcessorDraftError::KeyInheritance)?;
            let RouteConstruction {
                inherit: Some(inherit),
                assignments,
                where_clause: None,
                invocations,
            } = parsed
            else {
                return Err(Report::new(ProcessorDraftError::KeyInheritance));
            };
            if !assignments.is_empty() || !invocations.is_empty() {
                return Err(Report::new(ProcessorDraftError::KeyInheritance));
            }
            Some(inherit)
        };
        let mut assignments = Vec::new();
        for (index, text) in self.expressions.iter().enumerate() {
            if text.trim().is_empty() && self.expressions.len() == 1 && inherit.is_some() {
                continue;
            }
            let error = ProcessorDraftError::KeyAssignment { index: index + 1 };
            let mut parsed = parse_route_construction(&format!("SET {}", text.trim()))
                .change_context(error.clone())?;
            if parsed.inherit.is_some()
                || parsed.where_clause.is_some()
                || !parsed.invocations.is_empty()
                || parsed.assignments.len() != 1
            {
                return Err(Report::new(error));
            }
            if let Some(assignment) = parsed.assignments.pop() {
                assignments.push(assignment);
            }
        }
        if inherit.is_none() && assignments.is_empty() {
            return Err(Report::new(ProcessorDraftError::KeyConstruction));
        }
        Ok(ProcessorKey {
            schema: schema.clone(),
            inherit,
            assignments,
        })
    }
}

/// The checked expressions and holding time of a keyed processor.
struct KeyedParts {
    expressions: Vec<Expression>,
    max_time: String,
}

/// The kind of processor a draft creates, with what only that kind declares.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ProcessorStage {
    Junction,
    Deduplicator(KeyedDraft),
    Reorderer(KeyedDraft),
    Window(WindowDraft),
    Correlator(CorrelatorDraft),
    Reingestor,
    Generator(GeneratorDraft),
    Inferencer(InferencerDraft),
    Wasm(WasmDraft),
}

impl ProcessorStage {
    fn new(family: ProcessorFamily) -> Self {
        match family {
            ProcessorFamily::Junction => Self::Junction,
            ProcessorFamily::Deduplicator => Self::Deduplicator(KeyedDraft::default()),
            ProcessorFamily::Reorderer => Self::Reorderer(KeyedDraft::default()),
            ProcessorFamily::Window => Self::Window(WindowDraft::default()),
            ProcessorFamily::Correlator => Self::Correlator(CorrelatorDraft::default()),
            ProcessorFamily::Reingestor => Self::Reingestor,
            ProcessorFamily::Generator => Self::Generator(GeneratorDraft::default()),
            ProcessorFamily::Inferencer => Self::Inferencer(InferencerDraft::default()),
            ProcessorFamily::Wasm => Self::Wasm(WasmDraft::default()),
        }
    }

    fn family(&self) -> ProcessorFamily {
        match self {
            Self::Junction => ProcessorFamily::Junction,
            Self::Deduplicator(_) => ProcessorFamily::Deduplicator,
            Self::Reorderer(_) => ProcessorFamily::Reorderer,
            Self::Window(_) => ProcessorFamily::Window,
            Self::Correlator(_) => ProcessorFamily::Correlator,
            Self::Reingestor => ProcessorFamily::Reingestor,
            Self::Generator(_) => ProcessorFamily::Generator,
            Self::Inferencer(_) => ProcessorFamily::Inferencer,
            Self::Wasm(_) => ProcessorFamily::Wasm,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum NodeParametrizationDraft {
    #[default]
    Unselected,
    Unparametrized,
    Parametrized(Option<SelectedReference<ParametrizerName>>),
}

impl NodeParametrizationDraft {
    pub(super) fn choose_unparametrized(&mut self) {
        *self = Self::Unparametrized;
    }

    pub(super) fn choose_parametrized(&mut self) {
        if !matches!(self, Self::Parametrized(_)) {
            *self = Self::Parametrized(None);
        }
    }

    pub(super) fn select_parametrizer(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::Parametrizer
            && let Self::Parametrized(branch) = self
        {
            *branch = Some(SelectedReference::chosen(ParametrizerName::from(
                &node.identifier,
            )));
        }
    }

    pub(super) fn current_parametrizer(&self) -> Option<&ParametrizerName> {
        let Self::Parametrized(Some(branch)) = self else {
            return None;
        };
        branch.current_name()
    }

    fn invalidate(&mut self) {
        if let Self::Parametrized(Some(branch)) = self {
            branch.invalidate();
        }
    }

    fn build(
        &self,
        family: ProcessorFamily,
    ) -> error_stack::Result<NodeParametrization, ProcessorDraftError> {
        match self {
            Self::Unselected => Err(Report::new(ProcessorDraftError::Parametrization { family })),
            Self::Unparametrized => Ok(NodeParametrization::Unparametrized),
            Self::Parametrized(None) => {
                Err(Report::new(ProcessorDraftError::Parametrizer { family }))
            }
            Self::Parametrized(Some(parametrizer)) => Ok(NodeParametrization::ParametrizedBy {
                parametrizer: parametrizer
                    .current_name()
                    .ok_or_else(|| Report::new(ProcessorDraftError::ParametrizerChanged))?
                    .clone(),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum StatePolicyDraft {
    #[default]
    Unselected,
    RequiredSkip,
    RequiredWait,
    Default(Vec<AssignmentDraft>),
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct StateDependencyDraft {
    pub(super) relay: Option<SelectedReference<RelayName>>,
    pub(super) policy: StatePolicyDraft,
}

impl StateDependencyDraft {
    pub(super) fn select_relay(&mut self, node: &NodeRef) {
        if node.kind == ModelKind::Relay {
            let selected = RelayName::from(&node.identifier);
            if self.current_relay() != Some(&selected)
                && let StatePolicyDraft::Default(assignments) = &mut self.policy
            {
                for assignment in assignments {
                    assignment.invalidate();
                }
            }
            self.relay = Some(SelectedReference::chosen(selected));
        }
    }

    pub(super) fn current_relay(&self) -> Option<&RelayName> {
        self.relay
            .as_ref()
            .and_then(SelectedReference::current_name)
    }

    pub(super) fn invalidate(&mut self) {
        if let Some(relay) = &mut self.relay {
            relay.invalidate();
        }
        if let StatePolicyDraft::Default(assignments) = &mut self.policy {
            for assignment in assignments {
                assignment.invalidate();
            }
        }
    }

    pub(super) fn build(
        &self,
        index: usize,
    ) -> error_stack::Result<MaterializedStateDependency, ProcessorDraftError> {
        let relay = match &self.relay {
            Some(relay) => relay
                .current_name()
                .ok_or_else(|| Report::new(ProcessorDraftError::StateRelayChanged { index }))?,
            None => return Err(Report::new(ProcessorDraftError::StateRelay { index })),
        };
        let policy = match &self.policy {
            StatePolicyDraft::Unselected => {
                return Err(Report::new(ProcessorDraftError::StatePolicy { index }));
            }
            StatePolicyDraft::RequiredSkip => MaterializedStatePolicy::RequiredSkip,
            StatePolicyDraft::RequiredWait => MaterializedStatePolicy::RequiredWait,
            StatePolicyDraft::Default(assignments) => {
                let mut built = Vec::new();
                for (assignment_index, assignment) in assignments.iter().enumerate() {
                    built.push({
                        let mapping_input = assignment.build();
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(error) => Err({
                                let cause = error.current_context().clone();
                                error.change_context(ProcessorDraftError::StateDefault {
                                    index,
                                    assignment: assignment_index + 1,
                                    cause,
                                })
                            }),
                        }
                    }?);
                }
                MaterializedStatePolicy::Default(built)
            }
        };
        Ok(MaterializedStateDependency {
            relay: relay.clone(),
            policy,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProcessorDraft {
    pub(super) name: String,
    pub(super) if_not_exists: bool,
    pub(super) mode: AckMode,
    pub(super) from: InputListDraft,
    pub(super) filter: String,
    pub(super) parametrization: NodeParametrizationDraft,
    pub(super) state: Vec<StateDependencyDraft>,
    pub(super) active_state: usize,
    pub(super) routes: Vec<IngestRouteDraft>,
    pub(super) active_route: usize,
    /// The arms of the node itself, which handle the failures before its routes.
    pub(super) node_error_arms: ErrorArmsDraft,
    /// Which list of error arms the form edits.
    pub(super) arms_list: ErrorArmsList,
    stage: ProcessorStage,
}

impl ProcessorDraft {
    pub(super) fn new(family: ProcessorFamily) -> Self {
        Self {
            name: String::new(),
            if_not_exists: false,
            mode: AckMode::Attached,
            from: InputListDraft::default(),
            filter: String::new(),
            parametrization: NodeParametrizationDraft::Unselected,
            state: Vec::new(),
            active_state: 0,
            routes: vec![IngestRouteDraft::default()],
            active_route: 0,
            node_error_arms: ErrorArmsDraft::default(),
            arms_list: ErrorArmsList::default(),
            stage: ProcessorStage::new(family),
        }
    }

    pub(super) fn family(&self) -> ProcessorFamily {
        self.stage.family()
    }

    /// The ordered expressions and holding time of a deduplicator or reorderer draft.
    pub(super) fn keyed(&self) -> Option<&KeyedDraft> {
        match &self.stage {
            ProcessorStage::Deduplicator(keyed) | ProcessorStage::Reorderer(keyed) => Some(keyed),
            ProcessorStage::Junction
            | ProcessorStage::Window(_)
            | ProcessorStage::Correlator(_)
            | ProcessorStage::Reingestor
            | ProcessorStage::Generator(_)
            | ProcessorStage::Inferencer(_)
            | ProcessorStage::Wasm(_) => None,
        }
    }

    pub(super) fn keyed_mut(&mut self) -> Option<&mut KeyedDraft> {
        match &mut self.stage {
            ProcessorStage::Deduplicator(keyed) | ProcessorStage::Reorderer(keyed) => Some(keyed),
            ProcessorStage::Junction
            | ProcessorStage::Window(_)
            | ProcessorStage::Correlator(_)
            | ProcessorStage::Reingestor
            | ProcessorStage::Generator(_)
            | ProcessorStage::Inferencer(_)
            | ProcessorStage::Wasm(_) => None,
        }
    }

    /// The cadence and state allowance of a window processor draft.
    pub(super) fn window(&self) -> Option<&WindowDraft> {
        let ProcessorStage::Window(window) = &self.stage else {
            return None;
        };
        Some(window)
    }

    pub(super) fn window_mut(&mut self) -> Option<&mut WindowDraft> {
        let ProcessorStage::Window(window) = &mut self.stage else {
            return None;
        };
        Some(window)
    }

    /// The right side, correlation and timeouts of a correlator draft.
    pub(super) fn correlator(&self) -> Option<&CorrelatorDraft> {
        let ProcessorStage::Correlator(correlator) = &self.stage else {
            return None;
        };
        Some(correlator)
    }

    pub(super) fn correlator_mut(&mut self) -> Option<&mut CorrelatorDraft> {
        let ProcessorStage::Correlator(correlator) = &mut self.stage else {
            return None;
        };
        Some(correlator)
    }

    /// The materialized relay and cadence of a generator draft.
    pub(super) fn generator(&self) -> Option<&GeneratorDraft> {
        let ProcessorStage::Generator(generator) = &self.stage else {
            return None;
        };
        Some(generator)
    }

    pub(super) fn generator_mut(&mut self) -> Option<&mut GeneratorDraft> {
        let ProcessorStage::Generator(generator) = &mut self.stage else {
            return None;
        };
        Some(generator)
    }

    /// The model binding and tensors of an inferencer draft.
    pub(super) fn inferencer(&self) -> Option<&InferencerDraft> {
        let ProcessorStage::Inferencer(inferencer) = &self.stage else {
            return None;
        };
        Some(inferencer)
    }

    pub(super) fn inferencer_mut(&mut self) -> Option<&mut InferencerDraft> {
        let ProcessorStage::Inferencer(inferencer) = &mut self.stage else {
            return None;
        };
        Some(inferencer)
    }

    /// The guest binding, limits and policies of a WASM processor draft.
    pub(super) fn wasm(&self) -> Option<&WasmDraft> {
        let ProcessorStage::Wasm(wasm) = &self.stage else {
            return None;
        };
        Some(wasm)
    }

    pub(super) fn wasm_mut(&mut self) -> Option<&mut WasmDraft> {
        let ProcessorStage::Wasm(wasm) = &mut self.stage else {
            return None;
        };
        Some(wasm)
    }

    /// The resource binding of an inferencer or WASM processor draft.
    pub(super) fn binding(&self) -> Option<&ProcessorBindingDraft> {
        match &self.stage {
            ProcessorStage::Inferencer(inferencer) => Some(&inferencer.binding),
            ProcessorStage::Wasm(wasm) => Some(&wasm.binding),
            ProcessorStage::Junction
            | ProcessorStage::Deduplicator(_)
            | ProcessorStage::Reorderer(_)
            | ProcessorStage::Window(_)
            | ProcessorStage::Correlator(_)
            | ProcessorStage::Reingestor
            | ProcessorStage::Generator(_) => None,
        }
    }

    pub(super) fn binding_mut(&mut self) -> Option<&mut ProcessorBindingDraft> {
        match &mut self.stage {
            ProcessorStage::Inferencer(inferencer) => Some(&mut inferencer.binding),
            ProcessorStage::Wasm(wasm) => Some(&mut wasm.binding),
            ProcessorStage::Junction
            | ProcessorStage::Deduplicator(_)
            | ProcessorStage::Reorderer(_)
            | ProcessorStage::Window(_)
            | ProcessorStage::Correlator(_)
            | ProcessorStage::Reingestor
            | ProcessorStage::Generator(_) => None,
        }
    }

    /// The relay whose branch the draft's routes keep: a generator's materialized relay, and the
    /// first input relay of every other family.
    pub(super) fn current_source_relay(&self) -> Option<&RelayName> {
        match self.generator() {
            Some(generator) => generator.current_relay(),
            None => self.from.current_first(),
        }
    }

    /// The relay whose branch the draft's routes keep, or the prerequisite the draft still lacks
    /// before it: `input_missing` for an input relay, or `state_missing` for a generator's
    /// materialized relay.
    pub(super) fn source_relay_or(
        &self,
        input_missing: &'static str,
        state_missing: &'static str,
    ) -> Result<&RelayName, &'static str> {
        match self.current_source_relay() {
            Some(relay) => Ok(relay),
            None if self.family().reads_inputs() => Err(input_missing),
            None => Err(state_missing),
        }
    }

    /// Selects `node` as a generator's materialized relay. The routes are offered by that relay's
    /// branch, so a changed relay requires them again.
    pub(super) fn select_generator_relay(&mut self, node: &NodeRef) {
        let changed = match self.generator_mut() {
            Some(generator) => generator.select_relay(node),
            None => false,
        };
        if changed {
            for route in &mut self.routes {
                route.invalidate_references();
            }
        }
    }

    /// The draft's `list`: its primary list, or a correlator's right side.
    pub(super) fn input_list(&self, list: InputList) -> Option<&InputListDraft> {
        match list {
            InputList::Right => self.correlator().map(|correlator| &correlator.right),
            InputList::From | InputList::Left => Some(&self.from),
        }
    }

    pub(super) fn input_list_mut(&mut self, list: InputList) -> Option<&mut InputListDraft> {
        match list {
            InputList::Right => self
                .correlator_mut()
                .map(|correlator| &mut correlator.right),
            InputList::From | InputList::Left => Some(&mut self.from),
        }
    }

    pub(super) fn current_first_input(&self) -> Option<&RelayName> {
        self.from.current_first()
    }

    /// Selects `node` for the active input. The state, the routes and a correlator's left
    /// timeout relay are offered by the first input's schema or branch, so a changed first input
    /// requires them again.
    pub(super) fn select_input(&mut self, node: &NodeRef) {
        if self.from.select(node) {
            for state in &mut self.state {
                state.invalidate();
            }
            for route in &mut self.routes {
                route.invalidate_references();
            }
            if let Some(correlator) = self.correlator_mut() {
                correlator.left_timeout.invalidate();
            }
        }
    }

    pub(super) fn select_right_input(&mut self, node: &NodeRef) {
        if let Some(correlator) = self.correlator_mut() {
            correlator.select_right_input(node);
        }
    }

    pub(super) fn select_timeout_relay(&mut self, side: CorrelationSide, node: &NodeRef) {
        if let Some(correlator) = self.correlator_mut() {
            correlator.timeout_mut(side).select_relay(node);
        }
    }

    /// Whether the active route has an output assignment a picker can insert a reference into.
    pub(super) fn has_output_assignment(&self) -> bool {
        match self.active_route() {
            Some(route) => !route.assignments.is_empty(),
            None => false,
        }
    }

    fn insert_into_last_assignment(&mut self, reference: &InsertedReference) {
        let Some(route) = self.active_route_mut() else {
            return;
        };
        if let Some(assignment) = route.assignments.last_mut() {
            reference.append_to(&mut assignment.expression);
        }
    }

    /// Appends the window's aggregate over `field` of the input record to the last assignment of
    /// the active route, so the field is read only as the aggregate's argument.
    pub(super) fn insert_aggregate_argument(&mut self, field: FieldName) {
        let Some(function) = self.window().and_then(WindowDraft::aggregate_function) else {
            return;
        };
        let reference = InsertedReference::Call {
            function,
            argument: FieldReference::scoped(FieldScope::Input, field),
        };
        self.insert_into_last_assignment(&reference);
    }

    /// Appends `field` of `side`'s record to the last assignment of the active route.
    pub(super) fn insert_route_reference(&mut self, side: CorrelationSide, field: FieldName) {
        self.insert_into_last_assignment(&side.reference(field));
    }

    /// Appends `field` of a generator's materialized relay, read through its `relay_state` scope,
    /// to the last assignment of the active route.
    pub(super) fn insert_state_reference(&mut self, field: FieldName) {
        let relay = match self.generator() {
            Some(generator) => generator.current_relay().cloned(),
            None => None,
        };
        let Some(relay) = relay else {
            return;
        };
        let reference = InsertedReference::Field(FieldReference::scoped(
            FieldScope::RelayState { relay },
            field,
        ));
        self.insert_into_last_assignment(&reference);
    }

    /// Appends `field` of the branch's key to the last assignment of the active route.
    pub(super) fn insert_branch_key_reference(&mut self, field: FieldName) {
        let reference = InsertedReference::Field(FieldReference::scoped(FieldScope::Branch, field));
        self.insert_into_last_assignment(&reference);
    }

    /// Appends the generated field `field`, an inferencer's output tensor or a WASM guest's
    /// output column, to the last assignment of the active route.
    pub(super) fn insert_generated_reference(&mut self, field: FieldName) {
        let reference = InsertedReference::Field(FieldReference::scoped(FieldScope::Bare, field));
        self.insert_into_last_assignment(&reference);
    }

    /// Appends `field` of `side`'s record to that side's key assignments of a correlator.
    pub(super) fn insert_correlation_reference(&mut self, side: CorrelationSide, field: FieldName) {
        if let Some(correlator) = self.correlator_mut() {
            correlator.insert_correlation_reference(side, field);
        }
    }

    /// The key schema a deduplicator or correlator draft selected.
    pub(super) fn key_schema(&self) -> Option<&SelectedReference<SchemaName>> {
        match &self.stage {
            ProcessorStage::Deduplicator(keyed) => keyed.schema.as_ref(),
            ProcessorStage::Correlator(correlator) => correlator.key_schema.as_ref(),
            ProcessorStage::Junction
            | ProcessorStage::Reorderer(_)
            | ProcessorStage::Window(_)
            | ProcessorStage::Reingestor
            | ProcessorStage::Generator(_)
            | ProcessorStage::Inferencer(_)
            | ProcessorStage::Wasm(_) => None,
        }
    }

    /// Selects `node` as the key schema of a deduplicator or correlator draft.
    pub(super) fn select_key_schema(&mut self, node: &NodeRef) {
        match &mut self.stage {
            ProcessorStage::Deduplicator(keyed) => keyed.select_schema(node),
            ProcessorStage::Correlator(correlator) => correlator.select_key_schema(node),
            ProcessorStage::Junction
            | ProcessorStage::Reorderer(_)
            | ProcessorStage::Window(_)
            | ProcessorStage::Reingestor
            | ProcessorStage::Generator(_)
            | ProcessorStage::Inferencer(_)
            | ProcessorStage::Wasm(_) => {}
        }
    }

    pub(super) fn select_parametrizer(&mut self, node: &NodeRef) {
        let previous = self.parametrization.current_parametrizer().cloned();
        self.parametrization.select_parametrizer(node);
        if self.parametrization.current_parametrizer() != previous.as_ref() {
            self.invalidate_relays();
        }
    }

    pub(super) fn choose_unparametrized(&mut self) {
        if self.parametrization != NodeParametrizationDraft::Unparametrized {
            self.parametrization.choose_unparametrized();
            self.invalidate_relays();
        }
    }

    pub(super) fn choose_parametrized(&mut self) {
        if !matches!(
            self.parametrization,
            NodeParametrizationDraft::Parametrized(_)
        ) {
            self.parametrization.choose_parametrized();
            self.invalidate_relays();
        }
    }

    fn invalidate_relays(&mut self) {
        self.from.invalidate();
        for state in &mut self.state {
            state.invalidate();
        }
        for route in &mut self.routes {
            route.invalidate_references();
        }
        if let Some(correlator) = self.correlator_mut() {
            correlator.invalidate_relays();
        }
        if let Some(generator) = self.generator_mut() {
            generator.invalidate();
        }
    }

    /// Requires every reference the draft selected again: the parametrizer, the relays, the
    /// resource and version an inferencer or WASM processor binds, and the state schema an
    /// inferencer carries with the fields it lists and its inputs read.
    pub(super) fn invalidate_references(&mut self) {
        self.parametrization.invalidate();
        self.invalidate_relays();
        if let Some(schema) = self.keyed_mut().and_then(|keyed| keyed.schema.as_mut()) {
            schema.invalidate();
        }
        if let Some(correlator) = self.correlator_mut() {
            correlator.invalidate_key_schema();
        }
        if let Some(binding) = self.binding_mut() {
            binding.invalidate();
        }
        if let Some(inferencer) = self.inferencer_mut() {
            inferencer.invalidate_state_references();
        }
    }

    pub(super) fn active_state(&self) -> Option<&StateDependencyDraft> {
        self.state.get(self.active_state)
    }

    pub(super) fn active_state_mut(&mut self) -> Option<&mut StateDependencyDraft> {
        self.state.get_mut(self.active_state)
    }

    pub(super) fn active_route(&self) -> Option<&IngestRouteDraft> {
        self.routes.get(self.active_route)
    }

    pub(super) fn active_route_mut(&mut self) -> Option<&mut IngestRouteDraft> {
        self.routes.get_mut(self.active_route)
    }

    /// The list of error arms the form edits: the node's own, or the active route's. A generator
    /// writes none of its own, so its form edits only its routes' arms.
    pub(super) fn edited_error_arms(&self) -> Option<&ErrorArmsDraft> {
        match self.arms_list {
            ErrorArmsList::Node if self.family().has_node_error_arms() => {
                Some(&self.node_error_arms)
            }
            ErrorArmsList::Node | ErrorArmsList::Route => match self.active_route() {
                Some(route) => Some(&route.error_arms),
                None => None,
            },
        }
    }

    /// The list of error arms the form edits, to change it.
    pub(super) fn edited_error_arms_mut(&mut self) -> Option<&mut ErrorArmsDraft> {
        match self.arms_list {
            ErrorArmsList::Node if self.family().has_node_error_arms() => {
                Some(&mut self.node_error_arms)
            }
            ErrorArmsList::Node | ErrorArmsList::Route => match self.active_route_mut() {
                Some(route) => Some(&mut route.error_arms),
                None => None,
            },
        }
    }

    pub(super) fn add_state(&mut self) {
        self.state.push(StateDependencyDraft::default());
        self.active_state = self.state.len() - 1;
    }

    pub(super) fn remove_state(&mut self) {
        if !self.state.is_empty() {
            self.state.remove(self.active_state);
            self.active_state = if self.state.is_empty() {
                0
            } else {
                self.active_state.min(self.state.len() - 1)
            };
        }
    }

    pub(super) fn move_state(&mut self, up: bool) {
        let other = if up {
            self.active_state.checked_sub(1)
        } else if self.active_state + 1 < self.state.len() {
            Some(self.active_state + 1)
        } else {
            None
        };
        if let Some(other) = other {
            self.state.swap(self.active_state, other);
            self.active_state = other;
        }
    }

    pub(super) fn add_route(&mut self) {
        self.routes.push(IngestRouteDraft::default());
        self.active_route = self.routes.len() - 1;
    }

    pub(super) fn remove_route(&mut self) {
        if self.routes.len() > 1 {
            self.routes.remove(self.active_route);
            self.active_route = self.active_route.min(self.routes.len() - 1);
        }
    }

    pub(super) fn move_route(&mut self, up: bool) {
        let other = if up {
            self.active_route.checked_sub(1)
        } else if self.active_route + 1 < self.routes.len() {
            Some(self.active_route + 1)
        } else {
            None
        };
        if let Some(other) = other {
            self.routes.swap(self.active_route, other);
            self.active_route = other;
        }
    }

    /// The complete semantic Model of the processor kind this draft creates, or the first missing
    /// or invalid choice in form order. A resource binding keeps its requested version, `LATEST`
    /// included, until the server applies the statement.
    pub(super) fn build(
        &self,
    ) -> error_stack::Result<Model<RequestedResourceVersion>, ProcessorDraftError> {
        match &self.stage {
            ProcessorStage::Junction => Ok(Model::Junction(self.build_junction()?)),
            ProcessorStage::Deduplicator(keyed) => {
                Ok(Model::Deduplicator(self.build_deduplicator(keyed)?))
            }
            ProcessorStage::Reorderer(keyed) => Ok(Model::Reorderer(self.build_reorderer(keyed)?)),
            ProcessorStage::Window(window) => {
                Ok(Model::WindowProcessor(self.build_window(window)?))
            }
            ProcessorStage::Correlator(correlator) => {
                Ok(Model::Correlator(self.build_correlator(correlator)?))
            }
            ProcessorStage::Reingestor => Ok(Model::Reingestor(self.build_reingestor()?)),
            ProcessorStage::Generator(generator) => {
                Ok(Model::Generator(self.build_generator(generator)?))
            }
            ProcessorStage::Inferencer(inferencer) => {
                Ok(Model::Inferencer(self.build_inferencer(inferencer)?))
            }
            ProcessorStage::Wasm(wasm) => Ok(Model::WasmProcessor(self.build_wasm(wasm)?)),
        }
    }

    fn build_junction(&self) -> error_stack::Result<CreateJunction, ProcessorDraftError> {
        let name = JunctionName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::JunctionName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let input = self.build_input()?;
        let output = self.build_output()?;
        Ok(CreateJunction {
            labels: Default::default(),
            name,
            from: input.inputs,
            output_routes: output.routes,
            parametrized_by: parametrization,
            mode: self.mode,
            filter_where: input.filter,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    fn build_deduplicator(
        &self,
        keyed: &KeyedDraft,
    ) -> error_stack::Result<CreateDeduplicator, ProcessorDraftError> {
        let name = DeduplicatorName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::DeduplicatorName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let input = self.build_input()?;
        let key = keyed.build_named_key()?;
        let max_time = keyed.build_max_time()?;
        let output = self.build_output()?;
        Ok(CreateDeduplicator {
            labels: Default::default(),
            name,
            from: input.inputs,
            output_routes: output.routes,
            parametrized_by: parametrization,
            deduplicate_on: key,
            max_time,
            mode: self.mode,
            filter_where: input.filter,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    fn build_reorderer(
        &self,
        keyed: &KeyedDraft,
    ) -> error_stack::Result<CreateReorderer, ProcessorDraftError> {
        let name = ReordererName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::ReordererName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let input = self.build_input()?;
        let keys = keyed.build(KeyClause::By)?;
        let output = self.build_output()?;
        Ok(CreateReorderer {
            labels: Default::default(),
            name,
            from: input.inputs,
            output_routes: output.routes,
            parametrized_by: parametrization,
            order_by: keys.expressions,
            max_time: keys.max_time,
            mode: self.mode,
            filter_where: input.filter,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    fn build_window(
        &self,
        window: &WindowDraft,
    ) -> error_stack::Result<CreateWindowProcessor, ProcessorDraftError> {
        let name = WindowProcessorName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::WindowProcessorName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let input = self.build_input()?;
        let cadence = window.build()?;
        let output = self.build_output()?;
        Ok(CreateWindowProcessor {
            labels: Default::default(),
            name,
            from: input.inputs,
            output_routes: output.routes,
            parametrized_by: parametrization,
            width: cadence.width,
            step: cadence.step,
            state_limit: cadence.state_limit,
            mode: self.mode,
            filter_where: input.filter,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    /// A correlator, whose left side is the draft's primary list. A correlator declares no
    /// node-wide filter, so its form offers none and the draft reads none.
    fn build_correlator(
        &self,
        correlator: &CorrelatorDraft,
    ) -> error_stack::Result<CreateCorrelator, ProcessorDraftError> {
        let name = CorrelatorName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::CorrelatorName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let left = self.from.build(InputList::Left)?;
        let correlation = correlator.build()?;
        let output = self.build_output()?;
        Ok(CreateCorrelator {
            labels: Default::default(),
            name,
            left,
            right: correlation.right,
            output_routes: output.routes,
            parametrized_by: parametrization,
            correlate_by: correlation.correlate_by,
            match_policy: correlation.match_policy,
            max_time: correlation.max_time,
            timeout_policy: correlation.timeout_policy,
            mode: self.mode,
            filter_where: None,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    fn build_reingestor(&self) -> error_stack::Result<CreateReingestor, ProcessorDraftError> {
        let name = ReingestorName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::ReingestorName))?;
        let input = self.build_input()?;
        let output = self.build_output()?;
        Ok(CreateReingestor {
            labels: Default::default(),
            name,
            from: input.inputs,
            output_routes: output.routes,
            mode: self.mode,
            filter_where: input.filter,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    /// A generator, whose source is one materialized relay rather than inputs, and whose routes
    /// keep that relay's parametrization.
    fn build_generator(
        &self,
        generator: &GeneratorDraft,
    ) -> error_stack::Result<CreateGenerator, ProcessorDraftError> {
        let name = GeneratorName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::GeneratorName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let source = generator.build()?;
        let output = self.build_output()?;
        Ok(CreateGenerator {
            labels: Default::default(),
            name,
            materialized_relay: source.relay,
            parametrized_by: parametrization,
            each: source.each,
            output_routes: output.routes,
        })
    }

    fn build_inferencer(
        &self,
        inferencer: &InferencerDraft,
    ) -> error_stack::Result<CreateInferencer<RequestedResourceVersion>, ProcessorDraftError> {
        let name = InferencerName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::InferencerName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let input = self.build_input()?;
        let model = inferencer.build()?;
        let output = self.build_output()?;
        Ok(CreateInferencer {
            labels: Default::default(),
            name,
            from: input.inputs,
            output_routes: output.routes,
            parametrized_by: parametrization,
            resource: model.binding.resource,
            resource_version: model.binding.version,
            file: model.binding.file,
            working_memory: model.working_memory,
            inputs: model.inputs,
            state: model.state,
            output_schema: model.output_schema,
            mode: self.mode,
            filter_where: input.filter,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    fn build_wasm(
        &self,
        wasm: &WasmDraft,
    ) -> error_stack::Result<CreateWasmProcessor<RequestedResourceVersion>, ProcessorDraftError>
    {
        let name = WasmProcessorName::parse(self.name.trim())
            .map_err(|cause| cause.change_context(ProcessorDraftError::WasmProcessorName))?;
        let parametrization = self.parametrization.build(self.family())?;
        let input = self.build_input()?;
        let guest = wasm.build()?;
        let output = self.build_output()?;
        Ok(CreateWasmProcessor {
            labels: Default::default(),
            name,
            from: input.inputs,
            output_routes: output.routes,
            parametrized_by: parametrization,
            resource: guest.binding.resource,
            resource_version: guest.binding.version,
            file: guest.binding.file,
            limits: guest.limits,
            rejected_state_policy: wasm.rejected_state,
            mode: self.mode,
            filter_where: input.filter,
            materialized_state: output.state,
            error_arms: output.error_arms,
        })
    }

    /// The ordered inputs with their predicates and collection, and the node filter.
    fn build_input(&self) -> error_stack::Result<ProcessorInputParts, ProcessorDraftError> {
        let inputs = self.from.build(InputList::From)?;
        let filter = if self.filter.trim().is_empty() {
            None
        } else {
            Some(parse_expression(self.filter.trim()).change_context(ProcessorDraftError::Filter)?)
        };
        Ok(ProcessorInputParts { inputs, filter })
    }

    /// The ordered materialized dependencies and output routes.
    fn build_output(&self) -> error_stack::Result<ProcessorOutputParts, ProcessorDraftError> {
        let mut state = Vec::new();
        let mut seen_state = BTreeSet::new();
        for (index, dependency) in self.state.iter().enumerate() {
            let built = dependency.build(index + 1)?;
            if !seen_state.insert(built.relay.clone()) {
                return Err(Report::new(ProcessorDraftError::DuplicateState {
                    relay: built.relay,
                }));
            }
            state.push(built);
        }
        if self.routes.is_empty() {
            return Err(Report::new(ProcessorDraftError::Routes));
        }
        let family = self.family();
        let mut routes = Vec::new();
        for (index, route) in self.routes.iter().enumerate() {
            let built = match family.route_contract() {
                RouteContract::Transforming if family.declares_node_parametrization() => {
                    route.build_preserving()
                }
                RouteContract::Transforming => route.build(),
                RouteContract::FlushedSetOnly => route.build_set_only(SetOnlyEmission::Flushed),
                RouteContract::WindowSetOnly => {
                    route.build_set_only(SetOnlyEmission::WindowCadence)
                }
                RouteContract::GuestSetOnly => route.build_set_only(SetOnlyEmission::GuestOutput),
            };
            routes.push({
                let mapping_input = built;
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(error) => Err({
                        let cause = error.current_context().clone();
                        error.change_context(ProcessorDraftError::Route {
                            index: index + 1,
                            cause,
                        })
                    }),
                }
            }?);
        }
        let error_arms = match self.node_error_arms.build() {
            Ok(error_arms) => error_arms,
            Err(error) => {
                // The console shows a draft's outermost context, so it names the arms' own cause.
                let cause = error.current_context().clone();
                return Err(error.change_context(ProcessorDraftError::NodeErrorArms { cause }));
            }
        };
        Ok(ProcessorOutputParts {
            state,
            routes: ProcessorOutputs::new(routes),
            error_arms,
        })
    }
}

/// A positive byte count, read as the language reads a byte-size literal: `unreadable` when the
/// text is no byte size, and `zero` when it is a size of no bytes.
pub(super) fn positive_byte_size(
    text: &str,
    unreadable: ProcessorDraftError,
    zero: ProcessorDraftError,
) -> error_stack::Result<NonZeroU64, ProcessorDraftError> {
    let bytes = match text.trim().parse::<ubyte::ByteUnit>() {
        Ok(bytes) => bytes.as_u64(),
        // The byte-size parser is `no_std`: its refusal is no error type a report can hold, so
        // the report carries it as a printable attachment.
        Err(cause) => {
            return Err(Report::new(unreadable).attach_printable(cause));
        }
    };
    NonZeroU64::new(bytes).ok_or_else(|| Report::new(zero))
}

/// The checked inputs and node filter every processor family declares.
struct ProcessorInputParts {
    inputs: ProcessorInputs,
    filter: Option<Expression>,
}

/// The checked materialized dependencies and output routes every processor family declares.
struct ProcessorOutputParts {
    state: Vec<MaterializedStateDependency>,
    routes: ProcessorOutputs,
    /// The arms of the node itself.
    error_arms: ErrorArms,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum ProcessorDraftError {
    #[error("Error arms of the node itself: {cause}")]
    NodeErrorArms { cause: IngestRouteDraftError },
    #[error("Junction name is invalid")]
    JunctionName,
    #[error("Deduplicator name is invalid")]
    DeduplicatorName,
    #[error("Reorderer name is invalid")]
    ReordererName,
    #[error("Reingestor name is invalid")]
    ReingestorName,
    #[error("Window processor name is invalid")]
    WindowProcessorName,
    #[error("Correlator name is invalid")]
    CorrelatorName,
    #[error("Generator name is invalid")]
    GeneratorName,
    #[error("Inferencer name is invalid")]
    InferencerName,
    #[error("WASM processor name is invalid")]
    WasmProcessorName,
    #[error("Add at least one {} relay", .list.relays())]
    Inputs { list: InputList },
    #[error("{} {index}: choose a relay", .list.input())]
    Input { list: InputList, index: usize },
    #[error(
        "{} {index}: the relay belongs to a changed context; select it again",
        .list.input()
    )]
    InputChanged { list: InputList, index: usize },
    #[error("{} relay `{relay}` is selected more than once", .list.input())]
    DuplicateInput { list: InputList, relay: RelayName },
    #[error("{} {index}: enter a valid WHERE expression", .list.input())]
    InputWhere { list: InputList, index: usize },
    #[error("Enter the {} duration", .list.collection())]
    CollectFor { list: InputList },
    #[error("Enter a valid node FILTER WHERE expression")]
    Filter,
    #[error("Choose UNPARAMETRIZED or a parametrizer for this {family}")]
    Parametrization { family: ProcessorFamily },
    #[error("Choose the {family}'s parametrizer")]
    Parametrizer { family: ProcessorFamily },
    #[error("Add at least one {clause} expression")]
    Keys { clause: KeyClause },
    #[error("{clause} expression {index}: enter a valid expression")]
    KeyExpression { clause: KeyClause, index: usize },
    #[error("Choose a key schema")]
    KeySchema,
    #[error("Enter ALL, ALL EXCEPT followed by field names, or a list of fields to inherit")]
    KeyInheritance,
    #[error("DEDUPLICATE ON assignment {index}: enter a field name and its value")]
    KeyAssignment { index: usize },
    #[error("Choose fields to inherit or add a SET assignment")]
    KeyConstruction,
    #[error("Enter the MAX TIME duration")]
    MaxTime,
    #[error("Enter {clause} as a message count, a duration, or both")]
    WindowBound { clause: WindowBoundClause },
    #[error("Enter the {clause} message count as a whole number")]
    WindowMessages { clause: WindowBoundClause },
    #[error("Enter MAX STATE SIZE as a byte size such as 1MiB")]
    StateSize,
    #[error("MAX STATE SIZE must be greater than zero")]
    StateSizeZero,
    #[error("Choose the CORRELATE BY key schema")]
    CorrelationKeySchema,
    #[error(
        "Enter the fields the {side} side's key inherits: ALL, ALL EXCEPT fields, or field names"
    )]
    CorrelationKeyInheritance { side: CorrelationSide },
    #[error(
        "Enter the {side} side's key assignments as key fields and their values, separated by \
         commas"
    )]
    CorrelationKeyAssignments { side: CorrelationSide },
    #[error("Choose fields the {side} side's key inherits or add its SET assignments")]
    CorrelationKeyConstruction { side: CorrelationSide },
    #[error("Choose MATCH EARLIEST or MATCH LATEST")]
    MatchPolicy,
    #[error("Choose the {side} timeout action: DROP or SEND TO")]
    Timeout { side: CorrelationSide },
    #[error("Choose the {side} timeout relay")]
    TimeoutRelay { side: CorrelationSide },
    #[error("The {side} timeout relay belongs to a changed context; select it again")]
    TimeoutRelayChanged { side: CorrelationSide },
    #[error("The selected parametrizer belongs to a changed context; select it again")]
    ParametrizerChanged,
    #[error("Choose the generator's materialized relay")]
    GeneratorRelay,
    #[error("The materialized relay belongs to a changed context; select it again")]
    GeneratorRelayChanged,
    #[error("Enter EACH as a positive domain-clock period, such as 100ms")]
    Each,
    #[error("{0}")]
    Binding(ResourcePinError),
    #[error("Enter the FILE inside the selected resource version")]
    File,
    #[error("Choose the WORKING MEMORY: RELEASED or RETAINED")]
    WorkingMemory,
    #[error("Add at least one {list} tensor")]
    Tensors { list: TensorList },
    #[error("{tensor}: enter the model's tensor name")]
    TensorName { tensor: TensorPosition },
    #[error("{tensor} axis {axis}: enter a positive whole size, or choose DYNAMIC or BATCH")]
    TensorDimension { tensor: TensorPosition, axis: usize },
    #[error("{tensor}: enter a valid mapping expression")]
    TensorExpression { tensor: TensorPosition },
    #[error("{tensor}: choose the state field it reads")]
    InputStateField { tensor: TensorPosition },
    #[error("{tensor}: the state field belongs to a changed state schema; select it again")]
    InputStateFieldChanged { tensor: TensorPosition },
    #[error("{tensor} reads state field {field}, which the carried state does not list")]
    InputStateFieldUnlisted {
        tensor: TensorPosition,
        field: FieldName,
    },
    #[error("Choose the internal schema STATE SCHEMA names")]
    StateSchema,
    #[error("The state schema belongs to a changed context; select it again")]
    StateSchemaChanged,
    #[error("List at least one field of the state schema")]
    StateFields,
    #[error("State field {field} belongs to a changed state schema; remove it or select it again")]
    StateFieldChanged { field: FieldName },
    #[error("State field {field}: choose INITIALIZE ZEROS or a constant")]
    StateInitial { field: FieldName },
    #[error("State field {field}: enter a valid INITIALIZE constant expression")]
    StateConstant { field: FieldName },
    #[error("State field {field}: enter the model output port SAVE takes its next value from")]
    StateSave { field: FieldName },
    #[error("State field {field} axis {axis}: enter a positive whole size")]
    StateFieldDimension { field: FieldName, axis: usize },
    #[error("Enter MAX FUEL as a whole number greater than zero")]
    MaxFuel,
    #[error("Enter MAX MEMORY as a byte size such as 64MiB")]
    MaxMemory,
    #[error("MAX MEMORY must be greater than zero")]
    MaxMemoryZero,
    #[error("Enter MAX TABLE ELEMENTS as a whole number of table slots")]
    MaxTableElements,
    #[error("Materialized dependency {index}: choose a relay")]
    StateRelay { index: usize },
    #[error(
        "Materialized dependency {index}: the relay belongs to a changed context; select it again"
    )]
    StateRelayChanged { index: usize },
    #[error("Materialized dependency {index}: choose REQUIRED SKIP, REQUIRED WAIT, or DEFAULT")]
    StatePolicy { index: usize },
    #[error("Materialized relay `{relay}` is declared more than once")]
    DuplicateState { relay: RelayName },
    #[error("Materialized dependency {index} DEFAULT assignment {assignment}: {cause}")]
    StateDefault {
        index: usize,
        assignment: usize,
        cause: IngestRouteDraftError,
    },
    #[error("Add at least one output route")]
    Routes,
    #[error("Route {index}: {cause}")]
    Route {
        index: usize,
        cause: IngestRouteDraftError,
    },
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        BinaryOperator, CorrelatorMatchPolicy, CreateStatement, Expression, FieldName,
        FieldReference, FieldScope, InputCollectPolicy, Literal, MaterializedStatePolicy, Model,
        ModelName, ParametrizerName, RequestedResourceVersion, RouteParametrization, Statement,
    };
    use nervix_plexus::statement::parse_statement;

    use super::*;
    use crate::create_dialog::{
        ingestor_route_draft::{FlushDraft, InheritDraft, RouteParametrizationDraft},
        processor_window_draft::WindowBoundDraft,
    };

    fn node(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(kind, ModelName::parse(name).assured("test name is valid"))
    }

    const FAMILIES: [ProcessorFamily; 4] = [
        ProcessorFamily::Junction,
        ProcessorFamily::Deduplicator,
        ProcessorFamily::Reorderer,
        ProcessorFamily::Reingestor,
    ];

    fn complete(family: ProcessorFamily) -> ProcessorDraft {
        let mut draft = ProcessorDraft::new(family);
        draft.name = "route_events".into();
        draft.select_input(&node(ModelKind::Relay, "incoming"));
        draft.routes[0].select_relay(&node(ModelKind::Relay, "outgoing"));
        draft.routes[0].inherit = InheritDraft::All;
        draft.routes[0].flush = FlushDraft::Immediate;
        if family.declares_node_parametrization() {
            draft.choose_unparametrized();
            draft.select_input(&node(ModelKind::Relay, "incoming"));
            draft.routes[0].select_relay(&node(ModelKind::Relay, "outgoing"));
        } else {
            draft.routes[0].parametrization.choose_unparametrized();
        }
        if let Some(keyed) = draft.keyed_mut() {
            if family == ProcessorFamily::Deduplicator {
                keyed.select_schema(&node(ModelKind::Schema, "event_key"));
                keyed.expressions = vec!["message = input.message".into()];
            } else {
                keyed.expressions = vec!["input.message".into()];
            }
            keyed.max_time = "10m".into();
        }
        draft
    }

    fn statement(draft: &ProcessorDraft) -> Statement {
        let model = draft.build().assured("the draft is complete");
        Statement::Create(CreateStatement::new(Box::new(model), draft.if_not_exists))
    }

    #[test]
    fn processor_previews_render_input_acknowledgement_after_collection() {
        for family in FAMILIES {
            for mode in [AckMode::Attached, AckMode::Detached] {
                for collect in [false, true] {
                    let mut draft = complete(family);
                    draft.mode = mode;
                    let collection = if collect {
                        draft.from.collect = Some(InputCollectPolicy {
                            collect_for: "25ms".into(),
                            max_batch_size: Some("1MiB".into()),
                        });
                        " COLLECT FOR 25ms MAX BATCH SIZE 1MiB"
                    } else {
                        ""
                    };
                    let statement = statement(&draft);
                    let canonical = statement.to_canonical_plexus().assured("the draft renders");
                    let input_contract =
                        format!("\n  FROM incoming{collection}\n  {}\n", mode.as_ref());
                    assert!(canonical.contains(&input_contract), "{canonical}");
                    assert_eq!(
                        parse_statement(&canonical).assured("the preview is executable Plexus"),
                        statement
                    );
                }
            }
        }
    }

    #[test]
    fn junction_keeps_input_predicate_state_route_and_assignment_order() {
        let mut draft = complete(ProcessorFamily::Junction);
        draft.from.relays[0].where_clause = "input.message != ''".into();
        draft.from.add();
        draft.select_input(&node(ModelKind::Relay, "incoming_b"));
        draft.from.relays[1].where_clause = "input.message != 'x'".into();
        draft.from.collect = Some(InputCollectPolicy {
            collect_for: "25ms".into(),
            max_batch_size: Some("1MiB".into()),
        });
        draft.add_state();
        draft
            .active_state_mut()
            .assured("state exists")
            .select_relay(&node(ModelKind::Relay, "profile"));
        draft.active_state_mut().assured("state exists").policy = StatePolicyDraft::RequiredWait;
        draft.routes[0].add_assignment(FieldName::parse("result").assured("field is valid"));
        draft.routes[0].assignments[0].expression = "input.message".into();
        draft.add_route();
        draft.routes[1].select_relay(&node(ModelKind::Relay, "audit"));
        draft.routes[1].inherit = InheritDraft::All;
        draft.routes[1].flush = FlushDraft::Immediate;
        let built = draft.build_junction().assured("complete junction builds");
        assert_eq!(
            built
                .from
                .from
                .iter()
                .map(RelayName::as_str)
                .collect::<Vec<_>>(),
            ["incoming", "incoming_b"]
        );
        assert_eq!(built.from.r#where.len(), 2);
        assert_eq!(
            built
                .from
                .collect_policy
                .assured("collection exists")
                .collect_for,
            "25ms"
        );
        assert_eq!(
            built
                .output_routes
                .routes
                .iter()
                .map(|route| route.relay.as_str())
                .collect::<Vec<_>>(),
            ["outgoing", "audit"]
        );
        assert_eq!(
            built.output_routes.routes[0].construction.assignments.len(),
            1
        );
        assert_eq!(built.materialized_state[0].relay.as_str(), "profile");
        assert_eq!(
            built.materialized_state[0].policy,
            MaterializedStatePolicy::RequiredWait
        );
    }

    #[test]
    fn processor_draft_round_trip_keeps_all_ordered_sections() {
        let mut draft = complete(ProcessorFamily::Junction);
        draft.from.add();
        draft.select_input(&node(ModelKind::Relay, "alternate"));
        draft.from.move_active(true);

        draft.add_state();
        let first = draft.active_state_mut().assured("state exists");
        first.select_relay(&node(ModelKind::Relay, "snapshot_a"));
        first.policy = StatePolicyDraft::RequiredSkip;
        draft.add_state();
        let second = draft.active_state_mut().assured("state exists");
        second.select_relay(&node(ModelKind::Relay, "snapshot_b"));
        second.policy = StatePolicyDraft::RequiredWait;
        draft.move_state(true);

        draft.routes[0].add_assignment(FieldName::parse("first").assured("valid field"));
        draft.routes[0].assignments[0].expression = "input.message".into();
        draft.routes[0].add_assignment(FieldName::parse("second").assured("valid field"));
        draft.routes[0].assignments[1].expression = "output.first".into();
        draft.add_route();
        draft.routes[1].select_relay(&node(ModelKind::Relay, "audit"));
        draft.routes[1].inherit = InheritDraft::All;
        draft.routes[1].flush = FlushDraft::Immediate;
        draft.move_route(true);

        let built = draft.build_junction().assured("complete junction builds");
        assert_eq!(
            built
                .from
                .from
                .iter()
                .map(RelayName::as_str)
                .collect::<Vec<_>>(),
            ["alternate", "incoming"]
        );
        assert_eq!(
            built
                .materialized_state
                .iter()
                .map(|item| item.relay.as_str())
                .collect::<Vec<_>>(),
            ["snapshot_b", "snapshot_a"]
        );
        assert_eq!(
            built
                .output_routes
                .routes
                .iter()
                .map(|route| route.relay.as_str())
                .collect::<Vec<_>>(),
            ["audit", "outgoing"]
        );
        assert_eq!(
            built.output_routes.routes[1]
                .construction
                .assignments
                .iter()
                .map(|item| item.target.field.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );

        let statement = Statement::Create(CreateStatement::new(
            Box::new(Model::<RequestedResourceVersion>::Junction(built)),
            false,
        ));
        let canonical = statement.to_canonical_plexus().assured("junction renders");
        assert_eq!(
            parse_statement(&canonical).assured("canonical junction parses"),
            statement
        );
    }

    #[test]
    fn input_predicates_and_filters_read_a_backslash_in_a_string_literal_verbatim() {
        let mut draft = complete(ProcessorFamily::Junction);
        draft.from.relays[0].where_clause = r"input.message = 'a\nb'".into();
        draft.filter = r#"input.message != "c\'d""#.into();
        let built = draft.build_junction().assured("complete junction builds");
        let message = Expression::Field(FieldReference::scoped(
            FieldScope::Input,
            FieldName::parse("message").assured("valid field"),
        ));
        assert_eq!(
            built.from.r#where[0].where_clause,
            Expression::Binary {
                operator: BinaryOperator::Equal,
                left: Box::new(message.clone()),
                right: Box::new(Expression::Literal(Literal::String(r"a\nb".to_string()))),
            }
        );
        assert_eq!(
            built.filter_where,
            Some(Expression::Binary {
                operator: BinaryOperator::NotEqual,
                left: Box::new(message),
                right: Box::new(Expression::Literal(Literal::String(r"c\'d".to_string()))),
            })
        );
    }

    #[test]
    fn reingestor_routes_choose_unparametrized_and_named_destinations_independently() {
        let mut draft = complete(ProcessorFamily::Reingestor);
        draft.add_route();
        draft.routes[1].select_relay(&node(ModelKind::Relay, "parametrized"));
        draft.routes[1].inherit = InheritDraft::All;
        draft.routes[1].parametrization.choose_parametrized();
        draft.routes[1]
            .parametrization
            .select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
        draft.routes[1]
            .parametrization
            .add_assignment(FieldName::parse("tenant").assured("field is valid"));
        if let RouteParametrizationDraft::Parametrized { assignments, .. } =
            &mut draft.routes[1].parametrization
        {
            assignments[0].expression = "input.tenant".into();
        }
        draft.routes[1].flush = FlushDraft::Immediate;
        let built = draft
            .build_reingestor()
            .assured("complete reingestor builds");
        assert_eq!(
            built.output_routes.routes[0].parametrization,
            Some(RouteParametrization::Unparametrized)
        );
        assert!(
            matches!(&built.output_routes.routes[1].parametrization, Some(RouteParametrization::ParametrizedBy { parametrizer, assignments }) if parametrizer == &ParametrizerName::parse("by_tenant").assured("valid branch") && assignments.len() == 1)
        );
        let statement = statement(&draft);
        let preview = statement
            .to_canonical_plexus()
            .assured("both routes render");
        assert_eq!(
            parse_statement(&preview).assured("the preview is executable Plexus"),
            statement
        );
    }

    #[test]
    fn stale_and_duplicate_references_stay_invalid() {
        let mut draft = complete(ProcessorFamily::Reingestor);
        draft.from.add();
        draft.select_input(&node(ModelKind::Relay, "incoming"));
        assert!(matches!(
            draft.build_reingestor().unwrap_err().current_context(),
            ProcessorDraftError::DuplicateInput { .. }
        ));
        draft.select_input(&node(ModelKind::Relay, "other"));
        draft.invalidate_references();
        assert!(matches!(
            draft.build_reingestor().unwrap_err().current_context(),
            ProcessorDraftError::InputChanged { .. }
        ));
    }

    #[test]
    fn changing_the_first_input_invalidates_dependent_references() {
        let mut draft = complete(ProcessorFamily::Reingestor);
        draft.from.add();
        draft.select_input(&node(ModelKind::Relay, "second"));
        draft.add_state();
        let state = draft.active_state_mut().assured("state exists");
        state.select_relay(&node(ModelKind::Relay, "profile"));
        state.policy = StatePolicyDraft::RequiredSkip;

        draft.from.active = 0;
        draft.select_input(&node(ModelKind::Relay, "replacement"));
        assert!(draft.from.relays[1].current_relay().is_none());
        assert!(draft.state[0].current_relay().is_none());
        assert!(draft.routes[0].current_relay().is_none());
        assert!(matches!(
            draft.build_reingestor().unwrap_err().current_context(),
            ProcessorDraftError::InputChanged {
                list: InputList::From,
                index: 2
            }
        ));
    }

    #[test]
    fn junction_branch_and_state_policy_are_explicit() {
        let mut draft = ProcessorDraft::new(ProcessorFamily::Junction);
        draft.name = "route_events".into();
        assert_eq!(
            draft.build_junction().unwrap_err().current_context(),
            &ProcessorDraftError::Parametrization {
                family: ProcessorFamily::Junction
            }
        );
        draft.choose_parametrized();
        assert_eq!(
            draft.build_junction().unwrap_err().current_context(),
            &ProcessorDraftError::Parametrizer {
                family: ProcessorFamily::Junction
            }
        );
        draft.select_parametrizer(&node(ModelKind::Parametrizer, "by_tenant"));
        assert!(matches!(
            draft.build_junction().unwrap_err().current_context(),
            ProcessorDraftError::Input {
                list: InputList::From,
                index: 1
            }
        ));

        let mut complete = complete(ProcessorFamily::Junction);
        complete.add_state();
        complete
            .active_state_mut()
            .assured("state exists")
            .select_relay(&node(ModelKind::Relay, "profile"));
        assert!(matches!(
            complete.build_junction().unwrap_err().current_context(),
            ProcessorDraftError::StatePolicy { index: 1 }
        ));
        complete.active_state_mut().assured("state exists").policy =
            StatePolicyDraft::Default(vec![AssignmentDraft {
                field: Some(SelectedReference::chosen(
                    FieldName::parse("message").assured("valid field"),
                )),
                expression: "'fallback'".into(),
                ..AssignmentDraft::default()
            }]);
        let built = complete.build_junction().assured("default state builds");
        assert!(
            matches!(built.materialized_state[0].policy, MaterializedStatePolicy::Default(ref rows) if rows.len() == 1)
        );

        complete.add_state();
        let state = complete.active_state_mut().assured("state exists");
        state.select_relay(&node(ModelKind::Relay, "profile"));
        state.policy = StatePolicyDraft::RequiredWait;
        assert!(matches!(
            complete.build_junction().unwrap_err().current_context(),
            ProcessorDraftError::DuplicateState { .. }
        ));
        complete
            .active_state_mut()
            .assured("state exists")
            .select_relay(&node(ModelKind::Relay, "other_profile"));
        complete.routes[0].flush = FlushDraft::Unselected;
        assert!(matches!(
            complete.build_junction().unwrap_err().current_context(),
            ProcessorDraftError::Route { index: 1, .. }
        ));
    }

    #[test]
    fn reordering_later_inputs_and_reselecting_state_keeps_independent_choices() {
        let mut draft = complete(ProcessorFamily::Reingestor);
        draft.from.add();
        draft.select_input(&node(ModelKind::Relay, "second"));
        draft.from.add();
        draft.select_input(&node(ModelKind::Relay, "third"));
        draft.add_state();
        let state = draft.active_state_mut().assured("state exists");
        state.select_relay(&node(ModelKind::Relay, "profile"));
        state.policy = StatePolicyDraft::Default(vec![AssignmentDraft::selected(
            FieldName::parse("message").assured("valid field"),
        )]);

        draft.from.move_active(true);
        assert_eq!(
            draft
                .current_first_input()
                .assured("first input exists")
                .as_str(),
            "incoming"
        );
        assert_eq!(
            draft
                .from
                .relays
                .iter()
                .map(|input| input.current_relay().assured("input exists").as_str())
                .collect::<Vec<_>>(),
            ["incoming", "third", "second"]
        );
        assert_eq!(
            draft
                .active_route()
                .and_then(IngestRouteDraft::current_relay)
                .assured("route relay exists")
                .as_str(),
            "outgoing"
        );
        let state = draft.active_state_mut().assured("state exists");
        state.select_relay(&node(ModelKind::Relay, "profile"));
        let StatePolicyDraft::Default(assignments) = &state.policy else {
            panic!("default policy remains selected");
        };
        assert!(
            assignments[0]
                .field
                .as_ref()
                .assured("field exists")
                .is_current()
        );
        draft.from.active = 0;
        draft.from.move_active(false);
        assert_eq!(
            draft
                .current_first_input()
                .assured("first input exists")
                .as_str(),
            "third"
        );
        assert_eq!(
            draft
                .active_route()
                .and_then(IngestRouteDraft::current_relay)
                .assured("route relay exists")
                .as_str(),
            "outgoing"
        );
        assert_eq!(
            draft
                .active_state()
                .and_then(StateDependencyDraft::current_relay)
                .assured("state relay exists")
                .as_str(),
            "profile"
        );
    }

    #[test]
    fn each_family_builds_its_own_model_kind_and_only_keyed_families_hold_keys() {
        for family in FAMILIES {
            let draft = complete(family);
            let expected = match family {
                ProcessorFamily::Junction => ModelKind::Junction,
                ProcessorFamily::Deduplicator => ModelKind::Deduplicator,
                ProcessorFamily::Reorderer => ModelKind::Reorderer,
                ProcessorFamily::Window => ModelKind::WindowProcessor,
                ProcessorFamily::Correlator => ModelKind::Correlator,
                ProcessorFamily::Reingestor => ModelKind::Reingestor,
                ProcessorFamily::Generator => ModelKind::Generator,
                ProcessorFamily::Inferencer => ModelKind::Inferencer,
                ProcessorFamily::Wasm => ModelKind::WasmProcessor,
            };
            assert_eq!(draft.family(), family);
            assert_eq!(
                draft.build().assured("the draft is complete").kind(),
                expected
            );
            assert_eq!(draft.keyed().is_some(), family.key_clause().is_some());
        }
    }

    #[test]
    fn keyed_processors_keep_expression_order_and_holding_time() {
        for family in [ProcessorFamily::Deduplicator, ProcessorFamily::Reorderer] {
            let named = family == ProcessorFamily::Deduplicator;
            let mut draft = complete(family);
            let keyed = draft.keyed_mut().assured("a keyed family holds its keys");
            let values = if named {
                [
                    "tenant = input.tenant",
                    "message = lower(input.message)",
                    "sequence = input.sequence",
                ]
            } else {
                ["input.tenant", "lower(input.message)", "input.sequence"]
            };
            keyed.expressions = vec![values[0].to_string()];
            for text in &values[1..] {
                keyed.add();
                *keyed
                    .active_expression_mut()
                    .assured("the added entry is active") = text.to_string();
            }
            keyed.move_active(true);
            keyed.max_time = " 30s ".into();
            assert_eq!(keyed.active, 1);

            let statement = statement(&draft);
            let canonical = statement
                .to_canonical_plexus()
                .assured("keyed processors render");
            let keys = if named {
                "DEDUPLICATE ON SCHEMA event_key\n  SET tenant = input.tenant,\n      sequence = \
                 input.sequence,\n      message = lower(input.message)"
            } else {
                "BY input.tenant, input.sequence, lower(input.message)"
            };
            assert!(canonical.contains(keys), "{canonical}");
            assert!(canonical.contains("MAX TIME 30s"));
            assert_eq!(
                parse_statement(&canonical).assured("the preview is executable Plexus"),
                statement
            );
        }
    }

    #[test]
    fn deduplicator_can_build_its_key_using_inheritance_alone() {
        let mut draft = complete(ProcessorFamily::Deduplicator);
        let keyed = draft
            .keyed_mut()
            .assured("the deduplicator has a key draft");
        keyed.expressions[0].clear();
        keyed.inherit = "ALL EXCEPT meta".to_string();
        let statement = statement(&draft);
        let canonical = statement
            .to_canonical_plexus()
            .assured("the statement renders");
        assert!(canonical.contains("DEDUPLICATE ON SCHEMA event_key\n  INHERIT ALL EXCEPT meta"));
        assert_eq!(
            parse_statement(&canonical).assured("the preview parses"),
            statement
        );
    }

    #[test]
    fn keyed_processors_require_valid_expressions_and_a_holding_time() {
        for family in [ProcessorFamily::Deduplicator, ProcessorFamily::Reorderer] {
            let clause = family
                .key_clause()
                .assured("the processor writes a key clause");
            let named = family == ProcessorFamily::Deduplicator;
            let mut draft = complete(family);
            let refusal = |draft: &ProcessorDraft| {
                draft
                    .build()
                    .err()
                    .assured("the draft is incomplete")
                    .current_context()
                    .clone()
            };
            let entry_error = if named {
                ProcessorDraftError::KeyAssignment { index: 2 }
            } else {
                ProcessorDraftError::KeyExpression { clause, index: 2 }
            };
            let keyed = draft.keyed_mut().assured("a keyed family holds its keys");
            keyed.expressions.push(" ".into());
            assert_eq!(refusal(&draft), entry_error);
            let keyed = draft.keyed_mut().assured("a keyed family holds its keys");
            keyed.expressions[1] = "input.tenant +".into();
            assert_eq!(refusal(&draft), entry_error);
            let keyed = draft.keyed_mut().assured("a keyed family holds its keys");
            keyed.expressions.pop();
            keyed.max_time = " ".into();
            assert_eq!(refusal(&draft), ProcessorDraftError::MaxTime);
            let keyed = draft.keyed_mut().assured("a keyed family holds its keys");
            keyed.expressions.clear();
            let required = if named {
                ProcessorDraftError::KeyConstruction
            } else {
                ProcessorDraftError::Keys { clause }
            };
            assert_eq!(refusal(&draft), required);
        }
    }

    #[test]
    fn the_last_key_expression_stays_editable_and_moves_stay_in_bounds() {
        let mut keyed = KeyedDraft::default();
        keyed.remove_active();
        assert_eq!(keyed.expressions, vec![String::new()]);
        keyed.move_active(true);
        keyed.move_active(false);
        assert_eq!(keyed.active, 0);
        keyed.add();
        keyed.add();
        assert_eq!(keyed.active, 2);
        keyed.move_active(false);
        assert_eq!(keyed.active, 2);
        *keyed
            .active_expression_mut()
            .assured("the last expression is active") = "input.last".into();
        keyed.active = 0;
        keyed.move_active(false);
        assert_eq!(keyed.active, 1);
        assert_eq!(keyed.active_expression().map(String::as_str), Some(""));
        keyed.active = 2;
        keyed.remove_active();
        assert_eq!(keyed.active, 1);
        assert_eq!(keyed.expressions.len(), 2);
    }

    #[test]
    fn a_changed_scope_keeps_typed_keys_and_requires_references_again() {
        let mut draft = complete(ProcessorFamily::Deduplicator);
        draft.invalidate_references();
        let keyed = draft.keyed().assured("a deduplicator holds its keys");
        assert_eq!(
            keyed.expressions,
            vec!["message = input.message".to_string()]
        );
        assert_eq!(keyed.max_time, "10m");
        assert_eq!(
            draft
                .build()
                .err()
                .assured("its input belongs to the earlier scope")
                .current_context(),
            &ProcessorDraftError::InputChanged {
                list: InputList::From,
                index: 1
            }
        );
    }

    fn window_bound(messages: &str, duration: &str) -> WindowBoundDraft {
        WindowBoundDraft {
            messages: messages.into(),
            duration: duration.into(),
        }
    }

    /// A complete window over `incoming` writing one aggregate to `outgoing`.
    fn complete_window() -> ProcessorDraft {
        let mut draft = ProcessorDraft::new(ProcessorFamily::Window);
        draft.name = "latency_windows".into();
        draft.choose_unparametrized();
        draft.select_input(&node(ModelKind::Relay, "incoming"));
        let window = draft
            .window_mut()
            .assured("a window draft holds its cadence");
        window.width = window_bound("3", "");
        window.step = window_bound("3", "");
        let route = draft.active_route_mut().assured("the route exists");
        route.select_relay(&node(ModelKind::Relay, "outgoing"));
        route.add_assignment(FieldName::parse("samples").assured("valid field"));
        route.assignments[0].expression = "COUNT(input.latency)".into();
        draft
    }

    /// A complete correlator of `orders` and `payments` writing one field to `paid`.
    fn complete_correlator() -> ProcessorDraft {
        let mut draft = ProcessorDraft::new(ProcessorFamily::Correlator);
        draft.name = "paid_orders".into();
        draft.choose_unparametrized();
        draft.select_input(&node(ModelKind::Relay, "orders"));
        draft.select_right_input(&node(ModelKind::Relay, "payments"));
        let correlator = draft
            .correlator_mut()
            .assured("a correlator draft holds its correlation");
        correlator.select_key_schema(&node(ModelKind::Schema, "order_key"));
        correlator.left_key.inherit = "order_id".into();
        correlator.right_key.assignments = "order_id = lower(right.order_ref)".into();
        correlator.match_policy = Some(CorrelatorMatchPolicy::Earliest);
        correlator.max_time = "5m".into();
        correlator.left_timeout.choose_drop();
        correlator.right_timeout.choose_drop();
        let route = draft.active_route_mut().assured("the route exists");
        route.select_relay(&node(ModelKind::Relay, "paid"));
        route.add_assignment(FieldName::parse("amount").assured("valid field"));
        route.assignments[0].expression = "right.amount".into();
        route.flush = FlushDraft::Immediate;
        draft
    }

    #[test]
    fn window_previews_keep_every_bound_shape_and_state_limit_and_reparse() {
        for (width, step, state_size, clauses) in [
            (
                window_bound("3", ""),
                window_bound("3", ""),
                None,
                "\n  WIDTH 3 MESSAGES\n  STEP 3 MESSAGES\n  UNPARAMETRIZED\n",
            ),
            (
                window_bound("", "5m"),
                window_bound("", "1m"),
                Some("1MiB"),
                "\n  WIDTH 5m DURATION\n  STEP 1m DURATION\n  MAX STATE SIZE 1048576B\n  \
                 UNPARAMETRIZED\n",
            ),
            (
                window_bound("100", "10s"),
                window_bound("10", ""),
                None,
                "\n  WIDTH 100 MESSAGES 10s DURATION\n  STEP 10 MESSAGES\n  UNPARAMETRIZED\n",
            ),
            (
                window_bound("100", "10s"),
                window_bound("10", "1s"),
                Some("4096B"),
                "\n  WIDTH 100 MESSAGES 10s DURATION\n  STEP 10 MESSAGES 1s DURATION\n  MAX STATE \
                 SIZE 4096B\n  UNPARAMETRIZED\n",
            ),
        ] {
            let mut draft = complete_window();
            let window = draft
                .window_mut()
                .assured("a window draft holds its cadence");
            window.width = width;
            window.step = step;
            window.state_size = state_size.map(str::to_string);
            let statement = statement(&draft);
            let canonical = statement.to_canonical_plexus().assured("windows render");
            assert!(canonical.contains(clauses), "{canonical}");
            assert_eq!(
                parse_statement(&canonical).assured("the preview is executable Plexus"),
                statement
            );
        }
    }

    #[test]
    fn window_routes_are_set_only_and_emit_on_the_window_cadence() {
        let mut draft = complete_window();
        draft.filter = "input.latency >= 0".into();
        let route = draft.active_route_mut().assured("the route exists");
        route.add_assignment(FieldName::parse("spread").assured("valid field"));
        route.assignments[1].expression = "MAX(input.latency) - MIN(input.latency)".into();
        route.where_clause = "output.samples > 0".into();
        // A window route reads neither a flush policy nor an inheritance its form never shows.
        route.flush = FlushDraft::Unselected;
        route.inherit = InheritDraft::Unselected;
        draft.add_route();
        let error_route = draft
            .active_route_mut()
            .assured("the added route is active");
        error_route.select_relay(&node(ModelKind::Relay, "audit"));
        error_route.add_assignment(FieldName::parse("samples").assured("valid field"));
        error_route.assignments[0].expression = "COUNT(input.latency) + 1".into();
        error_route.error_arms.start_send();
        error_route
            .error_arms
            .select_relay(&node(ModelKind::Relay, "errors"));
        error_route
            .error_arms
            .add_assignment(FieldName::parse("reason").assured("valid field"));
        error_route
            .error_arms
            .active_record_mut()
            .assured("the added SEND TO is being edited")
            .assignments[0]
            .expression = "error.message".into();
        let Model::WindowProcessor(built) = draft.build().assured("the window is complete") else {
            panic!("a window draft builds a window processor");
        };
        assert_eq!(built.output_routes.routes.len(), 2);
        for route in &built.output_routes.routes {
            assert_eq!(route.flush_policy, None);
            assert_eq!(route.parametrization, None);
            assert_eq!(route.construction.inherit, None);
            assert!(route.construction.invocations.is_empty());
        }
        assert!(built.filter_where.is_some());
        let statement = statement(&draft);
        let canonical = statement.to_canonical_plexus().assured("windows render");
        assert!(
            canonical.contains(
                "\n    SET samples = count(input.latency),\n        spread = max(input.latency) - \
                 min(input.latency)\n    WHERE output.samples > 0\n"
            ),
            "{canonical}"
        );
        assert!(
            canonical.contains("ON ANY ERROR SEND TO errors"),
            "{canonical}"
        );
        assert_eq!(
            parse_statement(&canonical).assured("the preview is executable Plexus"),
            statement
        );

        let route = draft.active_route_mut().assured("the route exists");
        route.assignments.clear();
        assert!(matches!(
            draft
                .build()
                .err()
                .assured("a route without SET is incomplete")
                .current_context(),
            ProcessorDraftError::Route {
                index: 2,
                cause: IngestRouteDraftError::SetAssignments
            }
        ));
    }

    #[test]
    fn correlator_previews_keep_both_sides_every_timeout_and_match_policy_and_reparse() {
        for (policy, left, right, clause) in [
            (
                CorrelatorMatchPolicy::Earliest,
                None,
                None,
                "MATCH EARLIEST\n  MAX TIME 5m\n  ON CORRELATION TIMEOUT DROP, DROP\n",
            ),
            (
                CorrelatorMatchPolicy::Latest,
                Some("unpaid"),
                None,
                "MATCH LATEST\n  MAX TIME 5m\n  ON CORRELATION TIMEOUT SEND TO unpaid, DROP\n",
            ),
            (
                CorrelatorMatchPolicy::Earliest,
                None,
                Some("orphaned"),
                "MATCH EARLIEST\n  MAX TIME 5m\n  ON CORRELATION TIMEOUT DROP, SEND TO orphaned\n",
            ),
            (
                CorrelatorMatchPolicy::Latest,
                Some("unpaid"),
                Some("orphaned"),
                "MATCH LATEST\n  MAX TIME 5m\n  ON CORRELATION TIMEOUT SEND TO unpaid, SEND TO \
                 orphaned\n",
            ),
        ] {
            let mut draft = complete_correlator();
            let correlator = draft
                .correlator_mut()
                .assured("a correlator draft holds its correlation");
            correlator.match_policy = Some(policy);
            for (side, relay) in [
                (CorrelationSide::Left, left),
                (CorrelationSide::Right, right),
            ] {
                if let Some(relay) = relay {
                    let timeout = correlator.timeout_mut(side);
                    timeout.choose_send();
                    timeout.select_relay(&node(ModelKind::Relay, relay));
                }
            }
            let statement = statement(&draft);
            let canonical = statement
                .to_canonical_plexus()
                .assured("correlators render");
            assert!(canonical.contains(clause), "{canonical}");
            assert_eq!(
                parse_statement(&canonical).assured("the preview is executable Plexus"),
                statement
            );
        }
    }

    #[test]
    fn correlator_sides_keep_their_own_relays_predicates_and_collection() {
        let mut draft = complete_correlator();
        draft.from.relays[0].where_clause = "left.active".into();
        draft.from.collect = Some(InputCollectPolicy {
            collect_for: "10ms".into(),
            max_batch_size: None,
        });
        draft.from.add();
        draft.select_input(&node(ModelKind::Relay, "order_backfill"));
        let correlator = draft
            .correlator_mut()
            .assured("a correlator draft holds its correlation");
        correlator.right.relays[0].where_clause = "right.amount > 0".into();
        correlator.right.collect = Some(InputCollectPolicy {
            collect_for: "20ms".into(),
            max_batch_size: Some("1MiB".into()),
        });
        draft.mode = AckMode::Detached;
        let route = draft.active_route_mut().assured("the route exists");
        route.flush = FlushDraft::Each {
            interval: "100ms".into(),
            max_batch_size: "1MiB".into(),
        };
        route.where_clause = "output.amount > 0".into();
        let statement = statement(&draft);
        let canonical = statement
            .to_canonical_plexus()
            .assured("correlators render");
        assert!(
            canonical.contains(
                "\n  LEFT FROM orders WHERE left.active, order_backfill COLLECT FOR 10ms\n  RIGHT \
                 FROM payments WHERE right.amount > 0 COLLECT FOR 20ms MAX BATCH SIZE 1MiB\n  \
                 DETACHED\n  CORRELATE BY SCHEMA order_key\n    LEFT INHERIT order_id\n    RIGHT \
                 SET order_id = lower(right.order_ref)\n"
            ),
            "{canonical}"
        );
        assert!(
            canonical.contains(
                "\n    SET amount = right.amount\n    WHERE output.amount > 0\n    FLUSH EACH \
                 100ms MAX BATCH SIZE 1MiB;"
            ),
            "{canonical}"
        );
        assert_eq!(
            parse_statement(&canonical).assured("the preview is executable Plexus"),
            statement
        );
        let Model::Correlator(built) = draft.build().assured("the correlator is complete") else {
            panic!("a correlator draft builds a correlator");
        };
        assert_eq!(built.filter_where, None);
        assert_eq!(built.output_routes.routes[0].construction.inherit, None);
    }

    #[test]
    fn a_correlator_refuses_each_side_in_its_own_terms() {
        let mut draft = complete_correlator();
        draft.from.add();
        let refusal = |draft: &ProcessorDraft| {
            draft
                .build()
                .err()
                .assured("the correlator is incomplete")
                .current_context()
                .clone()
        };
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::Input {
                list: InputList::Left,
                index: 2
            }
        );
        draft.from.remove_active();
        let correlator = draft
            .correlator_mut()
            .assured("a correlator draft holds its correlation");
        correlator.right.add();
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::Input {
                list: InputList::Right,
                index: 2
            }
        );
        assert_eq!(
            refusal(&draft).to_string(),
            "RIGHT FROM input 2: choose a relay"
        );
        let correlator = draft
            .correlator_mut()
            .assured("a correlator draft holds its correlation");
        correlator.right.remove_active();
        correlator.right.collect = Some(InputCollectPolicy {
            collect_for: " ".into(),
            max_batch_size: None,
        });
        assert_eq!(
            refusal(&draft).to_string(),
            "Enter the RIGHT FROM COLLECT FOR duration"
        );
        let correlator = draft
            .correlator_mut()
            .assured("a correlator draft holds its correlation");
        correlator.right.collect = None;
        let route = draft.active_route_mut().assured("the route exists");
        route.flush = FlushDraft::Unselected;
        assert!(matches!(
            refusal(&draft),
            ProcessorDraftError::Route {
                index: 1,
                cause: IngestRouteDraftError::Flush
            }
        ));
    }

    #[test]
    fn a_changed_first_left_relay_requires_the_left_timeout_relay_again() {
        let mut draft = complete_correlator();
        let correlator = draft
            .correlator_mut()
            .assured("a correlator draft holds its correlation");
        correlator.left_timeout.choose_send();
        correlator
            .left_timeout
            .select_relay(&node(ModelKind::Relay, "unpaid"));
        draft.select_input(&node(ModelKind::Relay, "orders"));
        assert!(
            draft.build().is_ok(),
            "reselecting the same relay keeps the timeout relay"
        );
        draft.select_input(&node(ModelKind::Relay, "returns"));
        assert_eq!(
            draft
                .build()
                .err()
                .assured("the left timeout relay belongs to the earlier relay")
                .current_context(),
            &ProcessorDraftError::TimeoutRelayChanged {
                side: CorrelationSide::Left
            }
        );
    }

    #[test]
    fn processor_draft_errors_name_their_family_and_clause() {
        assert_eq!(
            ProcessorDraftError::Parametrization {
                family: ProcessorFamily::Junction
            }
            .to_string(),
            "Choose UNPARAMETRIZED or a parametrizer for this junction"
        );
        assert_eq!(
            ProcessorDraftError::Parametrization {
                family: ProcessorFamily::Deduplicator
            }
            .to_string(),
            "Choose UNPARAMETRIZED or a parametrizer for this deduplicator"
        );
        assert_eq!(
            ProcessorDraftError::Parametrizer {
                family: ProcessorFamily::Reorderer
            }
            .to_string(),
            "Choose the reorderer's parametrizer"
        );
        assert_eq!(
            ProcessorDraftError::KeyAssignment { index: 1 }.to_string(),
            "DEDUPLICATE ON assignment 1: enter a field name and its value"
        );
        assert_eq!(
            ProcessorDraftError::Keys {
                clause: KeyClause::By
            }
            .to_string(),
            "Add at least one BY expression"
        );
    }
}
