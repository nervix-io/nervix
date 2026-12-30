//! The Models of the nodes that process records between relays.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The routes a producing node writes and the inputs a consuming node reads, the
//!   reingestor, junction, deduplicator, correlator, reorderer, window processor, inferencer and
//!   WASM processor Models, and the `ALTER` operations those processors share.
//! - **Depends on.** Expressions, route construction, validated names and resource names.
//! - **Must not know.** How a processor is validated, planned, scheduled or executed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    marker::PhantomData,
    num::{NonZeroU32, NonZeroU64},
};

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumString, IntoStaticStr};
use thiserror::Error;

use crate::{
    AckMode, Assignment, CorrelatorName, DeduplicatorName, ErrorArms, FieldName, InferencerName,
    Inheritance, JunctionName, NodeParametrization, ParseAsType, ReingestorName, RelayName,
    ReordererName, ResourceName, RouteConstruction, SchemaName, WasmProcessorName,
    WindowProcessorName,
};

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ProcessorOutput {
    pub relay: RelayName,
    #[serde(default)]
    pub construction: crate::RouteConstruction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flush_policy: Option<FlushPolicy>,
    /// What the route does with the errors of its rows, tried in the order it writes them.
    pub error_arms: ErrorArms,
    pub parametrization: Option<crate::RouteParametrization>,
}

/// How a route or an emitter releases what it has buffered.
///
/// `FLUSH IMMEDIATE` releases each message as it arrives, so there is no batch left to bound.
/// `FLUSH EACH` releases on a cadence and always bounds the batch it releases. One variant per
/// form is what keeps a cadence without a bound, and a bound without a cadence, out of the model.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum FlushPolicy {
    Immediate,
    Each {
        interval: String,
        max_batch_size: String,
    },
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InputCollectPolicy {
    pub collect_for: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_batch_size: Option<String>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ProcessorInputWhere {
    pub relay: RelayName,
    pub where_clause: crate::Expression,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ProcessorInputs {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub from: Vec<RelayName>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub r#where: Vec<ProcessorInputWhere>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collect_policy: Option<InputCollectPolicy>,
}

impl ProcessorInputs {
    pub fn new(from: Vec<RelayName>, r#where: Vec<ProcessorInputWhere>) -> Self {
        Self {
            from,
            r#where,
            collect_policy: None,
        }
    }

    pub fn single(relay: RelayName) -> Self {
        Self {
            from: vec![relay],
            r#where: Vec::new(),
            collect_policy: None,
        }
    }

    pub fn with_collect_policy(
        mut self,
        collect_for: String,
        max_batch_size: Option<String>,
    ) -> Self {
        self.collect_policy = Some(InputCollectPolicy {
            collect_for,
            max_batch_size,
        });
        self
    }

    pub fn first(&self) -> Option<&RelayName> {
        self.from.first()
    }

    pub fn relays(&self) -> &[RelayName] {
        &self.from
    }

    pub fn input_where(&self) -> &[ProcessorInputWhere] {
        &self.r#where
    }

    pub fn where_clauses(&self) -> &[ProcessorInputWhere] {
        &self.r#where
    }
}

impl ProcessorOutput {
    pub fn new(relay: RelayName) -> Self {
        Self {
            relay,
            construction: crate::RouteConstruction::default(),
            flush_policy: None,
            error_arms: ErrorArms::NONE,
            parametrization: None,
        }
    }

    pub fn with_flush_policy(relay: RelayName, flush_policy: FlushPolicy) -> Self {
        Self {
            relay,
            construction: crate::RouteConstruction::default(),
            flush_policy: Some(flush_policy),
            error_arms: ErrorArms::NONE,
            parametrization: None,
        }
    }

    pub fn with_parametrization(mut self, parametrization: crate::RouteParametrization) -> Self {
        self.parametrization = Some(parametrization);
        self
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ProcessorOutputs {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routes: Vec<ProcessorOutput>,
}

impl ProcessorOutputs {
    pub fn new(routes: Vec<ProcessorOutput>) -> Self {
        Self { routes }
    }

    pub fn single(relay: RelayName) -> Self {
        Self {
            routes: vec![ProcessorOutput::new(relay)],
        }
    }

    pub fn with_flush_policy(mut self, flush_policy: FlushPolicy) -> Self {
        for output in &mut self.routes {
            output.flush_policy = Some(flush_policy.clone());
        }
        self
    }

    pub fn with_parametrization(mut self, parametrization: crate::RouteParametrization) -> Self {
        for output in &mut self.routes {
            output.parametrization = Some(parametrization.clone());
        }
        self
    }

    pub fn relays(&self) -> impl Iterator<Item = &RelayName> {
        self.outputs().map(|output| &output.relay)
    }

    pub fn outputs(&self) -> impl Iterator<Item = &ProcessorOutput> {
        self.routes.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateReingestor {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: ReingestorName,
    pub from: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub mode: AckMode,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    /// What the reingestor does with the errors that happen before a record reaches a route, tried
    /// in the order it writes them.
    pub error_arms: ErrorArms,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AlterReingestor {
    pub reingestor: ReingestorName,
    pub operations: Vec<AlterProcessorOperation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlterReingestorError {
    #[error("ALTER targets reingestor `{requested}`, but the stored reingestor is `{stored}`")]
    ReingestorNameMismatch {
        stored: ReingestorName,
        requested: ReingestorName,
    },
    #[error(transparent)]
    Processor(#[from] AlterProcessorError),
}

impl CreateReingestor {
    pub fn apply_alter(
        &mut self,
        alter: &AlterReingestor,
    ) -> error_stack::Result<(), AlterReingestorError> {
        if self.name != alter.reingestor {
            return Err(Report::new(AlterReingestorError::ReingestorNameMismatch {
                stored: self.name.clone(),
                requested: alter.reingestor.clone(),
            }));
        }

        let mut candidate = self.clone();
        for operation in &alter.operations {
            candidate.processor_alter_target().apply(operation)?;
        }
        *self = candidate;
        Ok(())
    }

    fn processor_alter_target(&mut self) -> ProcessorAlterTarget<'_, AlterReingestorError> {
        ProcessorAlterTarget {
            from: &mut self.from,
            output_routes: &mut self.output_routes,
            parametrized_by: None,
            mode: &mut self.mode,
            filter_where: &mut self.filter_where,
            materialized_state: &mut self.materialized_state,
            error_arms: &mut self.error_arms,
            memory_request: &mut self.memory_request,
            rejection: PhantomData,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DescribeInferencer {
    pub name: InferencerName,
}

/// What a model's session keeps, from one run to the next, of the memory a run computes in: the
/// intermediate tensors between the model's operators and the tensors it answers with.
///
/// Every inferencer states it with `WORKING MEMORY`; the language gives it no default. Every branch
/// on a server that runs the model with the same policy runs one session of it, so the policy
/// applies once per model and server.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "UPPERCASE")]
pub enum InferencerWorkingMemory {
    /// A run frees its working memory when it ends, so between runs the session holds only the
    /// model.
    Released,
    /// The session keeps its runs' working memory for the next run, whichever branch's, in one
    /// memory pool and one memory plan per set of input shapes, up to what its runs at once took,
    /// until the last branch that runs it ends.
    Retained,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateInferencer<Version = u64> {
    pub labels: crate::EntityLabels,
    pub name: InferencerName,
    pub from: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub parametrized_by: NodeParametrization,
    pub resource: ResourceName,
    pub resource_version: Version,
    pub file: String,
    pub working_memory: InferencerWorkingMemory,
    pub inputs: Vec<InferencerTensorMapping>,
    /// The carried state `STATE SCHEMA` declares, when the inferencer carries one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<InferencerStateDeclaration>,
    pub output_schema: Vec<InferencerTensorDeclaration>,
    #[serde(default)]
    pub mode: AckMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    /// What the node does with the errors that happen before a record reaches a route, tried in
    /// the order it writes them.
    pub error_arms: ErrorArms,
}

impl CreateInferencer {
    pub fn execution_mode(
        &self,
    ) -> error_stack::Result<InferencerExecutionMode, InferencerTensorSchemaError> {
        let tensors = self
            .inputs
            .iter()
            .map(|mapping| (mapping.tensor.as_str(), &mapping.schema))
            .chain(
                self.output_schema
                    .iter()
                    .map(|declaration| (declaration.tensor.as_str(), &declaration.schema)),
            )
            .chain(self.state.iter().flat_map(|state| {
                state
                    .save
                    .iter()
                    .map(|save| (save.output.tensor.as_str(), &save.output.schema))
            }));
        InferencerExecutionMode::of_tensors(tensors, self.state.is_some())
    }
}

impl InferencerExecutionMode {
    /// The mode tensors of these shapes run in: once for each admitted message when no tensor
    /// declares `BATCH`, or once for each batch when every tensor declares exactly one `BATCH`
    /// axis. A `stateful` inferencer carries state from one row to the next, so none of its
    /// tensors may declare `BATCH`.
    pub fn of_tensors<'a>(
        tensors: impl IntoIterator<Item = (&'a str, &'a InferencerTensorSchema)>,
        stateful: bool,
    ) -> error_stack::Result<Self, InferencerTensorSchemaError> {
        let mut execution_mode = None;
        for (tensor, schema) in tensors {
            let batch_axis_count = schema.batch_axis_count();
            if stateful && batch_axis_count != 0 {
                return Err(Report::new(InferencerTensorSchemaError::BatchWithState {
                    tensor: tensor.to_string(),
                }));
            }
            if batch_axis_count > 1 {
                return Err(Report::new(
                    InferencerTensorSchemaError::MultipleBatchAxes {
                        tensor: tensor.to_string(),
                    },
                ));
            }
            if schema.fixed_element_count().is_none() {
                return Err(Report::new(
                    InferencerTensorSchemaError::ElementCountOverflow {
                        tensor: tensor.to_string(),
                    },
                ));
            }
            let mapping_mode = if batch_axis_count == 1 {
                InferencerExecutionMode::Batched
            } else {
                InferencerExecutionMode::PerMessage
            };
            if let Some(execution_mode) = execution_mode
                && execution_mode != mapping_mode
            {
                return Err(Report::new(
                    InferencerTensorSchemaError::MixedExecutionModes,
                ));
            }
            execution_mode = Some(mapping_mode);
        }
        Ok(execution_mode.unwrap_or(InferencerExecutionMode::PerMessage))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InferencerExecutionMode {
    PerMessage,
    Batched,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InferencerTensorSchemaError {
    #[error("tensor '{tensor}' cannot use BATCH with STATE")]
    BatchWithState { tensor: String },
    #[error("tensor '{tensor}' contains more than one BATCH axis")]
    MultipleBatchAxes { tensor: String },
    #[error("inferencer mixes batched and per-message tensor bindings")]
    MixedExecutionModes,
    #[error("tensor '{tensor}' fixed element count exceeds the supported size")]
    ElementCountOverflow { tensor: String },
}

/// The carried state of an inferencer: the internal schema whose fields name it, the complete
/// record a fresh branch starts from, and the model output each field's next value comes from.
/// The model reads a field through an `INPUTS` binding whose source is that field.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerStateDeclaration {
    pub schema: SchemaName,
    /// `INITIALIZE { <field> = <value>, ... }`, in written order.
    pub initialize: Vec<InferencerStateInitialization>,
    /// `SAVE { <field> = '<port>' <tensor>, ... }`, in written order.
    pub save: Vec<InferencerStateSave>,
}

/// The first value of one state field, as `INITIALIZE` writes it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerStateInitialization {
    pub field: FieldName,
    pub value: InferencerStateInitial,
}

/// The first value of one carried field: zeros at the field's shape, or a constant expression of
/// the field's exact type.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum InferencerStateInitial {
    Zeros,
    Constant(crate::Expression),
}

/// Where one state field's next value comes from: the model output `SAVE` names, with the tensor
/// type it declares for it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerStateSave {
    pub field: FieldName,
    pub output: InferencerTensorDeclaration,
}

/// What one model input receives on every call.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum InferencerInputSource {
    /// An expression over the admitted message, which the VM compiles.
    Expression(crate::Expression),
    /// The whole carried value of one state field, handed to the model as it is.
    State(FieldName),
}

/// What an `INPUTS` value means: the carried field when it is `state.<field>` and nothing else, and
/// an expression otherwise. An expression holds no parentheses, so `(state.total)` is the field too.
impl From<crate::Expression> for InferencerInputSource {
    fn from(value: crate::Expression) -> Self {
        match value {
            crate::Expression::Field(crate::FieldReference {
                scope: crate::FieldScope::State,
                field,
            }) => Self::State(field),
            value => Self::Expression(value),
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DescribeWasmProcessor {
    pub name: WasmProcessorName,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateWasmProcessor<Version = u64> {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: WasmProcessorName,
    pub from: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub parametrized_by: NodeParametrization,
    pub resource: ResourceName,
    pub resource_version: Version,
    pub file: String,
    pub limits: WasmProcessorLimits,
    pub rejected_state_policy: WasmRejectedStatePolicy,
    #[serde(default)]
    pub mode: AckMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    /// What the node does with the errors that happen before a record reaches a route, tried in
    /// the order it writes them.
    pub error_arms: ErrorArms,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct WasmProcessorLimits {
    pub max_fuel: NonZeroU64,
    pub max_memory_bytes: NonZeroU64,
    /// The most slots the guest's table may hold in one branch store, its initial size and every
    /// later growth together. Zero is a guest without a table.
    pub max_table_elements: u64,
}

/// What a WASM processor does with a saved snapshot its guest refused to restore.
///
/// A guest's verdict on the bytes it was handed is the only failure that classifies saved state as
/// unusable, so it is the only failure this policy answers. Every other way instantiating a branch
/// can fail — compiling the module, initializing the guest, an exhausted limit, storage,
/// replication, or the state's authority — leaves the saved state exactly as usable as it was and
/// never reaches this decision.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "UPPERCASE")]
pub enum WasmRejectedStatePolicy {
    /// Keep the refused snapshot and report the refusal. Every later instance of the branch is
    /// handed the same bytes and reports the same failure until an operator acts.
    #[default]
    Preserve,
    /// Replace the refused lifetime once, through the coordinated reset, and resume the branch on
    /// the fresh lifetime it publishes. One refused lifetime is worth exactly one attempt.
    Reset,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerTensorMapping {
    pub tensor: String,
    pub schema: InferencerTensorSchema,
    pub source: InferencerInputSource,
}

impl InferencerTensorMapping {
    /// The expression the VM evaluates for this input on every message, unless it reads a state
    /// field.
    pub fn expression(&self) -> Option<&crate::Expression> {
        match &self.source {
            InferencerInputSource::Expression(expression) => Some(expression),
            InferencerInputSource::State(_) => None,
        }
    }

    /// The state field this input receives whole, if it reads one.
    pub fn state_field(&self) -> Option<&FieldName> {
        match &self.source {
            InferencerInputSource::Expression(_) => None,
            InferencerInputSource::State(field) => Some(field),
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerTensorDeclaration {
    pub tensor: String,
    pub schema: InferencerTensorSchema,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct InferencerTensorSchema {
    pub representation: InferencerTensorRepresentation,
    pub element_type: InferencerTensorElementType,
    pub dimensions: Vec<InferencerTensorDimension>,
}

impl InferencerTensorSchema {
    /// The tensor a state field of type `field_type` is carried as: dense `F32` with one fixed axis
    /// per fixed-size `ARRAY` level, outermost first, so `F32` is a scalar and `ARRAY<F32, 2, 3>` is
    /// `[2, 3]`. `None` for a type carried state cannot hold.
    pub fn of_state_field(field_type: &ParseAsType) -> Option<Self> {
        let mut dimensions = Vec::new();
        let mut current = field_type;
        loop {
            match current {
                ParseAsType::F32 => break,
                ParseAsType::Array { element, len } => {
                    dimensions.push(InferencerTensorDimension::Fixed(*len));
                    current = element;
                }
                _ => return None,
            }
        }
        Some(Self {
            representation: InferencerTensorRepresentation::Dense,
            element_type: InferencerTensorElementType::F32,
            dimensions,
        })
    }

    pub fn batch_axis(&self) -> Option<usize> {
        self.dimensions
            .iter()
            .position(InferencerTensorDimension::is_batch)
    }

    pub fn batch_axis_count(&self) -> usize {
        self.dimensions
            .iter()
            .filter(|dimension| dimension.is_batch())
            .count()
    }

    pub fn fixed_element_count(&self) -> Option<usize> {
        self.dimensions
            .iter()
            .filter_map(|dimension| match dimension {
                InferencerTensorDimension::Fixed(size) => Some(
                    usize::try_from(size.get())
                        .assured("u32 fits usize on every architecture supported by the models"),
                ),
                InferencerTensorDimension::Dynamic | InferencerTensorDimension::Batch => None,
            })
            .try_fold(1_usize, usize::checked_mul)
    }

    pub fn is_compatible_with_field_type(&self, field_type: &ParseAsType) -> bool {
        let mut field_type = field_type;
        for dimension in &self.dimensions {
            match dimension {
                InferencerTensorDimension::Fixed(expected) => {
                    let ParseAsType::Array { element, len } = field_type else {
                        return false;
                    };
                    if len != expected {
                        return false;
                    }
                    field_type = element;
                }
                InferencerTensorDimension::Dynamic => {
                    let ParseAsType::Vec { element } = field_type else {
                        return false;
                    };
                    field_type = element;
                }
                InferencerTensorDimension::Batch => {}
            }
        }
        field_type == &ParseAsType::F32
    }

    pub fn message_type(&self) -> ParseAsType {
        self.dimensions
            .iter()
            .rev()
            .fold(ParseAsType::F32, |element, dimension| match dimension {
                InferencerTensorDimension::Fixed(len) => ParseAsType::Array {
                    element: Box::new(element),
                    len: *len,
                },
                InferencerTensorDimension::Dynamic => ParseAsType::Vec {
                    element: Box::new(element),
                },
                InferencerTensorDimension::Batch => element,
            })
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum InferencerTensorRepresentation {
    Dense,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum InferencerTensorElementType {
    F32,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum InferencerTensorDimension {
    Fixed(NonZeroU32),
    Dynamic,
    Batch,
}

impl InferencerTensorDimension {
    pub fn is_batch(&self) -> bool {
        matches!(self, Self::Batch)
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateJunction {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: JunctionName,
    pub from: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub parametrized_by: NodeParametrization,
    #[serde(default)]
    pub mode: AckMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    /// What the node does with the errors that happen before a record reaches a route, tried in
    /// the order it writes them.
    pub error_arms: ErrorArms,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AlterJunction {
    pub junction: JunctionName,
    pub operations: Vec<AlterProcessorOperation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlterJunctionError {
    #[error("ALTER targets junction `{requested}`, but the stored junction is `{stored}`")]
    JunctionNameMismatch {
        stored: JunctionName,
        requested: JunctionName,
    },
    #[error(transparent)]
    Processor(#[from] AlterProcessorError),
}

impl CreateJunction {
    pub fn apply_alter(
        &mut self,
        alter: &AlterJunction,
    ) -> error_stack::Result<(), AlterJunctionError> {
        if self.name != alter.junction {
            return Err(Report::new(AlterJunctionError::JunctionNameMismatch {
                stored: self.name.clone(),
                requested: alter.junction.clone(),
            }));
        }

        let mut candidate = self.clone();
        for operation in &alter.operations {
            candidate.processor_alter_target().apply(operation)?;
        }
        *self = candidate;
        Ok(())
    }

    fn processor_alter_target(&mut self) -> ProcessorAlterTarget<'_, AlterJunctionError> {
        ProcessorAlterTarget {
            from: &mut self.from,
            output_routes: &mut self.output_routes,
            parametrized_by: Some(&mut self.parametrized_by),
            mode: &mut self.mode,
            filter_where: &mut self.filter_where,
            materialized_state: &mut self.materialized_state,
            error_arms: &mut self.error_arms,
            memory_request: &mut self.memory_request,
            rejection: PhantomData,
        }
    }
}

/// The declared schema and ordered construction of a key within a processor's branch.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ProcessorKey {
    pub schema: SchemaName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherit: Option<Inheritance>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assignments: Vec<Assignment>,
}

impl ProcessorKey {
    pub fn construction(&self) -> RouteConstruction {
        RouteConstruction {
            inherit: self.inherit.clone(),
            assignments: self.assignments.clone(),
            ..RouteConstruction::default()
        }
    }
}

/// What one side of a correlator writes into its key: fields it inherits from its own record,
/// ordered assignments, or both.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct KeyConstruction {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherit: Option<Inheritance>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assignments: Vec<Assignment>,
}

impl KeyConstruction {
    pub fn construction(&self) -> RouteConstruction {
        RouteConstruction {
            inherit: self.inherit.clone(),
            assignments: self.assignments.clone(),
            ..RouteConstruction::default()
        }
    }
}

/// How a correlator recognises the two records of a pair: one schema of its domain, which each side
/// constructs from its own record alone. Two records pair when the keys their sides constructed are
/// equal.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CorrelationKey {
    pub schema: SchemaName,
    pub left: KeyConstruction,
    pub right: KeyConstruction,
}

impl CorrelationKey {
    /// What `side` writes into the key.
    pub fn construction(&self, side: CorrelatorSide) -> &KeyConstruction {
        match side {
            CorrelatorSide::Left => &self.left,
            CorrelatorSide::Right => &self.right,
        }
    }

    /// The key `side` constructs, as a processor key of the shared schema.
    pub fn side_key(&self, side: CorrelatorSide) -> ProcessorKey {
        let construction = self.construction(side);
        ProcessorKey {
            schema: self.schema.clone(),
            inherit: construction.inherit.clone(),
            assignments: construction.assignments.clone(),
        }
    }
}

/// One side of a correlator: the records of its `LEFT FROM` relays or of its `RIGHT FROM` relays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display, AsRefStr)]
pub enum CorrelatorSide {
    #[strum(serialize = "LEFT")]
    Left,
    #[strum(serialize = "RIGHT")]
    Right,
}

impl CorrelatorSide {
    pub const BOTH: [Self; 2] = [Self::Left, Self::Right];

    /// The side whose records a record arriving on this one pairs with.
    pub const fn opposite(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }

    /// The scope an expression of this side reads its own record through.
    pub const fn scope(self) -> crate::FieldScope {
        match self {
            Self::Left => crate::FieldScope::Left,
            Self::Right => crate::FieldScope::Right,
        }
    }

    /// The name of [`Self::scope`] as an expression writes it.
    pub const fn scope_name(self) -> &'static str {
        match self {
            Self::Left => "left",
            Self::Right => "right",
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateDeduplicator {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: DeduplicatorName,
    pub from: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub parametrized_by: NodeParametrization,
    pub deduplicate_on: ProcessorKey,
    pub max_time: String,
    #[serde(default)]
    pub mode: AckMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    /// What the node does with the errors that happen before a record reaches a route, tried in
    /// the order it writes them.
    pub error_arms: ErrorArms,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AlterDeduplicator {
    pub deduplicator: DeduplicatorName,
    pub operations: Vec<AlterDeduplicatorOperation>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum AlterDeduplicatorOperation {
    Processor(Box<AlterProcessorOperation>),
    SetDeduplicateOn { key: ProcessorKey },
    SetMaxTime { max_time: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlterDeduplicatorError {
    #[error("ALTER targets deduplicator `{requested}`, but the stored deduplicator is `{stored}`")]
    DeduplicatorNameMismatch {
        stored: DeduplicatorName,
        requested: DeduplicatorName,
    },
    #[error(transparent)]
    Processor(#[from] AlterProcessorError),
}

impl CreateDeduplicator {
    pub fn apply_alter(
        &mut self,
        alter: &AlterDeduplicator,
    ) -> error_stack::Result<(), AlterDeduplicatorError> {
        if self.name != alter.deduplicator {
            return Err(Report::new(
                AlterDeduplicatorError::DeduplicatorNameMismatch {
                    stored: self.name.clone(),
                    requested: alter.deduplicator.clone(),
                },
            ));
        }

        let mut candidate = self.clone();
        for operation in &alter.operations {
            match operation {
                AlterDeduplicatorOperation::Processor(operation) => {
                    candidate.processor_alter_target().apply(operation)?;
                }
                AlterDeduplicatorOperation::SetDeduplicateOn { key } => {
                    candidate.deduplicate_on = key.clone();
                }
                AlterDeduplicatorOperation::SetMaxTime { max_time } => {
                    candidate.max_time = max_time.clone();
                }
            }
        }
        *self = candidate;
        Ok(())
    }

    fn processor_alter_target(&mut self) -> ProcessorAlterTarget<'_, AlterDeduplicatorError> {
        ProcessorAlterTarget {
            from: &mut self.from,
            output_routes: &mut self.output_routes,
            parametrized_by: Some(&mut self.parametrized_by),
            mode: &mut self.mode,
            filter_where: &mut self.filter_where,
            materialized_state: &mut self.materialized_state,
            error_arms: &mut self.error_arms,
            memory_request: &mut self.memory_request,
            rejection: PhantomData,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateCorrelator {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: CorrelatorName,
    pub left: ProcessorInputs,
    pub right: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub parametrized_by: NodeParametrization,
    pub correlate_by: CorrelationKey,
    pub match_policy: CorrelatorMatchPolicy,
    pub max_time: String,
    pub timeout_policy: CorrelationTimeoutPolicy,
    #[serde(default)]
    pub mode: AckMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    /// What the node does with the errors that happen before a record reaches a route, tried in
    /// the order it writes them.
    pub error_arms: ErrorArms,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    AsRefStr,
    EnumString,
    IntoStaticStr,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE", ascii_case_insensitive)]
pub enum CorrelatorMatchPolicy {
    Earliest,
    Latest,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CorrelationTimeoutPolicy {
    pub left: CorrelationTimeoutAction,
    pub right: CorrelationTimeoutAction,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum CorrelationTimeoutAction {
    Drop,
    SendTo { relay: RelayName },
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateReorderer {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: ReordererName,
    pub from: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub parametrized_by: NodeParametrization,
    /// The key each held row is released in the order of: the fields of its schema compared in
    /// declaration order, as its construction builds them.
    pub order_by: ProcessorKey,
    pub max_time: String,
    #[serde(default)]
    pub mode: AckMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    /// What the node does with the errors that happen before a record reaches a route, tried in
    /// the order it writes them.
    pub error_arms: ErrorArms,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AlterReorderer {
    pub reorderer: ReordererName,
    pub operations: Vec<AlterReordererOperation>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum AlterReordererOperation {
    Processor(Box<AlterProcessorOperation>),
    SetOrderBy { key: ProcessorKey },
    SetMaxTime { max_time: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlterReordererError {
    #[error("ALTER targets reorderer `{requested}`, but the stored reorderer is `{stored}`")]
    ReordererNameMismatch {
        stored: ReordererName,
        requested: ReordererName,
    },
    #[error(transparent)]
    Processor(#[from] AlterProcessorError),
}

impl CreateReorderer {
    pub fn apply_alter(
        &mut self,
        alter: &AlterReorderer,
    ) -> error_stack::Result<(), AlterReordererError> {
        if self.name != alter.reorderer {
            return Err(Report::new(AlterReordererError::ReordererNameMismatch {
                stored: self.name.clone(),
                requested: alter.reorderer.clone(),
            }));
        }

        let mut candidate = self.clone();
        for operation in &alter.operations {
            match operation {
                AlterReordererOperation::Processor(operation) => {
                    candidate.processor_alter_target().apply(operation)?;
                }
                AlterReordererOperation::SetOrderBy { key } => {
                    candidate.order_by = key.clone();
                }
                AlterReordererOperation::SetMaxTime { max_time } => {
                    candidate.max_time = max_time.clone();
                }
            }
        }
        *self = candidate;
        Ok(())
    }

    fn processor_alter_target(&mut self) -> ProcessorAlterTarget<'_, AlterReordererError> {
        ProcessorAlterTarget {
            from: &mut self.from,
            output_routes: &mut self.output_routes,
            parametrized_by: Some(&mut self.parametrized_by),
            mode: &mut self.mode,
            filter_where: &mut self.filter_where,
            materialized_state: &mut self.materialized_state,
            error_arms: &mut self.error_arms,
            memory_request: &mut self.memory_request,
            rejection: PhantomData,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum AlterProcessorOperation {
    AddFrom {
        relay: RelayName,
        where_clause: Option<crate::Expression>,
    },
    DropFrom {
        relay: RelayName,
    },
    AlterFromSetWhere {
        relay: RelayName,
        where_clause: crate::Expression,
    },
    AlterFromDropWhere {
        relay: RelayName,
    },
    SetCollect {
        policy: InputCollectPolicy,
    },
    DropCollect,
    SetFilterWhere {
        where_clause: crate::Expression,
    },
    DropFilterWhere,
    SetMode {
        mode: AckMode,
    },
    SetParametrization {
        parametrization: NodeParametrization,
    },
    AddMaterializedState {
        dependency: crate::MaterializedStateDependency,
    },
    DropMaterializedState {
        relay: RelayName,
    },
    AlterMaterializedState {
        relay: RelayName,
        policy: crate::MaterializedStatePolicy,
    },
    AddRoute {
        route: ProcessorOutput,
    },
    DropRoute {
        relay: RelayName,
    },
    ReplaceRoute {
        route: ProcessorOutput,
    },
    /// `ALTER ROUTE TO <relay> <alteration>`: changes the error arms of the one route to `relay`
    /// where they stand.
    AlterRouteErrorArms {
        relay: RelayName,
        alteration: crate::ErrorArmsAlteration,
    },
    /// `ADD ON …`, `DROP ON ERROR …`, `REPLACE ON ERROR …`, `SET ON …` or `DROP ON ERROR`: one
    /// change to the processor's own error arms where they stand.
    AlterErrorArms {
        alteration: crate::ErrorArmsAlteration,
    },
    /// `SET MEMORY REQUEST <bytes>` or `DROP MEMORY REQUEST`.
    AlterMemoryRequest {
        alteration: crate::MemoryRequestAlteration,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlterProcessorError {
    #[error("input relay `{relay}` is already configured")]
    InputAlreadyExists { relay: RelayName },
    #[error("input relay `{relay}` is not configured")]
    InputNotFound { relay: RelayName },
    #[error("input relay `{relay}` has no WHERE clause")]
    InputWhereNotConfigured { relay: RelayName },
    #[error("a processor must retain at least one input")]
    CannotDropLastInput,
    #[error("materialized-state dependency `{relay}` is already configured")]
    MaterializedStateAlreadyConfigured { relay: RelayName },
    #[error("materialized-state dependency `{relay}` is not configured")]
    MaterializedStateNotConfigured { relay: RelayName },
    #[error("route target `{relay}` is not configured")]
    RouteTargetNotFound { relay: RelayName },
    #[error("route target `{relay}` is ambiguous because it is configured more than once")]
    RouteTargetAmbiguous { relay: RelayName },
    #[error("a processor must retain at least one route")]
    CannotDropLastRoute,
    #[error("ALTER ROUTE TO `{relay}` cannot change that route's error arms")]
    RouteErrorArms { relay: RelayName },
    #[error("the processor's own error arms cannot take this alteration")]
    ErrorArms,
    #[error("this processor configures parametrization per route")]
    ParametrizationUnsupported,
}

/// The input, route and dependency fields every processor alters the same way, borrowed from the
/// processor being altered.
///
/// `E` is that processor's alteration error. A rejection is reported in it where it is detected, so
/// the report starts at the failure rather than at a conversion in the processor's `apply_alter`.
struct ProcessorAlterTarget<'a, E> {
    from: &'a mut ProcessorInputs,
    output_routes: &'a mut ProcessorOutputs,
    parametrized_by: Option<&'a mut NodeParametrization>,
    mode: &'a mut AckMode,
    filter_where: &'a mut Option<crate::Expression>,
    materialized_state: &'a mut Vec<crate::MaterializedStateDependency>,
    error_arms: &'a mut ErrorArms,
    memory_request: &'a mut Option<crate::MemoryRequest>,
    rejection: PhantomData<E>,
}

impl<E> ProcessorAlterTarget<'_, E>
where
    E: From<AlterProcessorError> + error_stack::Context,
{
    /// Reports `rejection` as the altered processor's own error.
    #[track_caller]
    fn reject(rejection: AlterProcessorError) -> Report<E> {
        Report::new(E::from(rejection))
    }

    fn apply(&mut self, operation: &AlterProcessorOperation) -> error_stack::Result<(), E> {
        match operation {
            AlterProcessorOperation::AddFrom {
                relay,
                where_clause,
            } => self.add_input(relay, where_clause.as_ref()),
            AlterProcessorOperation::DropFrom { relay } => self.drop_input(relay),
            AlterProcessorOperation::AlterFromSetWhere {
                relay,
                where_clause,
            } => self.set_input_where(relay, where_clause),
            AlterProcessorOperation::AlterFromDropWhere { relay } => self.drop_input_where(relay),
            AlterProcessorOperation::SetCollect { policy } => {
                self.from.collect_policy = Some(policy.clone());
                Ok(())
            }
            AlterProcessorOperation::DropCollect => {
                self.from.collect_policy = None;
                Ok(())
            }
            AlterProcessorOperation::SetFilterWhere { where_clause } => {
                *self.filter_where = Some(where_clause.clone());
                Ok(())
            }
            AlterProcessorOperation::DropFilterWhere => {
                *self.filter_where = None;
                Ok(())
            }
            AlterProcessorOperation::SetMode { mode } => {
                *self.mode = *mode;
                Ok(())
            }
            AlterProcessorOperation::SetParametrization { parametrization } => {
                self.set_parametrization(parametrization)
            }
            AlterProcessorOperation::AddMaterializedState { dependency } => {
                self.add_materialized_state(dependency)
            }
            AlterProcessorOperation::DropMaterializedState { relay } => {
                self.drop_materialized_state(relay)
            }
            AlterProcessorOperation::AlterMaterializedState { relay, policy } => {
                self.alter_materialized_state(relay, policy)
            }
            AlterProcessorOperation::AddRoute { route } => {
                self.output_routes.routes.push(route.clone());
                Ok(())
            }
            AlterProcessorOperation::DropRoute { relay } => self.drop_route(relay),
            AlterProcessorOperation::ReplaceRoute { route } => self.replace_route(route),
            AlterProcessorOperation::AlterRouteErrorArms { relay, alteration } => {
                self.alter_route_error_arms(relay, alteration)
            }
            AlterProcessorOperation::AlterErrorArms { alteration } => {
                self.alter_error_arms(alteration)
            }
            AlterProcessorOperation::AlterMemoryRequest { alteration } => {
                *self.memory_request = alteration.request();
                Ok(())
            }
        }
    }

    fn add_input(
        &mut self,
        relay: &RelayName,
        where_clause: Option<&crate::Expression>,
    ) -> error_stack::Result<(), E> {
        self.ensure_input_absent(relay)?;
        self.from.from.push(relay.clone());
        if let Some(where_clause) = where_clause {
            self.from.r#where.push(ProcessorInputWhere {
                relay: relay.clone(),
                where_clause: where_clause.clone(),
            });
        }
        Ok(())
    }

    fn set_parametrization(
        &mut self,
        parametrization: &NodeParametrization,
    ) -> error_stack::Result<(), E> {
        let Some(parametrized_by) = self.parametrized_by.as_deref_mut() else {
            return Err(Self::reject(
                AlterProcessorError::ParametrizationUnsupported,
            ));
        };
        *parametrized_by = parametrization.clone();
        Ok(())
    }

    fn add_materialized_state(
        &mut self,
        dependency: &crate::MaterializedStateDependency,
    ) -> error_stack::Result<(), E> {
        let configured = self
            .materialized_state
            .iter()
            .any(|existing| existing.relay == dependency.relay);
        if configured {
            return Err(Self::reject(
                AlterProcessorError::MaterializedStateAlreadyConfigured {
                    relay: dependency.relay.clone(),
                },
            ));
        }
        self.materialized_state.push(dependency.clone());
        Ok(())
    }

    fn drop_materialized_state(&mut self, relay: &RelayName) -> error_stack::Result<(), E> {
        let index = self.materialized_state_index(relay)?;
        self.materialized_state.remove(index);
        Ok(())
    }

    fn alter_materialized_state(
        &mut self,
        relay: &RelayName,
        policy: &crate::MaterializedStatePolicy,
    ) -> error_stack::Result<(), E> {
        let index = self.materialized_state_index(relay)?;
        self.materialized_state[index].policy = policy.clone();
        Ok(())
    }

    fn replace_route(&mut self, route: &ProcessorOutput) -> error_stack::Result<(), E> {
        let index = self.unique_route_index(&route.relay)?;
        self.output_routes.routes[index] = route.clone();
        Ok(())
    }

    fn drop_route(&mut self, relay: &RelayName) -> error_stack::Result<(), E> {
        let index = self.unique_route_index(relay)?;
        if self.output_routes.routes.len() == 1 {
            return Err(Self::reject(AlterProcessorError::CannotDropLastRoute));
        }
        self.output_routes.routes.remove(index);
        Ok(())
    }

    /// Changes the processor's own error arms, which handle what fails before its routes.
    fn alter_error_arms(
        &mut self,
        alteration: &crate::ErrorArmsAlteration,
    ) -> error_stack::Result<(), E> {
        self.error_arms
            .apply_alteration(alteration)
            .change_context_lazy(|| E::from(AlterProcessorError::ErrorArms))
    }

    fn drop_input(&mut self, relay: &RelayName) -> error_stack::Result<(), E> {
        let index = self.input_index(relay)?;
        if self.from.from.len() == 1 {
            return Err(Self::reject(AlterProcessorError::CannotDropLastInput));
        }
        self.from.from.remove(index);
        self.from
            .r#where
            .retain(|input_where| input_where.relay != *relay);
        Ok(())
    }

    fn set_input_where(
        &mut self,
        relay: &RelayName,
        where_clause: &crate::Expression,
    ) -> error_stack::Result<(), E> {
        self.input_index(relay)?;
        if let Some(input_where) = self
            .from
            .r#where
            .iter_mut()
            .find(|input_where| input_where.relay == *relay)
        {
            input_where.where_clause = where_clause.clone();
        } else {
            self.from.r#where.push(ProcessorInputWhere {
                relay: relay.clone(),
                where_clause: where_clause.clone(),
            });
        }
        Ok(())
    }

    fn drop_input_where(&mut self, relay: &RelayName) -> error_stack::Result<(), E> {
        self.input_index(relay)?;
        let Some(index) = self
            .from
            .r#where
            .iter()
            .position(|input_where| input_where.relay == *relay)
        else {
            return Err(Self::reject(AlterProcessorError::InputWhereNotConfigured {
                relay: relay.clone(),
            }));
        };
        self.from.r#where.remove(index);
        Ok(())
    }

    fn alter_route_error_arms(
        &mut self,
        relay: &RelayName,
        alteration: &crate::ErrorArmsAlteration,
    ) -> error_stack::Result<(), E> {
        let index = self.unique_route_index(relay)?;
        self.output_routes.routes[index]
            .error_arms
            .apply_alteration(alteration)
            .change_context_lazy(|| {
                E::from(AlterProcessorError::RouteErrorArms {
                    relay: relay.clone(),
                })
            })
    }

    fn input_index(&self, relay: &RelayName) -> error_stack::Result<usize, E> {
        self.from
            .from
            .iter()
            .position(|candidate| candidate == relay)
            .ok_or_else(|| {
                Self::reject(AlterProcessorError::InputNotFound {
                    relay: relay.clone(),
                })
            })
    }

    fn ensure_input_absent(&self, relay: &RelayName) -> error_stack::Result<(), E> {
        if self.from.from.iter().any(|candidate| candidate == relay) {
            Err(Self::reject(AlterProcessorError::InputAlreadyExists {
                relay: relay.clone(),
            }))
        } else {
            Ok(())
        }
    }

    fn materialized_state_index(&self, relay: &RelayName) -> error_stack::Result<usize, E> {
        self.materialized_state
            .iter()
            .position(|dependency| dependency.relay == *relay)
            .ok_or_else(|| {
                Self::reject(AlterProcessorError::MaterializedStateNotConfigured {
                    relay: relay.clone(),
                })
            })
    }

    fn unique_route_index(&self, relay: &RelayName) -> error_stack::Result<usize, E> {
        let mut indexes = self
            .output_routes
            .routes
            .iter()
            .enumerate()
            .filter_map(|(index, route)| (route.relay == *relay).then_some(index));
        let Some(index) = indexes.next() else {
            return Err(Self::reject(AlterProcessorError::RouteTargetNotFound {
                relay: relay.clone(),
            }));
        };
        if indexes.next().is_some() {
            return Err(Self::reject(AlterProcessorError::RouteTargetAmbiguous {
                relay: relay.clone(),
            }));
        }
        Ok(index)
    }
}

/// One change an `ALTER` makes to the error arms of a processor whose construction no `ALTER`
/// changes: a window processor, a correlator, an inferencer or a WASM processor.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum AlterErrorArmsOperation {
    /// `ADD ON …`, `DROP ON ERROR …`, `REPLACE ON ERROR …`, `SET ON …` or `DROP ON ERROR`: one
    /// change to the processor's own error arms where they stand.
    AlterErrorArms {
        alteration: crate::ErrorArmsAlteration,
    },
    /// `ALTER ROUTE TO <relay> <alteration>`: changes the error arms of the one route to `relay`
    /// where they stand.
    AlterRouteErrorArms {
        relay: RelayName,
        alteration: crate::ErrorArmsAlteration,
    },
}

/// One change an `ALTER` makes to a processor that uses host memory alone and whose construction no
/// `ALTER` changes: a window processor, a correlator or a WASM processor. An inferencer is none of
/// them, because its memory lies on the devices its models run on.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum AlterHostProcessorOperation {
    ErrorArms(AlterErrorArmsOperation),
    /// `SET MEMORY REQUEST <bytes>` or `DROP MEMORY REQUEST`.
    AlterMemoryRequest {
        alteration: crate::MemoryRequestAlteration,
    },
}

/// Why a processor whose construction no `ALTER` changes does not take an alteration.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AlterErrorArmsError {
    #[error(
        "ALTER targets {} `{requested}`, but the stored {} is `{stored}`",
        .kind.as_str(),
        .kind.as_str()
    )]
    NameMismatch {
        kind: crate::ModelKind,
        stored: crate::ModelName,
        requested: crate::ModelName,
    },
    #[error("route target `{relay}` is not configured")]
    RouteTargetNotFound { relay: RelayName },
    #[error("route target `{relay}` is ambiguous because it is configured more than once")]
    RouteTargetAmbiguous { relay: RelayName },
    #[error("ALTER ROUTE TO `{relay}` cannot change that route's error arms")]
    RouteErrorArms { relay: RelayName },
    #[error("the processor's own error arms cannot take this alteration")]
    ErrorArms,
}

/// The two lists of arms such a processor writes, borrowed from the processor being altered.
struct ErrorArmsAlterTarget<'a> {
    output_routes: &'a mut ProcessorOutputs,
    error_arms: &'a mut ErrorArms,
}

impl ErrorArmsAlterTarget<'_> {
    fn apply(
        &mut self,
        operation: &AlterErrorArmsOperation,
    ) -> error_stack::Result<(), AlterErrorArmsError> {
        match operation {
            AlterErrorArmsOperation::AlterErrorArms { alteration } => self
                .error_arms
                .apply_alteration(alteration)
                .change_context(AlterErrorArmsError::ErrorArms),
            AlterErrorArmsOperation::AlterRouteErrorArms { relay, alteration } => {
                let index = self.unique_route_index(relay)?;
                self.output_routes.routes[index]
                    .error_arms
                    .apply_alteration(alteration)
                    .change_context_lazy(|| AlterErrorArmsError::RouteErrorArms {
                        relay: relay.clone(),
                    })
            }
        }
    }

    fn unique_route_index(
        &self,
        relay: &RelayName,
    ) -> error_stack::Result<usize, AlterErrorArmsError> {
        let mut found = None;
        for (index, route) in self.output_routes.routes.iter().enumerate() {
            if route.relay != *relay {
                continue;
            }
            if found.is_some() {
                return Err(Report::new(AlterErrorArmsError::RouteTargetAmbiguous {
                    relay: relay.clone(),
                }));
            }
            found = Some(index);
        }
        match found {
            Some(index) => Ok(index),
            None => Err(Report::new(AlterErrorArmsError::RouteTargetNotFound {
                relay: relay.clone(),
            })),
        }
    }
}

/// Checks that an alteration names the stored processor, of `kind`, before any of it applies.
fn ensure_altered_name(
    kind: crate::ModelKind,
    stored: crate::ModelName,
    requested: crate::ModelName,
) -> error_stack::Result<(), AlterErrorArmsError> {
    if stored == requested {
        return Ok(());
    }
    Err(Report::new(AlterErrorArmsError::NameMismatch {
        kind,
        stored,
        requested,
    }))
}

macro_rules! fixed_processor_alteration {
    ($(#[$doc:meta])* $alter:ident { $field:ident: $name:ty, $operation:ty }, $create:ident $(<$version:ident>)?, $kind:expr) => {
        $(#[$doc])*
        #[derive(
            Debug,
            Clone,
            PartialEq,
            Eq,
            Serialize,
            Deserialize,
            Archive,
            RkyvSerialize,
            RkyvDeserialize,
        )]
        pub struct $alter {
            pub $field: $name,
            pub operations: Vec<$operation>,
        }

        impl$(<$version: Clone>)? $create$(<$version>)? {
            /// Applies every operation of `alter` to a copy, and keeps the copy only when every
            /// operation applies.
            pub fn apply_alter(
                &mut self,
                alter: &$alter,
            ) -> error_stack::Result<(), AlterErrorArmsError> {
                ensure_altered_name(
                    $kind,
                    crate::ModelName::from(&self.name),
                    crate::ModelName::from(&alter.$field),
                )?;
                let mut candidate = self.clone();
                for operation in &alter.operations {
                    candidate.apply_alter_operation(operation)?;
                }
                *self = candidate;
                Ok(())
            }

            fn error_arms_alter_target(&mut self) -> ErrorArmsAlterTarget<'_> {
                ErrorArmsAlterTarget {
                    output_routes: &mut self.output_routes,
                    error_arms: &mut self.error_arms,
                }
            }
        }
    };
}

macro_rules! host_processor_alteration {
    ($create:ident $(<$version:ident>)?) => {
        impl$(<$version: Clone>)? $create$(<$version>)? {
            fn apply_alter_operation(
                &mut self,
                operation: &AlterHostProcessorOperation,
            ) -> error_stack::Result<(), AlterErrorArmsError> {
                match operation {
                    AlterHostProcessorOperation::ErrorArms(operation) => {
                        self.error_arms_alter_target().apply(operation)
                    }
                    AlterHostProcessorOperation::AlterMemoryRequest { alteration } => {
                        self.memory_request = alteration.request();
                        Ok(())
                    }
                }
            }
        }
    };
}

fixed_processor_alteration!(
    /// `ALTER WINDOW PROCESSOR <name> <operation>, …`.
    AlterWindowProcessor {
        window_processor: WindowProcessorName,
        AlterHostProcessorOperation
    },
    CreateWindowProcessor,
    crate::ModelKind::WindowProcessor
);
host_processor_alteration!(CreateWindowProcessor);
fixed_processor_alteration!(
    /// `ALTER CORRELATOR <name> <operation>, …`.
    AlterCorrelator {
        correlator: CorrelatorName,
        AlterHostProcessorOperation
    },
    CreateCorrelator,
    crate::ModelKind::Correlator
);
host_processor_alteration!(CreateCorrelator);
fixed_processor_alteration!(
    /// `ALTER INFERENCER <name> <operation>, …`.
    AlterInferencer {
        inferencer: InferencerName,
        AlterErrorArmsOperation
    },
    CreateInferencer<Version>,
    crate::ModelKind::Inferencer
);
fixed_processor_alteration!(
    /// `ALTER WASM PROCESSOR <name> <operation>, …`.
    AlterWasmProcessor {
        wasm_processor: WasmProcessorName,
        AlterHostProcessorOperation
    },
    CreateWasmProcessor<Version>,
    crate::ModelKind::WasmProcessor
);
host_processor_alteration!(CreateWasmProcessor<Version>);

impl<Version: Clone> CreateInferencer<Version> {
    fn apply_alter_operation(
        &mut self,
        operation: &AlterErrorArmsOperation,
    ) -> error_stack::Result<(), AlterErrorArmsError> {
        self.error_arms_alter_target().apply(operation)
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateWindowProcessor {
    pub labels: crate::EntityLabels,
    /// `MEMORY REQUEST <bytes>`, absent where the statement writes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_request: Option<crate::MemoryRequest>,
    pub name: WindowProcessorName,
    pub from: ProcessorInputs,
    pub output_routes: ProcessorOutputs,
    pub parametrized_by: NodeParametrization,
    pub width: WindowBound,
    pub step: WindowBound,
    pub state_limit: WindowStateLimit,
    #[serde(default)]
    pub mode: AckMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_where: Option<crate::Expression>,
    pub materialized_state: Vec<crate::MaterializedStateDependency>,
    /// What the node does with the errors that happen before a record reaches a route, tried in
    /// the order it writes them.
    pub error_arms: ErrorArms,
}

impl CreateWindowProcessor {
    /// The part of this definition that gives the rows a window retains their meaning: everything
    /// but its labels, its memory request and its error arms. An arm decides what becomes of an
    /// error, so two definitions that differ only there go on from each other's state.
    pub fn state_definition(&self) -> Self {
        let mut definition = self.clone();
        definition.labels = crate::EntityLabels::default();
        definition.memory_request = None;
        definition.error_arms = ErrorArms::NONE;
        for route in &mut definition.output_routes.routes {
            route.error_arms = ErrorArms::NONE;
        }
        definition
    }
}

/// The state allowance of one concrete window branch. Sketch windows require a byte limit.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum WindowStateLimit {
    Unbounded,
    MaxBytes(NonZeroU64),
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct WindowBound {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub messages: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<String>,
}

impl WindowBound {
    /// The positive width of a window bounded only by a message count.
    pub fn fixed_message_width(&self) -> Option<NonZeroU64> {
        if self.duration.is_some() {
            return None;
        }
        match self.messages {
            Some(messages) => NonZeroU64::new(messages),
            None => None,
        }
    }

    /// A bound counted in messages alone.
    pub fn of_messages(messages: u64) -> Self {
        Self {
            messages: Some(messages),
            duration: None,
        }
    }

    /// A bound measured in time alone.
    pub fn of_duration(duration: String) -> Self {
        Self {
            messages: None,
            duration: Some(duration),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.messages.is_none() && self.duration.is_none()
    }

    pub fn to_describe_string(&self) -> String {
        let mut parts = Vec::new();
        if let Some(messages) = self.messages {
            parts.push(format!("{messages} MESSAGES"));
        }
        if let Some(duration) = &self.duration {
            parts.push(format!("{duration} DURATION"));
        }
        parts.join(" ")
    }
}

#[cfg(test)]
#[path = "processor_tests.rs"]
mod tests;
