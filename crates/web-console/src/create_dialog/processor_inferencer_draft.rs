//! The model binding, tensors and carried state of a visual inferencer until they become its
//! Model.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser editing of an inferencer's required `WORKING MEMORY` choice with the
//!   consequence each choice has, its ordered `INPUTS` mappings, each filled by an expression over
//!   the live input or by one whole field of the state schema, the carried state `STATE SCHEMA`
//!   names with each listed field's tensor, `INITIALIZE` value and `SAVE` output, its ordered
//!   `OUTPUT SCHEMA` declarations, every tensor's dense shape, the input fields its mapping picker
//!   inserts, the generated fields its routes may read, the execution mode its shapes imply, and
//!   their conversion to the inferencer Model's working memory, tensors and state declaration.
//! - **Depends on.** Typed tensor vocabulary and its execution-mode rule, expression parsing, the
//!   shared processor binding draft and selected references.
//! - **Must not know.** ONNX inspection, the fields or types a schema declares, tensor conversion
//!   or model execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{fmt, num::NonZeroU32};

use error_stack::{Report, ResultExt as _};
use indexmap::{IndexMap, map::Entry};
use nervix_models::{
    FieldName, FieldReference, FieldScope, InferencerExecutionMode, InferencerInputSource,
    InferencerStateDeclaration, InferencerStateInitial, InferencerStateInitialization,
    InferencerStateSave, InferencerTensorDeclaration, InferencerTensorDimension,
    InferencerTensorElementType, InferencerTensorMapping, InferencerTensorRepresentation,
    InferencerTensorSchema, InferencerTensorSchemaError, InferencerWorkingMemory, ModelKind,
    NodeRef, SchemaName,
};
use nervix_plexus::parse_expression;
use strum::Display;

use super::{
    SelectedReference,
    inserted_reference::InsertedReference,
    processor_binding_draft::{ProcessorBinding, ProcessorBindingDraft},
    processor_draft::ProcessorDraftError,
};

/// One of the two ordered tensor lists every inferencer declares, spelled as Plexus writes its
/// clause. The language requires at least one tensor in each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Display)]
pub(super) enum TensorList {
    #[strum(serialize = "INPUTS")]
    Inputs,
    #[strum(serialize = "OUTPUT SCHEMA")]
    Outputs,
}

/// One change to a tensor list's order, or to which of its tensors is edited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TensorListEdit {
    Select(usize),
    Add,
    RemoveActive,
    MoveActiveUp,
    MoveActiveDown,
}

/// The dense shape a shape editor edits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EditedShape {
    /// The `INPUTS` tensor being edited, while an expression fills it.
    Input,
    /// The tensor of the state field being edited, which the field's `INPUTS` binding and its
    /// `SAVE` output both declare.
    StateField,
    /// The `OUTPUT SCHEMA` tensor being edited.
    Output,
}

/// The kind of one axis, as its choice shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DimensionKind {
    Size,
    Dynamic,
    Batch,
}

/// One tensor of one list, as a refusal names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TensorPosition {
    pub(super) list: TensorList,
    /// The tensor's place in its list, counted from one as the form shows it.
    pub(super) number: usize,
}

impl fmt::Display for TensorPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} tensor {}", self.list, self.number)
    }
}

/// One axis of a tensor shape as edited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DimensionDraft {
    /// A fixed size, kept exactly as typed until the shape builds.
    Size(String),
    Dynamic,
    Batch,
}

impl DimensionDraft {
    pub(super) fn kind(&self) -> DimensionKind {
        match self {
            Self::Size(_) => DimensionKind::Size,
            Self::Dynamic => DimensionKind::Dynamic,
            Self::Batch => DimensionKind::Batch,
        }
    }

    /// The axis, while its size reads as the positive whole number the language requires.
    fn dimension(&self) -> Option<InferencerTensorDimension> {
        match self {
            Self::Size(text) => match text.trim().parse::<NonZeroU32>() {
                Ok(size) => Some(InferencerTensorDimension::Fixed(size)),
                Err(_) => None,
            },
            Self::Dynamic => Some(InferencerTensorDimension::Dynamic),
            Self::Batch => Some(InferencerTensorDimension::Batch),
        }
    }
}

/// A dense tensor's representation, element type and ordered axes as edited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TensorShapeDraft {
    pub(super) representation: InferencerTensorRepresentation,
    pub(super) element_type: InferencerTensorElementType,
    pub(super) dimensions: Vec<DimensionDraft>,
}

impl Default for TensorShapeDraft {
    /// One axis to size: most tensors have at least one, and an axis is removable for a scalar.
    fn default() -> Self {
        Self {
            representation: InferencerTensorRepresentation::Dense,
            element_type: InferencerTensorElementType::F32,
            dimensions: vec![DimensionDraft::Size(String::new())],
        }
    }
}

impl TensorShapeDraft {
    /// The shape, while every axis reads.
    fn schema(&self) -> Option<InferencerTensorSchema> {
        let mut dimensions = Vec::with_capacity(self.dimensions.len());
        for dimension in &self.dimensions {
            dimensions.push(dimension.dimension()?);
        }
        Some(InferencerTensorSchema {
            representation: self.representation,
            element_type: self.element_type,
            dimensions,
        })
    }

    /// The shape, or the refusal `unread` gives for the first axis, counted from one, whose size
    /// does not read.
    fn build(
        &self,
        unread: impl Fn(usize) -> ProcessorDraftError,
    ) -> error_stack::Result<InferencerTensorSchema, ProcessorDraftError> {
        let mut dimensions = Vec::with_capacity(self.dimensions.len());
        for (index, dimension) in self.dimensions.iter().enumerate() {
            let Some(dimension) = dimension.dimension() else {
                return Err(Report::new(unread(index + 1)));
            };
            dimensions.push(dimension);
        }
        Ok(InferencerTensorSchema {
            representation: self.representation,
            element_type: self.element_type,
            dimensions,
        })
    }

    pub(super) fn add_dimension(&mut self) {
        self.dimensions.push(DimensionDraft::Size(String::new()));
    }

    pub(super) fn remove_dimension(&mut self, axis: usize) {
        if axis < self.dimensions.len() {
            self.dimensions.remove(axis);
        }
    }

    /// Makes `axis` a dimension of `kind`. A size keeps the text it already holds.
    pub(super) fn set_kind(&mut self, axis: usize, kind: DimensionKind) {
        let Some(dimension) = self.dimensions.get_mut(axis) else {
            return;
        };
        if dimension.kind() == kind {
            return;
        }
        *dimension = match kind {
            DimensionKind::Size => DimensionDraft::Size(String::new()),
            DimensionKind::Dynamic => DimensionDraft::Dynamic,
            DimensionKind::Batch => DimensionDraft::Batch,
        };
    }

    pub(super) fn set_size(&mut self, axis: usize, text: String) {
        if let Some(DimensionDraft::Size(size)) = self.dimensions.get_mut(axis) {
            *size = text;
        }
    }

    /// The text of `axis` while it is a size.
    pub(super) fn size_text(&self, axis: usize) -> String {
        match self.dimensions.get(axis) {
            Some(DimensionDraft::Size(text)) => text.clone(),
            Some(DimensionDraft::Dynamic | DimensionDraft::Batch) | None => String::new(),
        }
    }

    pub(super) fn dimension_kind(&self, axis: usize) -> Option<DimensionKind> {
        self.dimensions.get(axis).map(DimensionDraft::kind)
    }
}

/// What fills one `INPUTS` mapping on every call, as edited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum InputSourceDraft {
    /// An expression over the live input, kept exactly as typed until the draft builds, and the
    /// dense shape declared for it.
    Expression {
        shape: TensorShapeDraft,
        expression: String,
    },
    /// The field of the state schema the model receives whole, none until one is chosen. Its
    /// tensor is the one the carried state declares for that field.
    State(Option<SelectedReference<FieldName>>),
}

impl Default for InputSourceDraft {
    /// An expression to write and a shape to size, as most model inputs are filled.
    fn default() -> Self {
        Self::Expression {
            shape: TensorShapeDraft::default(),
            expression: String::new(),
        }
    }
}

/// Which of the two sources a mapping reads, as its choice shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InputSourceKind {
    Expression,
    State,
}

impl InputSourceDraft {
    pub(super) fn kind(&self) -> InputSourceKind {
        match self {
            Self::Expression { .. } => InputSourceKind::Expression,
            Self::State(_) => InputSourceKind::State,
        }
    }
}

/// One `INPUTS` mapping: the model input it fills and what fills it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct TensorMappingDraft {
    pub(super) tensor: String,
    pub(super) source: InputSourceDraft,
}

impl TensorMappingDraft {
    /// Makes the mapping read `kind`. A mapping that already reads it keeps what it holds, and one
    /// that changes its source starts the new one empty.
    pub(super) fn read_from(&mut self, kind: InputSourceKind) {
        if self.source.kind() == kind {
            return;
        }
        self.source = match kind {
            InputSourceKind::Expression => InputSourceDraft::default(),
            InputSourceKind::State => InputSourceDraft::State(None),
        };
    }

    /// The expression of a mapping an expression fills, as typed.
    pub(super) fn expression(&self) -> Option<&str> {
        match &self.source {
            InputSourceDraft::Expression { expression, .. } => Some(expression),
            InputSourceDraft::State(_) => None,
        }
    }

    /// Replaces the expression of a mapping an expression fills; a mapping that reads a state
    /// field has none.
    pub(super) fn set_expression(&mut self, text: String) {
        if let InputSourceDraft::Expression { expression, .. } = &mut self.source {
            *expression = text;
        }
    }

    /// The state field a mapping that reads one has chosen.
    pub(super) fn state_field(&self) -> Option<&SelectedReference<FieldName>> {
        match &self.source {
            InputSourceDraft::State(field) => field.as_ref(),
            InputSourceDraft::Expression { .. } => None,
        }
    }

    fn shape(&self) -> Option<&TensorShapeDraft> {
        match &self.source {
            InputSourceDraft::Expression { shape, .. } => Some(shape),
            InputSourceDraft::State(_) => None,
        }
    }

    fn shape_mut(&mut self) -> Option<&mut TensorShapeDraft> {
        match &mut self.source {
            InputSourceDraft::Expression { shape, .. } => Some(shape),
            InputSourceDraft::State(_) => None,
        }
    }

    /// The mapping, or the first missing or unreadable part of it: the model input's name, then
    /// its shape and expression, or the state field it reads and that field's tensor in `state`.
    fn build(
        &self,
        position: TensorPosition,
        state: Option<&StateDraft>,
    ) -> error_stack::Result<InferencerTensorMapping, ProcessorDraftError> {
        let tensor = tensor_name(
            &self.tensor,
            ProcessorDraftError::TensorName { tensor: position },
        )?;
        match &self.source {
            InputSourceDraft::Expression { shape, expression } => {
                let schema = shape.build(|axis| ProcessorDraftError::TensorDimension {
                    tensor: position,
                    axis,
                })?;
                let expression = parse_expression(expression.trim())
                    .change_context(ProcessorDraftError::TensorExpression { tensor: position })?;
                Ok(InferencerTensorMapping {
                    tensor,
                    schema,
                    source: InferencerInputSource::from(expression),
                })
            }
            InputSourceDraft::State(field) => {
                let Some(field) = field else {
                    return Err(Report::new(ProcessorDraftError::InputStateField {
                        tensor: position,
                    }));
                };
                let Some(field) = field.current_name() else {
                    return Err(Report::new(ProcessorDraftError::InputStateFieldChanged {
                        tensor: position,
                    }));
                };
                let listed = match state {
                    Some(state) => state.fields.get(field),
                    None => None,
                };
                let Some(listed) = listed else {
                    return Err(Report::new(ProcessorDraftError::InputStateFieldUnlisted {
                        tensor: position,
                        field: field.clone(),
                    }));
                };
                let schema = listed.tensor(field)?;
                Ok(InferencerTensorMapping {
                    tensor,
                    schema,
                    source: InferencerInputSource::State(field.clone()),
                })
            }
        }
    }
}

/// A state field's `INITIALIZE` choice as edited.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum StateInitialDraft {
    #[default]
    Unselected,
    Zeros,
    /// A constant expression, kept exactly as typed until the draft builds.
    Constant(String),
}

/// Whether a listed state field still belongs to the state schema the draft selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StateFieldContext {
    Current,
    /// Listed from a schema or a domain the draft has since left: shown, but not written until it
    /// is chosen again.
    Changed,
}

/// One field of the state schema as the carried state lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StateFieldDraft {
    pub(super) context: StateFieldContext,
    /// The dense tensor the field is carried as, which its type implies: `F32` has no axis and
    /// `ARRAY<F32, 2>` one axis of 2. The field's `INPUTS` binding and its `SAVE` output both
    /// declare it.
    pub(super) shape: TensorShapeDraft,
    /// The field's first value in a fresh branch.
    pub(super) initial: StateInitialDraft,
    /// The model output port the field's next value comes from, kept exactly as typed.
    pub(super) save: String,
}

impl StateFieldDraft {
    /// A field listed just now: one axis to size, and its `INITIALIZE` value and `SAVE` output
    /// still to choose.
    fn listed() -> Self {
        Self {
            context: StateFieldContext::Current,
            shape: TensorShapeDraft::default(),
            initial: StateInitialDraft::Unselected,
            save: String::new(),
        }
    }

    /// The type the field's tensor carries, as a schema writes it, once every axis reads. The
    /// state schema must declare the field with exactly this type.
    pub(super) fn carried_type(&self) -> Option<String> {
        let schema = self.shape.schema()?;
        Some(schema.message_type().to_canonical_plexus())
    }

    /// The tensor `field` is carried as, or a refusal naming its first unreadable axis.
    fn tensor(
        &self,
        field: &FieldName,
    ) -> error_stack::Result<InferencerTensorSchema, ProcessorDraftError> {
        self.shape
            .build(|axis| ProcessorDraftError::StateFieldDimension {
                field: field.clone(),
                axis,
            })
    }

    /// The first value of `field`, or the refusal of a missing choice or an unreadable constant.
    fn initial_value(
        &self,
        field: &FieldName,
    ) -> error_stack::Result<InferencerStateInitial, ProcessorDraftError> {
        match &self.initial {
            StateInitialDraft::Unselected => Err(Report::new(ProcessorDraftError::StateInitial {
                field: field.clone(),
            })),
            StateInitialDraft::Zeros => Ok(InferencerStateInitial::Zeros),
            StateInitialDraft::Constant(text) => {
                let constant = parse_expression(text.trim()).change_context(
                    ProcessorDraftError::StateConstant {
                        field: field.clone(),
                    },
                )?;
                Ok(InferencerStateInitial::Constant(constant))
            }
        }
    }
}

/// The carried state `STATE SCHEMA` declares, as edited.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct StateDraft {
    /// The internal schema whose fields name the carried state, none until it is chosen.
    pub(super) schema: Option<SelectedReference<SchemaName>>,
    /// The listed fields, each at most once as a schema declares it once, in the order
    /// `INITIALIZE` and `SAVE` write them.
    pub(super) fields: IndexMap<FieldName, StateFieldDraft>,
    /// The place of the field being edited.
    pub(super) active: usize,
}

impl StateDraft {
    /// The selected schema, while it still belongs to the draft's context.
    pub(super) fn current_schema(&self) -> Option<&SchemaName> {
        match &self.schema {
            Some(schema) => schema.current_name(),
            None => None,
        }
    }

    /// Whether `node` is the current state schema.
    pub(super) fn selects_schema(&self, node: &NodeRef) -> bool {
        match &self.schema {
            Some(schema) => schema.selects(ModelKind::Schema, node),
            None => false,
        }
    }

    /// Whether `field` is listed and belongs to the selected schema.
    pub(super) fn lists_current(&self, field: &FieldName) -> bool {
        match self.fields.get(field) {
            Some(listed) => listed.context == StateFieldContext::Current,
            None => false,
        }
    }

    /// The field being edited, with its name.
    pub(super) fn active_field(&self) -> Option<(&FieldName, &StateFieldDraft)> {
        self.fields.get_index(self.active)
    }

    pub(super) fn active_field_mut(&mut self) -> Option<&mut StateFieldDraft> {
        match self.fields.get_index_mut(self.active) {
            Some((_, listed)) => Some(listed),
            None => None,
        }
    }

    /// Edits the field at `index`; a place past the end keeps the field being edited.
    pub(super) fn select_listed(&mut self, index: usize) {
        if index < self.fields.len() {
            self.active = index;
        }
    }

    /// Moves the field being edited one place earlier or later; a field already at that end stays.
    pub(super) fn move_active(&mut self, up: bool) {
        let other = if up {
            self.active.checked_sub(1)
        } else if self.active + 1 < self.fields.len() {
            Some(self.active + 1)
        } else {
            None
        };
        if let Some(other) = other {
            self.fields.swap_indices(self.active, other);
            self.active = other;
        }
    }

    /// Removes the field being edited; the one after it, or else the one before, is edited next.
    pub(super) fn remove_active(&mut self) {
        if self.fields.shift_remove_index(self.active).is_some() {
            self.active = match self.fields.len().checked_sub(1) {
                Some(last) => self.active.min(last),
                None => 0,
            };
        }
    }

    /// Selects `node` as the state schema, and reports whether it names another schema than the
    /// one selected before. Fields listed from another schema stay visible, but must be chosen
    /// again; selecting the same schema again keeps each listed field as it is.
    fn select_schema(&mut self, node: &NodeRef) -> bool {
        if node.kind != ModelKind::Schema {
            return false;
        }
        let selected = SchemaName::from(&node.identifier);
        let changed = match &self.schema {
            Some(schema) => *schema.name() != selected,
            None => true,
        };
        if changed {
            self.mark_fields_changed();
        }
        self.schema = Some(SelectedReference::chosen(selected));
        changed
    }

    /// Lists `field` at the end and edits it. A field already listed keeps its place and what it
    /// holds, and becomes current again if it was listed from a schema the draft has since left.
    fn select_field(&mut self, field: FieldName) {
        let index = match self.fields.entry(field) {
            Entry::Occupied(mut listed) => {
                listed.get_mut().context = StateFieldContext::Current;
                listed.index()
            }
            Entry::Vacant(unlisted) => {
                let index = unlisted.index();
                unlisted.insert(StateFieldDraft::listed());
                index
            }
        };
        self.active = index;
    }

    fn mark_fields_changed(&mut self) {
        for listed in self.fields.values_mut() {
            listed.context = StateFieldContext::Changed;
        }
    }

    /// Requires the schema and every listed field again, after the draft moved to another domain.
    fn invalidate(&mut self) {
        if let Some(schema) = &mut self.schema {
            schema.invalidate();
        }
        self.mark_fields_changed();
    }

    /// The declaration, or the first missing or unreadable part of it in form order: the schema,
    /// then each listed field's `INITIALIZE` value, `SAVE` output port and tensor.
    fn build(&self) -> error_stack::Result<InferencerStateDeclaration, ProcessorDraftError> {
        let schema = match &self.schema {
            Some(schema) => schema
                .current_name()
                .ok_or_else(|| Report::new(ProcessorDraftError::StateSchemaChanged))?,
            None => return Err(Report::new(ProcessorDraftError::StateSchema)),
        };
        if self.fields.is_empty() {
            return Err(Report::new(ProcessorDraftError::StateFields));
        }
        let mut initialize = Vec::with_capacity(self.fields.len());
        let mut save = Vec::with_capacity(self.fields.len());
        for (field, listed) in &self.fields {
            if listed.context == StateFieldContext::Changed {
                return Err(Report::new(ProcessorDraftError::StateFieldChanged {
                    field: field.clone(),
                }));
            }
            let value = listed.initial_value(field)?;
            let port = tensor_name(
                &listed.save,
                ProcessorDraftError::StateSave {
                    field: field.clone(),
                },
            )?;
            let schema = listed.tensor(field)?;
            initialize.push(InferencerStateInitialization {
                field: field.clone(),
                value,
            });
            save.push(InferencerStateSave {
                field: field.clone(),
                output: InferencerTensorDeclaration {
                    tensor: port,
                    schema,
                },
            });
        }
        Ok(InferencerStateDeclaration {
            schema: schema.clone(),
            initialize,
            save,
        })
    }
}

/// One `OUTPUT SCHEMA` declaration: the model output whose values the routes read as a generated
/// field of the same name, and its shape.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct TensorDeclarationDraft {
    pub(super) tensor: String,
    pub(super) shape: TensorShapeDraft,
}

/// An ordered list of drafts and the one being edited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OrderedDrafts<T> {
    pub(super) items: Vec<T>,
    pub(super) active: usize,
}

impl<T: Default> OrderedDrafts<T> {
    /// One empty entry to fill, for a list the language requires at least one of.
    fn one() -> Self {
        Self {
            items: vec![T::default()],
            active: 0,
        }
    }

    pub(super) fn active(&self) -> Option<&T> {
        self.items.get(self.active)
    }

    pub(super) fn active_mut(&mut self) -> Option<&mut T> {
        self.items.get_mut(self.active)
    }

    pub(super) fn add(&mut self) {
        self.items.push(T::default());
        self.active = self.items.len() - 1;
    }

    pub(super) fn remove_active(&mut self) {
        if self.active < self.items.len() {
            self.items.remove(self.active);
            self.active = match self.items.len().checked_sub(1) {
                Some(last) => self.active.min(last),
                None => 0,
            };
        }
    }

    pub(super) fn move_active(&mut self, up: bool) {
        let other = if up {
            self.active.checked_sub(1)
        } else if self.active + 1 < self.items.len() {
            Some(self.active + 1)
        } else {
            None
        };
        if let Some(other) = other {
            self.items.swap(self.active, other);
            self.active = other;
        }
    }

    fn apply(&mut self, edit: TensorListEdit) {
        match edit {
            TensorListEdit::Select(index) => {
                if index < self.items.len() {
                    self.active = index;
                }
            }
            TensorListEdit::Add => self.add(),
            TensorListEdit::RemoveActive => self.remove_active(),
            TensorListEdit::MoveActiveUp => self.move_active(true),
            TensorListEdit::MoveActiveDown => self.move_active(false),
        }
    }
}

/// What only an inferencer declares: the model it loads, the working memory its branches keep,
/// the tensors it exchanges with the model and the state it carries between them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct InferencerDraft {
    pub(super) binding: ProcessorBindingDraft,
    /// The `WORKING MEMORY` the author chose, none until they choose one: the language gives it
    /// no default.
    pub(super) working_memory: Option<InferencerWorkingMemory>,
    pub(super) inputs: OrderedDrafts<TensorMappingDraft>,
    /// The carried state, none for a model that carries none.
    pub(super) state: Option<StateDraft>,
    pub(super) outputs: OrderedDrafts<TensorDeclarationDraft>,
}

impl Default for InferencerDraft {
    /// One input and one output tensor to fill, since the language requires both lists, no
    /// state, which only a stateful model carries, and no working memory until it is chosen.
    fn default() -> Self {
        Self {
            binding: ProcessorBindingDraft::default(),
            working_memory: None,
            inputs: OrderedDrafts::one(),
            state: None,
            outputs: OrderedDrafts::one(),
        }
    }
}

/// What `working_memory` keeps from one model run to the next, stated in the inferencer's own
/// terms, or what the author still has to choose.
pub(super) fn working_memory_consequence(
    working_memory: Option<InferencerWorkingMemory>,
) -> &'static str {
    match working_memory {
        None => {
            "Choose what each branch's model keeps between runs; WORKING MEMORY has no default."
        }
        Some(InferencerWorkingMemory::Released) => {
            "RELEASED frees a run's working memory when the run ends, so between runs each branch \
             holds only its model. Every run allocates its intermediate tensors again."
        }
        Some(InferencerWorkingMemory::Retained) => {
            "RETAINED keeps each branch's working memory for its next run, up to the largest \
             run's, until the branch ends. No memory budget counts it; choose it only for a model \
             you measured to need it."
        }
    }
}

/// The checked binding, working memory, tensors and state declaration of an inferencer.
pub(super) struct InferencerParts {
    pub(super) binding: ProcessorBinding,
    pub(super) working_memory: InferencerWorkingMemory,
    pub(super) inputs: Vec<InferencerTensorMapping>,
    pub(super) state: Option<InferencerStateDeclaration>,
    pub(super) output_schema: Vec<InferencerTensorDeclaration>,
}

/// A tensor or port name as a refusal requires it: present, and kept exactly as typed.
fn tensor_name(
    text: &str,
    refusal: ProcessorDraftError,
) -> error_stack::Result<String, ProcessorDraftError> {
    if text.trim().is_empty() {
        return Err(Report::new(refusal));
    }
    Ok(text.to_string())
}

impl InferencerDraft {
    /// The binding, tensors and state, or the first missing or unreadable one in form order. How
    /// the tensors' axes combine into an execution mode is the inferencer Model's rule, which the
    /// form shows through `execution_mode` and the server applies.
    pub(super) fn build(&self) -> error_stack::Result<InferencerParts, ProcessorDraftError> {
        let binding = self.binding.build()?;
        let Some(working_memory) = self.working_memory else {
            return Err(Report::new(ProcessorDraftError::WorkingMemory));
        };
        let inputs = self.build_inputs()?;
        let state = match &self.state {
            Some(state) => Some(state.build()?),
            None => None,
        };
        let output_schema = self.build_outputs()?;
        Ok(InferencerParts {
            binding,
            working_memory,
            inputs,
            state,
            output_schema,
        })
    }

    fn build_inputs(
        &self,
    ) -> error_stack::Result<Vec<InferencerTensorMapping>, ProcessorDraftError> {
        if self.inputs.items.is_empty() {
            return Err(Report::new(ProcessorDraftError::Tensors {
                list: TensorList::Inputs,
            }));
        }
        let mut inputs = Vec::with_capacity(self.inputs.items.len());
        for (index, mapping) in self.inputs.items.iter().enumerate() {
            let position = TensorPosition {
                list: TensorList::Inputs,
                number: index + 1,
            };
            inputs.push(mapping.build(position, self.state.as_ref())?);
        }
        Ok(inputs)
    }

    fn build_outputs(
        &self,
    ) -> error_stack::Result<Vec<InferencerTensorDeclaration>, ProcessorDraftError> {
        if self.outputs.items.is_empty() {
            return Err(Report::new(ProcessorDraftError::Tensors {
                list: TensorList::Outputs,
            }));
        }
        let mut outputs = Vec::with_capacity(self.outputs.items.len());
        for (index, declaration) in self.outputs.items.iter().enumerate() {
            let position = TensorPosition {
                list: TensorList::Outputs,
                number: index + 1,
            };
            let tensor = tensor_name(
                &declaration.tensor,
                ProcessorDraftError::TensorName { tensor: position },
            )?;
            let schema = declaration
                .shape
                .build(|axis| ProcessorDraftError::TensorDimension {
                    tensor: position,
                    axis,
                })?;
            outputs.push(InferencerTensorDeclaration { tensor, schema });
        }
        Ok(outputs)
    }

    /// The listed state field `field` names, while the inferencer carries state that lists it.
    fn listed_state_field(&self, field: &FieldName) -> Option<&StateFieldDraft> {
        match &self.state {
            Some(state) => state.fields.get(field),
            None => None,
        }
    }

    /// The execution mode the tensor shapes imply, by the inferencer Model's rule, once every
    /// axis of every tensor reads: per message, batched, or the refusal of shapes that mix them
    /// or give a stateful model a `BATCH` axis. A state field's tensor counts as its `INPUTS`
    /// binding and its `SAVE` output, as the Model declares it twice.
    pub(super) fn execution_mode(
        &self,
    ) -> Option<error_stack::Result<InferencerExecutionMode, InferencerTensorSchemaError>> {
        let mut shapes = Vec::new();
        for mapping in &self.inputs.items {
            let shape = match &mapping.source {
                InputSourceDraft::Expression { shape, .. } => Some(shape),
                // A binding shares its field's tensor, which a field the state does not list
                // yet has no shape for.
                InputSourceDraft::State(field) => match field {
                    Some(field) => self
                        .listed_state_field(field.name())
                        .map(|listed| &listed.shape),
                    None => None,
                },
            };
            if let Some(shape) = shape {
                shapes.push((mapping.tensor.clone(), shape.schema()?));
            }
        }
        for declaration in &self.outputs.items {
            shapes.push((declaration.tensor.clone(), declaration.shape.schema()?));
        }
        if let Some(state) = &self.state {
            for listed in state.fields.values() {
                shapes.push((listed.save.clone(), listed.shape.schema()?));
            }
        }
        let tensors = shapes
            .iter()
            .map(|(tensor, schema)| (tensor.as_str(), schema));
        Some(InferencerExecutionMode::of_tensors(
            tensors,
            self.state.is_some(),
        ))
    }

    /// The generated fields route construction reads: each declared output tensor whose name is
    /// a field name, in declaration order.
    pub(super) fn generated_fields(&self) -> Vec<FieldName> {
        let mut fields = Vec::new();
        for declaration in &self.outputs.items {
            if let Ok(field) = FieldName::parse(&declaration.tensor) {
                fields.push(field);
            }
        }
        fields
    }

    /// Appends `field` of the live input to the expression of the active `INPUTS` mapping, the
    /// one place an inferencer reads its input. A mapping that reads a state field takes none.
    pub(super) fn insert_input_field(&mut self, field: FieldName) {
        let Some(mapping) = self.inputs.active_mut() else {
            return;
        };
        if let InputSourceDraft::Expression { expression, .. } = &mut mapping.source {
            InsertedReference::Field(FieldReference::scoped(FieldScope::Input, field))
                .append_to(expression);
        }
    }

    /// What fills the `INPUTS` mapping being edited.
    pub(super) fn active_source(&self) -> Option<InputSourceKind> {
        self.inputs.active().map(|mapping| mapping.source.kind())
    }

    /// Makes the `INPUTS` mapping being edited read `kind`.
    pub(super) fn read_active_input_from(&mut self, kind: InputSourceKind) {
        if let Some(mapping) = self.inputs.active_mut() {
            mapping.read_from(kind);
        }
    }

    /// Binds the `INPUTS` mapping being edited, while it reads a state field, to `field`.
    pub(super) fn bind_active_input(&mut self, field: FieldName) {
        if let Some(mapping) = self.inputs.active_mut()
            && let InputSourceDraft::State(bound) = &mut mapping.source
        {
            *bound = Some(SelectedReference::chosen(field));
        }
    }

    /// Whether the `INPUTS` mapping being edited currently reads `field` of the state schema.
    pub(super) fn active_input_reads(&self, field: &FieldName) -> bool {
        let bound = match self.inputs.active() {
            Some(mapping) => mapping.state_field(),
            None => None,
        };
        match bound {
            Some(bound) => bound.current_name() == Some(field),
            None => false,
        }
    }

    /// The tensor the `INPUTS` mapping being edited receives its state field as, once the carried
    /// state lists that field and every axis of its tensor reads.
    pub(super) fn active_input_state_tensor(&self) -> Option<InferencerTensorSchema> {
        let field = self.inputs.active()?.state_field()?;
        self.listed_state_field(field.name())?.shape.schema()
    }

    /// Starts carrying state; state already carried keeps what it holds.
    pub(super) fn carry_state(&mut self) {
        if self.state.is_none() {
            self.state = Some(StateDraft::default());
        }
    }

    /// Stops carrying state. A mapping that reads a state field keeps its choice, which the draft
    /// refuses until the mapping reads another source or state is carried again.
    pub(super) fn remove_state(&mut self) {
        self.state = None;
    }

    /// Selects `node` as the state schema. Another schema requires its fields again, in the
    /// carried state and in every mapping that reads one.
    pub(super) fn select_state_schema(&mut self, node: &NodeRef) {
        let changed = match &mut self.state {
            Some(state) => state.select_schema(node),
            None => false,
        };
        if changed {
            self.invalidate_state_bindings();
        }
    }

    /// Lists `field` of the state schema in the carried state and edits it.
    pub(super) fn select_state_field(&mut self, field: FieldName) {
        if let Some(state) = &mut self.state {
            state.select_field(field);
        }
    }

    /// The state field being edited, while the inferencer carries state that lists one.
    pub(super) fn active_state_field(&self) -> Option<&StateFieldDraft> {
        let (_, listed) = self.state.as_ref()?.active_field()?;
        Some(listed)
    }

    pub(super) fn active_state_field_mut(&mut self) -> Option<&mut StateFieldDraft> {
        self.state.as_mut()?.active_field_mut()
    }

    fn invalidate_state_bindings(&mut self) {
        for mapping in &mut self.inputs.items {
            if let InputSourceDraft::State(Some(field)) = &mut mapping.source {
                field.invalidate();
            }
        }
    }

    /// Requires the state schema, the fields the state lists and the fields mappings read again,
    /// after the draft moved to another domain.
    pub(super) fn invalidate_state_references(&mut self) {
        if let Some(state) = &mut self.state {
            state.invalidate();
        }
        self.invalidate_state_bindings();
    }

    pub(super) fn tensor_count(&self, list: TensorList) -> usize {
        match list {
            TensorList::Inputs => self.inputs.items.len(),
            TensorList::Outputs => self.outputs.items.len(),
        }
    }

    /// The index of the tensor of `list` being edited.
    pub(super) fn active_tensor(&self, list: TensorList) -> usize {
        match list {
            TensorList::Inputs => self.inputs.active,
            TensorList::Outputs => self.outputs.active,
        }
    }

    pub(super) fn edit_tensors(&mut self, list: TensorList, edit: TensorListEdit) {
        match list {
            TensorList::Inputs => self.inputs.apply(edit),
            TensorList::Outputs => self.outputs.apply(edit),
        }
    }

    /// The shape `edited` names: the active input's while an expression fills it, the active
    /// state field's, or the active output's.
    pub(super) fn edited_shape(&self, edited: EditedShape) -> Option<&TensorShapeDraft> {
        match edited {
            EditedShape::Input => match self.inputs.active() {
                Some(mapping) => mapping.shape(),
                None => None,
            },
            EditedShape::StateField => match &self.state {
                Some(state) => state.active_field().map(|(_, listed)| &listed.shape),
                None => None,
            },
            EditedShape::Output => match self.outputs.active() {
                Some(declaration) => Some(&declaration.shape),
                None => None,
            },
        }
    }

    pub(super) fn edited_shape_mut(
        &mut self,
        edited: EditedShape,
    ) -> Option<&mut TensorShapeDraft> {
        match edited {
            EditedShape::Input => match self.inputs.active_mut() {
                Some(mapping) => mapping.shape_mut(),
                None => None,
            },
            EditedShape::StateField => match &mut self.state {
                Some(state) => state.active_field_mut().map(|listed| &mut listed.shape),
                None => None,
            },
            EditedShape::Output => match self.outputs.active_mut() {
                Some(declaration) => Some(&mut declaration.shape),
                None => None,
            },
        }
    }

    /// The number of axes of the shape `edited` names.
    pub(super) fn edited_axis_count(&self, edited: EditedShape) -> usize {
        match self.edited_shape(edited) {
            Some(shape) => shape.dimensions.len(),
            None => 0,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{ModelName, RequestedResourceVersion, ResourceName};

    use super::*;

    fn complete() -> InferencerDraft {
        let mut draft = InferencerDraft::default();
        draft
            .binding
            .pin
            .select_resource(ResourceName::parse("models").assured("valid resource"));
        draft
            .binding
            .pin
            .select_version(RequestedResourceVersion::Number(1));
        draft.binding.file = "models/score.onnx".into();
        draft.working_memory = Some(InferencerWorkingMemory::Released);
        let input = draft.inputs.active_mut().assured("one input exists");
        input.tensor = "features".into();
        input.source = InputSourceDraft::Expression {
            shape: shape(&["2"]),
            expression: "input.vector".into(),
        };
        let output = draft.outputs.active_mut().assured("one output exists");
        output.tensor = "score".into();
        output.shape.dimensions = vec![DimensionDraft::Size("1".into())];
        draft
    }

    fn shape(sizes: &[&str]) -> TensorShapeDraft {
        TensorShapeDraft {
            dimensions: sizes
                .iter()
                .map(|size| DimensionDraft::Size((*size).to_string()))
                .collect(),
            ..TensorShapeDraft::default()
        }
    }

    fn field(name: &str) -> FieldName {
        FieldName::parse(name).assured("test field is valid")
    }

    fn schema_node(name: &str) -> NodeRef {
        NodeRef::new(
            ModelKind::Schema,
            ModelName::parse(name).assured("test schema is valid"),
        )
    }

    fn refusal(draft: &InferencerDraft) -> ProcessorDraftError {
        draft
            .build()
            .err()
            .assured("the inferencer draft is incomplete")
            .current_context()
            .clone()
    }

    fn position(list: TensorList, number: usize) -> TensorPosition {
        TensorPosition { list, number }
    }

    fn active_state_field(draft: &mut InferencerDraft) -> &mut StateFieldDraft {
        draft
            .active_state_field_mut()
            .assured("the draft carries state that lists a field")
    }

    /// A draft carrying `running_state` with its field `total`, carried as `[2]`, starting from
    /// zeros and saved from `state_out`, and a second input reading it.
    fn stateful() -> InferencerDraft {
        let mut draft = complete();
        draft.carry_state();
        draft.select_state_schema(&schema_node("running_state"));
        draft.select_state_field(field("total"));
        let total = active_state_field(&mut draft);
        total.shape = shape(&["2"]);
        total.initial = StateInitialDraft::Zeros;
        total.save = "state_out".into();
        draft.inputs.add();
        let input = draft.inputs.active_mut().assured("a second input exists");
        input.tensor = "state_in".into();
        draft.read_active_input_from(InputSourceKind::State);
        draft.bind_active_input(field("total"));
        draft
    }

    /// The execution mode the form shows, with a refusal compared by its typed context.
    fn mode(
        draft: &InferencerDraft,
    ) -> Option<Result<InferencerExecutionMode, InferencerTensorSchemaError>> {
        match draft.execution_mode() {
            None => None,
            Some(Ok(mode)) => Some(Ok(mode)),
            Some(Err(refusal)) => Some(Err(refusal.current_context().clone())),
        }
    }

    #[test]
    fn the_working_memory_has_no_default_and_is_chosen_right_after_the_file() {
        assert_eq!(InferencerDraft::default().working_memory, None);
        let mut draft = complete();
        draft.working_memory = None;
        assert_eq!(refusal(&draft), ProcessorDraftError::WorkingMemory);
        // The binding comes first in form order, so an unfinished FILE is reported before it.
        draft.binding.file = String::new();
        assert_eq!(refusal(&draft), ProcessorDraftError::File);
        for policy in [
            InferencerWorkingMemory::Released,
            InferencerWorkingMemory::Retained,
        ] {
            let mut draft = complete();
            draft.working_memory = Some(policy);
            let parts = draft.build().assured("a complete draft builds");
            assert_eq!(parts.working_memory, policy);
        }
        let unchosen = working_memory_consequence(None);
        let released = working_memory_consequence(Some(InferencerWorkingMemory::Released));
        let retained = working_memory_consequence(Some(InferencerWorkingMemory::Retained));
        assert!(unchosen.contains("no default"), "{unchosen}");
        assert!(released.starts_with("RELEASED"), "{released}");
        assert!(retained.starts_with("RETAINED"), "{retained}");
    }

    #[test]
    fn tensors_need_names_readable_axes_and_expressions_in_form_order() {
        let mut draft = InferencerDraft::default();
        draft
            .binding
            .pin
            .select_resource(ResourceName::parse("models").assured("valid resource"));
        draft
            .binding
            .pin
            .select_version(RequestedResourceVersion::Latest);
        draft.binding.file = "score.onnx".into();
        draft.working_memory = Some(InferencerWorkingMemory::Retained);
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::TensorName {
                tensor: position(TensorList::Inputs, 1)
            }
        );
        draft.inputs.active_mut().assured("one input exists").tensor = "features".into();
        for size in ["0", "4294967296"] {
            let shape = draft
                .edited_shape_mut(EditedShape::Input)
                .assured("an expression fills the input");
            shape.set_size(0, size.into());
            assert_eq!(
                refusal(&draft),
                ProcessorDraftError::TensorDimension {
                    tensor: position(TensorList::Inputs, 1),
                    axis: 1
                }
            );
        }
        let shape = draft
            .edited_shape_mut(EditedShape::Input)
            .assured("an expression fills the input");
        shape.set_size(0, " 2 ".into());
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::TensorExpression {
                tensor: position(TensorList::Inputs, 1)
            }
        );
        draft.insert_input_field(field("vector"));
        assert_eq!(
            draft
                .inputs
                .active()
                .assured("one input exists")
                .expression(),
            Some("input.vector")
        );
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::TensorName {
                tensor: position(TensorList::Outputs, 1)
            }
        );
        draft.outputs.items.clear();
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::Tensors {
                list: TensorList::Outputs
            }
        );
        draft.inputs.items.clear();
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::Tensors {
                list: TensorList::Inputs
            }
        );
    }

    #[test]
    fn an_input_reads_an_expression_or_a_state_field_and_keeps_its_source_until_it_changes() {
        let mut draft = complete();
        draft.read_active_input_from(InputSourceKind::Expression);
        assert_eq!(
            draft
                .inputs
                .active()
                .assured("one input exists")
                .expression(),
            Some("input.vector"),
            "choosing the source a mapping reads keeps its expression"
        );
        draft.read_active_input_from(InputSourceKind::State);
        assert_eq!(draft.active_source(), Some(InputSourceKind::State));
        // A mapping that reads a state field has neither a shape of its own nor an expression a
        // live input field could be inserted into.
        assert_eq!(draft.edited_shape(EditedShape::Input), None);
        assert_eq!(draft.edited_axis_count(EditedShape::Input), 0);
        draft.insert_input_field(field("vector"));
        let mapping = draft.inputs.active().assured("one input exists");
        assert_eq!(mapping.expression(), None);
        assert_eq!(mapping.state_field(), None);
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::InputStateField {
                tensor: position(TensorList::Inputs, 1)
            }
        );
        draft.bind_active_input(field("total"));
        assert!(draft.active_input_reads(&field("total")));
        assert!(!draft.active_input_reads(&field("other")));
        // The inferencer carries no state, so the field has no tensor to read it at.
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::InputStateFieldUnlisted {
                tensor: position(TensorList::Inputs, 1),
                field: field("total"),
            }
        );
        // Changing back starts the expression and its shape empty.
        draft.read_active_input_from(InputSourceKind::Expression);
        let mapping = draft.inputs.active().assured("one input exists");
        assert_eq!(mapping.source, InputSourceDraft::default());
        // A binding is made only while the mapping reads a state field.
        draft.bind_active_input(field("total"));
        assert!(!draft.active_input_reads(&field("total")));
    }

    #[test]
    fn state_needs_a_schema_and_each_listed_field_its_initial_value_save_output_and_tensor() {
        let mut draft = complete();
        draft.carry_state();
        assert_eq!(refusal(&draft), ProcessorDraftError::StateSchema);
        // A choice of another kind selects nothing.
        draft.select_state_schema(&NodeRef::new(
            ModelKind::Relay,
            ModelName::parse("running_state").assured("valid name"),
        ));
        assert_eq!(refusal(&draft), ProcessorDraftError::StateSchema);
        draft.select_state_schema(&schema_node("running_state"));
        assert_eq!(refusal(&draft), ProcessorDraftError::StateFields);
        draft.select_state_field(field("total"));
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::StateInitial {
                field: field("total")
            }
        );
        active_state_field(&mut draft).initial = StateInitialDraft::Constant("[1 AS".into());
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::StateConstant {
                field: field("total")
            }
        );
        active_state_field(&mut draft).initial =
            StateInitialDraft::Constant("[CAST::<F32>(1), CAST::<F32>(10)]".into());
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::StateSave {
                field: field("total")
            }
        );
        active_state_field(&mut draft).save = "state_out".into();
        // A listed field starts with one axis to size.
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::StateFieldDimension {
                field: field("total"),
                axis: 1
            }
        );
        draft
            .edited_shape_mut(EditedShape::StateField)
            .assured("the listed field has a shape")
            .set_size(0, "2".into());
        assert_eq!(
            active_state_field(&mut draft).carried_type().as_deref(),
            Some("ARRAY<F32, 2>")
        );
        let parts = draft.build().assured("the stateful draft is complete");
        let state = parts.state.assured("the draft carries state");
        assert_eq!(
            state.schema,
            SchemaName::parse("running_state").assured("valid schema")
        );
        assert_eq!(state.initialize.len(), 1);
        assert_eq!(state.initialize[0].field, field("total"));
        assert!(matches!(
            state.initialize[0].value,
            InferencerStateInitial::Constant(_)
        ));
        assert_eq!(state.save.len(), 1);
        assert_eq!(state.save[0].field, field("total"));
        assert_eq!(state.save[0].output.tensor, "state_out");
        assert_eq!(
            state.save[0].output.schema.to_canonical_plexus(),
            "DENSE TENSOR<F32>[2]"
        );

        active_state_field(&mut draft).initial = StateInitialDraft::Zeros;
        let parts = draft.build().assured("the stateful draft is complete");
        let state = parts.state.assured("the draft carries state");
        assert_eq!(state.initialize[0].value, InferencerStateInitial::Zeros);

        draft.remove_state();
        assert_eq!(
            draft.build().assured("a stateless draft builds").state,
            None
        );
    }

    /// `state.<field>` typed as an expression means here what it means in a statement.
    #[test]
    fn a_state_field_typed_as_an_expression_is_its_binding() {
        let mut draft = complete();
        draft
            .inputs
            .active_mut()
            .assured("one input exists")
            .set_expression("state.total".into());
        let parts = draft.build().assured("the draft is complete");
        assert_eq!(parts.inputs[0].state_field(), Some(&field("total")));
    }

    #[test]
    fn a_state_field_binding_reads_the_field_whole_at_the_tensor_the_state_declares() {
        let mut draft = stateful();
        assert_eq!(
            draft
                .active_input_state_tensor()
                .map(|tensor| tensor.to_canonical_plexus()),
            Some("DENSE TENSOR<F32>[2]".to_string())
        );
        let parts = draft.build().assured("the stateful draft is complete");
        let binding = &parts.inputs[1];
        assert_eq!(binding.tensor, "state_in");
        assert_eq!(binding.state_field(), Some(&field("total")));
        let state = parts.state.assured("the draft carries state");
        // The binding and the SAVE output share the tensor the state declares for the field.
        assert_eq!(binding.schema, state.save[0].output.schema);

        // A field the state does not list has no tensor to read it at.
        draft.bind_active_input(field("count"));
        assert_eq!(draft.active_input_state_tensor(), None);
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::InputStateFieldUnlisted {
                tensor: position(TensorList::Inputs, 2),
                field: field("count"),
            }
        );
        draft.bind_active_input(field("total"));
        // The binding is in INPUTS, before the state section, so an unreadable axis of the field
        // it reads is reported there, by the field.
        draft
            .edited_shape_mut(EditedShape::StateField)
            .assured("the listed field has a shape")
            .set_size(0, "two".into());
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::StateFieldDimension {
                field: field("total"),
                axis: 1
            }
        );
    }

    #[test]
    fn another_schema_or_domain_requires_the_state_fields_and_their_bindings_again() {
        let mut draft = stateful();
        // Selecting the same schema again changes nothing.
        draft.select_state_schema(&schema_node("running_state"));
        draft.build().assured("the stateful draft is complete");
        draft.select_state_schema(&schema_node("paired_state"));
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::InputStateFieldChanged {
                tensor: position(TensorList::Inputs, 2)
            }
        );
        draft.bind_active_input(field("total"));
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::StateFieldChanged {
                field: field("total")
            }
        );
        // Choosing the field again keeps its place and what it holds.
        draft.select_state_field(field("total"));
        let parts = draft.build().assured("the field was chosen again");
        let state = parts.state.assured("the draft carries state");
        assert_eq!(
            state.schema,
            SchemaName::parse("paired_state").assured("valid schema")
        );
        assert_eq!(state.save[0].output.tensor, "state_out");

        // Another domain requires the schema, the field and the binding again, each by itself.
        draft.invalidate_state_references();
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::InputStateFieldChanged {
                tensor: position(TensorList::Inputs, 2)
            }
        );
        draft.bind_active_input(field("total"));
        assert_eq!(refusal(&draft), ProcessorDraftError::StateSchemaChanged);
        // The same schema chosen again keeps the binding chosen again before it.
        draft.select_state_schema(&schema_node("paired_state"));
        assert_eq!(
            refusal(&draft),
            ProcessorDraftError::StateFieldChanged {
                field: field("total")
            }
        );
        draft.select_state_field(field("total"));
        draft.build().assured("every reference was chosen again");
    }

    #[test]
    fn listed_state_fields_appear_once_and_move_and_remove_around_the_one_edited() {
        let mut draft = complete();
        // Without carried state, a field has nowhere to be listed.
        draft.select_state_field(field("total"));
        assert_eq!(draft.state, None);
        draft.carry_state();
        draft.select_state_schema(&schema_node("paired_state"));
        draft.select_state_field(field("total"));
        draft.select_state_field(field("count"));
        active_state_field(&mut draft).save = "next_count".into();
        let state = draft.state.as_mut().assured("the draft carries state");
        assert_eq!(state.active, 1);
        // A field listed already is edited again in its place, keeping what it holds.
        draft.select_state_field(field("total"));
        let state = draft.state.as_mut().assured("the draft carries state");
        assert_eq!(state.active, 0);
        assert_eq!(state.fields.len(), 2);
        assert!(state.lists_current(&field("count")));
        assert!(!state.lists_current(&field("other")));
        state.move_active(false);
        assert_eq!(
            state
                .fields
                .keys()
                .map(FieldName::as_str)
                .collect::<Vec<_>>(),
            ["count", "total"]
        );
        assert_eq!(state.active, 1);
        // The last field cannot move later, and a place past the end selects nothing.
        state.move_active(false);
        state.select_listed(5);
        assert_eq!(state.active, 1);
        state.select_listed(0);
        assert_eq!(
            state
                .active_field()
                .map(|(name, listed)| (name.as_str(), listed.save.as_str())),
            Some(("count", "next_count"))
        );
        state.move_active(true);
        assert_eq!(state.active, 0);
        state.remove_active();
        assert_eq!(state.active, 0);
        assert_eq!(
            state
                .fields
                .keys()
                .map(FieldName::as_str)
                .collect::<Vec<_>>(),
            ["total"]
        );
        state.remove_active();
        state.remove_active();
        assert!(state.fields.is_empty());
        assert_eq!(state.active, 0);
        assert_eq!(state.active_field(), None);
        assert_eq!(draft.edited_shape(EditedShape::StateField), None);
        // Carrying state again keeps what the state holds.
        draft.carry_state();
        assert_eq!(
            draft
                .state
                .as_ref()
                .and_then(StateDraft::current_schema)
                .map(SchemaName::as_str),
            Some("paired_state")
        );
        assert!(
            draft
                .state
                .as_ref()
                .assured("the draft carries state")
                .selects_schema(&schema_node("paired_state"))
        );
    }

    #[test]
    fn the_execution_mode_follows_the_batch_axes_by_the_models_rule() {
        let mut draft = complete();
        assert_eq!(mode(&draft), Some(Ok(InferencerExecutionMode::PerMessage)));
        let input = draft
            .edited_shape_mut(EditedShape::Input)
            .assured("an expression fills the input");
        input.add_dimension();
        assert_eq!(mode(&draft), None);
        let input = draft
            .edited_shape_mut(EditedShape::Input)
            .assured("an expression fills the input");
        input.set_kind(1, DimensionKind::Batch);
        assert_eq!(
            mode(&draft),
            Some(Err(InferencerTensorSchemaError::MixedExecutionModes))
        );
        // The form shows the refusal, and the server, whose rule it is, applies it.
        draft
            .build()
            .assured("mixed axes still form a complete statement");
        let output = draft.outputs.active_mut().assured("one output exists");
        output.shape.dimensions.insert(0, DimensionDraft::Batch);
        assert_eq!(mode(&draft), Some(Ok(InferencerExecutionMode::Batched)));
        draft.build().assured("a consistently batched draft builds");
        // Carried state gives every tensor of the model fixed axes, so a BATCH axis is refused.
        draft.carry_state();
        assert_eq!(
            mode(&draft),
            Some(Err(InferencerTensorSchemaError::BatchWithState {
                tensor: "features".into()
            }))
        );
        draft.select_state_schema(&schema_node("running_state"));
        draft.select_state_field(field("total"));
        let total = active_state_field(&mut draft);
        total.save = "state_out".into();
        total.shape = shape(&["2"]);
        let input = draft
            .edited_shape_mut(EditedShape::Input)
            .assured("an expression fills the input");
        input.remove_dimension(1);
        let output = draft.outputs.active_mut().assured("one output exists");
        output.shape.dimensions = vec![DimensionDraft::Dynamic];
        assert_eq!(mode(&draft), Some(Ok(InferencerExecutionMode::PerMessage)));
        // A state field's tensor is part of the model's tensors, as its SAVE output.
        active_state_field(&mut draft).shape.dimensions = vec![DimensionDraft::Batch];
        assert_eq!(
            mode(&draft),
            Some(Err(InferencerTensorSchemaError::BatchWithState {
                tensor: "state_out".into()
            }))
        );
        // A binding of the field reads it at that same tensor, named by the model input.
        draft.inputs.add();
        let input = draft.inputs.active_mut().assured("a second input exists");
        input.tensor = "state_in".into();
        draft.read_active_input_from(InputSourceKind::State);
        assert_eq!(
            mode(&draft),
            Some(Err(InferencerTensorSchemaError::BatchWithState {
                tensor: "state_out".into()
            }))
        );
        draft.bind_active_input(field("total"));
        assert_eq!(
            mode(&draft),
            Some(Err(InferencerTensorSchemaError::BatchWithState {
                tensor: "state_in".into()
            }))
        );
        active_state_field(&mut draft).shape = shape(&[""]);
        assert_eq!(mode(&draft), None);
    }

    #[test]
    fn routes_read_the_output_tensors_that_name_fields() {
        let mut draft = complete();
        draft.outputs.add();
        let output = draft.outputs.active_mut().assured("a second output exists");
        output.tensor = "output:0".into();
        draft.outputs.add();
        let output = draft.outputs.active_mut().assured("a third output exists");
        output.tensor = "confidence".into();
        assert_eq!(
            draft
                .generated_fields()
                .iter()
                .map(FieldName::as_str)
                .collect::<Vec<_>>(),
            ["score", "confidence"]
        );
    }

    #[test]
    fn ordered_tensors_move_and_remove_around_the_one_being_edited() {
        let mut draft = complete();
        draft.inputs.add();
        draft
            .inputs
            .active_mut()
            .assured("a second input exists")
            .tensor = "mask".into();
        draft.inputs.move_active(true);
        assert_eq!(draft.inputs.active, 0);
        assert_eq!(
            draft
                .inputs
                .items
                .iter()
                .map(|mapping| mapping.tensor.as_str())
                .collect::<Vec<_>>(),
            ["mask", "features"]
        );
        draft.inputs.move_active(true);
        assert_eq!(draft.inputs.active, 0);
        draft.inputs.remove_active();
        assert_eq!(draft.inputs.items.len(), 1);
        assert_eq!(
            draft.inputs.active().assured("one input remains").tensor,
            "features"
        );
    }

    #[test]
    fn a_shape_edits_each_axis_in_place_and_keeps_its_typed_size() {
        let mut shape = TensorShapeDraft::default();
        assert_eq!(shape.dimension_kind(0), Some(DimensionKind::Size));
        shape.set_size(0, "3".into());
        // Choosing the kind an axis already has keeps its typed size.
        shape.set_kind(0, DimensionKind::Size);
        assert_eq!(shape.size_text(0), "3");
        shape.add_dimension();
        shape.set_kind(1, DimensionKind::Dynamic);
        // A DYNAMIC axis holds no size, so typing one into it changes nothing.
        shape.set_size(1, "7".into());
        assert_eq!(shape.size_text(1), "");
        assert_eq!(shape.dimension_kind(1), Some(DimensionKind::Dynamic));
        shape.add_dimension();
        shape.set_kind(2, DimensionKind::Batch);
        assert_eq!(shape.dimension_kind(2), Some(DimensionKind::Batch));
        // An axis that becomes a size again starts empty.
        shape.set_kind(1, DimensionKind::Size);
        assert_eq!(shape.size_text(1), "");
        // An axis past the end is neither read nor edited.
        assert_eq!(shape.dimension_kind(3), None);
        assert_eq!(shape.size_text(3), "");
        shape.set_kind(3, DimensionKind::Batch);
        shape.set_size(3, "1".into());
        shape.remove_dimension(3);
        assert_eq!(shape.dimensions.len(), 3);
        shape.remove_dimension(1);
        assert_eq!(
            shape.dimensions,
            vec![DimensionDraft::Size("3".into()), DimensionDraft::Batch]
        );
    }

    #[test]
    fn refusals_name_the_tensor_by_its_list_and_place_or_the_state_field_it_carries() {
        assert_eq!(
            position(TensorList::Outputs, 2).to_string(),
            "OUTPUT SCHEMA tensor 2"
        );
        assert_eq!(
            ProcessorDraftError::TensorDimension {
                tensor: position(TensorList::Inputs, 1),
                axis: 2,
            }
            .to_string(),
            "INPUTS tensor 1 axis 2: enter a positive whole size, or choose DYNAMIC or BATCH"
        );
        assert_eq!(
            ProcessorDraftError::StateFieldDimension {
                field: field("total"),
                axis: 1,
            }
            .to_string(),
            "State field total axis 1: enter a positive whole size"
        );
        assert_eq!(
            ProcessorDraftError::InputStateFieldUnlisted {
                tensor: position(TensorList::Inputs, 2),
                field: field("count"),
            }
            .to_string(),
            "INPUTS tensor 2 reads state field count, which the carried state does not list"
        );
    }

    #[test]
    fn each_tensor_list_is_edited_through_the_tensor_it_selects() {
        let mut draft = complete();
        draft.edit_tensors(TensorList::Outputs, TensorListEdit::Add);
        assert_eq!(draft.active_tensor(TensorList::Outputs), 1);
        // A selection past the end keeps the tensor being edited.
        draft.edit_tensors(TensorList::Outputs, TensorListEdit::Select(5));
        assert_eq!(draft.active_tensor(TensorList::Outputs), 1);
        // The last tensor cannot move down.
        draft.edit_tensors(TensorList::Outputs, TensorListEdit::MoveActiveDown);
        assert_eq!(draft.active_tensor(TensorList::Outputs), 1);
        draft.edit_tensors(TensorList::Outputs, TensorListEdit::Select(0));
        draft.edit_tensors(TensorList::Outputs, TensorListEdit::MoveActiveDown);
        assert_eq!(draft.active_tensor(TensorList::Outputs), 1);
        assert_eq!(draft.outputs.items[1].tensor, "score");
        let shape = draft
            .edited_shape_mut(EditedShape::Output)
            .assured("the moved output is edited");
        shape.add_dimension();
        assert_eq!(draft.edited_axis_count(EditedShape::Output), 2);
        draft.edit_tensors(TensorList::Outputs, TensorListEdit::RemoveActive);
        assert_eq!(draft.tensor_count(TensorList::Outputs), 1);
        assert_eq!(draft.active_tensor(TensorList::Outputs), 0);

        // The first tensor cannot move up.
        draft.edit_tensors(TensorList::Inputs, TensorListEdit::MoveActiveUp);
        assert_eq!(draft.active_tensor(TensorList::Inputs), 0);
        assert_eq!(
            draft
                .edited_shape(EditedShape::Input)
                .assured("an expression fills the input")
                .dimensions,
            vec![DimensionDraft::Size("2".into())]
        );
        draft.edit_tensors(TensorList::Inputs, TensorListEdit::RemoveActive);
        assert_eq!(draft.tensor_count(TensorList::Inputs), 0);
        assert_eq!(draft.edited_shape(EditedShape::Input), None);
        assert_eq!(draft.edited_axis_count(EditedShape::Input), 0);
    }
}
