//! Shared construction drafts and ordered output routes for visual ingestors and emitters.
//!
//! Layer: edges.
//!
//! - **Owns.** Browser-local route construction, branch keys, flush and message error selections,
//!   shared by processor and emitter forms, the set-only shape of window, correlator, generator,
//!   inferencer and WASM processor routes, and conversion to current semantic Models.
//! - **Depends on.** Typed route Models, expression parsing, and selected browser references.
//! - **Must not know.** Relay execution, registry state, or connector acknowledgements.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{
    Assignment, AssignmentTarget, AssignmentTargetScope, BuiltinFunctionName, FieldName,
    FlushPolicy, Inheritance, InheritedField, Invocation, MessageErrorPolicy, ModelKind, NodeRef,
    ParametrizerName, ProcessorOutput, RelayName, RouteConstruction, RouteParametrization,
};
use nervix_plexus::parse_expression;
use thiserror::Error;

use super::SelectedReference;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AssignmentDraft {
    pub(super) scope: AssignmentTargetScope,
    pub(super) field: Option<SelectedReference<FieldName>>,
    pub(super) expression: String,
}

impl Default for AssignmentDraft {
    fn default() -> Self {
        Self {
            scope: AssignmentTargetScope::Bare,
            field: None,
            expression: String::new(),
        }
    }
}

impl AssignmentDraft {
    pub(super) fn selected(field: FieldName) -> Self {
        Self {
            scope: AssignmentTargetScope::Bare,
            field: Some(SelectedReference::chosen(field)),
            expression: String::new(),
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<Assignment, IngestRouteDraftError> {
        let field = match &self.field {
            Some(field) => field
                .current_name()
                .ok_or_else(|| Report::new(IngestRouteDraftError::FieldChanged))?,
            None => return Err(Report::new(IngestRouteDraftError::Field)),
        };
        let value = parse_expression(self.expression.trim())
            .change_context(IngestRouteDraftError::Expression)?;
        Ok(Assignment {
            target: AssignmentTarget {
                scope: self.scope,
                field: field.clone(),
            },
            value,
        })
    }

    pub(super) fn invalidate(&mut self) {
        if let Some(field) = &mut self.field {
            field.invalidate();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct InvocationDraft {
    pub(super) function: String,
    pub(super) arguments: Vec<String>,
}

impl InvocationDraft {
    pub(super) fn build(&self) -> error_stack::Result<Invocation, IngestRouteDraftError> {
        let function = BuiltinFunctionName::parse(self.function.trim())
            .map_err(|cause| cause.change_context(IngestRouteDraftError::InvocationFunction))?;
        let mut arguments = Vec::new();
        for argument in &self.arguments {
            arguments.push(
                parse_expression(argument.trim())
                    .change_context(IngestRouteDraftError::InvocationArgument)?,
            );
        }
        Ok(Invocation {
            function,
            arguments,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum InheritDraft {
    #[default]
    Unselected,
    None,
    All,
    AllExcept(Vec<SelectedReference<FieldName>>),
    Fields(Vec<InheritedFieldDraft>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct InheritedFieldDraft {
    pub(super) field: SelectedReference<FieldName>,
    pub(super) leak_sensitive: bool,
}

impl InheritDraft {
    pub(super) fn field_count(&self) -> usize {
        match self {
            Self::AllExcept(fields) => fields.len(),
            Self::Fields(fields) => fields.len(),
            _ => 0,
        }
    }
    pub(super) fn field_name(&self, index: usize) -> Option<&FieldName> {
        match self {
            Self::AllExcept(fields) => fields.get(index).map(|field| field.name()),
            Self::Fields(fields) => fields.get(index).map(|field| field.field.name()),
            _ => None,
        }
    }
    pub(super) fn field_current(&self, index: usize) -> bool {
        match self {
            Self::AllExcept(fields) => fields.get(index).is_some_and(|field| field.is_current()),
            Self::Fields(fields) => fields
                .get(index)
                .is_some_and(|field| field.field.is_current()),
            _ => false,
        }
    }
    pub(super) fn leak_at(&self, index: usize) -> Option<bool> {
        match self {
            Self::Fields(fields) => fields.get(index).map(|field| field.leak_sensitive),
            _ => None,
        }
    }
    pub(super) fn set_leak(&mut self, index: usize, leak: bool) {
        if let Self::Fields(fields) = self
            && let Some(field) = fields.get_mut(index)
        {
            field.leak_sensitive = leak;
        }
    }
    pub(super) fn remove_field(&mut self, index: usize) {
        if index >= self.field_count() {
            return;
        }
        match self {
            Self::AllExcept(fields) => {
                fields.remove(index);
            }
            Self::Fields(fields) => {
                fields.remove(index);
            }
            _ => {}
        }
    }
    pub(super) fn move_field(&mut self, index: usize, up: bool) {
        let other = if up {
            index.checked_sub(1)
        } else {
            index.checked_add(1)
        };
        if let Some(other) = other
            && index < self.field_count()
            && other < self.field_count()
        {
            match self {
                Self::AllExcept(fields) => fields.swap(index, other),
                Self::Fields(fields) => fields.swap(index, other),
                _ => {}
            }
        }
    }
    pub(super) fn key(&self) -> &'static str {
        match self {
            Self::Unselected => "unselected",
            Self::None => "none",
            Self::All => "all",
            Self::AllExcept(_) => "all-except",
            Self::Fields(_) => "fields",
        }
    }

    pub(super) fn choose(&mut self, key: &str) {
        *self = match key {
            "none" => Self::None,
            "all" => Self::All,
            "all-except" => Self::AllExcept(Vec::new()),
            "fields" => Self::Fields(Vec::new()),
            _ => return,
        };
    }

    pub(super) fn add_field(&mut self, field: FieldName) {
        match self {
            Self::AllExcept(fields) => fields.push(SelectedReference::chosen(field)),
            Self::Fields(fields) => fields.push(InheritedFieldDraft {
                field: SelectedReference::chosen(field),
                leak_sensitive: false,
            }),
            Self::Unselected | Self::None | Self::All => {}
        }
    }

    pub(super) fn invalidate(&mut self) {
        match self {
            Self::AllExcept(fields) => {
                for field in fields {
                    field.invalidate();
                }
            }
            Self::Fields(fields) => {
                for field in fields {
                    field.field.invalidate();
                }
            }
            Self::Unselected | Self::None | Self::All => {}
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<Option<Inheritance>, IngestRouteDraftError> {
        match self {
            Self::Unselected => Err(Report::new(IngestRouteDraftError::Inheritance)),
            Self::None => Ok(None),
            Self::All => Ok(Some(Inheritance::All)),
            Self::AllExcept(fields) => {
                if fields.is_empty() {
                    return Err(Report::new(IngestRouteDraftError::InheritedFields));
                }
                let mut selected = Vec::new();
                for field in fields {
                    selected.push(
                        field
                            .current_name()
                            .ok_or_else(|| Report::new(IngestRouteDraftError::FieldChanged))?
                            .clone(),
                    );
                }
                Ok(Some(Inheritance::AllExcept(selected)))
            }
            Self::Fields(fields) => {
                if fields.is_empty() {
                    return Err(Report::new(IngestRouteDraftError::InheritedFields));
                }
                let mut selected = Vec::new();
                for field in fields {
                    selected.push(InheritedField {
                        field: field
                            .field
                            .current_name()
                            .ok_or_else(|| Report::new(IngestRouteDraftError::FieldChanged))?
                            .clone(),
                        leak_sensitive: field.leak_sensitive,
                    });
                }
                Ok(Some(Inheritance::Fields(selected)))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum RouteParametrizationDraft {
    #[default]
    Unselected,
    Unparametrized,
    Parametrized {
        parametrizer: Option<SelectedReference<ParametrizerName>>,
        assignments: Vec<AssignmentDraft>,
    },
}

impl RouteParametrizationDraft {
    pub(super) fn choose_unparametrized(&mut self) {
        *self = Self::Unparametrized;
    }

    pub(super) fn choose_parametrized(&mut self) {
        if !matches!(self, Self::Parametrized { .. }) {
            *self = Self::Parametrized {
                parametrizer: None,
                assignments: Vec::new(),
            };
        }
    }

    pub(super) fn select_parametrizer(&mut self, node: &NodeRef) {
        if node.kind != ModelKind::Parametrizer {
            return;
        }
        if let Self::Parametrized {
            parametrizer,
            assignments,
        } = self
        {
            let selected = ParametrizerName::from(&node.identifier);
            if parametrizer
                .as_ref()
                .and_then(SelectedReference::current_name)
                != Some(&selected)
            {
                for assignment in assignments {
                    assignment.invalidate();
                }
            }
            *parametrizer = Some(SelectedReference::chosen(selected));
        }
    }

    pub(super) fn current_parametrizer(&self) -> Option<&ParametrizerName> {
        let Self::Parametrized {
            parametrizer: Some(parametrizer),
            ..
        } = self
        else {
            return None;
        };
        parametrizer.current_name()
    }

    pub(super) fn add_assignment(&mut self, field: FieldName) {
        if let Self::Parametrized { assignments, .. } = self {
            assignments.push(AssignmentDraft::selected(field));
        }
    }

    pub(super) fn invalidate(&mut self) {
        if let Self::Parametrized {
            parametrizer,
            assignments,
        } = self
        {
            if let Some(parametrizer) = parametrizer {
                parametrizer.invalidate();
            }
            for assignment in assignments {
                assignment.invalidate();
            }
        }
    }

    fn build(&self) -> error_stack::Result<RouteParametrization, IngestRouteDraftError> {
        match self {
            Self::Unselected => Err(Report::new(IngestRouteDraftError::Parametrization)),
            Self::Unparametrized => Ok(RouteParametrization::Unparametrized),
            Self::Parametrized {
                parametrizer,
                assignments,
            } => {
                let parametrizer = match parametrizer {
                    Some(parametrizer) => parametrizer
                        .current_name()
                        .ok_or_else(|| Report::new(IngestRouteDraftError::ParametrizerChanged))?,
                    None => return Err(Report::new(IngestRouteDraftError::Parametrizer)),
                };
                if assignments.is_empty() {
                    return Err(Report::new(IngestRouteDraftError::BranchKeyAssignments));
                }
                let mut built = Vec::with_capacity(assignments.len());
                for assignment in assignments {
                    built.push(assignment.build()?);
                }
                Ok(RouteParametrization::ParametrizedBy {
                    parametrizer: parametrizer.clone(),
                    assignments: built,
                })
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum FlushDraft {
    #[default]
    Unselected,
    Immediate,
    Each {
        interval: String,
        max_batch_size: String,
    },
}

impl FlushDraft {
    pub(super) fn build(&self) -> error_stack::Result<FlushPolicy, IngestRouteDraftError> {
        match self {
            Self::Unselected => Err(Report::new(IngestRouteDraftError::Flush)),
            Self::Immediate => Ok(FlushPolicy::Immediate),
            Self::Each {
                interval,
                max_batch_size,
            } => {
                if interval.trim().is_empty() {
                    return Err(Report::new(IngestRouteDraftError::FlushInterval));
                }
                if max_batch_size.trim().is_empty() {
                    return Err(Report::new(IngestRouteDraftError::FlushSize));
                }
                Ok(FlushPolicy::Each {
                    interval: interval.trim().to_string(),
                    max_batch_size: max_batch_size.trim().to_string(),
                })
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) enum MessageErrorDraft {
    #[default]
    Unselected,
    Ignore,
    Log,
    SendTo {
        relay: Option<SelectedReference<RelayName>>,
        assignments: Vec<AssignmentDraft>,
    },
}

impl MessageErrorDraft {
    pub(super) fn select_relay(&mut self, node: &NodeRef) {
        if node.kind != ModelKind::Relay {
            return;
        }
        if let Self::SendTo { relay, assignments } = self {
            let selected = RelayName::from(&node.identifier);
            if relay.as_ref().and_then(SelectedReference::current_name) != Some(&selected) {
                for assignment in assignments {
                    assignment.invalidate();
                }
            }
            *relay = Some(SelectedReference::chosen(selected));
        }
    }

    pub(super) fn current_relay(&self) -> Option<&RelayName> {
        let Self::SendTo {
            relay: Some(relay), ..
        } = self
        else {
            return None;
        };
        relay.current_name()
    }

    pub(super) fn invalidate(&mut self) {
        if let Self::SendTo { relay, assignments } = self {
            if let Some(relay) = relay {
                relay.invalidate();
            }
            for assignment in assignments {
                assignment.invalidate();
            }
        }
    }

    pub(super) fn build(&self) -> error_stack::Result<MessageErrorPolicy, IngestRouteDraftError> {
        match self {
            Self::Unselected => Err(Report::new(IngestRouteDraftError::MessageError)),
            Self::Ignore => Ok(MessageErrorPolicy::Ignore),
            Self::Log => Ok(MessageErrorPolicy::Log),
            Self::SendTo { relay, assignments } => {
                let relay = match relay {
                    Some(relay) => relay
                        .current_name()
                        .ok_or_else(|| Report::new(IngestRouteDraftError::ErrorRelayChanged))?,
                    None => return Err(Report::new(IngestRouteDraftError::ErrorRelay)),
                };
                // `SEND TO` constructs its error record with `SET` alone, so it needs one.
                if assignments.is_empty() {
                    return Err(Report::new(IngestRouteDraftError::ErrorAssignments));
                }
                let mut built = Vec::new();
                for assignment in assignments {
                    built.push(assignment.build()?);
                }
                Ok(MessageErrorPolicy::Dlq {
                    relay: relay.clone(),
                    assignments: built,
                })
            }
        }
    }
}

/// When a set-only route emits: on the flush policy it declares, as a correlator, generator or
/// inferencer route does; on its window's `WIDTH` and `STEP`, as a window route does instead of
/// declaring a flush; or when its WASM guest returns output, which owns the cadence instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SetOnlyEmission {
    Flushed,
    WindowCadence,
    GuestOutput,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct IngestRouteDraft {
    pub(super) relay: Option<SelectedReference<RelayName>>,
    pub(super) inherit: InheritDraft,
    pub(super) assignments: Vec<AssignmentDraft>,
    pub(super) where_clause: String,
    pub(super) invocations: Vec<InvocationDraft>,
    pub(super) parametrization: RouteParametrizationDraft,
    pub(super) flush: FlushDraft,
    pub(super) message_error: MessageErrorDraft,
}

impl IngestRouteDraft {
    pub(super) fn select_relay(&mut self, node: &NodeRef) {
        if node.kind != ModelKind::Relay {
            return;
        }
        let selected = RelayName::from(&node.identifier);
        if self.current_relay() != Some(&selected) {
            for assignment in &mut self.assignments {
                assignment.invalidate();
            }
        }
        self.relay = Some(SelectedReference::chosen(selected));
    }

    pub(super) fn current_relay(&self) -> Option<&RelayName> {
        self.relay
            .as_ref()
            .and_then(SelectedReference::current_name)
    }

    pub(super) fn add_assignment(&mut self, field: FieldName) {
        self.assignments.push(AssignmentDraft::selected(field));
    }

    pub(super) fn invalidate_references(&mut self) {
        if let Some(relay) = &mut self.relay {
            relay.invalidate();
        }
        self.inherit.invalidate();
        for assignment in &mut self.assignments {
            assignment.invalidate();
        }
        self.parametrization.invalidate();
        self.message_error.invalidate();
    }

    pub(super) fn build(&self) -> error_stack::Result<ProcessorOutput, IngestRouteDraftError> {
        self.build_with_parametrization(Some(self.parametrization.build()?))
    }

    pub(super) fn build_preserving(
        &self,
    ) -> error_stack::Result<ProcessorOutput, IngestRouteDraftError> {
        self.build_with_parametrization(None)
    }

    /// A set-only route of a window, correlator, generator, inferencer or WASM processor, which
    /// node-wide parametrization keeps on its source's branch. Such a route constructs every output
    /// field with `SET` and may filter with `WHERE`, so it reads neither an inheritance nor
    /// invocations.
    pub(super) fn build_set_only(
        &self,
        emission: SetOnlyEmission,
    ) -> error_stack::Result<ProcessorOutput, IngestRouteDraftError> {
        let relay = self.current_route_relay()?;
        if self.assignments.is_empty() {
            return Err(Report::new(IngestRouteDraftError::SetAssignments));
        }
        let mut assignments = Vec::new();
        for assignment in &self.assignments {
            assignments.push(assignment.build()?);
        }
        let where_clause = self.build_where_clause()?;
        let flush_policy = match emission {
            SetOnlyEmission::Flushed => Some(self.flush.build()?),
            SetOnlyEmission::WindowCadence | SetOnlyEmission::GuestOutput => None,
        };
        Ok(ProcessorOutput {
            relay: relay.clone(),
            construction: RouteConstruction {
                inherit: None,
                assignments,
                where_clause,
                invocations: Vec::new(),
            },
            parametrization: None,
            flush_policy,
            message_error_policy: self.message_error.build()?,
        })
    }

    fn current_route_relay(&self) -> error_stack::Result<&RelayName, IngestRouteDraftError> {
        match &self.relay {
            Some(relay) => relay
                .current_name()
                .ok_or_else(|| Report::new(IngestRouteDraftError::RelayChanged)),
            None => Err(Report::new(IngestRouteDraftError::Relay)),
        }
    }

    fn build_where_clause(
        &self,
    ) -> error_stack::Result<Option<nervix_models::Expression>, IngestRouteDraftError> {
        if self.where_clause.trim().is_empty() {
            return Ok(None);
        }
        let where_clause = parse_expression(self.where_clause.trim())
            .change_context(IngestRouteDraftError::WhereClause)?;
        Ok(Some(where_clause))
    }

    fn build_with_parametrization(
        &self,
        parametrization: Option<RouteParametrization>,
    ) -> error_stack::Result<ProcessorOutput, IngestRouteDraftError> {
        let relay = self.current_route_relay()?;
        let mut assignments = Vec::new();
        for assignment in &self.assignments {
            assignments.push(assignment.build()?);
        }
        let where_clause = self.build_where_clause()?;
        let mut invocations = Vec::new();
        for invocation in &self.invocations {
            invocations.push(invocation.build()?);
        }
        Ok(ProcessorOutput {
            relay: relay.clone(),
            construction: RouteConstruction {
                inherit: self.inherit.build()?,
                assignments,
                where_clause,
                invocations,
            },
            parametrization,
            flush_policy: Some(self.flush.build()?),
            message_error_policy: self.message_error.build()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum IngestRouteDraftError {
    #[error("Choose an output relay")]
    Relay,
    #[error("The selected output relay belongs to a changed context; select it again")]
    RelayChanged,
    #[error("Choose a route inheritance mode")]
    Inheritance,
    #[error("Add at least one SET assignment: a set-only route constructs every output field")]
    SetAssignments,
    #[error("Choose at least one field for the selected inheritance mode")]
    InheritedFields,
    #[error("Choose a destination field")]
    Field,
    #[error("A selected field belongs to a changed context; select it again")]
    FieldChanged,
    #[error("Enter a valid assignment expression")]
    Expression,
    #[error("Enter a valid route WHERE expression")]
    WhereClause,
    #[error("Enter a valid invocation function name")]
    InvocationFunction,
    #[error("Enter a valid invocation argument expression")]
    InvocationArgument,
    #[error("Choose UNPARAMETRIZED or a parametrizer")]
    Parametrization,
    #[error("Choose a parametrizer")]
    Parametrizer,
    #[error("The selected parametrizer belongs to a changed context; select it again")]
    ParametrizerChanged,
    #[error("Add at least one branch key assignment")]
    BranchKeyAssignments,
    #[error("Choose FLUSH IMMEDIATE or FLUSH EACH")]
    Flush,
    #[error("Enter the FLUSH EACH interval")]
    FlushInterval,
    #[error("Enter the FLUSH EACH maximum batch size")]
    FlushSize,
    #[error("Choose an ON MESSAGE ERROR policy")]
    MessageError,
    #[error("Choose an error relay")]
    ErrorRelay,
    #[error("The selected error relay belongs to a changed context; select it again")]
    ErrorRelayChanged,
    #[error("Add at least one assignment to the error record the SEND TO relay receives")]
    ErrorAssignments,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        BinaryOperator, Expression, FieldName, FieldReference, FieldScope, FlushPolicy, Literal,
        MessageErrorPolicy, ModelKind, ModelName, NodeRef, ParametrizerName, RouteParametrization,
    };

    use super::{
        AssignmentDraft, FlushDraft, IngestRouteDraft, IngestRouteDraftError, InheritDraft,
        InvocationDraft, MessageErrorDraft, RouteParametrizationDraft, SetOnlyEmission,
    };

    fn node(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(
            kind,
            ModelName::parse(name).assured("test model name is valid"),
        )
    }

    fn string(value: &str) -> Expression {
        Expression::Literal(Literal::String(value.to_string()))
    }

    #[test]
    fn route_build_preserves_its_branch_assignments_flush_and_error_destination() {
        let mut route = IngestRouteDraft::default();
        route.select_relay(&node(ModelKind::Relay, "out"));
        route.inherit = InheritDraft::All;
        route.add_assignment(FieldName::parse("message").assured("valid field"));
        route.assignments[0].expression = "message.message".into();
        route.where_clause = "message.message != ''".into();
        route.parametrization.choose_parametrized();
        route
            .parametrization
            .select_parametrizer(&node(ModelKind::Parametrizer, "by_user"));
        route
            .parametrization
            .add_assignment(FieldName::parse("user").assured("valid field"));
        if let RouteParametrizationDraft::Parametrized { assignments, .. } =
            &mut route.parametrization
        {
            assignments[0].expression = "message.message".into();
        }
        route.flush = FlushDraft::Each {
            interval: "1s".into(),
            max_batch_size: "1MiB".into(),
        };
        route.message_error = MessageErrorDraft::SendTo {
            relay: None,
            assignments: Vec::new(),
        };
        route
            .message_error
            .select_relay(&node(ModelKind::Relay, "errors"));
        if let MessageErrorDraft::SendTo { assignments, .. } = &mut route.message_error {
            assignments.push(AssignmentDraft::selected(
                FieldName::parse("reason").assured("valid field"),
            ));
            assignments[0].expression = "error.message".into();
        }

        let output = route.build().assured("complete route builds");
        assert_eq!(output.relay.as_str(), "out");
        assert_eq!(output.construction.assignments.len(), 1);
        assert_eq!(
            output.flush_policy,
            Some(FlushPolicy::Each {
                interval: "1s".into(),
                max_batch_size: "1MiB".into()
            })
        );
        assert!(
            matches!(output.parametrization, Some(RouteParametrization::ParametrizedBy { ref parametrizer, ref assignments })
            if parametrizer == &ParametrizerName::parse("by_user").assured("valid branch") && assignments.len() == 1)
        );
        assert!(
            matches!(output.message_error_policy, MessageErrorPolicy::Dlq { ref assignments, .. }
            if assignments.len() == 1)
        );
    }

    #[test]
    fn route_expressions_read_a_backslash_in_a_string_literal_verbatim() {
        let mut route = IngestRouteDraft::default();
        route.select_relay(&node(ModelKind::Relay, "out"));
        route.inherit = InheritDraft::None;
        route.add_assignment(FieldName::parse("message").assured("valid field"));
        route.assignments[0].expression = r"'a\nb'".into();
        route.where_clause = r#"message.message != "c\td""#.into();
        route.invocations.push(InvocationDraft {
            function: "notify".into(),
            arguments: vec![r"'e\\f'".into()],
        });
        route.parametrization.choose_unparametrized();
        route.flush = FlushDraft::Immediate;
        route.message_error = MessageErrorDraft::Log;

        let construction = route.build().assured("complete route builds").construction;
        assert_eq!(construction.assignments[0].value, string(r"a\nb"));
        assert_eq!(
            construction.where_clause,
            Some(Expression::Binary {
                operator: BinaryOperator::NotEqual,
                left: Box::new(Expression::Field(FieldReference::scoped(
                    FieldScope::Message,
                    FieldName::parse("message").assured("valid field"),
                ))),
                right: Box::new(string(r"c\td")),
            })
        );
        assert_eq!(construction.invocations[0].arguments, [string(r"e\\f")]);
    }

    #[test]
    fn set_only_routes_require_set_and_read_a_flush_only_when_they_declare_one() {
        let refusal = |route: &IngestRouteDraft, emission| {
            route
                .build_set_only(emission)
                .err()
                .assured("the set-only route is incomplete")
                .current_context()
                .clone()
        };
        let mut route = IngestRouteDraft::default();
        route.select_relay(&node(ModelKind::Relay, "out"));
        route.message_error = MessageErrorDraft::Log;
        for emission in [SetOnlyEmission::WindowCadence, SetOnlyEmission::Flushed] {
            assert_eq!(
                refusal(&route, emission),
                IngestRouteDraftError::SetAssignments
            );
        }
        route.add_assignment(FieldName::parse("samples").assured("valid field"));
        route.assignments[0].expression = "count(input.value) + 1".into();
        route.where_clause = "output.samples > 1".into();

        // A window route emits on its cadence: it reads no flush, inheritance or invocations.
        let window = route
            .build_set_only(SetOnlyEmission::WindowCadence)
            .assured("a window route needs no flush");
        assert_eq!(window.relay.as_str(), "out");
        assert_eq!(window.flush_policy, None);
        assert_eq!(window.parametrization, None);
        assert_eq!(window.construction.inherit, None);
        assert!(window.construction.invocations.is_empty());
        assert_eq!(window.construction.assignments.len(), 1);
        assert!(window.construction.where_clause.is_some());
        assert_eq!(window.message_error_policy, MessageErrorPolicy::Log);

        assert_eq!(
            refusal(&route, SetOnlyEmission::Flushed),
            IngestRouteDraftError::Flush
        );
        route.flush = FlushDraft::Immediate;
        assert_eq!(
            route
                .build_set_only(SetOnlyEmission::Flushed)
                .assured("a flushed route declares its flush")
                .flush_policy,
            Some(FlushPolicy::Immediate)
        );
        route.invalidate_references();
        assert_eq!(
            refusal(&route, SetOnlyEmission::Flushed),
            IngestRouteDraftError::RelayChanged
        );
    }

    #[test]
    fn an_error_relay_needs_an_assignment_to_construct_its_record() {
        let mut policy = MessageErrorDraft::SendTo {
            relay: None,
            assignments: Vec::new(),
        };
        policy.select_relay(&node(ModelKind::Relay, "errors"));
        assert_eq!(
            policy
                .build()
                .err()
                .assured("an error record needs an assignment")
                .current_context(),
            &IngestRouteDraftError::ErrorAssignments
        );
        if let MessageErrorDraft::SendTo { assignments, .. } = &mut policy {
            assignments.push(AssignmentDraft::selected(
                FieldName::parse("reason").assured("valid field"),
            ));
            assignments[0].expression = "error.message".into();
        }
        assert!(matches!(
            policy.build().assured("the error record is constructed"),
            MessageErrorPolicy::Dlq { ref assignments, .. } if assignments.len() == 1
        ));
    }

    #[test]
    fn route_requires_explicit_branch_flush_and_message_policy() {
        let mut route = IngestRouteDraft::default();
        route.select_relay(&node(ModelKind::Relay, "out"));
        route.inherit = InheritDraft::None;
        assert!(route.build().is_err());
        route.parametrization.choose_unparametrized();
        assert!(route.build().is_err());
        route.flush = FlushDraft::Immediate;
        assert!(route.build().is_err());
        route.message_error = MessageErrorDraft::Log;
        assert!(route.build().is_ok());
        route.invalidate_references();
        assert!(route.build().is_err());
    }
}
