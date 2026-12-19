//! Layer: engines and infrastructure.
//!
//! - **Owns.** Converting semantic Models once into programs accepted by the expression VM.
//! - **Depends on.** The vocabulary, Arrow schemas, and the VM's program types.
//! - **Must not know.** Plexus tokens or diagnostics, registry state, or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroU64;

use ahash::{HashSet, HashSetExt};
use arrow_schema::{DataType, Schema};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    Assignment, AssignmentTarget, AssignmentTargetScope, BinaryOperator as ModelBinaryOperator,
    CaseBranch as ModelCaseBranch, ConversionFunction, DurationValue,
    Expression as ModelExpression, FieldName, FieldReference, FieldScope, Inheritance, JsonPath,
    Literal as ModelLiteral, MembershipOperator, ParseAsType, RangeOperator, RouteConstruction,
    UnaryOperator as ModelUnaryOperator,
};
use strum::VariantNames as _;
use thiserror::Error;

use crate::{
    datetime::{DatetimeFormat, DatetimeParser, FormatDefect, ParseFormat, ParserZoneMismatch},
    json::{JsonExtraction, JsonOperation, JsonOutput, JsonTarget, JsonTargetDefect},
    list_statistics::ListStatisticName,
    program::{
        BinaryOp, CalendarUnit, CaseArm, CastFailure, DateBinWidth, DatePart, DatetimeFunction,
        DatetimeFunctionName, DatetimeUnit, Disambiguation, DurationUnit, Expr, FieldRef,
        FixedTimeUnit, FunctionName, Invocation, Literal, Program, Span, SpannedExpr,
        SpannedInvocation, SpannedNode, UnaryOp, UnitRounding, Zone, spanned,
    },
};

mod conversion;
mod list_statistics;
mod processor_key;

pub use conversion::{AssignmentTypes, DeclaredResult, lower_assignment_value};
pub use processor_key::lower_processor_key;

/// A compile-time frontend failure together with the semantic operation it belongs to.
#[derive(Debug, Clone, PartialEq, Error)]
#[error("{kind} at {span}")]
pub struct FrontendError {
    pub span: Span,
    pub kind: FrontendErrorKind,
}

impl FrontendError {
    fn at(span: Span, kind: FrontendErrorKind) -> Self {
        Self { span, kind }
    }

    fn report(span: Span, kind: FrontendErrorKind) -> Report<Self> {
        Report::new(Self::at(span, kind))
    }
}

/// Why a semantic expression or route construction cannot be represented as a VM program.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum FrontendErrorKind {
    #[error("schema field '{field}' is not a valid inherited field name")]
    InvalidInheritedFieldName { field: String },
    #[error("branch targets are valid only in parametrization")]
    BranchTargetOutsideParametrization,
    #[error("SET targets unknown output field '{field}'")]
    UnknownOutputSetTarget { field: FieldName },
    #[error("parametrization target expected {expected}, found {found:?}")]
    InvalidParametrizationTarget {
        expected: AssignmentTargetSet,
        found: AssignmentTargetScope,
    },
    #[error("processor key SET targets must name a key field, found {found:?}")]
    InvalidProcessorKeyTarget { found: AssignmentTargetScope },
    #[error("{found:?} is unavailable in a processor key. Use input or output")]
    ScopeUnavailableInProcessorKey { found: FieldScope },
    #[error("parametrization SET targets unknown branch field '{field}'")]
    UnknownParametrizationTarget { field: FieldName },
    #[error("parametrization reads unknown branch field '{field}'")]
    UnknownBranchField { field: FieldName },
    #[error("parametrization reads branch field '{field}' before it is initialized")]
    UninitializedBranchField { field: FieldName },
    #[error("unknown finalized output field '{field}'")]
    UnknownFinalizedOutputField { field: FieldName },
    #[error("unknown input field '{field}'")]
    UnknownInputField { field: FieldName },
    #[error("{found:?} is unavailable during parametrization")]
    ScopeUnavailableDuringParametrization { found: FieldScope },
    #[error("the node scope is available only in node selectors")]
    NodeScopeOutsideSelector,
    #[error("{found:?} is unavailable in a node selector. Use the node scope")]
    ScopeUnavailableInNodeSelector { found: FieldScope },
    #[error("the state scope is available only in state table conditions")]
    StateScopeOutsideStateTable,
    #[error(
        "{found:?} is unavailable in a state table condition. Use {}",
        if *parametrized {
            "partition, branch, or state"
        } else {
            "the state scope"
        }
    )]
    ScopeUnavailableInStateTable {
        found: FieldScope,
        parametrized: bool,
    },
    #[error("{found} is unavailable on an unparametrized node. Use the state scope")]
    UnparametrizedStateTableScope { found: &'static str },
    #[error(
        "bare field '{field}' is unavailable in a state table condition; use {}",
        if *parametrized {
            "partition, branch.<field>, or state.<column>"
        } else {
            "state.<column>"
        }
    )]
    BareFieldUnavailableInStateTable {
        field: FieldName,
        parametrized: bool,
    },
    #[error("INHERIT is not valid for set-only routes")]
    InheritInSetOnlyRoute,
    #[error("INVOKE is not valid for internal set-only routes")]
    InvokeInSetOnlyRoute,
    #[error("set-only SET target expected {expected}, found {found:?}")]
    InvalidSetOnlySetTarget {
        expected: AssignmentTargetSet,
        found: AssignmentTargetScope,
    },
    #[error("INHERIT is not valid for generated routes")]
    InheritInGeneratedRoute,
    #[error("INVOKE is not valid for internal generated routes")]
    InvokeInGeneratedRoute,
    #[error("generated-route SET target expected {expected}, found {found:?}")]
    InvalidGeneratedSetTarget {
        expected: AssignmentTargetSet,
        found: AssignmentTargetScope,
    },
    #[error("unknown output field '{field}'")]
    UnknownOutputField { field: FieldName },
    #[error("unknown generated field '{field}'")]
    UnknownGeneratedField { field: FieldName },
    #[error("output field '{field}' is not initialized")]
    UninitializedOutputField { field: FieldName },
    #[error("message is unavailable in generated route construction")]
    MessageUnavailableInGeneratedRoute,
    #[error("input is unavailable in generated route construction")]
    InputUnavailableInGeneratedRoute,
    #[error("message is unavailable in set-only route construction")]
    MessageUnavailableInSetOnlyRoute,
    #[error("input is unavailable in set-only route construction")]
    InputUnavailableInSetOnlyRoute,
    #[error("message is unavailable after set-only output finalization")]
    MessageUnavailableAfterSetOnlyFinalization,
    #[error("input is unavailable after set-only output finalization")]
    InputUnavailableAfterSetOnlyFinalization,
    #[error("bare field reads are unavailable in this expression context")]
    BareFieldReadUnavailable,
    #[error("bare SET targets are unavailable in this construction context")]
    BareSetTargetUnavailable,
    #[error("required output field '{field}' remains uninitialized")]
    RequiredOutputFieldUninitialized { field: String },
    #[error("required branch field '{field}' remains uninitialized in parametrization")]
    RequiredBranchFieldUninitialized { field: String },
    #[error("INHERIT ALL EXCEPT names unknown input field '{field}'")]
    UnknownInheritanceExclusion { field: FieldName },
    #[error("INHERIT names unknown input field '{field}'")]
    UnknownInheritedInputField { field: String },
    #[error("INHERIT has no same-named output field '{field}'")]
    MissingInheritedOutputField { field: String },
    #[error(
        "INHERIT field '{field}' expected {expected_type:?} nullable={expected_nullable}, found \
         {found_type:?} nullable={found_nullable}"
    )]
    IncompatibleInheritedField {
        field: String,
        expected_type: DataType,
        expected_nullable: bool,
        found_type: DataType,
        found_nullable: bool,
    },
    #[error("working message field '{field}' is uninitialized")]
    UninitializedWorkingMessageField { field: FieldName },
    #[error("working message field '{field}' is not an output field")]
    WorkingMessageFieldNotOutput { field: FieldName },
    #[error(
        "working message field '{field}' expected {expected_type:?} nullable={expected_nullable}, \
         found {found_type:?} nullable={found_nullable}"
    )]
    IncompatibleWorkingMessageFallback {
        field: FieldName,
        expected_type: DataType,
        expected_nullable: bool,
        found_type: DataType,
        found_nullable: bool,
    },
    #[error("INHERIT must be expanded against the input and output schemas")]
    UnexpandedInheritance,
    #[error(
        "{function} needs a result type here. Write {function}::<I64>(...) with the intended type"
    )]
    MissingConversionTarget { function: ConversionFunction },
    #[error("could not read the declared type of '{field}'")]
    DeclaredTypeUnavailable { field: FieldName },
    #[error("{operation} cannot read {defect}")]
    UnreadableJsonTarget {
        operation: JsonOperation,
        defect: JsonTargetDefect,
    },
    #[error("function '{function}' has invalid shape arguments")]
    ListShapeArguments {
        function: crate::program::ListShapeFunctionName,
    },
    #[error("function '{function}' expects {expected} arguments, found {found}")]
    DatetimeArity {
        function: DatetimeFunctionName,
        expected: ArgumentCount,
        found: usize,
    },
    #[error("function '{function}' requires its {argument}")]
    NonLiteralDatetimeArgument {
        function: DatetimeFunctionName,
        argument: DatetimeLiteral,
    },
    #[error(
        "function '{function}' does not accept time unit '{unit}'; expected one of {expected}",
        expected = function.accepted_units()
    )]
    UnknownTimeUnit {
        function: DatetimeFunctionName,
        unit: String,
    },
    #[error(
        "function '{function}' does not accept time zone '{zone}'; expected an IANA time zone \
         name, UTC, or a UTC offset such as '+05:30'"
    )]
    UnknownTimeZone {
        function: DatetimeFunctionName,
        zone: String,
    },
    #[error("function '{function}' does not accept format '{format}': {defect}")]
    InvalidDatetimeFormat {
        function: DatetimeFunctionName,
        format: String,
        defect: FormatDefect,
    },
    #[error(
        "function 'parse_datetime' format '{format}' reads its UTC offset from the input, so it \
         takes no time zone"
    )]
    ParseFormatWithOffsetAndZone { format: String },
    #[error(
        "function 'parse_datetime' format '{format}' reads a Unix time from the input, so it \
         takes no time zone"
    )]
    ParseFormatWithUnixTimeAndZone { format: String },
    #[error(
        "function 'parse_datetime' format '{format}' reads no UTC offset or Unix time from the \
         input, so it requires a time zone"
    )]
    ParseFormatWithoutZone { format: String },
    #[error(
        "function 'parse_datetime' does not accept disambiguation '{disambiguation}'; expected one \
         of {expected}",
        expected = Disambiguation::VARIANTS.join(", ")
    )]
    UnknownDisambiguation { disambiguation: String },
    #[error(
        "function 'date_part' does not accept date part '{part}'; expected one of {expected}",
        expected = DatePart::VARIANTS.join(", ")
    )]
    UnknownDatePart { part: String },
    #[error("function 'date_bin' requires a positive width, found {width}")]
    NonPositiveDateBinWidth { width: i64 },
    #[error("function 'date_bin' requires a positive width, found {width}")]
    NonPositiveDateBinDuration { width: DurationValue },
    #[error(
        "function 'date_bin' width of {count} {unit}s is longer than {longest} nanoseconds",
        longest = i64::MAX
    )]
    DateBinWidthOutOfRange {
        count: NonZeroU64,
        unit: FixedTimeUnit,
    },
    #[error("function '{function}' expects {expected} arguments, found {found}")]
    ListStatisticArity {
        function: ListStatisticName,
        expected: ArgumentCount,
        found: usize,
    },
    #[error("function 'list_quantile' requires its percentile to be a numeric literal")]
    NonLiteralListPercentile,
    #[error("function 'list_quantile' requires a percentile from 0 to 100, found {percentile}")]
    ListPercentileOutOfRange { percentile: f64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum AssignmentTargetSet {
    #[strum(serialize = "a bare or branch field")]
    BareOrBranch,
    #[strum(serialize = "a bare or output field")]
    BareOrOutput,
}

/// A literal argument that selects what a datetime call computes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum DatetimeLiteral {
    #[strum(serialize = "time unit to be a STRING literal")]
    TimeUnit,
    #[strum(serialize = "date part to be a STRING literal")]
    DatePart,
    #[strum(serialize = "width to be an integer literal")]
    Width,
    #[strum(serialize = "width to be a DURATION literal")]
    DurationWidth,
    #[strum(serialize = "time zone to be a STRING literal")]
    TimeZone,
    #[strum(serialize = "format to be a STRING literal")]
    Format,
    #[strum(serialize = "disambiguation to be a STRING literal")]
    Disambiguation,
}

/// How many arguments a datetime builtin takes: from `fewest` to `most`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArgumentCount {
    pub fewest: usize,
    pub most: usize,
}

impl std::fmt::Display for ArgumentCount {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let one_more = self.fewest.checked_add(1);
        if self.most == self.fewest {
            write!(formatter, "{}", self.fewest)
        } else if one_more == Some(self.most) {
            write!(formatter, "{} or {}", self.fewest, self.most)
        } else {
            write!(formatter, "{} to {}", self.fewest, self.most)
        }
    }
}

pub type FrontendResult<T> = error_stack::Result<T, FrontendError>;

#[derive(Debug, Clone, Copy)]
enum RequiredFieldTarget {
    Output,
    Branch,
}

fn operation_span(index: usize) -> Span {
    let start = index
        .checked_add(1)
        .assured("the operation index belongs to one construction held in memory");
    let end = start
        .checked_add(1)
        .assured("the operation index belongs to one construction held in memory");
    (start..end).into()
}

fn construction_span(construction: &RouteConstruction) -> Span {
    operations_span(
        construction.assignments.len(),
        construction.where_clause.is_some(),
        construction.invocations.len(),
    )
}

fn operations_span(assignments: usize, has_filter: bool, invocations: usize) -> Span {
    let operation_count = assignments
        .checked_add(usize::from(has_filter))
        .and_then(|count| count.checked_add(invocations))
        .assured("the operations counted here belong to one construction held in memory");
    let end = operation_count
        .checked_add(1)
        .assured("the operations counted here belong to one construction held in memory");
    (0..end).into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SemanticScopePolicy<'a> {
    ReadWrite {
        read_namespace: &'a str,
        write_namespace: &'a str,
    },
    ReadOnly {
        namespace: &'a str,
    },
    WriteOnly {
        namespace: &'a str,
    },
    NodeSelector,
    StateTable {
        parametrized: bool,
    },
    Unavailable,
}

impl<'a> SemanticScopePolicy<'a> {
    pub const fn read_write(read_namespace: &'a str, write_namespace: &'a str) -> Self {
        Self::ReadWrite {
            read_namespace,
            write_namespace,
        }
    }

    pub const fn read_only(namespace: &'a str) -> Self {
        Self::ReadOnly { namespace }
    }

    pub const fn write_only(namespace: &'a str) -> Self {
        Self::WriteOnly { namespace }
    }

    pub const fn state_table(parametrized: bool) -> Self {
        Self::StateTable { parametrized }
    }

    pub const fn unavailable() -> Self {
        Self::Unavailable
    }

    fn read_namespace(self, span: Span) -> FrontendResult<&'a str> {
        match self {
            Self::ReadWrite { read_namespace, .. } => Ok(read_namespace),
            Self::ReadOnly { namespace } => Ok(namespace),
            Self::WriteOnly { .. }
            | Self::NodeSelector
            | Self::StateTable { .. }
            | Self::Unavailable => Err(FrontendError::report(
                span,
                FrontendErrorKind::BareFieldReadUnavailable,
            )),
        }
    }

    fn write_namespace(self, span: Span) -> FrontendResult<&'a str> {
        match self {
            Self::ReadWrite {
                write_namespace, ..
            } => Ok(write_namespace),
            Self::WriteOnly { namespace } => Ok(namespace),
            Self::ReadOnly { .. }
            | Self::NodeSelector
            | Self::StateTable { .. }
            | Self::Unavailable => Err(FrontendError::report(
                span,
                FrontendErrorKind::BareSetTargetUnavailable,
            )),
        }
    }
}

/// Lowers a transforming route after resolving ordered working-message reads and inheritance.
pub fn lower_transforming_route(
    construction: &RouteConstruction,
    input_schema: &Schema,
    output_schema: &Schema,
) -> FrontendResult<SpannedNode<Program>> {
    let mut initialized = HashSet::new();
    let mut normalized = RouteConstruction::default();
    if let Some(inherit) = &construction.inherit {
        let span = operation_span(0);
        for inherited in inherited_fields(inherit, input_schema, output_schema, span)? {
            initialized.insert(inherited.field.as_str().to_string());
            let input = ModelExpression::Field(FieldReference::scoped(
                FieldScope::Input,
                inherited.field.clone(),
            ));
            let value = if inherited.leak_sensitive {
                ModelExpression::Call {
                    function: nervix_models::BuiltinFunctionName::parse("leak_sensitive")
                        .assured("leak_sensitive is a language-defined built-in function"),
                    arguments: vec![input],
                }
            } else {
                input
            };
            normalized.assignments.push(Assignment {
                target: AssignmentTarget {
                    scope: AssignmentTargetScope::Output,
                    field: inherited.field,
                },
                value,
            });
        }
    }
    for assignment in &construction.assignments {
        let span = operation_span(normalized.assignments.len());
        if assignment.target.scope == AssignmentTargetScope::Branch {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::BranchTargetOutsideParametrization,
            ));
        }
        let field = assignment.target.field.as_str();
        output_schema.field_with_name(field).map_err(|_| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownOutputSetTarget {
                    field: assignment.target.field.clone(),
                },
            )
        })?;
        let value = resolve_transforming_expression(
            &assignment.value,
            &initialized,
            input_schema,
            output_schema,
            false,
            span,
        )?;
        normalized.assignments.push(Assignment {
            target: AssignmentTarget {
                scope: AssignmentTargetScope::Output,
                field: assignment.target.field.clone(),
            },
            value,
        });
        initialized.insert(field.to_string());
    }
    let route_span = operations_span(
        normalized.assignments.len(),
        construction.where_clause.is_some(),
        construction.invocations.len(),
    );
    ensure_required_fields_initialized(
        &initialized,
        output_schema,
        RequiredFieldTarget::Output,
        route_span,
    )?;
    normalized.where_clause = match construction.where_clause.as_ref() {
        Some(expression) => {
            let span = operation_span(normalized.assignments.len());
            Some(resolve_transforming_expression(
                expression,
                &initialized,
                input_schema,
                output_schema,
                true,
                span,
            )?)
        }
        None => None,
    };
    normalized.invocations = construction
        .invocations
        .iter()
        .enumerate()
        .map(|(index, invocation)| {
            let span = operation_span(
                normalized.assignments.len()
                    + usize::from(normalized.where_clause.is_some())
                    + index,
            );
            Ok(nervix_models::Invocation {
                function: invocation.function.clone(),
                arguments: invocation
                    .arguments
                    .iter()
                    .map(|expression| {
                        resolve_transforming_expression(
                            expression,
                            &initialized,
                            input_schema,
                            output_schema,
                            true,
                            span,
                        )
                    })
                    .collect::<FrontendResult<Vec<_>>>()?,
            })
        })
        .collect::<FrontendResult<Vec<_>>>()?;
    lower_declared_route_construction(
        &normalized,
        SemanticScopePolicy::read_write("output", "output"),
        output_schema,
    )
}

/// Lowers the ordered construction of a new branch key.
///
/// Bare and `branch` reads refer only to fields initialized by an earlier assignment. `message`
/// and `output` both refer to the finalized route output, while `input` remains the original row.
pub fn lower_parametrization(
    assignments: &[Assignment],
    branch_schema: &Schema,
    output_schema: &Schema,
    input_schema: &Schema,
) -> FrontendResult<SpannedNode<Program>> {
    let mut initialized = HashSet::new();
    let mut normalized = RouteConstruction::default();
    for (index, assignment) in assignments.iter().enumerate() {
        let span = operation_span(index);
        if !matches!(
            assignment.target.scope,
            AssignmentTargetScope::Bare | AssignmentTargetScope::Branch
        ) {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::InvalidParametrizationTarget {
                    expected: AssignmentTargetSet::BareOrBranch,
                    found: assignment.target.scope,
                },
            ));
        }
        let field = assignment.target.field.as_str();
        branch_schema.field_with_name(field).map_err(|_| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownParametrizationTarget {
                    field: assignment.target.field.clone(),
                },
            )
        })?;
        let value = resolve_expression(&assignment.value, &mut |reference| {
            let name = reference.field.as_str();
            match reference.scope {
                FieldScope::Bare | FieldScope::Branch => {
                    branch_schema.field_with_name(name).map_err(|_| {
                        FrontendError::report(
                            span,
                            FrontendErrorKind::UnknownBranchField {
                                field: reference.field.clone(),
                            },
                        )
                    })?;
                    if !initialized.contains(name) {
                        return Err(FrontendError::report(
                            span,
                            FrontendErrorKind::UninitializedBranchField {
                                field: reference.field.clone(),
                            },
                        ));
                    }
                    Ok(FieldReference::scoped(
                        FieldScope::Branch,
                        reference.field.clone(),
                    ))
                }
                FieldScope::Message | FieldScope::Output => {
                    output_schema.field_with_name(name).map_err(|_| {
                        FrontendError::report(
                            span,
                            FrontendErrorKind::UnknownFinalizedOutputField {
                                field: reference.field.clone(),
                            },
                        )
                    })?;
                    Ok(FieldReference::scoped(
                        FieldScope::Output,
                        reference.field.clone(),
                    ))
                }
                FieldScope::Input => {
                    input_schema.field_with_name(name).map_err(|_| {
                        FrontendError::report(
                            span,
                            FrontendErrorKind::UnknownInputField {
                                field: reference.field.clone(),
                            },
                        )
                    })?;
                    Ok(reference.clone())
                }
                FieldScope::Left
                | FieldScope::Right
                | FieldScope::Metadata
                | FieldScope::Payload
                | FieldScope::PartialOutput
                | FieldScope::Node
                | FieldScope::Error
                | FieldScope::State => Err(FrontendError::report(
                    span,
                    FrontendErrorKind::ScopeUnavailableDuringParametrization {
                        found: reference.scope.clone(),
                    },
                )),
                FieldScope::RelayState { .. } => Ok(reference.clone()),
            }
        })?;
        normalized.assignments.push(Assignment {
            target: AssignmentTarget {
                scope: AssignmentTargetScope::Branch,
                field: assignment.target.field.clone(),
            },
            value,
        });
        initialized.insert(field.to_string());
    }
    ensure_required_fields_initialized(
        &initialized,
        branch_schema,
        RequiredFieldTarget::Branch,
        operations_span(assignments.len(), false, 0),
    )?;
    lower_declared_route_construction(
        &normalized,
        SemanticScopePolicy::read_write("branch", "branch"),
        branch_schema,
    )
}

/// Lowers a route that starts with an empty output and has no implicit input or generated base.
///
/// This is the construction model used by generators. A bare RHS field is an ordered read of an
/// output field initialized by an earlier assignment; `message` and `input` are deliberately not
/// available.
pub fn lower_set_only_route(
    construction: &RouteConstruction,
    output_schema: &Schema,
) -> FrontendResult<SpannedNode<Program>> {
    if construction.inherit.is_some() {
        return Err(FrontendError::report(
            operation_span(0),
            FrontendErrorKind::InheritInSetOnlyRoute,
        ));
    }
    if !construction.invocations.is_empty() {
        let invocation_offset = construction
            .assignments
            .len()
            .checked_add(usize::from(construction.where_clause.is_some()))
            .assured("the operations belong to one construction held in memory");
        return Err(FrontendError::report(
            operation_span(invocation_offset),
            FrontendErrorKind::InvokeInSetOnlyRoute,
        ));
    }

    let mut initialized = HashSet::new();
    let mut normalized = RouteConstruction::default();
    for (index, assignment) in construction.assignments.iter().enumerate() {
        let span = operation_span(index);
        if !matches!(
            assignment.target.scope,
            AssignmentTargetScope::Bare | AssignmentTargetScope::Output
        ) {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::InvalidSetOnlySetTarget {
                    expected: AssignmentTargetSet::BareOrOutput,
                    found: assignment.target.scope,
                },
            ));
        }
        let field = assignment.target.field.as_str();
        output_schema.field_with_name(field).map_err(|_| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownOutputSetTarget {
                    field: assignment.target.field.clone(),
                },
            )
        })?;
        let value = resolve_set_only_expression(
            &assignment.value,
            &initialized,
            output_schema,
            false,
            span,
        )?;
        normalized.assignments.push(Assignment {
            target: AssignmentTarget {
                scope: AssignmentTargetScope::Output,
                field: assignment.target.field.clone(),
            },
            value,
        });
        initialized.insert(field.to_string());
    }
    ensure_required_fields_initialized(
        &initialized,
        output_schema,
        RequiredFieldTarget::Output,
        construction_span(construction),
    )?;
    normalized.where_clause = construction
        .where_clause
        .as_ref()
        .map(|expression| {
            resolve_set_only_expression(
                expression,
                &initialized,
                output_schema,
                true,
                operation_span(construction.assignments.len()),
            )
        })
        .transpose()?;

    lower_declared_route_construction(
        &normalized,
        SemanticScopePolicy::write_only("output"),
        output_schema,
    )
}

/// Lowers a route predicate that runs after a set-only output has been finalized.
///
/// Bare and `output` reads address the finalized output. Construction-only `message` and live
/// `input` scopes remain unavailable.
pub fn lower_finalized_output_filter(
    filter: &ModelExpression,
    output_schema: &Schema,
) -> FrontendResult<SpannedNode<Program>> {
    let resolved = resolve_set_only_expression(
        filter,
        &HashSet::new(),
        output_schema,
        true,
        operation_span(0),
    )?;
    lower_route_construction(
        &RouteConstruction {
            where_clause: Some(resolved),
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_only("output"),
    )
}

/// Lowers a set-only route backed by immutable generated fields (inferencer or WASM output).
/// Bare reads prefer an earlier route-local assignment and otherwise read the generated base.
pub fn lower_generated_route(
    construction: &RouteConstruction,
    output_schema: &Schema,
    generated_schema: &Schema,
) -> FrontendResult<SpannedNode<Program>> {
    if construction.inherit.is_some() {
        return Err(FrontendError::report(
            operation_span(0),
            FrontendErrorKind::InheritInGeneratedRoute,
        ));
    }
    if !construction.invocations.is_empty() {
        let invocation_offset = construction
            .assignments
            .len()
            .checked_add(usize::from(construction.where_clause.is_some()))
            .assured("the operations belong to one construction held in memory");
        return Err(FrontendError::report(
            operation_span(invocation_offset),
            FrontendErrorKind::InvokeInGeneratedRoute,
        ));
    }

    let mut initialized = HashSet::new();
    let mut normalized = RouteConstruction::default();
    for (index, assignment) in construction.assignments.iter().enumerate() {
        let span = operation_span(index);
        if !matches!(
            assignment.target.scope,
            AssignmentTargetScope::Bare | AssignmentTargetScope::Output
        ) {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::InvalidGeneratedSetTarget {
                    expected: AssignmentTargetSet::BareOrOutput,
                    found: assignment.target.scope,
                },
            ));
        }
        let field = assignment.target.field.as_str();
        output_schema.field_with_name(field).map_err(|_| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownOutputSetTarget {
                    field: assignment.target.field.clone(),
                },
            )
        })?;
        let value = resolve_generated_expression(
            &assignment.value,
            &initialized,
            output_schema,
            generated_schema,
            false,
            span,
        )?;
        normalized.assignments.push(Assignment {
            target: AssignmentTarget {
                scope: AssignmentTargetScope::Output,
                field: assignment.target.field.clone(),
            },
            value,
        });
        initialized.insert(field.to_string());
    }
    ensure_required_fields_initialized(
        &initialized,
        output_schema,
        RequiredFieldTarget::Output,
        construction_span(construction),
    )?;
    normalized.where_clause = construction
        .where_clause
        .as_ref()
        .map(|expression| {
            resolve_generated_expression(
                expression,
                &initialized,
                output_schema,
                generated_schema,
                true,
                operation_span(construction.assignments.len()),
            )
        })
        .transpose()?;

    lower_declared_route_construction(
        &normalized,
        SemanticScopePolicy::read_write("generated", "output"),
        output_schema,
    )
}

fn resolve_generated_expression(
    expression: &ModelExpression,
    initialized: &HashSet<String>,
    output_schema: &Schema,
    generated_schema: &Schema,
    finalized: bool,
    span: Span,
) -> FrontendResult<ModelExpression> {
    resolve_expression(expression, &mut |reference| match reference.scope {
        FieldScope::Bare => {
            let name = reference.field.as_str();
            if finalized || initialized.contains(name) {
                output_schema.field_with_name(name).map_err(|_| {
                    FrontendError::report(
                        span,
                        FrontendErrorKind::UnknownOutputField {
                            field: reference.field.clone(),
                        },
                    )
                })?;
                Ok(FieldReference::scoped(
                    FieldScope::Output,
                    reference.field.clone(),
                ))
            } else {
                generated_schema.field_with_name(name).map_err(|_| {
                    FrontendError::report(
                        span,
                        FrontendErrorKind::UnknownGeneratedField {
                            field: reference.field.clone(),
                        },
                    )
                })?;
                Ok(reference.clone())
            }
        }
        FieldScope::Output => {
            let name = reference.field.as_str();
            output_schema.field_with_name(name).map_err(|_| {
                FrontendError::report(
                    span,
                    FrontendErrorKind::UnknownOutputField {
                        field: reference.field.clone(),
                    },
                )
            })?;
            if !finalized && !initialized.contains(name) {
                return Err(FrontendError::report(
                    span,
                    FrontendErrorKind::UninitializedOutputField {
                        field: reference.field.clone(),
                    },
                ));
            }
            Ok(reference.clone())
        }
        FieldScope::Message => Err(FrontendError::report(
            span,
            FrontendErrorKind::MessageUnavailableInGeneratedRoute,
        )),
        FieldScope::Input => Err(FrontendError::report(
            span,
            FrontendErrorKind::InputUnavailableInGeneratedRoute,
        )),
        _ => Ok(reference.clone()),
    })
}

fn resolve_set_only_expression(
    expression: &ModelExpression,
    initialized: &HashSet<String>,
    output_schema: &Schema,
    finalized: bool,
    span: Span,
) -> FrontendResult<ModelExpression> {
    resolve_expression(expression, &mut |reference| match reference.scope {
        FieldScope::Bare | FieldScope::Output => {
            let name = reference.field.as_str();
            output_schema.field_with_name(name).map_err(|_| {
                FrontendError::report(
                    span,
                    FrontendErrorKind::UnknownOutputField {
                        field: reference.field.clone(),
                    },
                )
            })?;
            if !finalized && !initialized.contains(name) {
                return Err(FrontendError::report(
                    span,
                    FrontendErrorKind::UninitializedOutputField {
                        field: reference.field.clone(),
                    },
                ));
            }
            Ok(FieldReference::scoped(
                FieldScope::Output,
                reference.field.clone(),
            ))
        }
        FieldScope::Message if finalized => Err(FrontendError::report(
            span,
            FrontendErrorKind::MessageUnavailableAfterSetOnlyFinalization,
        )),
        FieldScope::Input if finalized => Err(FrontendError::report(
            span,
            FrontendErrorKind::InputUnavailableAfterSetOnlyFinalization,
        )),
        FieldScope::Message => Err(FrontendError::report(
            span,
            FrontendErrorKind::MessageUnavailableInSetOnlyRoute,
        )),
        FieldScope::Input => Err(FrontendError::report(
            span,
            FrontendErrorKind::InputUnavailableInSetOnlyRoute,
        )),
        _ => Ok(reference.clone()),
    })
}

fn ensure_required_fields_initialized(
    initialized: &HashSet<String>,
    schema: &Schema,
    target: RequiredFieldTarget,
    span: Span,
) -> FrontendResult<()> {
    for field in schema.fields() {
        if !field.is_nullable() && !initialized.contains(field.name()) {
            let error = match target {
                RequiredFieldTarget::Output => {
                    FrontendErrorKind::RequiredOutputFieldUninitialized {
                        field: field.name().clone(),
                    }
                }
                RequiredFieldTarget::Branch => {
                    FrontendErrorKind::RequiredBranchFieldUninitialized {
                        field: field.name().clone(),
                    }
                }
            };
            return Err(FrontendError::report(span, error));
        }
    }
    Ok(())
}

struct InheritedName {
    field: FieldName,
    leak_sensitive: bool,
}

fn inherited_fields(
    inheritance: &Inheritance,
    input_schema: &Schema,
    output_schema: &Schema,
    span: Span,
) -> FrontendResult<Vec<InheritedName>> {
    let selected = match inheritance {
        Inheritance::All => input_schema
            .fields()
            .iter()
            .map(|field| (field.name().as_str(), false))
            .collect::<Vec<_>>(),
        Inheritance::AllExcept(excluded) => {
            for field in excluded {
                input_schema.field_with_name(field.as_str()).map_err(|_| {
                    FrontendError::report(
                        span,
                        FrontendErrorKind::UnknownInheritanceExclusion {
                            field: field.clone(),
                        },
                    )
                })?;
            }
            input_schema
                .fields()
                .iter()
                .filter(|field| {
                    !excluded
                        .iter()
                        .any(|excluded| excluded.as_str() == field.name())
                })
                .map(|field| (field.name().as_str(), false))
                .collect::<Vec<_>>()
        }
        Inheritance::Fields(fields) => fields
            .iter()
            .map(|field| (field.field.as_str(), field.leak_sensitive))
            .collect::<Vec<_>>(),
    };
    selected
        .into_iter()
        .map(|(name, leak_sensitive)| {
            let input = input_schema.field_with_name(name).map_err(|_| {
                FrontendError::report(
                    span,
                    FrontendErrorKind::UnknownInheritedInputField {
                        field: name.to_string(),
                    },
                )
            })?;
            let output = output_schema.field_with_name(name).map_err(|_| {
                FrontendError::report(
                    span,
                    FrontendErrorKind::MissingInheritedOutputField {
                        field: name.to_string(),
                    },
                )
            })?;
            if input.data_type() != output.data_type()
                || input.is_nullable() != output.is_nullable()
            {
                return Err(FrontendError::report(
                    span,
                    FrontendErrorKind::IncompatibleInheritedField {
                        field: name.to_string(),
                        expected_type: output.data_type().clone(),
                        expected_nullable: output.is_nullable(),
                        found_type: input.data_type().clone(),
                        found_nullable: input.is_nullable(),
                    },
                ));
            }
            let field = FieldName::parse(name).change_context(FrontendError::at(
                span,
                FrontendErrorKind::InvalidInheritedFieldName {
                    field: name.to_string(),
                },
            ))?;
            Ok(InheritedName {
                field,
                leak_sensitive,
            })
        })
        .collect()
}

fn resolve_transforming_expression(
    expression: &ModelExpression,
    initialized: &HashSet<String>,
    input_schema: &Schema,
    output_schema: &Schema,
    finalized: bool,
    span: Span,
) -> FrontendResult<ModelExpression> {
    resolve_expression(expression, &mut |reference| match reference.scope {
        FieldScope::Bare | FieldScope::Message => {
            let name = reference.field.as_str();
            if finalized || initialized.contains(name) {
                output_schema.field_with_name(name).map_err(|_| {
                    FrontendError::report(
                        span,
                        FrontendErrorKind::UnknownOutputField {
                            field: reference.field.clone(),
                        },
                    )
                })?;
                Ok(FieldReference::scoped(
                    FieldScope::Output,
                    reference.field.clone(),
                ))
            } else {
                let input = input_schema.field_with_name(name).map_err(|_| {
                    FrontendError::report(
                        span,
                        FrontendErrorKind::UninitializedWorkingMessageField {
                            field: reference.field.clone(),
                        },
                    )
                })?;
                let output = output_schema.field_with_name(name).map_err(|_| {
                    FrontendError::report(
                        span,
                        FrontendErrorKind::WorkingMessageFieldNotOutput {
                            field: reference.field.clone(),
                        },
                    )
                })?;
                if input.data_type() != output.data_type()
                    || input.is_nullable() != output.is_nullable()
                {
                    return Err(FrontendError::report(
                        span,
                        FrontendErrorKind::IncompatibleWorkingMessageFallback {
                            field: reference.field.clone(),
                            expected_type: output.data_type().clone(),
                            expected_nullable: output.is_nullable(),
                            found_type: input.data_type().clone(),
                            found_nullable: input.is_nullable(),
                        },
                    ));
                }
                Ok(FieldReference::scoped(
                    FieldScope::Input,
                    reference.field.clone(),
                ))
            }
        }
        FieldScope::Output => {
            let name = reference.field.as_str();
            if !finalized && !initialized.contains(name) {
                return Err(FrontendError::report(
                    span,
                    FrontendErrorKind::UninitializedOutputField {
                        field: reference.field.clone(),
                    },
                ));
            }
            output_schema.field_with_name(name).map_err(|_| {
                FrontendError::report(
                    span,
                    FrontendErrorKind::UnknownOutputField {
                        field: reference.field.clone(),
                    },
                )
            })?;
            Ok(reference.clone())
        }
        FieldScope::Input => {
            input_schema
                .field_with_name(reference.field.as_str())
                .map_err(|_| {
                    FrontendError::report(
                        span,
                        FrontendErrorKind::UnknownInputField {
                            field: reference.field.clone(),
                        },
                    )
                })?;
            Ok(reference.clone())
        }
        _ => Ok(reference.clone()),
    })
}

fn resolve_expression(
    expression: &ModelExpression,
    resolve_field: &mut impl FnMut(&FieldReference) -> FrontendResult<FieldReference>,
) -> FrontendResult<ModelExpression> {
    Ok(match expression {
        ModelExpression::Literal(_) => expression.clone(),
        ModelExpression::Field(reference) => ModelExpression::Field(resolve_field(reference)?),
        ModelExpression::Unary {
            operator,
            expression,
        } => ModelExpression::Unary {
            operator: *operator,
            expression: Box::new(resolve_expression(expression, resolve_field)?),
        },
        ModelExpression::Binary {
            operator,
            left,
            right,
        } => ModelExpression::Binary {
            operator: *operator,
            left: Box::new(resolve_expression(left, resolve_field)?),
            right: Box::new(resolve_expression(right, resolve_field)?),
        },
        ModelExpression::Conversion {
            expression,
            function,
            target,
        } => ModelExpression::Conversion {
            expression: Box::new(resolve_expression(expression, resolve_field)?),
            function: *function,
            target: target.clone(),
        },
        ModelExpression::JsonValue {
            document,
            path,
            target,
        } => ModelExpression::JsonValue {
            document: Box::new(resolve_expression(document, resolve_field)?),
            path: path.clone(),
            target: target.clone(),
        },
        ModelExpression::TryJsonValue {
            document,
            path,
            target,
        } => ModelExpression::TryJsonValue {
            document: Box::new(resolve_expression(document, resolve_field)?),
            path: path.clone(),
            target: target.clone(),
        },
        ModelExpression::JsonExists { document, path } => ModelExpression::JsonExists {
            document: Box::new(resolve_expression(document, resolve_field)?),
            path: path.clone(),
        },
        ModelExpression::Call {
            function,
            arguments,
        } => ModelExpression::Call {
            function: function.clone(),
            arguments: arguments
                .iter()
                .map(|argument| resolve_expression(argument, resolve_field))
                .collect::<FrontendResult<Vec<_>>>()?,
        },
        ModelExpression::UdfCall {
            function,
            arguments,
        } => ModelExpression::UdfCall {
            function: function.clone(),
            arguments: arguments
                .iter()
                .map(|argument| resolve_expression(argument, resolve_field))
                .collect::<FrontendResult<Vec<_>>>()?,
        },
        ModelExpression::Array(items) => ModelExpression::Array(
            items
                .iter()
                .map(|item| resolve_expression(item, resolve_field))
                .collect::<FrontendResult<Vec<_>>>()?,
        ),
        ModelExpression::If {
            condition,
            then_result,
            else_result,
        } => ModelExpression::If {
            condition: Box::new(resolve_expression(condition, resolve_field)?),
            then_result: Box::new(resolve_expression(then_result, resolve_field)?),
            else_result: Box::new(resolve_expression(else_result, resolve_field)?),
        },
        ModelExpression::Case {
            operand,
            branches,
            else_result,
        } => ModelExpression::Case {
            operand: operand
                .as_ref()
                .map(|operand| resolve_expression(operand, resolve_field).map(Box::new))
                .transpose()?,
            branches: branches
                .iter()
                .map(|branch| {
                    Ok(ModelCaseBranch {
                        when: resolve_expression(&branch.when, resolve_field)?,
                        result: resolve_expression(&branch.result, resolve_field)?,
                    })
                })
                .collect::<FrontendResult<Vec<_>>>()?,
            else_result: else_result
                .as_ref()
                .map(|result| resolve_expression(result, resolve_field).map(Box::new))
                .transpose()?,
        },
        ModelExpression::Membership {
            operator,
            operand,
            set,
        } => ModelExpression::Membership {
            operator: *operator,
            operand: Box::new(resolve_expression(operand, resolve_field)?),
            set: set
                .iter()
                .map(|element| resolve_expression(element, resolve_field))
                .collect::<FrontendResult<Vec<_>>>()?,
        },
        ModelExpression::Range {
            operator,
            operand,
            low,
            high,
        } => ModelExpression::Range {
            operator: *operator,
            operand: Box::new(resolve_expression(operand, resolve_field)?),
            low: Box::new(resolve_expression(low, resolve_field)?),
            high: Box::new(resolve_expression(high, resolve_field)?),
        },
    })
}

pub fn lower_route_construction(
    construction: &RouteConstruction,
    scope_policy: SemanticScopePolicy<'_>,
) -> FrontendResult<SpannedNode<Program>> {
    lower_construction(construction, scope_policy, None)
}

/// Lowers assignments against fields whose types exist independently of the expressions.
pub fn lower_declared_route_construction(
    construction: &RouteConstruction,
    scope_policy: SemanticScopePolicy<'_>,
    schema: &Schema,
) -> FrontendResult<SpannedNode<Program>> {
    lower_construction(construction, scope_policy, Some(schema))
}

fn lower_construction(
    construction: &RouteConstruction,
    scope_policy: SemanticScopePolicy<'_>,
    schema: Option<&Schema>,
) -> FrontendResult<SpannedNode<Program>> {
    if construction.inherit.is_some() {
        return Err(FrontendError::report(
            operation_span(0),
            FrontendErrorKind::UnexpandedInheritance,
        ));
    }
    let span = construction_span(construction);
    let set = construction
        .assignments
        .iter()
        .enumerate()
        .map(|(index, assignment)| {
            let operation_span = operation_span(index);
            let relay = match assignment.target.scope {
                AssignmentTargetScope::Bare => scope_policy.write_namespace(operation_span)?,
                AssignmentTargetScope::Message => "message",
                AssignmentTargetScope::Output => "output",
                AssignmentTargetScope::Branch => "branch",
            };
            let declared_result = schema.map(|schema| DeclaredResult::Field {
                schema,
                field: &assignment.target.field,
            });
            let value = lower_result(
                &assignment.value,
                scope_policy,
                operation_span,
                declared_result,
            )?;
            Ok((
                FieldRef {
                    relay: relay.to_string(),
                    field: assignment.target.field.as_str().to_string(),
                },
                value,
            ))
        })
        .collect::<FrontendResult<Vec<_>>>()?;
    let filter = construction
        .where_clause
        .as_ref()
        .map(|expression| {
            lower_expression_with_span(
                expression,
                scope_policy,
                operation_span(construction.assignments.len()),
            )
        })
        .transpose()?;
    let invocation_offset = construction
        .assignments
        .len()
        .checked_add(usize::from(construction.where_clause.is_some()))
        .assured("the operations belong to one construction held in memory");
    let invoke = construction
        .invocations
        .iter()
        .enumerate()
        .map(|(index, invocation)| {
            let operation_index = invocation_offset
                .checked_add(index)
                .assured("the invocation belongs to one construction held in memory");
            let invocation_span = operation_span(operation_index);
            Ok(spanned(
                Invocation {
                    function: FunctionName::parse(invocation.function.as_str()),
                    args: invocation
                        .arguments
                        .iter()
                        .map(|argument| {
                            lower_expression_with_span(argument, scope_policy, invocation_span)
                        })
                        .collect::<FrontendResult<Vec<_>>>()?,
                },
                invocation_span,
            ))
        })
        .collect::<FrontendResult<Vec<SpannedInvocation>>>()?;
    Ok(spanned(
        Program {
            filter,
            set,
            invoke,
        },
        span,
    ))
}

pub fn lower_expression(
    expression: &ModelExpression,
    scope_policy: SemanticScopePolicy<'_>,
) -> FrontendResult<SpannedExpr> {
    let span: Span = (0..0).into();
    lower_expression_with_span(expression, scope_policy, span)
}

fn lower_expression_with_span(
    expression: &ModelExpression,
    scope_policy: SemanticScopePolicy<'_>,
    span: Span,
) -> FrontendResult<SpannedExpr> {
    lower_result(expression, scope_policy, span, None)
}

pub(crate) fn lower_result(
    expression: &ModelExpression,
    scope_policy: SemanticScopePolicy<'_>,
    span: Span,
    declared_result: Option<DeclaredResult<'_>>,
) -> FrontendResult<SpannedExpr> {
    let expression = match expression {
        ModelExpression::Literal(literal) => Expr::Literal(match literal {
            ModelLiteral::I64(value) => Literal::Int64(*value),
            ModelLiteral::F64(value) => Literal::Float64(value.value()),
            ModelLiteral::Bool(value) => Literal::Bool(*value),
            ModelLiteral::String(value) => Literal::String(value.clone()),
            ModelLiteral::Duration(value) => Literal::Duration(value.nanoseconds()),
            ModelLiteral::Null => Literal::Null,
        }),
        ModelExpression::Field(reference) => {
            if let SemanticScopePolicy::StateTable { parametrized } = scope_policy {
                let (relay, field) = match &reference.scope {
                    FieldScope::Bare
                        if reference.field.as_str().eq_ignore_ascii_case("partition") =>
                    {
                        if !parametrized {
                            return Err(FrontendError::report(
                                span,
                                FrontendErrorKind::UnparametrizedStateTableScope {
                                    found: "partition",
                                },
                            ));
                        }
                        ("partition".to_string(), "partition".to_string())
                    }
                    FieldScope::Bare => {
                        return Err(FrontendError::report(
                            span,
                            FrontendErrorKind::BareFieldUnavailableInStateTable {
                                field: reference.field.clone(),
                                parametrized,
                            },
                        ));
                    }
                    FieldScope::Branch => {
                        if !parametrized {
                            return Err(FrontendError::report(
                                span,
                                FrontendErrorKind::UnparametrizedStateTableScope {
                                    found: "branch",
                                },
                            ));
                        }
                        ("branch".to_string(), reference.field.as_str().to_string())
                    }
                    FieldScope::State => {
                        ("state".to_string(), reference.field.as_str().to_string())
                    }
                    other => {
                        return Err(FrontendError::report(
                            span,
                            FrontendErrorKind::ScopeUnavailableInStateTable {
                                found: other.clone(),
                                parametrized,
                            },
                        ));
                    }
                };
                return Ok(spanned(Expr::FieldRef(FieldRef { relay, field }), span));
            }
            if scope_policy == SemanticScopePolicy::NodeSelector
                && reference.scope != FieldScope::Node
            {
                return Err(FrontendError::report(
                    span,
                    FrontendErrorKind::ScopeUnavailableInNodeSelector {
                        found: reference.scope.clone(),
                    },
                ));
            }
            let relay = match &reference.scope {
                FieldScope::Bare => scope_policy.read_namespace(span)?.to_string(),
                FieldScope::Message => "message".to_string(),
                FieldScope::Input => "input".to_string(),
                FieldScope::Output => "output".to_string(),
                FieldScope::Branch => "branch".to_string(),
                FieldScope::Left => "left".to_string(),
                FieldScope::Right => "right".to_string(),
                FieldScope::RelayState { relay } => {
                    format!("relay_state.{}", relay.as_str())
                }
                FieldScope::Metadata => "metadata".to_string(),
                FieldScope::Payload => "payload".to_string(),
                FieldScope::PartialOutput => "partial_output".to_string(),
                FieldScope::Error => "error".to_string(),
                FieldScope::Node => {
                    if scope_policy != SemanticScopePolicy::NodeSelector {
                        return Err(FrontendError::report(
                            span,
                            FrontendErrorKind::NodeScopeOutsideSelector,
                        ));
                    }
                    nervix_models::NODE_SCOPE.to_string()
                }
                FieldScope::State => {
                    return Err(FrontendError::report(
                        span,
                        FrontendErrorKind::StateScopeOutsideStateTable,
                    ));
                }
            };
            Expr::FieldRef(FieldRef {
                relay,
                field: reference.field.as_str().to_string(),
            })
        }
        ModelExpression::Unary {
            operator,
            expression,
        } => Expr::Unary {
            op: match operator {
                ModelUnaryOperator::Negate => UnaryOp::Neg,
                ModelUnaryOperator::Not => UnaryOp::Not,
            },
            expr: Box::new(lower_expression_with_span(expression, scope_policy, span)?),
        },
        ModelExpression::Binary {
            operator,
            left,
            right,
        } => Expr::Binary {
            op: match operator {
                ModelBinaryOperator::Add => BinaryOp::Add,
                ModelBinaryOperator::Subtract => BinaryOp::Sub,
                ModelBinaryOperator::Multiply => BinaryOp::Mul,
                ModelBinaryOperator::Divide => BinaryOp::Div,
                ModelBinaryOperator::Remainder => BinaryOp::Rem,
                ModelBinaryOperator::Equal => BinaryOp::Eq,
                ModelBinaryOperator::NotEqual => BinaryOp::NotEq,
                ModelBinaryOperator::GreaterThan => BinaryOp::Gt,
                ModelBinaryOperator::LessThan => BinaryOp::Lt,
                ModelBinaryOperator::GreaterThanOrEqual => BinaryOp::GtEq,
                ModelBinaryOperator::LessThanOrEqual => BinaryOp::LtEq,
                ModelBinaryOperator::And => BinaryOp::And,
                ModelBinaryOperator::Or => BinaryOp::Or,
                ModelBinaryOperator::IsDistinctFrom => BinaryOp::IsDistinctFrom,
                ModelBinaryOperator::IsNotDistinctFrom => BinaryOp::IsNotDistinctFrom,
            },
            left: Box::new(lower_expression_with_span(left, scope_policy, span)?),
            right: Box::new(lower_expression_with_span(right, scope_policy, span)?),
        },
        ModelExpression::Conversion {
            expression,
            function,
            target,
        } => conversion::lower_conversion(
            expression,
            *function,
            target.as_ref(),
            scope_policy,
            span,
            declared_result,
        )?,
        ModelExpression::JsonValue {
            document,
            path,
            target,
        } => Expr::Json {
            document: Box::new(lower_expression_with_span(document, scope_policy, span)?),
            extraction: json_value_extraction(path, target, CastFailure::Error, span)?,
        },
        ModelExpression::TryJsonValue {
            document,
            path,
            target,
        } => Expr::Json {
            document: Box::new(lower_expression_with_span(document, scope_policy, span)?),
            extraction: json_value_extraction(path, target, CastFailure::Null, span)?,
        },
        ModelExpression::JsonExists { document, path } => Expr::Json {
            document: Box::new(lower_expression_with_span(document, scope_policy, span)?),
            extraction: JsonExtraction {
                path: nervix_primitives::sync::Arc::new(path.clone()),
                output: JsonOutput::Exists,
            },
        },
        ModelExpression::Call {
            function,
            arguments,
        } => {
            let args = arguments
                .iter()
                .map(|argument| lower_expression_with_span(argument, scope_policy, span))
                .collect::<FrontendResult<Vec<_>>>()?;
            if let Ok(shape) = function
                .as_str()
                .parse::<crate::program::ListShapeFunctionName>()
            {
                shape.lower_call(args, span)?
            } else if let Ok(datetime) = function.as_str().parse::<DatetimeFunctionName>() {
                datetime.lower_call(args, span)?
            } else if let Ok(statistic) = function.as_str().parse::<ListStatisticName>() {
                statistic.lower_call(args, span)?
            } else {
                Expr::Call {
                    function: FunctionName::parse(function.as_str()),
                    args,
                }
            }
        }
        ModelExpression::UdfCall {
            function,
            arguments,
        } => Expr::Call {
            function: FunctionName::Udf(function.as_str().to_string()),
            args: arguments
                .iter()
                .map(|argument| lower_expression_with_span(argument, scope_policy, span))
                .collect::<FrontendResult<Vec<_>>>()?,
        },
        ModelExpression::Array(items) => Expr::Call {
            function: FunctionName::Array,
            args: items
                .iter()
                .map(|item| lower_expression_with_span(item, scope_policy, span))
                .collect::<FrontendResult<Vec<_>>>()?,
        },
        ModelExpression::If {
            condition,
            then_result,
            else_result,
        } => Expr::Case {
            operand: None,
            branches: vec![CaseArm {
                when: lower_expression_with_span(condition, scope_policy, span)?,
                result: lower_result(then_result, scope_policy, span, declared_result)?,
            }],
            else_result: Some(Box::new(lower_result(
                else_result,
                scope_policy,
                span,
                declared_result,
            )?)),
        },
        ModelExpression::Case {
            operand,
            branches,
            else_result,
        } => Expr::Case {
            operand: operand
                .as_ref()
                .map(|operand| {
                    lower_expression_with_span(operand, scope_policy, span).map(Box::new)
                })
                .transpose()?,
            branches: branches
                .iter()
                .map(|branch| {
                    Ok(CaseArm {
                        when: lower_expression_with_span(&branch.when, scope_policy, span)?,
                        result: lower_result(&branch.result, scope_policy, span, declared_result)?,
                    })
                })
                .collect::<FrontendResult<Vec<_>>>()?,
            else_result: else_result
                .as_ref()
                .map(|result| {
                    lower_result(result, scope_policy, span, declared_result).map(Box::new)
                })
                .transpose()?,
        },
        // `NOT IN` is the negation of `IN`, so a null membership stays null under it.
        ModelExpression::Membership {
            operator,
            operand,
            set,
        } => {
            let membership = Expr::Membership {
                operand: Box::new(lower_expression_with_span(operand, scope_policy, span)?),
                set: set
                    .iter()
                    .map(|element| lower_expression_with_span(element, scope_policy, span))
                    .collect::<FrontendResult<Vec<_>>>()?,
            };
            match operator {
                MembershipOperator::In => membership,
                MembershipOperator::NotIn => Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(spanned(membership, span)),
                },
            }
        }
        // `NOT BETWEEN` is the negation of `BETWEEN`, which is not the same test as comparing the
        // operand outside the bounds: a NaN operand lies neither inside nor outside a range.
        ModelExpression::Range {
            operator,
            operand,
            low,
            high,
        } => {
            let between = Expr::Between {
                operand: Box::new(lower_expression_with_span(operand, scope_policy, span)?),
                low: Box::new(lower_expression_with_span(low, scope_policy, span)?),
                high: Box::new(lower_expression_with_span(high, scope_policy, span)?),
            };
            match operator {
                RangeOperator::Between => between,
                RangeOperator::NotBetween => Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(spanned(between, span)),
                },
            }
        }
    };
    Ok(spanned(expression, span))
}

mod list_shape;

impl DatetimeFunctionName {
    /// Lowers a call of this datetime builtin. The literals that select what the call computes are
    /// read once, here, into units, resolved time zones and compiled formats, so the lowered call
    /// keeps only the arguments that vary by row.
    fn lower_call(self, args: Vec<SpannedExpr>, span: Span) -> FrontendResult<Expr> {
        let (function, operands) = match self {
            Self::DatePart => {
                let ([part, value], [zone]) = self.arguments(args, span)?;
                let part = self.date_part(&part, span)?;
                let zone = self.zone(zone.as_ref(), span)?;
                (DatetimeFunction::DatePart { part, zone }, vec![value])
            }
            Self::DateTrunc => {
                let ([unit, value], [zone]) = self.arguments(args, span)?;
                let unit = self.datetime_unit(&unit, span)?;
                let zone = self.zone(zone.as_ref(), span)?;
                (DatetimeFunction::DateTrunc { unit, zone }, vec![value])
            }
            // `date_bin(unit, width, value, origin)` counts its width in a unit, and
            // `date_bin(width, value, origin)` writes it as a DURATION; their arities differ, so a
            // call names one form.
            Self::DateBin => {
                let ([first, second, third], [fourth]) = self.arguments(args, span)?;
                match fourth {
                    Some(origin) => {
                        let unit = self.fixed_unit(&first, span)?;
                        let width = self.bin_width(&second, unit, span)?;
                        (DatetimeFunction::DateBin(width), vec![third, origin])
                    }
                    None => {
                        let width = self.bin_duration(&first, span)?;
                        (DatetimeFunction::DateBin(width), vec![second, third])
                    }
                }
            }
            Self::DateAdd => {
                let ([unit, amount, value], [zone]) = self.arguments(args, span)?;
                let unit = self.datetime_unit(&unit, span)?;
                let zone = self.zone(zone.as_ref(), span)?;
                (
                    DatetimeFunction::DateAdd { unit, zone },
                    vec![amount, value],
                )
            }
            Self::DateDiff => {
                let ([unit, start, end], [zone]) = self.arguments(args, span)?;
                let unit = self.datetime_unit(&unit, span)?;
                let zone = self.zone(zone.as_ref(), span)?;
                (DatetimeFunction::DateDiff { unit, zone }, vec![start, end])
            }
            Self::ToUnix => {
                let ([unit, value], []) = self.arguments(args, span)?;
                let unit = self.fixed_unit(&unit, span)?;
                (DatetimeFunction::ToUnix(unit), vec![value])
            }
            Self::FromUnix => {
                let ([unit, count], []) = self.arguments(args, span)?;
                let unit = self.fixed_unit(&unit, span)?;
                (DatetimeFunction::FromUnix(unit), vec![count])
            }
            Self::FormatDatetime => {
                let ([format, value], [zone]) = self.arguments(args, span)?;
                let written = self.string_literal(&format, DatetimeLiteral::Format, span)?;
                let zone = self.zone(zone.as_ref(), span)?;
                let format = DatetimeFormat::compile(written, &zone)
                    .map_err(|defect| self.format_defect(written, defect, span))?;
                (
                    DatetimeFunction::FormatDatetime { format, zone },
                    vec![value],
                )
            }
            Self::ParseDatetime => {
                let ([format, text], [zone, disambiguation]) = self.arguments(args, span)?;
                let parser = self.parser(&format, zone.as_ref(), disambiguation.as_ref(), span)?;
                (DatetimeFunction::ParseDatetime(parser), vec![text])
            }
            Self::DurationFloor => self.duration_units(args, UnitRounding::Floor, span)?,
            Self::DurationCeil => self.duration_units(args, UnitRounding::Ceil, span)?,
            Self::DurationRound => self.duration_units(args, UnitRounding::Round, span)?,
            Self::ToDuration => {
                let ([unit, count], []) = self.arguments(args, span)?;
                let unit = self.duration_unit(&unit, span)?;
                (DatetimeFunction::ToDuration(unit), vec![count])
            }
        };
        Ok(Expr::Call {
            function: FunctionName::Datetime(function),
            args: operands,
        })
    }

    /// A call of `duration_floor`, `duration_ceil` or `duration_round`, which differ only in the
    /// way they round: its unit, and the duration it converts.
    fn duration_units(
        self,
        args: Vec<SpannedExpr>,
        rounding: UnitRounding,
        span: Span,
    ) -> FrontendResult<(DatetimeFunction, Vec<SpannedExpr>)> {
        let ([unit, value], []) = self.arguments(args, span)?;
        let unit = self.duration_unit(&unit, span)?;
        Ok((
            DatetimeFunction::DurationUnits { unit, rounding },
            vec![value],
        ))
    }

    /// The written arguments of a call that takes `REQUIRED` of them followed by up to `OPTIONAL`
    /// more, in written order.
    fn arguments<const REQUIRED: usize, const OPTIONAL: usize>(
        self,
        args: Vec<SpannedExpr>,
        span: Span,
    ) -> FrontendResult<([SpannedExpr; REQUIRED], [Option<SpannedExpr>; OPTIONAL])> {
        let found = args.len();
        let expected = ArgumentCount {
            fewest: REQUIRED,
            most: REQUIRED
                .checked_add(OPTIONAL)
                .assured("a datetime builtin takes at most four arguments"),
        };
        if found < expected.fewest || found > expected.most {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::DatetimeArity {
                    function: self,
                    expected,
                    found,
                },
            ));
        }
        let mut args = args.into_iter();
        let required = std::array::from_fn(|_| {
            args.next()
                .verified("the call was checked above to have at least the required arguments")
        });
        let optional = std::array::from_fn(|_| args.next());
        Ok((required, optional))
    }

    /// The units a call of this builtin accepts, in the order a diagnostic lists them.
    fn accepted_units(self) -> String {
        match self {
            Self::DateTrunc | Self::DateAdd | Self::DateDiff => {
                let mut units = FixedTimeUnit::VARIANTS.to_vec();
                units.extend_from_slice(CalendarUnit::VARIANTS);
                units.join(", ")
            }
            Self::DatePart
            | Self::DateBin
            | Self::ToUnix
            | Self::FromUnix
            | Self::FormatDatetime
            | Self::ParseDatetime => FixedTimeUnit::VARIANTS.join(", "),
            Self::DurationFloor | Self::DurationCeil | Self::DurationRound | Self::ToDuration => {
                DurationUnit::VARIANTS.join(", ")
            }
        }
    }

    fn string_literal(
        self,
        argument: &SpannedExpr,
        literal: DatetimeLiteral,
        span: Span,
    ) -> FrontendResult<&str> {
        let Expr::Literal(Literal::String(written)) = &argument.inner else {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::NonLiteralDatetimeArgument {
                    function: self,
                    argument: literal,
                },
            ));
        };
        Ok(written)
    }

    fn unknown_unit(self, unit: &str, span: Span) -> Report<FrontendError> {
        FrontendError::report(
            span,
            FrontendErrorKind::UnknownTimeUnit {
                function: self,
                unit: unit.to_string(),
            },
        )
    }

    /// A unit of fixed length, which `date_bin`, `to_unix` and `from_unix` count in.
    fn fixed_unit(self, argument: &SpannedExpr, span: Span) -> FrontendResult<FixedTimeUnit> {
        let unit = self.string_literal(argument, DatetimeLiteral::TimeUnit, span)?;
        unit.parse().map_err(|_| self.unknown_unit(unit, span))
    }

    /// A unit from a nanosecond to a day, which the duration conversions count in.
    fn duration_unit(self, argument: &SpannedExpr, span: Span) -> FrontendResult<DurationUnit> {
        let unit = self.string_literal(argument, DatetimeLiteral::TimeUnit, span)?;
        unit.parse().map_err(|_| self.unknown_unit(unit, span))
    }

    /// A unit of fixed length or a calendar unit, which `date_trunc`, `date_add` and `date_diff`
    /// count in.
    fn datetime_unit(self, argument: &SpannedExpr, span: Span) -> FrontendResult<DatetimeUnit> {
        let unit = self.string_literal(argument, DatetimeLiteral::TimeUnit, span)?;
        unit.parse().map_err(|_| self.unknown_unit(unit, span))
    }

    fn date_part(self, argument: &SpannedExpr, span: Span) -> FrontendResult<DatePart> {
        let part = self.string_literal(argument, DatetimeLiteral::DatePart, span)?;
        part.parse().map_err(|_| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownDatePart {
                    part: part.to_string(),
                },
            )
        })
    }

    /// The zone a call names, or UTC when it names none.
    fn zone(self, argument: Option<&SpannedExpr>, span: Span) -> FrontendResult<Zone> {
        let Some(argument) = argument else {
            return Ok(Zone::UTC);
        };
        let written = self.string_literal(argument, DatetimeLiteral::TimeZone, span)?;
        Zone::resolve(written).ok_or_else(|| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownTimeZone {
                    function: self,
                    zone: written.to_string(),
                },
            )
        })
    }

    fn format_defect(
        self,
        written: &str,
        defect: FormatDefect,
        span: Span,
    ) -> Report<FrontendError> {
        FrontendError::report(
            span,
            FrontendErrorKind::InvalidDatetimeFormat {
                function: self,
                format: written.to_string(),
                defect,
            },
        )
    }

    /// The parser of a `parse_datetime` call: its format, and the zone and disambiguation that
    /// resolve the local times it reads.
    fn parser(
        self,
        format: &SpannedExpr,
        zone: Option<&SpannedExpr>,
        disambiguation: Option<&SpannedExpr>,
        span: Span,
    ) -> FrontendResult<DatetimeParser> {
        let written = self.string_literal(format, DatetimeLiteral::Format, span)?;
        let format = ParseFormat::compile(written)
            .map_err(|defect| self.format_defect(written, defect, span))?;
        let local_time = match zone {
            Some(zone) => {
                let zone = self.zone(Some(zone), span)?;
                let disambiguation = self.disambiguation(disambiguation, span)?;
                Some((zone, disambiguation))
            }
            None => None,
        };
        {
            let mapping_input = DatetimeParser::new(format, local_time);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(mismatch) => Err({
                    let format = written.to_string();
                    let kind = match mismatch {
                        ParserZoneMismatch::ZoneWithOffset => {
                            FrontendErrorKind::ParseFormatWithOffsetAndZone { format }
                        }
                        ParserZoneMismatch::ZoneWithUnixTime => {
                            FrontendErrorKind::ParseFormatWithUnixTimeAndZone { format }
                        }
                        ParserZoneMismatch::MissingZone => {
                            FrontendErrorKind::ParseFormatWithoutZone { format }
                        }
                    };
                    FrontendError::report(span, kind)
                }),
            }
        }
    }

    /// How a call resolves local times its zone skips or repeats, rejecting them when it does not
    /// say.
    fn disambiguation(
        self,
        argument: Option<&SpannedExpr>,
        span: Span,
    ) -> FrontendResult<Disambiguation> {
        let Some(argument) = argument else {
            return Ok(Disambiguation::Reject);
        };
        let written = self.string_literal(argument, DatetimeLiteral::Disambiguation, span)?;
        written.parse().map_err(|_| {
            FrontendError::report(
                span,
                FrontendErrorKind::UnknownDisambiguation {
                    disambiguation: written.to_string(),
                },
            )
        })
    }

    /// The width of `date_bin`'s bins: a positive integer literal counting `unit`s.
    fn bin_width(
        self,
        argument: &SpannedExpr,
        unit: FixedTimeUnit,
        span: Span,
    ) -> FrontendResult<DateBinWidth> {
        let width = match &argument.inner {
            Expr::Literal(Literal::Int64(width)) => *width,
            // A written `-5` is a negated literal. Reading it as the negative width it names
            // reports the width itself instead of calling a number that is not a literal.
            Expr::Unary {
                op: UnaryOp::Neg,
                expr,
            } if let Expr::Literal(Literal::Int64(magnitude)) = &expr.inner => magnitude
                .checked_neg()
                .assured("an integer literal is at most i64::MAX, whose negation fits i64"),
            _ => {
                return Err(FrontendError::report(
                    span,
                    FrontendErrorKind::NonLiteralDatetimeArgument {
                        function: self,
                        argument: DatetimeLiteral::Width,
                    },
                ));
            }
        };
        let positive = match u64::try_from(width) {
            Ok(width) => NonZeroU64::new(width),
            Err(_) => None,
        };
        let Some(count) = positive else {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::NonPositiveDateBinWidth { width },
            ));
        };
        DateBinWidth::new(count, unit).ok_or_else(|| {
            FrontendError::report(
                span,
                FrontendErrorKind::DateBinWidthOutOfRange { count, unit },
            )
        })
    }

    /// The width of `date_bin`'s bins written as a positive DURATION literal, such as `15m`.
    fn bin_duration(self, argument: &SpannedExpr, span: Span) -> FrontendResult<DateBinWidth> {
        let nanoseconds = match &argument.inner {
            Expr::Literal(Literal::Duration(nanoseconds)) => *nanoseconds,
            // A written `-5s` is a negated literal. Reading it as the negative width it names
            // reports the width itself instead of calling a duration that is not a literal.
            Expr::Unary {
                op: UnaryOp::Neg,
                expr,
            } if let Expr::Literal(Literal::Duration(magnitude)) = &expr.inner => magnitude
                .checked_neg()
                .assured("a duration literal is at most i64::MAX, whose negation fits i64"),
            _ => {
                return Err(FrontendError::report(
                    span,
                    FrontendErrorKind::NonLiteralDatetimeArgument {
                        function: self,
                        argument: DatetimeLiteral::DurationWidth,
                    },
                ));
            }
        };
        let positive = match u64::try_from(nanoseconds) {
            Ok(nanoseconds) => NonZeroU64::new(nanoseconds),
            Err(_) => None,
        };
        let Some(count) = positive else {
            return Err(FrontendError::report(
                span,
                FrontendErrorKind::NonPositiveDateBinDuration {
                    width: DurationValue::from_nanoseconds(nanoseconds),
                },
            ));
        };
        Ok(DateBinWidth::new(count, FixedTimeUnit::Nanosecond)
            .assured("a positive DURATION is at most i64::MAX nanoseconds, the longest width"))
    }
}

/// The extraction a `JSON_VALUE` or `TRY_JSON_VALUE` makes, reading its declared type.
fn json_value_extraction(
    path: &JsonPath,
    target: &ParseAsType,
    on_failure: CastFailure,
    span: Span,
) -> FrontendResult<JsonExtraction> {
    let operation = match on_failure {
        CastFailure::Error => JsonOperation::JsonValue,
        CastFailure::Null => JsonOperation::TryJsonValue,
    };
    let target = JsonTarget::try_from(target).map_err(|defect| {
        FrontendError::report(
            span,
            FrontendErrorKind::UnreadableJsonTarget { operation, defect },
        )
    })?;
    Ok(JsonExtraction {
        path: nervix_primitives::sync::Arc::new(path.clone()),
        output: JsonOutput::Value {
            target: nervix_primitives::sync::Arc::new(target),
            on_failure,
        },
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use arrow_schema::Field;
    use nervix_models::InheritedField;

    use super::*;
    use crate::cast::ConversionKind;

    fn field(name: &str) -> FieldName {
        FieldName::parse(name).assured("test field names use the language name alphabet")
    }

    pub(super) fn expression(source: &str) -> ModelExpression {
        nervix_plexus::parse_expression(source).assured("test expressions are valid Plexus")
    }

    pub(super) fn construction(source: &str) -> RouteConstruction {
        nervix_plexus::parse_route_construction(source)
            .assured("test route constructions are valid Plexus")
    }

    pub(super) fn nullable_schema(fields: &[(&str, DataType)]) -> Schema {
        Schema::new(
            fields
                .iter()
                .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
                .collect::<Vec<_>>(),
        )
    }

    fn assignment(scope: AssignmentTargetScope, target: &str, value: &str) -> Assignment {
        Assignment {
            target: AssignmentTarget {
                scope,
                field: field(target),
            },
            value: expression(value),
        }
    }

    pub(super) fn assert_frontend_error<T: std::fmt::Debug>(
        result: FrontendResult<T>,
        expected: FrontendErrorKind,
    ) {
        let error = result.expect_err("the invalid construction must be rejected");
        assert_eq!(&error.current_context().kind, &expected);
    }

    #[test]
    fn unknown_transforming_set_target_carries_the_typed_field() {
        let missing = field("missing");
        let construction = RouteConstruction {
            assignments: vec![Assignment {
                target: AssignmentTarget::bare(missing.clone()),
                value: ModelExpression::Literal(ModelLiteral::I64(1)),
            }],
            ..RouteConstruction::default()
        };

        let error = lower_transforming_route(&construction, &Schema::empty(), &Schema::empty())
            .expect_err("an unknown output field must be rejected");

        assert_eq!(
            error.current_context(),
            &FrontendError {
                span: operation_span(0),
                kind: FrontendErrorKind::UnknownOutputSetTarget { field: missing },
            }
        );
    }

    #[test]
    fn frontend_failure_span_identifies_the_failing_operation() {
        let missing = field("missing");
        let output = nullable_schema(&[("value", DataType::Int64)]);
        let construction = RouteConstruction {
            assignments: vec![
                assignment(AssignmentTargetScope::Bare, "value", "1"),
                Assignment {
                    target: AssignmentTarget::bare(missing.clone()),
                    value: ModelExpression::Literal(ModelLiteral::I64(2)),
                },
            ],
            ..RouteConstruction::default()
        };

        let error = lower_transforming_route(&construction, &Schema::empty(), &output)
            .expect_err("the second assignment targets an unknown output field");

        assert_eq!(
            error.current_context(),
            &FrontendError {
                span: operation_span(1),
                kind: FrontendErrorKind::UnknownOutputSetTarget { field: missing },
            }
        );
    }

    #[test]
    fn inheritance_type_mismatch_carries_both_arrow_contracts() {
        let input = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
        let output = Schema::new(vec![Field::new("value", DataType::Utf8, true)]);
        let construction = RouteConstruction {
            inherit: Some(Inheritance::All),
            ..RouteConstruction::default()
        };

        let error = lower_transforming_route(&construction, &input, &output)
            .expect_err("different field contracts must not be inherited");

        assert_eq!(
            error.current_context(),
            &FrontendError {
                span: operation_span(0),
                kind: FrontendErrorKind::IncompatibleInheritedField {
                    field: "value".to_string(),
                    expected_type: DataType::Utf8,
                    expected_nullable: true,
                    found_type: DataType::Int64,
                    found_nullable: false,
                },
            }
        );
    }

    #[test]
    fn route_contract_failures_have_semantic_contexts() {
        let branch_target = RouteConstruction {
            assignments: vec![assignment(AssignmentTargetScope::Branch, "value", "1")],
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_transforming_route(&branch_target, &Schema::empty(), &Schema::empty()),
            FrontendErrorKind::BranchTargetOutsideParametrization,
        );

        let inherited = construction("INHERIT ALL");
        assert_frontend_error(
            lower_set_only_route(&inherited, &Schema::empty()),
            FrontendErrorKind::InheritInSetOnlyRoute,
        );
        assert_frontend_error(
            lower_generated_route(&inherited, &Schema::empty(), &Schema::empty()),
            FrontendErrorKind::InheritInGeneratedRoute,
        );

        let invoked = construction("INVOKE write_header(\"name\", \"value\")");
        assert_frontend_error(
            lower_set_only_route(&invoked, &Schema::empty()),
            FrontendErrorKind::InvokeInSetOnlyRoute,
        );
        assert_frontend_error(
            lower_generated_route(&invoked, &Schema::empty(), &Schema::empty()),
            FrontendErrorKind::InvokeInGeneratedRoute,
        );

        let invalid_set_target = RouteConstruction {
            assignments: vec![assignment(AssignmentTargetScope::Message, "value", "1")],
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_set_only_route(&invalid_set_target, &Schema::empty()),
            FrontendErrorKind::InvalidSetOnlySetTarget {
                expected: AssignmentTargetSet::BareOrOutput,
                found: AssignmentTargetScope::Message,
            },
        );

        let invalid_generated_target = RouteConstruction {
            assignments: vec![assignment(AssignmentTargetScope::Branch, "value", "1")],
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_generated_route(
                &invalid_generated_target,
                &Schema::empty(),
                &Schema::empty(),
            ),
            FrontendErrorKind::InvalidGeneratedSetTarget {
                expected: AssignmentTargetSet::BareOrOutput,
                found: AssignmentTargetScope::Branch,
            },
        );

        let missing = field("missing");
        let unknown_target = RouteConstruction {
            assignments: vec![Assignment {
                target: AssignmentTarget::bare(missing.clone()),
                value: ModelExpression::Literal(ModelLiteral::I64(1)),
            }],
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_set_only_route(&unknown_target, &Schema::empty()),
            FrontendErrorKind::UnknownOutputSetTarget {
                field: missing.clone(),
            },
        );
        assert_frontend_error(
            lower_generated_route(&unknown_target, &Schema::empty(), &Schema::empty()),
            FrontendErrorKind::UnknownOutputSetTarget { field: missing },
        );
    }

    #[test]
    fn branch_reference_failures_have_semantic_contexts() {
        let branch = nullable_schema(&[("target", DataType::Int64), ("later", DataType::Int64)]);
        let output = nullable_schema(&[("value", DataType::Int64)]);
        let input = nullable_schema(&[("value", DataType::Int64)]);

        assert_frontend_error(
            lower_parametrization(
                &[assignment(AssignmentTargetScope::Output, "target", "1")],
                &branch,
                &output,
                &input,
            ),
            FrontendErrorKind::InvalidParametrizationTarget {
                expected: AssignmentTargetSet::BareOrBranch,
                found: AssignmentTargetScope::Output,
            },
        );
        assert_frontend_error(
            lower_parametrization(
                &[assignment(AssignmentTargetScope::Bare, "missing", "1")],
                &branch,
                &output,
                &input,
            ),
            FrontendErrorKind::UnknownParametrizationTarget {
                field: field("missing"),
            },
        );
        assert_frontend_error(
            lower_parametrization(
                &[assignment(
                    AssignmentTargetScope::Bare,
                    "target",
                    "branch.missing",
                )],
                &branch,
                &output,
                &input,
            ),
            FrontendErrorKind::UnknownBranchField {
                field: field("missing"),
            },
        );
        assert_frontend_error(
            lower_parametrization(
                &[assignment(
                    AssignmentTargetScope::Bare,
                    "target",
                    "branch.later",
                )],
                &branch,
                &output,
                &input,
            ),
            FrontendErrorKind::UninitializedBranchField {
                field: field("later"),
            },
        );
        assert_frontend_error(
            lower_parametrization(
                &[assignment(
                    AssignmentTargetScope::Bare,
                    "target",
                    "input.missing",
                )],
                &branch,
                &output,
                &input,
            ),
            FrontendErrorKind::UnknownInputField {
                field: field("missing"),
            },
        );
        assert_frontend_error(
            lower_parametrization(
                &[assignment(
                    AssignmentTargetScope::Bare,
                    "target",
                    "left.value",
                )],
                &branch,
                &output,
                &input,
            ),
            FrontendErrorKind::ScopeUnavailableDuringParametrization {
                found: FieldScope::Left,
            },
        );
    }

    #[test]
    fn generated_and_set_only_references_have_semantic_contexts() {
        let output = nullable_schema(&[("target", DataType::Int64), ("source", DataType::Int64)]);
        let generated = nullable_schema(&[("base", DataType::Int64)]);

        let generated_cases = [
            (
                "missing",
                FrontendErrorKind::UnknownGeneratedField {
                    field: field("missing"),
                },
            ),
            (
                "output.missing",
                FrontendErrorKind::UnknownOutputField {
                    field: field("missing"),
                },
            ),
            (
                "output.source",
                FrontendErrorKind::UninitializedOutputField {
                    field: field("source"),
                },
            ),
            (
                "message.source",
                FrontendErrorKind::MessageUnavailableInGeneratedRoute,
            ),
            (
                "input.source",
                FrontendErrorKind::InputUnavailableInGeneratedRoute,
            ),
        ];
        for (value, expected) in generated_cases {
            let route = RouteConstruction {
                assignments: vec![assignment(AssignmentTargetScope::Bare, "target", value)],
                ..RouteConstruction::default()
            };
            assert_frontend_error(lower_generated_route(&route, &output, &generated), expected);
        }

        let finalized_unknown = RouteConstruction {
            where_clause: Some(expression("missing = 1")),
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_generated_route(&finalized_unknown, &output, &generated),
            FrontendErrorKind::UnknownOutputField {
                field: field("missing"),
            },
        );

        let set_only_cases = [
            (
                "missing",
                FrontendErrorKind::UnknownOutputField {
                    field: field("missing"),
                },
            ),
            (
                "output.source",
                FrontendErrorKind::UninitializedOutputField {
                    field: field("source"),
                },
            ),
            (
                "message.source",
                FrontendErrorKind::MessageUnavailableInSetOnlyRoute,
            ),
            (
                "input.source",
                FrontendErrorKind::InputUnavailableInSetOnlyRoute,
            ),
        ];
        for (value, expected) in set_only_cases {
            let route = RouteConstruction {
                assignments: vec![assignment(AssignmentTargetScope::Bare, "target", value)],
                ..RouteConstruction::default()
            };
            assert_frontend_error(lower_set_only_route(&route, &output), expected);
        }

        assert_frontend_error(
            lower_finalized_output_filter(&expression("message.source = 1"), &output),
            FrontendErrorKind::MessageUnavailableAfterSetOnlyFinalization,
        );
        assert_frontend_error(
            lower_finalized_output_filter(&expression("input.source = 1"), &output),
            FrontendErrorKind::InputUnavailableAfterSetOnlyFinalization,
        );

        let unavailable_bare_read = RouteConstruction {
            where_clause: Some(expression("source = 1")),
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_route_construction(
                &unavailable_bare_read,
                SemanticScopePolicy::write_only("output"),
            ),
            FrontendErrorKind::BareFieldReadUnavailable,
        );

        let unavailable_bare_target = RouteConstruction {
            assignments: vec![assignment(AssignmentTargetScope::Bare, "target", "1")],
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_route_construction(
                &unavailable_bare_target,
                SemanticScopePolicy::read_only("output"),
            ),
            FrontendErrorKind::BareSetTargetUnavailable,
        );
    }

    #[test]
    fn inheritance_failures_have_semantic_contexts() {
        let value_schema = nullable_schema(&[("value", DataType::Int64)]);
        let missing = field("missing");
        let excluded = RouteConstruction {
            inherit: Some(Inheritance::AllExcept(vec![missing.clone()])),
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_transforming_route(&excluded, &value_schema, &value_schema),
            FrontendErrorKind::UnknownInheritanceExclusion {
                field: missing.clone(),
            },
        );

        let named_missing = RouteConstruction {
            inherit: Some(Inheritance::Fields(vec![InheritedField {
                field: missing,
                leak_sensitive: false,
            }])),
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_transforming_route(&named_missing, &Schema::empty(), &Schema::empty()),
            FrontendErrorKind::UnknownInheritedInputField {
                field: "missing".to_string(),
            },
        );

        let all = RouteConstruction {
            inherit: Some(Inheritance::All),
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_transforming_route(&all, &value_schema, &Schema::empty()),
            FrontendErrorKind::MissingInheritedOutputField {
                field: "value".to_string(),
            },
        );

        let invalid_name = nullable_schema(&[("not valid", DataType::Int64)]);
        assert_frontend_error(
            lower_transforming_route(&all, &invalid_name, &invalid_name),
            FrontendErrorKind::InvalidInheritedFieldName {
                field: "not valid".to_string(),
            },
        );

        let leaked = RouteConstruction {
            inherit: Some(Inheritance::Fields(vec![InheritedField {
                field: field("value"),
                leak_sensitive: true,
            }])),
            ..RouteConstruction::default()
        };
        lower_transforming_route(&leaked, &value_schema, &value_schema)
            .expect("explicit sensitive inheritance must lower");
    }

    #[test]
    fn transforming_reference_failures_have_semantic_contexts() {
        let target = nullable_schema(&[("target", DataType::Int64)]);
        let source = nullable_schema(&[("source", DataType::Int64)]);
        let target_and_source =
            nullable_schema(&[("target", DataType::Int64), ("source", DataType::Int64)]);

        let route = |value| RouteConstruction {
            assignments: vec![assignment(AssignmentTargetScope::Bare, "target", value)],
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_transforming_route(&route("missing"), &Schema::empty(), &target),
            FrontendErrorKind::UninitializedWorkingMessageField {
                field: field("missing"),
            },
        );
        assert_frontend_error(
            lower_transforming_route(&route("source"), &source, &target),
            FrontendErrorKind::WorkingMessageFieldNotOutput {
                field: field("source"),
            },
        );

        let incompatible_output =
            nullable_schema(&[("target", DataType::Int64), ("source", DataType::Utf8)]);
        assert_frontend_error(
            lower_transforming_route(&route("source"), &source, &incompatible_output),
            FrontendErrorKind::IncompatibleWorkingMessageFallback {
                field: field("source"),
                expected_type: DataType::Utf8,
                expected_nullable: true,
                found_type: DataType::Int64,
                found_nullable: true,
            },
        );
        assert_frontend_error(
            lower_transforming_route(
                &route("output.source"),
                &Schema::empty(),
                &target_and_source,
            ),
            FrontendErrorKind::UninitializedOutputField {
                field: field("source"),
            },
        );

        let finalized_unknown = RouteConstruction {
            where_clause: Some(expression("missing = 1")),
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_transforming_route(&finalized_unknown, &Schema::empty(), &target),
            FrontendErrorKind::UnknownOutputField {
                field: field("missing"),
            },
        );
    }

    #[test]
    fn expression_shape_failures_have_semantic_contexts() {
        let unexpanded = RouteConstruction {
            inherit: Some(Inheritance::All),
            ..RouteConstruction::default()
        };
        assert_frontend_error(
            lower_route_construction(
                &unexpanded,
                SemanticScopePolicy::read_write("input", "output"),
            ),
            FrontendErrorKind::UnexpandedInheritance,
        );
    }

    #[test]
    fn lowers_a_conversion_to_a_list_type_to_the_list_type_a_schema_field_declares() {
        for (source, on_failure) in [
            (
                "CAST::<ARRAY<F32, 64, 2>>(input.readings)",
                CastFailure::Error,
            ),
            (
                "TRY_CAST::<VEC<VEC<I32>>>(input.readings)",
                CastFailure::Null,
            ),
        ] {
            let parsed = expression(source);
            let target = match &parsed {
                ModelExpression::Conversion {
                    target: Some(target),
                    ..
                } => target,
                other => panic!("`{source}` parses to a conversion, found {other:?}"),
            };
            let lowered = lower_expression(&parsed, SemanticScopePolicy::read_only("input"))
                .assured("the conversion reads an input field");
            let Expr::Cast {
                expr: operand,
                data_type,
                kind: ConversionKind::Cast,
                on_failure: lowered_failure,
            } = &lowered.inner
            else {
                panic!("`{source}` lowers to a cast, found {lowered:?}");
            };
            assert_eq!(*data_type, target.arrow_data_type(), "{source}");
            assert_eq!(*lowered_failure, on_failure, "{source}");
            assert_eq!(input_field(operand), "readings");
        }
    }

    #[test]
    fn lowers_a_tolerant_conversion_to_a_cast_that_yields_null_for_a_failure() {
        let lowered = lower_expression(
            &expression("CAST::<U8>(TRY_PARSE::<I64>(input.raw))"),
            SemanticScopePolicy::read_only("input"),
        )
        .assured("the conversion reads an input field");
        let Expr::Cast {
            expr: operand,
            data_type: DataType::UInt8,
            kind: ConversionKind::Cast,
            on_failure: CastFailure::Error,
        } = &lowered.inner
        else {
            panic!("CAST reports its failures, found {lowered:?}");
        };
        let Expr::Cast {
            data_type: DataType::Int64,
            kind: ConversionKind::Parse,
            on_failure: CastFailure::Null,
            ..
        } = &operand.inner
        else {
            panic!("TRY_PARSE yields null on a failed read, found {operand:?}");
        };
    }

    fn lowered_call(source: &str) -> (FunctionName, Vec<SpannedExpr>) {
        let lowered =
            lower_expression(&expression(source), SemanticScopePolicy::read_only("input"))
                .assured("the test call has valid literal arguments");
        let Expr::Call { function, args } = lowered.inner else {
            panic!("`{source}` lowers to a call");
        };
        (function, args)
    }

    fn input_field(expr: &SpannedExpr) -> &str {
        let Expr::FieldRef(FieldRef { relay, field }) = &expr.inner else {
            panic!("expected an input field reference, found {expr:?}");
        };
        assert_eq!(relay, "input");
        field
    }

    #[test]
    fn datetime_calls_keep_only_their_row_valued_arguments() {
        let (function, args) = lowered_call("DATE_BIN('Minute', 15, input.occurred_at, origin)");
        let width = DateBinWidth::new(
            NonZeroU64::new(15).assured("fifteen is positive"),
            FixedTimeUnit::Minute,
        )
        .assured("fifteen minutes is shorter than i64::MAX nanoseconds");
        assert_eq!(
            function,
            FunctionName::Datetime(DatetimeFunction::DateBin(width))
        );
        assert_eq!(
            args.iter().map(input_field).collect::<Vec<_>>(),
            ["occurred_at", "origin"]
        );

        let calls = [
            (
                "date_part('iso_day_of_week', input.occurred_at)",
                DatetimeFunction::DatePart {
                    part: DatePart::IsoDayOfWeek,
                    zone: Zone::UTC,
                },
                vec!["occurred_at"],
            ),
            (
                "date_trunc('week', input.occurred_at)",
                DatetimeFunction::DateTrunc {
                    unit: DatetimeUnit::Fixed(FixedTimeUnit::Week),
                    zone: Zone::UTC,
                },
                vec!["occurred_at"],
            ),
            (
                "date_add('millisecond', input.delay, input.occurred_at)",
                DatetimeFunction::DateAdd {
                    unit: DatetimeUnit::Fixed(FixedTimeUnit::Millisecond),
                    zone: Zone::UTC,
                },
                vec!["delay", "occurred_at"],
            ),
            (
                "date_diff('second', input.started_at, input.occurred_at)",
                DatetimeFunction::DateDiff {
                    unit: DatetimeUnit::Fixed(FixedTimeUnit::Second),
                    zone: Zone::UTC,
                },
                vec!["started_at", "occurred_at"],
            ),
            (
                "to_unix('microsecond', input.occurred_at)",
                DatetimeFunction::ToUnix(FixedTimeUnit::Microsecond),
                vec!["occurred_at"],
            ),
            (
                "from_unix('nanosecond', input.epoch)",
                DatetimeFunction::FromUnix(FixedTimeUnit::Nanosecond),
                vec!["epoch"],
            ),
        ];
        for (source, expected, fields) in calls {
            let (function, args) = lowered_call(source);
            assert_eq!(function, FunctionName::Datetime(expected), "{source}");
            assert_eq!(args.iter().map(input_field).collect::<Vec<_>>(), fields);
        }

        let (function, args) = lowered_call("date_bin('minute', 15, input.occurred_at, now())");
        assert!(matches!(function, FunctionName::Datetime(_)));
        assert!(matches!(
            args[1].inner,
            Expr::Call {
                function: FunctionName::Now,
                ..
            }
        ));
    }

    #[test]
    fn datetime_literal_argument_failures_have_semantic_contexts() {
        let past_widest_weeks = NonZeroU64::new(15_251).assured("15,251 is positive");
        let failures = [
            (
                "date_trunc('fortnight', input.occurred_at)",
                FrontendErrorKind::UnknownTimeUnit {
                    function: DatetimeFunctionName::DateTrunc,
                    unit: "fortnight".to_string(),
                },
            ),
            (
                "date_part('weekday', input.occurred_at)",
                FrontendErrorKind::UnknownDatePart {
                    part: "weekday".to_string(),
                },
            ),
            (
                "date_add(input.unit, 1, input.occurred_at)",
                FrontendErrorKind::NonLiteralDatetimeArgument {
                    function: DatetimeFunctionName::DateAdd,
                    argument: DatetimeLiteral::TimeUnit,
                },
            ),
            (
                "date_part(input.part, input.occurred_at)",
                FrontendErrorKind::NonLiteralDatetimeArgument {
                    function: DatetimeFunctionName::DatePart,
                    argument: DatetimeLiteral::DatePart,
                },
            ),
            (
                "date_bin('minute', input.width, input.occurred_at, input.origin)",
                FrontendErrorKind::NonLiteralDatetimeArgument {
                    function: DatetimeFunctionName::DateBin,
                    argument: DatetimeLiteral::Width,
                },
            ),
            (
                "date_bin('minute', 0, input.occurred_at, input.origin)",
                FrontendErrorKind::NonPositiveDateBinWidth { width: 0 },
            ),
            (
                "date_bin('minute', -5, input.occurred_at, input.origin)",
                FrontendErrorKind::NonPositiveDateBinWidth { width: -5 },
            ),
            (
                "date_bin('week', 15251, input.occurred_at, input.origin)",
                FrontendErrorKind::DateBinWidthOutOfRange {
                    count: past_widest_weeks,
                    unit: FixedTimeUnit::Week,
                },
            ),
            (
                "from_unix(input.count)",
                FrontendErrorKind::DatetimeArity {
                    function: DatetimeFunctionName::FromUnix,
                    expected: ArgumentCount { fewest: 2, most: 2 },
                    found: 1,
                },
            ),
            (
                "date_diff('second', input.started_at)",
                FrontendErrorKind::DatetimeArity {
                    function: DatetimeFunctionName::DateDiff,
                    expected: ArgumentCount { fewest: 3, most: 4 },
                    found: 2,
                },
            ),
        ];
        for (source, kind) in failures {
            assert_frontend_error(
                lower_expression(&expression(source), SemanticScopePolicy::read_only("input")),
                kind,
            );
        }
    }

    #[test]
    fn datetime_literal_argument_failures_name_what_the_call_accepts() {
        let messages = [
            (
                FrontendErrorKind::UnknownTimeUnit {
                    function: DatetimeFunctionName::DateTrunc,
                    unit: "fortnight".to_string(),
                },
                "function 'date_trunc' does not accept time unit 'fortnight'; expected one of \
                 nanosecond, microsecond, millisecond, second, minute, hour, day, week, month, \
                 quarter, year",
            ),
            (
                FrontendErrorKind::UnknownDatePart {
                    part: "weekday".to_string(),
                },
                "function 'date_part' does not accept date part 'weekday'; expected one of year, \
                 quarter, month, day, hour, minute, second, millisecond, microsecond, nanosecond, \
                 day_of_week, day_of_year, iso_year, iso_week, iso_day_of_week",
            ),
            (
                FrontendErrorKind::NonLiteralDatetimeArgument {
                    function: DatetimeFunctionName::DateBin,
                    argument: DatetimeLiteral::Width,
                },
                "function 'date_bin' requires its width to be an integer literal",
            ),
            (
                FrontendErrorKind::DateBinWidthOutOfRange {
                    count: NonZeroU64::new(15_251).assured("15,251 is positive"),
                    unit: FixedTimeUnit::Week,
                },
                "function 'date_bin' width of 15251 weeks is longer than 9223372036854775807 \
                 nanoseconds",
            ),
        ];
        for (kind, message) in messages {
            assert_eq!(kind.to_string(), message);
        }
    }

    #[test]
    fn state_table_scope_policy_lowers_three_scopes_and_rejects_disallowed_ones() {
        let expr = expression("partition = 3 AND branch.tenant = 'acme' AND state.txn_id = 21234");
        let lowered = lower_expression(&expr, SemanticScopePolicy::state_table(true))
            .expect("parametrized state table condition must lower");
        let mut refs = Vec::new();
        fn collect(expr: &SpannedExpr, out: &mut Vec<(String, String)>) {
            match &expr.inner {
                Expr::FieldRef(field) => out.push((field.relay.clone(), field.field.clone())),
                Expr::Binary { left, right, .. } => {
                    collect(left, out);
                    collect(right, out);
                }
                _ => {}
            }
        }
        collect(&lowered, &mut refs);
        assert_eq!(
            refs,
            vec![
                ("partition".to_string(), "partition".to_string()),
                ("branch".to_string(), "tenant".to_string()),
                ("state".to_string(), "txn_id".to_string()),
            ]
        );

        let unparam_ok = lower_expression(
            &expression("state.txn_id = 21234"),
            SemanticScopePolicy::state_table(false),
        )
        .expect("unparametrized state table allows state scope");
        let mut unparam_refs = Vec::new();
        collect(&unparam_ok, &mut unparam_refs);
        assert_eq!(
            unparam_refs,
            vec![("state".to_string(), "txn_id".to_string())]
        );

        assert_frontend_error(
            lower_expression(
                &expression("partition = 0"),
                SemanticScopePolicy::state_table(false),
            ),
            FrontendErrorKind::UnparametrizedStateTableScope { found: "partition" },
        );
        assert_frontend_error(
            lower_expression(
                &expression("branch.tenant = 'acme'"),
                SemanticScopePolicy::state_table(false),
            ),
            FrontendErrorKind::UnparametrizedStateTableScope { found: "branch" },
        );
        assert_frontend_error(
            lower_expression(
                &expression("txn_id = 1"),
                SemanticScopePolicy::state_table(true),
            ),
            FrontendErrorKind::BareFieldUnavailableInStateTable {
                field: FieldName::parse("txn_id").assured("valid field name"),
                parametrized: true,
            },
        );
        assert_frontend_error(
            lower_expression(
                &expression("input.txn_id = 1"),
                SemanticScopePolicy::state_table(true),
            ),
            FrontendErrorKind::ScopeUnavailableInStateTable {
                found: FieldScope::Input,
                parametrized: true,
            },
        );
        assert_frontend_error(
            lower_expression(
                &expression("state.txn_id = 1"),
                SemanticScopePolicy::read_only("input"),
            ),
            FrontendErrorKind::StateScopeOutsideStateTable,
        );
    }
}

#[cfg(test)]
#[path = "frontend_datetime_tests.rs"]
mod datetime_tests;
