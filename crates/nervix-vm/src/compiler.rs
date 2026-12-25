use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    hash::Hash,
    num::NonZeroU64,
};

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use arrow_array::{BooleanArray, DurationNanosecondArray, StringArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DecimalTextRefusal, DecimalType, DecimalValue, HeaderValues, ParseAsType};
use nervix_primitives::sync::StdArc;

use crate::{
    batch::TypedArray,
    cast::{CastTarget, ConversionKind},
    conversion::{self, ConversionFailure, Disclosure},
    datetime::UnitLength,
    error::{CompileError, CompileErrorCode, SideErrorReason},
    ip_address::{self, IpNetwork, NetworkSource},
    ir::{
        AssignmentFallback, CompiledPredicate, CompiledProgram, InputBinding, Instruction,
        InstructionKind, InvocationBinding, OutputBinding, RegisterLayouts, RegisterRef,
        RegisterSpace, RegisterType, ScalarValue, SelectArm,
    },
    json::{JsonExtraction, JsonOutput, JsonScanOutput},
    membership::MembershipSet,
    numeric::{Arithmetic, SignedInteger as _},
    program::{
        BinaryOp, CaseArm, CastFailure, DatetimeFunction, Expr, FieldRef, FunctionName,
        InternalFieldNamespace, InternalFieldRef, Literal, Program, Span, SpannedExpr, SpannedNode,
        UnaryOp, WindowAggregateFunction, WindowAggregateInvocation,
    },
    regexp::{PatternSource, RegexpCall, RegexpFunction},
    runtime::{cast_constant, scalar_to_typed_array, unary_constant},
    semantics::{
        ArmExecution, BitwiseOperation, BuiltinLowering, CaseMapping, FloatClass, IntegerBits as _,
        NullPropagation, binary_descriptor, binary_output_type, builtin_descriptor,
        builtin_semantics_for_lowering, builtin_signature, cast_descriptor, decimal_operator_type,
        expr_semantics, holds_decimal, is_temporal_arithmetic, unary_descriptor,
    },
    text_search::ContainsAnyCall,
    total::{TotalFunction, require_total_result},
    url_component,
    window::FixedWindowCollection,
};

#[derive(Clone)]
struct ColumnBinding {
    data_type: DataType,
    nullable: bool,
    sensitive: bool,
    /// What a conversion error shows of the field's value.
    disclosure: Disclosure,
    value: ColumnValue,
}

#[derive(Clone, Copy)]
enum ColumnValue {
    Initialized(RegisterRef),
    Uninitialized,
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CompileNamespace {
    User(String),
    Internal(InternalFieldNamespace),
}

impl CompileNamespace {
    pub fn label(&self) -> String {
        match self {
            Self::User(namespace) => namespace.clone(),
            Self::Internal(InternalFieldNamespace::LookupHashMap) => {
                "internal LOOKUP_HASH_MAP".to_string()
            }
            Self::Internal(InternalFieldNamespace::NodeTags) => "internal node tags".to_string(),
        }
    }

    pub fn qualified_field_name(&self, field_name: &str) -> String {
        format!("{}.{}", self.label(), field_name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum BoundFieldRef {
    User(FieldRef),
    Internal(InternalFieldRef),
}

#[derive(Debug, Clone)]
pub struct CompileBinding {
    pub namespace: CompileNamespace,
    pub schema: StdArc<Schema>,
    pub sensitivity: SchemaSensitivity,
    pub readable: bool,
    pub writable: bool,
    /// Whether the binding's caller declared its sensitivity. A conversion error shows no value
    /// of a binding whose sensitivity was never declared.
    sensitivity_declared: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaSensitivity {
    sensitive_fields: BTreeSet<String>,
}

impl SchemaSensitivity {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn from_sensitive_fields(fields: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            sensitive_fields: fields.into_iter().map(Into::into).collect(),
        }
    }

    pub fn is_sensitive(&self, field_name: &str) -> bool {
        self.sensitive_fields.contains(field_name)
    }

    pub fn field_names(&self) -> impl Iterator<Item = &str> {
        self.sensitive_fields.iter().map(String::as_str)
    }

    fn validate_against_schema(
        &self,
        schema: &Schema,
        role: &str,
    ) -> error_stack::Result<(), CompileError> {
        for field_name in self.field_names() {
            if schema.field_with_name(field_name).is_err() {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::UnknownSensitiveField,
                    message: format!(
                        "{role} sensitivity marks unknown field '{field_name}' as sensitive"
                    ),
                    span: (0..0).into(),
                }));
            }
        }
        Ok(())
    }
}

impl CompileBinding {
    pub fn writable(namespace: impl Into<String>, schema: StdArc<Schema>) -> Self {
        Self {
            namespace: CompileNamespace::User(namespace.into()),
            schema,
            sensitivity: SchemaSensitivity::default(),
            readable: true,
            writable: true,
            sensitivity_declared: false,
        }
    }

    pub fn writeonly(namespace: impl Into<String>, schema: StdArc<Schema>) -> Self {
        Self {
            namespace: CompileNamespace::User(namespace.into()),
            schema,
            sensitivity: SchemaSensitivity::default(),
            readable: false,
            writable: true,
            sensitivity_declared: false,
        }
    }

    pub fn readonly(namespace: impl Into<String>, schema: StdArc<Schema>) -> Self {
        Self {
            namespace: CompileNamespace::User(namespace.into()),
            schema,
            sensitivity: SchemaSensitivity::default(),
            readable: true,
            writable: false,
            sensitivity_declared: false,
        }
    }

    pub fn internal_readonly(namespace: InternalFieldNamespace, schema: StdArc<Schema>) -> Self {
        Self {
            namespace: CompileNamespace::Internal(namespace),
            schema,
            sensitivity: SchemaSensitivity::default(),
            readable: true,
            writable: false,
            sensitivity_declared: false,
        }
    }

    /// The binding with `sensitivity` declared for its fields: every field it names is sensitive
    /// and every other one is not, so a conversion error shows the value of a field it does not
    /// name.
    pub fn with_sensitivity(mut self, sensitivity: SchemaSensitivity) -> Self {
        self.sensitivity = sensitivity;
        self.sensitivity_declared = true;
        self
    }

    /// What a conversion error shows of `field_name`'s value: nothing for a sensitive field or one
    /// whose sensitivity the binding's caller never declared.
    fn disclosure(&self, field_name: &str) -> Disclosure {
        if self.sensitivity_declared && !self.sensitivity.is_sensitive(field_name) {
            Disclosure::Shown
        } else {
            Disclosure::Withheld
        }
    }
}

struct Compiler {
    settings: crate::VmSettings,
    readable_namespaces: HashSet<CompileNamespace>,
    writable_namespaces: HashSet<String>,
    default_passthrough_namespace: String,
    columns: HashMap<BoundFieldRef, ColumnBinding>,
    inputs: Vec<InputBinding>,
    instructions: Vec<Instruction>,
    layouts: RegisterLayouts,
    expr_cache: HashMap<CachedExpr, RegisterRef>,
    expr_cache_generation: usize,
    /// The exact read of each constant decimal text. Type checking and code generation share it.
    decimal_constants: RefCell<HashMap<DecimalType, HashMap<Box<str>, DecimalRead>>>,
    current_selection: Option<RegisterRef>,
    /// The scan instruction answering the JSON extractions made so far from each document
    /// register under each selection, so every later extraction from the same documents joins
    /// that scan instead of parsing them again.
    json_scans: HashMap<JsonScanKey, JsonScanSite>,
    allow_header_reads: bool,
    header_writes: Option<HeaderValues>,
    window_message_width: Option<NonZeroU64>,
    udf_signatures: UdfSignatures,
    injector: Option<nervix_primitives::sync::Arc<Box<dyn crate::runtime::FunctionInjector>>>,
}

type DecimalRead = Result<DecimalValue, DecimalTextRefusal>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CachedExpr {
    generation: usize,
    expr: ExprKey,
    expected: Option<DataType>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ExprKey {
    Literal(LiteralKey),
    FieldRef(FieldRef),
    InternalFieldRef(InternalFieldRef),
    Unary {
        op: UnaryOp,
        expr: Box<ExprKey>,
    },
    Binary {
        op: BinaryOp,
        left: Box<ExprKey>,
        right: Box<ExprKey>,
    },
    Cast {
        expr: Box<ExprKey>,
        data_type: DataType,
        kind: ConversionKind,
        on_failure: CastFailure,
    },
    Call {
        function: FunctionName,
        args: Vec<ExprKey>,
    },
    Case {
        operand: Option<Box<ExprKey>>,
        branches: Vec<(ExprKey, ExprKey)>,
        else_result: Option<Box<ExprKey>>,
    },
    Membership {
        operand: Box<ExprKey>,
        set: Vec<ExprKey>,
    },
    Between {
        operand: Box<ExprKey>,
        low: Box<ExprKey>,
        high: Box<ExprKey>,
    },
    Json {
        document: Box<ExprKey>,
        extraction: JsonExtraction,
    },
}

/// The documents a JSON scan parses and the rows it parses them for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct JsonScanKey {
    document: RegisterRef,
    selection: Option<RegisterRef>,
}

/// Where a JSON scan was emitted and the register holding its answers.
#[derive(Debug, Clone, Copy)]
struct JsonScanSite {
    instruction: usize,
    answers: RegisterRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum LiteralKey {
    Int64(i64),
    Float64(u64),
    Boolean(bool),
    Utf8(String),
    Duration(i64),
    Null,
}

#[derive(Debug, Clone, PartialEq)]
enum FoldedValue {
    NonNull(ScalarValue),
    Null(RegisterType),
}

impl FoldedValue {
    fn present(&self) -> Option<&ScalarValue> {
        match self {
            Self::NonNull(value) => Some(value),
            Self::Null(_) => None,
        }
    }
}

/// A constant operand of equality. The occurrence of null carries its own meaning after type
/// validation, whether it was written directly or came from a typed expression.
#[derive(Debug, PartialEq)]
struct FoldedComparisonOperand(Option<ScalarValue>);

/// What constant folding decides about one CASE branch before any row is seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeParametrization {
    /// The condition is statically false, so the branch never contributes a result.
    NeverTaken,
    /// The condition is statically true, so the branch answers every row that reaches it.
    AlwaysTaken,
    /// The condition depends on row data and is evaluated at run time.
    RowDependent,
}

impl NodeParametrization {
    /// Decide one `CASE <operand> WHEN <value>` branch, which matches when the WHEN value equals
    /// the operand.
    fn for_simple_branch(
        operand: &FoldedComparisonOperand,
        folded_when: Option<FoldedComparisonOperand>,
    ) -> Self {
        let Some(folded_when) = folded_when else {
            return Self::RowDependent;
        };
        if operand == &folded_when {
            Self::AlwaysTaken
        } else {
            Self::NeverTaken
        }
    }

    /// Decide one `CASE WHEN <condition>` branch, which matches when the condition is true.
    fn for_searched_branch(when: &SpannedExpr, folded_when: Option<FoldedValue>) -> Self {
        if let Expr::Literal(literal) = &when.inner {
            match literal {
                Literal::Bool(true) => return Self::AlwaysTaken,
                Literal::Bool(false) => return Self::NeverTaken,
                // A written NULL is not a match. Constant folding reports it as unfoldable rather
                // than as false, so the literal is decided here instead.
                Literal::Null => return Self::NeverTaken,
                Literal::Int64(_)
                | Literal::Float64(_)
                | Literal::String(_)
                | Literal::Duration(_) => {}
            }
        }

        match folded_when {
            Some(FoldedValue::NonNull(ScalarValue::Boolean(true))) => Self::AlwaysTaken,
            Some(FoldedValue::NonNull(ScalarValue::Boolean(false))) => Self::NeverTaken,
            Some(FoldedValue::NonNull(_) | FoldedValue::Null(_)) | None => Self::RowDependent,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMode {
    PassthroughByName,
    ExplicitOnly,
}

#[derive(Debug, Clone)]
pub struct CompileOptions {
    pub settings: crate::VmSettings,
    pub optimize_temp_registers: bool,
    pub output_mode: OutputMode,
    pub allow_sensitive_output: bool,
    pub allow_header_reads: bool,
    /// The values an emitter's `write_header` calls may write, as its entity declares them, or
    /// `None` where the program runs outside an emitter and makes no header writes.
    pub header_writes: Option<HeaderValues>,
    /// The positive width of a count-only window, supplied by its owner rather than an output field.
    pub window_message_width: Option<NonZeroU64>,
    pub udf_signatures: UdfSignatures,
    pub injector: Option<nervix_primitives::sync::Arc<Box<dyn crate::runtime::FunctionInjector>>>,
}

impl Default for CompileOptions {
    fn default() -> Self {
        Self {
            settings: crate::VmSettings::default(),
            optimize_temp_registers: true,
            output_mode: OutputMode::PassthroughByName,
            allow_sensitive_output: false,
            allow_header_reads: false,
            header_writes: None,
            window_message_width: None,
            udf_signatures: UdfSignatures::default(),
            injector: None,
        }
    }
}

/// Compiler options available to predicate-only callers.
///
/// Output construction, header writes, and invocation emission are absent from this surface by
/// construction. Predicate callers may configure only expression evaluation behavior.
#[derive(Debug, Clone)]
pub struct PredicateCompileOptions {
    pub settings: crate::VmSettings,
    pub optimize_temp_registers: bool,
    pub allow_header_reads: bool,
    pub udf_signatures: UdfSignatures,
    pub injector: Option<nervix_primitives::sync::Arc<Box<dyn crate::runtime::FunctionInjector>>>,
}

impl Default for PredicateCompileOptions {
    fn default() -> Self {
        Self {
            settings: crate::VmSettings::default(),
            optimize_temp_registers: true,
            allow_header_reads: false,
            udf_signatures: UdfSignatures::default(),
            injector: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdfParameter {
    pub data_type: DataType,
    pub optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdfSignature {
    pub arguments: Vec<UdfParameter>,
    pub return_type: DataType,
    pub return_optional: bool,
    pub volatile: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UdfSignatures {
    signatures: BTreeMap<String, UdfSignature>,
}

impl UdfSignatures {
    pub fn insert(&mut self, name: impl Into<String>, signature: UdfSignature) {
        self.signatures
            .insert(name.into().to_ascii_lowercase(), signature);
    }

    pub fn get(&self, name: &str) -> Option<&UdfSignature> {
        self.signatures.get(&name.to_ascii_lowercase())
    }

    pub fn is_empty(&self) -> bool {
        self.signatures.is_empty()
    }
}

impl Compiler {
    fn udf_call_type(
        &self,
        name: &str,
        args: &[SpannedExpr],
        span: Span,
    ) -> error_stack::Result<DataType, CompileError> {
        let signature = self.udf_signatures.get(name).ok_or_else(|| {
            Report::new(CompileError {
                code: CompileErrorCode::UnknownFunction,
                message: format!("unknown function '{name}' with arity {}", args.len()),
                span,
            })
        })?;
        if signature.arguments.len() != args.len() {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidFunctionArity,
                message: format!(
                    "UDF '{name}' expects exactly {} arguments, found {}",
                    signature.arguments.len(),
                    args.len()
                ),
                span,
            }));
        }
        for (index, (argument, parameter)) in args.iter().zip(&signature.arguments).enumerate() {
            let actual = self.infer_expr_type_expected(argument, Some(&parameter.data_type))?;
            if actual != parameter.data_type {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::TypeMismatch,
                    message: format!(
                        "UDF '{name}' argument {} requires {:?}, found {:?}; cast explicitly",
                        index + 1,
                        parameter.data_type,
                        actual
                    ),
                    span: argument.span,
                }));
            }
        }
        Ok(signature.return_type.clone())
    }

    fn header_values_type() -> DataType {
        DataType::List(StdArc::new(Field::new("item", DataType::Utf8, false)))
    }

    fn node_tag_reference(
        &self,
        args: &[SpannedExpr],
        span: Span,
    ) -> error_stack::Result<InternalFieldRef, CompileError> {
        let namespace = InternalFieldNamespace::NodeTags;
        if !self
            .readable_namespaces
            .contains(&CompileNamespace::Internal(namespace))
        {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::UnsupportedFunctionContext,
                message: "tag() is available only in node selectors".to_string(),
                span,
            }));
        }
        let [
            SpannedNode {
                inner: Expr::Literal(Literal::String(key)),
                ..
            },
        ] = args
        else {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::TypeMismatch,
                message: "tag() requires a literal STRING key".to_string(),
                span,
            }));
        };
        Ok(InternalFieldRef {
            namespace,
            field: key.clone(),
        })
    }

    fn injected_header_call_type(
        &self,
        function: &FunctionName,
        args: &[SpannedExpr],
        span: Span,
    ) -> error_stack::Result<DataType, CompileError> {
        if !self.allow_header_reads {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::UnsupportedFunctionContext,
                message: format!(
                    "function '{}' is only available to ingestors whose connector supports headers",
                    function.as_str()
                ),
                span,
            }));
        }
        let [name] = args else {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidFunctionArity,
                message: format!(
                    "function '{}' expects exactly 1 argument, found {}",
                    function.as_str(),
                    args.len()
                ),
                span,
            }));
        };
        let name_type = self.infer_expr_type(name)?;
        if name_type != DataType::Utf8 {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::TypeMismatch,
                message: format!(
                    "function '{}' requires a STRING header name, found {name_type:?}",
                    function.as_str()
                ),
                span: name.span,
            }));
        }
        if let FunctionName::ReadHeader = function {
            Ok(DataType::Utf8)
        } else {
            Ok(Self::header_values_type())
        }
    }

    /// The type of a window aggregate call's first argument, which each aggregate's own typing
    /// reads, once the call passes the checks every aggregate shares: the arity its function
    /// expects, and no DECIMAL in any argument, a list element included, since no aggregate takes
    /// one yet.
    fn window_aggregate_first_argument_type(
        &self,
        function: WindowAggregateFunction,
        args: &[SpannedExpr],
        span: Span,
    ) -> error_stack::Result<DataType, CompileError> {
        if args.len() != function.expected_arity() {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidFunctionArity,
                message: format!(
                    "function '{}' expects exactly {} argument(s), found {}",
                    function.plexus_name(),
                    function.expected_arity(),
                    args.len()
                ),
                span,
            }));
        }
        let first_type = self.infer_expr_type(&args[0])?;
        for (index, argument) in args.iter().enumerate() {
            let argument_type = if index == 0 {
                first_type.clone()
            } else {
                self.infer_expr_type(argument)?
            };
            if holds_decimal(&argument_type) {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::TypeMismatch,
                    message: format!(
                        "function '{}' takes no DECIMAL argument, found {argument_type:?}",
                        function.plexus_name()
                    ),
                    span: argument.span,
                }));
            }
        }
        Ok(first_type)
    }

    fn injected_window_aggregate_call_type(
        &self,
        invocation: &WindowAggregateInvocation,
        args: &[SpannedExpr],
        span: Span,
    ) -> error_stack::Result<DataType, CompileError> {
        let function = invocation.function;
        let first_type = self.window_aggregate_first_argument_type(function, args, span)?;
        match function {
            WindowAggregateFunction::CollectArray => {
                let Some(width) = self.window_message_width else {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::UnsupportedFunctionContext,
                        message: "COLLECT_ARRAY requires the window's exact message width"
                            .to_string(),
                        span,
                    }));
                };
                FixedWindowCollection::from(width)
                    .output_type(first_type)
                    .change_context(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: "COLLECT_ARRAY result type is not representable".to_string(),
                        span,
                    })
            }
            WindowAggregateFunction::CollectVec => Ok(DataType::List(StdArc::new(Field::new(
                "item", first_type, false,
            )))),
            WindowAggregateFunction::ApproxCountDistinct => {
                if !Self::is_window_orderable(&first_type) {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "function '{}' requires a scalar numeric, BOOL, STRING, DATETIME or \
                             DURATION argument, found {first_type:?}",
                            function.plexus_name()
                        ),
                        span: args[0].span,
                    }));
                }
                Ok(DataType::Int64)
            }
            WindowAggregateFunction::ApproxTopK => {
                if !Self::is_window_orderable(&first_type) {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "function '{}' requires a scalar numeric, BOOL, STRING, DATETIME or \
                             DURATION argument, found {first_type:?}",
                            function.plexus_name()
                        ),
                        span: args[0].span,
                    }));
                }
                Ok(DataType::List(StdArc::new(Field::new(
                    "item", first_type, false,
                ))))
            }
            WindowAggregateFunction::Count => Ok(DataType::Int64),
            WindowAggregateFunction::CountIf => {
                if let Some(error) =
                    Self::non_boolean_window_argument(function, &first_type, args[0].span)
                {
                    return Err(error);
                }
                Ok(DataType::Int64)
            }
            WindowAggregateFunction::BoolAnd | WindowAggregateFunction::BoolOr => {
                if let Some(error) =
                    Self::non_boolean_window_argument(function, &first_type, args[0].span)
                {
                    return Err(error);
                }
                Ok(DataType::Boolean)
            }
            WindowAggregateFunction::Sum | WindowAggregateFunction::Avg => {
                if let Some(error) =
                    Self::non_numeric_window_argument(function, &first_type, args[0].span)
                {
                    return Err(error);
                }
                let total = if function == WindowAggregateFunction::Sum {
                    TotalFunction::Sum
                } else {
                    TotalFunction::Avg
                };
                let result = invocation.result_type.as_ref().verified(
                    "a window route reads SUM and AVG only from a lowered total, which carries \
                     the result type it settled on",
                );
                require_total_result(
                    total,
                    function.plexus_name(),
                    &first_type,
                    result,
                    args[0].span,
                )?;
                Ok(result.clone())
            }
            WindowAggregateFunction::ApproxQuantile
            | WindowAggregateFunction::PercentileLinearHistogram
            | WindowAggregateFunction::StddevPop
            | WindowAggregateFunction::StddevSamp
            | WindowAggregateFunction::VarPop
            | WindowAggregateFunction::VarSamp => {
                if let Some(error) =
                    Self::non_numeric_window_argument(function, &first_type, args[0].span)
                {
                    return Err(error);
                }
                Ok(DataType::Float64)
            }
            WindowAggregateFunction::Corr
            | WindowAggregateFunction::CovarPop
            | WindowAggregateFunction::CovarSamp => {
                if let Some(error) =
                    Self::non_numeric_window_argument(function, &first_type, args[0].span)
                {
                    return Err(error);
                }
                let second_type = self.infer_expr_type(&args[1])?;
                if let Some(error) =
                    Self::non_numeric_window_argument(function, &second_type, args[1].span)
                {
                    return Err(error);
                }
                Ok(DataType::Float64)
            }
            WindowAggregateFunction::First | WindowAggregateFunction::Last => Ok(first_type),
            WindowAggregateFunction::Max | WindowAggregateFunction::Min => {
                if !Self::is_window_orderable(&first_type) {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "function '{}' requires an orderable argument (numeric, BOOL, STRING \
                             or DATETIME), found {first_type:?}",
                            function.plexus_name()
                        ),
                        span: args[0].span,
                    }));
                }
                Ok(first_type)
            }
            WindowAggregateFunction::ArgMax | WindowAggregateFunction::ArgMin => {
                let key_type = self.infer_expr_type(&args[1])?;
                if !Self::is_window_orderable(&key_type) {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "function '{}' requires an orderable key (numeric, BOOL, STRING or \
                             DATETIME), found {key_type:?}",
                            function.plexus_name()
                        ),
                        span: args[1].span,
                    }));
                }
                Ok(first_type)
            }
        }
    }

    /// The error for a window aggregate argument that is not numeric, if it is not.
    fn non_numeric_window_argument(
        function: WindowAggregateFunction,
        argument_type: &DataType,
        span: Span,
    ) -> Option<Report<CompileError>> {
        if argument_type.is_numeric() {
            return None;
        }
        Some(Report::new(CompileError {
            code: CompileErrorCode::TypeMismatch,
            message: format!(
                "function '{}' requires a numeric argument, found {argument_type:?}",
                function.plexus_name()
            ),
            span,
        }))
    }

    /// The error for a window aggregate argument that is not `BOOL`, if it is not.
    fn non_boolean_window_argument(
        function: WindowAggregateFunction,
        argument_type: &DataType,
        span: Span,
    ) -> Option<Report<CompileError>> {
        if argument_type == &DataType::Boolean {
            return None;
        }
        Some(Report::new(CompileError {
            code: CompileErrorCode::TypeMismatch,
            message: format!(
                "function '{}' requires a BOOL argument, found {argument_type:?}",
                function.plexus_name()
            ),
            span,
        }))
    }

    /// The types a window orders values or keys by: numbers, booleans, strings, datetimes and
    /// durations.
    fn is_window_orderable(data_type: &DataType) -> bool {
        data_type.is_numeric()
            || matches!(
                data_type,
                DataType::Boolean
                    | DataType::Utf8
                    | DataType::Timestamp(TimeUnit::Nanosecond, _)
                    | DataType::Duration(TimeUnit::Nanosecond)
            )
    }

    fn new(
        bindings: &[CompileBinding],
    ) -> error_stack::Result<(Self, StdArc<Schema>), CompileError> {
        let mut layouts = RegisterLayouts::default();
        let mut inputs = Vec::new();
        let mut columns = HashMap::new();
        let mut input_fields = Vec::new();
        let single_binding = bindings.len() == 1;
        let mut readable_namespaces = HashSet::new();
        let mut writable_namespaces = HashSet::new();
        let mut default_output_namespace = None;
        let mut default_passthrough_namespace = None;
        let mut input_index = 0usize;

        for binding in bindings {
            binding
                .sensitivity
                .validate_against_schema(&binding.schema, "input")?;
            if binding.readable && !readable_namespaces.insert(binding.namespace.clone()) {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::DuplicateNamespace,
                    message: format!(
                        "input namespace '{}' is bound more than once",
                        binding.namespace.label()
                    ),
                    span: (0..0).into(),
                }));
            }
            if binding.readable
                && default_passthrough_namespace.is_none()
                && let CompileNamespace::User(namespace) = &binding.namespace
            {
                default_passthrough_namespace = Some(namespace.clone());
            }
            if binding.writable {
                let CompileNamespace::User(namespace) = &binding.namespace else {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::InternalNamespaceNotWritable,
                        message: format!(
                            "internal namespace '{}' cannot be writable",
                            binding.namespace.label()
                        ),
                        span: (0..0).into(),
                    }));
                };
                if default_output_namespace.is_none() {
                    default_output_namespace = Some(namespace.clone());
                }
                writable_namespaces.insert(namespace.clone());
            }
            if !binding.readable {
                continue;
            }
            for field in binding.schema.fields() {
                let reg = match RegisterType::from_data_type(field.data_type()) {
                    Some(ty) => {
                        let reg = layouts.alloc(RegisterSpace::Input, ty);
                        inputs.push(InputBinding {
                            column_index: input_index,
                            reg,
                        });
                        Some(reg)
                    }
                    None => None,
                };
                input_fields.push(Field::new(
                    if single_binding {
                        field.name().clone()
                    } else {
                        binding.namespace.qualified_field_name(field.name())
                    },
                    field.data_type().clone(),
                    field.is_nullable(),
                ));
                let value = match reg {
                    Some(reg) => ColumnValue::Initialized(reg),
                    None => ColumnValue::Unsupported,
                };
                columns.insert(
                    match &binding.namespace {
                        CompileNamespace::User(namespace) => BoundFieldRef::User(FieldRef {
                            relay: namespace.clone(),
                            field: field.name().clone(),
                        }),
                        CompileNamespace::Internal(namespace) => {
                            BoundFieldRef::Internal(InternalFieldRef {
                                namespace: *namespace,
                                field: field.name().clone(),
                            })
                        }
                    },
                    ColumnBinding {
                        data_type: field.data_type().clone(),
                        nullable: field.is_nullable(),
                        sensitive: binding.sensitivity.is_sensitive(field.name()),
                        disclosure: binding.disclosure(field.name()),
                        value,
                    },
                );
                input_index += 1;
            }
        }

        let default_output_namespace = default_output_namespace.ok_or_else(|| {
            Report::new(CompileError {
                code: CompileErrorCode::MissingOutputNamespace,
                message: "at least one writable input namespace is required".to_string(),
                span: (0..0).into(),
            })
        })?;
        let default_passthrough_namespace = default_passthrough_namespace
            .clone()
            .unwrap_or_else(|| default_output_namespace.clone());

        Ok((
            Self {
                settings: crate::VmSettings::default(),
                readable_namespaces,
                writable_namespaces,
                default_passthrough_namespace,
                columns,
                inputs,
                instructions: Vec::new(),
                layouts,
                expr_cache: HashMap::new(),
                expr_cache_generation: 0,
                decimal_constants: RefCell::default(),
                json_scans: HashMap::new(),
                current_selection: None,
                allow_header_reads: false,
                header_writes: None,
                window_message_width: None,
                udf_signatures: UdfSignatures::default(),
                injector: None,
            },
            StdArc::new(Schema::new(input_fields)),
        ))
    }

    fn alloc_temp(&mut self, ty: RegisterType) -> RegisterRef {
        self.layouts.alloc(RegisterSpace::Temp, ty)
    }

    fn alloc_condition(&mut self, ty: RegisterType) -> RegisterRef {
        self.layouts.alloc(RegisterSpace::Condition, ty)
    }

    fn alloc_output(&mut self, ty: RegisterType) -> RegisterRef {
        self.layouts.alloc(RegisterSpace::Output, ty)
    }

    fn emit(&mut self, kind: InstructionKind, span: Span) {
        let selection = if instruction_observes_selection(&kind) {
            self.current_selection
        } else {
            None
        };
        self.instructions.push(Instruction {
            kind,
            span,
            selection,
        });
    }

    /// Whether the register `expr` just compiled to may answer the same expression wherever it
    /// appears again. A call out of the VM, or a cast that yields null for a failure, made under a
    /// conditional arm's selection may answer the selected rows only and leave a null on every
    /// other row, so it is reusable only when it was made for every row. Every other expression
    /// computes every row whatever arm it is in.
    fn register_is_reusable(&self, expr: &SpannedExpr) -> bool {
        match self.current_selection {
            None => true,
            Some(_) => !expr.inner.may_answer_selected_rows_only(),
        }
    }

    /// Compiles `compile` with every instruction it emits confined to the rows `selection` holds,
    /// or to every row when it is `None`.
    fn with_selection<T>(
        &mut self,
        selection: Option<RegisterRef>,
        compile: impl FnOnce(&mut Self) -> error_stack::Result<T, CompileError>,
    ) -> error_stack::Result<T, CompileError> {
        let previous = self.current_selection;
        self.current_selection = selection;
        let result = compile(self);
        self.current_selection = previous;
        result
    }

    fn emit_boolean_literal(&mut self, value: bool, span: Span) -> RegisterRef {
        let dst = self.alloc_temp(RegisterType::Boolean);
        self.emit(
            InstructionKind::Literal {
                dst,
                value: ScalarValue::Boolean(value),
            },
            span,
        );
        dst
    }

    fn emit_boolean_binary(
        &mut self,
        op: BinaryOp,
        left: RegisterRef,
        right: RegisterRef,
        span: Span,
    ) -> RegisterRef {
        let dst = self.alloc_temp(RegisterType::Boolean);
        self.emit(
            InstructionKind::Binary {
                dst,
                left,
                right,
                op,
            },
            span,
        );
        dst
    }

    fn emit_boolean_not(&mut self, input: RegisterRef, span: Span) -> RegisterRef {
        let dst = self.alloc_temp(RegisterType::Boolean);
        self.emit(
            InstructionKind::Unary {
                dst,
                input,
                op: UnaryOp::Not,
            },
            span,
        );
        dst
    }

    fn normalize_condition(&mut self, input: RegisterRef, span: Span) -> RegisterRef {
        let false_value = self.emit_boolean_literal(false, span);
        let dst = self.alloc_temp(RegisterType::Boolean);
        self.emit(
            InstructionKind::Builtin {
                dst,
                lowering: BuiltinLowering::Coalesce,
                inputs: vec![input, false_value],
            },
            span,
        );
        dst
    }

    fn narrow_selection(
        &mut self,
        outer: Option<RegisterRef>,
        mask: RegisterRef,
        span: Span,
    ) -> RegisterRef {
        match outer {
            Some(outer) => self.emit_boolean_binary(BinaryOp::And, outer, mask, span),
            None => mask,
        }
    }

    fn apply_options(&mut self, options: &CompileOptions) {
        self.settings = options.settings;
        self.allow_header_reads = options.allow_header_reads;
        self.header_writes = options.header_writes;
        self.window_message_width = options.window_message_width;
        self.udf_signatures.clone_from(&options.udf_signatures);
        self.injector.clone_from(&options.injector);
    }

    fn clear_expr_cache(&mut self) {
        self.expr_cache.clear();
        self.expr_cache_generation += 1;
    }

    fn expected_readable_namespaces(&self) -> String {
        let mut names = self
            .readable_namespaces
            .iter()
            .map(CompileNamespace::label)
            .collect::<Vec<_>>();
        names.sort();
        names.join(", ")
    }

    fn expected_writable_namespaces(&self) -> String {
        let mut names = self.writable_namespaces.iter().cloned().collect::<Vec<_>>();
        names.sort();
        names.join(", ")
    }

    fn enter_set_scope(&mut self, output_schema: &Schema, output_sensitivity: &SchemaSensitivity) {
        for namespace in &self.writable_namespaces {
            self.readable_namespaces
                .insert(CompileNamespace::User(namespace.clone()));
            for field in output_schema.fields() {
                self.columns
                    .entry(BoundFieldRef::User(FieldRef {
                        relay: namespace.clone(),
                        field: field.name().clone(),
                    }))
                    .or_insert_with(|| ColumnBinding {
                        data_type: field.data_type().clone(),
                        nullable: true,
                        sensitive: output_sensitivity.is_sensitive(field.name()),
                        // An uninitialized field holds no value until an assignment gives it one,
                        // which then carries what its own expression discloses.
                        disclosure: Disclosure::Withheld,
                        value: ColumnValue::Uninitialized,
                    });
            }
        }
    }

    fn update_writable_field(&mut self, field_name: &str, binding: ColumnBinding) {
        for namespace in self.writable_namespaces.iter().cloned() {
            self.columns.insert(
                BoundFieldRef::User(FieldRef {
                    relay: namespace,
                    field: field_name.to_string(),
                }),
                binding.clone(),
            );
        }
        self.clear_expr_cache();
    }

    fn materialize_uninitialized_field(
        &mut self,
        field_ref: BoundFieldRef,
        binding: ColumnBinding,
        span: Span,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        let ty =
            Self::register_type_for_data_type(&binding.data_type, span, "uninitialized column")?;
        let dst = self.alloc_temp(ty);
        self.emit(
            InstructionKind::Uninitialized {
                dst,
                data_type: binding.data_type.clone(),
            },
            span,
        );
        let initialized = ColumnBinding {
            nullable: true,
            value: ColumnValue::Initialized(dst),
            ..binding
        };
        if let BoundFieldRef::User(field) = &field_ref
            && self.writable_namespaces.contains(&field.relay)
        {
            self.update_writable_field(&field.field, initialized);
        } else {
            self.columns.insert(field_ref, initialized);
            self.clear_expr_cache();
        }
        Ok(dst)
    }

    fn validate_field_ref<'a>(
        &'a self,
        field_ref: &'a FieldRef,
        span: Span,
    ) -> error_stack::Result<&'a ColumnBinding, CompileError> {
        let namespace = CompileNamespace::User(field_ref.relay.clone());
        if !self.readable_namespaces.contains(&namespace) {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::WrongStream,
                message: format!(
                    "field reference '{}.{}' targets namespace '{}', expected one of [{}]",
                    field_ref.relay,
                    field_ref.field,
                    field_ref.relay,
                    self.expected_readable_namespaces()
                ),
                span,
            }));
        }

        self.columns
            .get(&BoundFieldRef::User(field_ref.clone()))
            .ok_or_else(|| {
                Report::new(CompileError {
                    code: CompileErrorCode::UnknownIdentifier,
                    message: format!(
                        "unknown input column '{}.{}'",
                        field_ref.relay, field_ref.field
                    ),
                    span,
                })
            })
    }

    fn validate_internal_field_ref<'a>(
        &'a self,
        field_ref: &'a InternalFieldRef,
        span: Span,
    ) -> error_stack::Result<&'a ColumnBinding, CompileError> {
        let namespace = CompileNamespace::Internal(field_ref.namespace);
        if !self.readable_namespaces.contains(&namespace) {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::WrongStream,
                message: format!(
                    "field reference '{}.{}' targets namespace '{}', expected one of [{}]",
                    namespace.label(),
                    field_ref.field,
                    namespace.label(),
                    self.expected_readable_namespaces()
                ),
                span,
            }));
        }

        self.columns
            .get(&BoundFieldRef::Internal(field_ref.clone()))
            .ok_or_else(|| {
                Report::new(CompileError {
                    code: CompileErrorCode::UnknownIdentifier,
                    message: format!(
                        "unknown input column '{}.{}'",
                        namespace.label(),
                        field_ref.field
                    ),
                    span,
                })
            })
    }

    fn validate_target_field_ref<'a>(
        &'a self,
        field_ref: &'a FieldRef,
        span: Span,
    ) -> error_stack::Result<&'a str, CompileError> {
        if !self.writable_namespaces.contains(&field_ref.relay) {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::WrongStream,
                message: format!(
                    "field reference '{}.{}' targets namespace '{}', expected one of [{}]",
                    field_ref.relay,
                    field_ref.field,
                    field_ref.relay,
                    self.expected_writable_namespaces()
                ),
                span,
            }));
        }
        Ok(field_ref.field.as_str())
    }

    fn passthrough_binding_for_output_field(
        &self,
        field_name: &str,
        span: Span,
    ) -> error_stack::Result<&ColumnBinding, CompileError> {
        self.columns
            .get(&BoundFieldRef::User(FieldRef {
                relay: self.default_passthrough_namespace.clone(),
                field: field_name.to_string(),
            }))
            .ok_or_else(|| {
                Report::new(CompileError {
                    code: CompileErrorCode::MissingSet,
                    message: format!(
                        "declared output field '{field_name}' is not present in source namespace \
                         '{}' and must be assigned with SET",
                        self.default_passthrough_namespace
                    ),
                    span,
                })
            })
    }

    fn register_type_for_data_type(
        data_type: &DataType,
        span: Span,
        role: &str,
    ) -> error_stack::Result<RegisterType, CompileError> {
        RegisterType::from_data_type(data_type).ok_or_else(|| {
            Report::new(CompileError {
                code: CompileErrorCode::UnsupportedType,
                message: format!(
                    "{role} type {data_type:?} is not supported by FILTER-MAP execution"
                ),
                span,
            })
        })
    }

    /// A written NULL takes its type from the comparison. A typed expression retains its type
    /// even if it always evaluates to null.
    fn infer_comparison_operand(
        &self,
        expr: &SpannedExpr,
        expected: Option<&DataType>,
    ) -> error_stack::Result<Option<DataType>, CompileError> {
        if let Expr::Literal(Literal::Null) = expr.inner {
            return Ok(None);
        }
        Ok(Some(self.infer_expr_type_expected(expr, expected)?))
    }

    fn infer_simple_case_operand(
        &self,
        expr: &SpannedExpr,
        expected: Option<&DataType>,
    ) -> error_stack::Result<Option<DataType>, CompileError> {
        let operand_type = self.infer_comparison_operand(expr, expected)?;
        if let Some(data_type) = &operand_type
            && !RegisterType::from_data_type(data_type).is_some_and(RegisterType::is_scalar)
        {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidCase,
                message: format!(
                    "simple CASE equality requires a scalar operand, found {data_type:?}"
                ),
                span: expr.span,
            }));
        }
        Ok(operand_type)
    }

    fn simple_case_expected_type(
        &self,
        operand: &SpannedExpr,
        branches: &[CaseArm],
    ) -> error_stack::Result<Option<DataType>, CompileError> {
        if !matches!(operand.inner, Expr::Literal(Literal::Null))
            && unconstrained_numeric(operand).is_none()
        {
            return self.infer_simple_case_operand(operand, None);
        }
        for branch in branches {
            if !matches!(branch.when.inner, Expr::Literal(Literal::Null))
                && unconstrained_numeric(&branch.when).is_none()
            {
                return self.infer_simple_case_operand(&branch.when, None);
            }
        }
        Ok(None)
    }

    fn case_result_expected_type(
        &self,
        branches: &[CaseArm],
        else_result: Option<&SpannedExpr>,
        outer_expected: Option<&DataType>,
    ) -> error_stack::Result<Option<DataType>, CompileError> {
        for branch in branches {
            if !matches!(branch.result.inner, Expr::Literal(Literal::Null))
                && unconstrained_numeric(&branch.result).is_none()
            {
                return Ok(Some(self.infer_expr_type_expected(&branch.result, None)?));
            }
        }
        if let Some(else_result) = else_result
            && !matches!(else_result.inner, Expr::Literal(Literal::Null))
            && unconstrained_numeric(else_result).is_none()
        {
            return Ok(Some(self.infer_expr_type_expected(else_result, None)?));
        }
        Ok(outer_expected.cloned())
    }

    fn binary_operand_expected_types(
        &self,
        op: BinaryOp,
        left: &SpannedExpr,
        right: &SpannedExpr,
        outer_expected: Option<&DataType>,
    ) -> error_stack::Result<(Option<DataType>, Option<DataType>), CompileError> {
        if op.equality().is_some() {
            match (&left.inner, &right.inner) {
                (Expr::Literal(Literal::Null), Expr::Literal(Literal::Null)) => {
                    return Ok((None, None));
                }
                (Expr::Literal(Literal::Null), _) => {
                    let right_type = self.infer_expr_type_expected(right, None)?;
                    return Ok((Some(right_type), None));
                }
                (_, Expr::Literal(Literal::Null)) => {
                    let left_type = self.infer_expr_type_expected(left, None)?;
                    return Ok((None, Some(left_type)));
                }
                _ => {}
            }
        }
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            return Ok((None, None));
        }
        let left_unconstrained = unconstrained_numeric(left).is_some();
        let right_unconstrained = unconstrained_numeric(right).is_some();
        match (left_unconstrained, right_unconstrained) {
            (false, true) => {
                let left_type = self.infer_expr_type_expected(left, None)?;
                Ok((None, Some(left_type)))
            }
            (true, false) => {
                let right_type = self.infer_expr_type_expected(right, None)?;
                Ok((Some(right_type), None))
            }
            (true, true)
                if matches!(
                    op,
                    BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Rem
                ) =>
            {
                Ok((outer_expected.cloned(), outer_expected.cloned()))
            }
            _ => Ok((None, None)),
        }
    }

    fn between_expected_type(
        &self,
        operand: &SpannedExpr,
        low: &SpannedExpr,
        high: &SpannedExpr,
    ) -> error_stack::Result<Option<DataType>, CompileError> {
        for candidate in [operand, low, high] {
            if unconstrained_numeric(candidate).is_none() {
                return Ok(Some(self.infer_expr_type_expected(candidate, None)?));
            }
        }
        Ok(None)
    }

    fn builtin_arg_expected_types(
        &self,
        function: &FunctionName,
        args: &[SpannedExpr],
        outer_expected: Option<&DataType>,
    ) -> error_stack::Result<Vec<Option<DataType>>, CompileError> {
        let mut expected = vec![None; args.len()];
        match function {
            FunctionName::Coalesce
            | FunctionName::NullIf
            | FunctionName::Greatest
            | FunctionName::Least
            | FunctionName::Clamp
            | FunctionName::BitwiseAnd
            | FunctionName::BitwiseOr
            | FunctionName::BitwiseXor => {
                let mut common = None;
                for arg in args {
                    if !matches!(arg.inner, Expr::Literal(Literal::Null))
                        && unconstrained_numeric(arg).is_none()
                    {
                        common = Some(self.infer_expr_type_expected(arg, None)?);
                        break;
                    }
                }
                let common = common.or_else(|| outer_expected.cloned());
                for slot in &mut expected {
                    *slot = common.clone();
                }
            }
            FunctionName::BitwiseNot
            | FunctionName::Abs
            | FunctionName::Ceil
            | FunctionName::Floor
            | FunctionName::Sign
            | FunctionName::Trunc
            | FunctionName::Round
            | FunctionName::RoundHalfEven
            | FunctionName::ShiftLeft
            | FunctionName::ShiftRight => {
                if let Some(first) = expected.first_mut() {
                    *first = outer_expected.cloned();
                }
            }
            FunctionName::Array | FunctionName::Vec => {
                let mut element = None;
                for arg in args {
                    if !matches!(arg.inner, Expr::Literal(Literal::Null))
                        && unconstrained_numeric(arg).is_none()
                        && !is_unconstrained_numeric_list(arg)
                    {
                        element = Some(self.infer_expr_type_expected(arg, None)?);
                        break;
                    }
                }
                let element = element.or_else(|| match outer_expected {
                    Some(DataType::List(field) | DataType::FixedSizeList(field, _)) => {
                        Some(field.data_type().clone())
                    }
                    _ => None,
                });
                for slot in &mut expected {
                    *slot = element.clone();
                }
            }
            FunctionName::ListAdd
            | FunctionName::ListSub
            | FunctionName::ListMul
            | FunctionName::ListDiv => {
                let mut common = None;
                for arg in args {
                    if !matches!(arg.inner, Expr::Literal(Literal::Null))
                        && !is_unconstrained_numeric_list(arg)
                    {
                        common = Some(self.infer_expr_type_expected(arg, None)?);
                        break;
                    }
                }
                let common = common.or_else(|| outer_expected.cloned());
                for slot in &mut expected {
                    *slot = common.clone();
                }
            }
            FunctionName::ListAddScalar
            | FunctionName::ListSubScalar
            | FunctionName::ListMulScalar
            | FunctionName::ListDivScalar
                if args.len() == 2 =>
            {
                let list_type = if !matches!(args[0].inner, Expr::Literal(Literal::Null))
                    && !is_unconstrained_numeric_list(&args[0])
                {
                    Some(self.infer_expr_type_expected(&args[0], None)?)
                } else {
                    outer_expected.cloned()
                };
                expected[1] = list_type.as_ref().and_then(list_leaf_element_type);
                expected[0] = list_type;
            }
            FunctionName::ListAbs => {
                if let Some(first) = expected.first_mut() {
                    *first = outer_expected.cloned();
                }
            }
            FunctionName::Contains if args.len() == 2 => {
                if unconstrained_numeric(&args[0]).is_none()
                    && let Ok(DataType::List(field) | DataType::FixedSizeList(field, _)) =
                        self.infer_expr_type_expected(&args[0], None)
                {
                    expected[1] = Some(field.data_type().clone());
                }
            }
            _ => {}
        }
        Ok(expected)
    }

    fn infer_membership_type(
        &self,
        operand: &SpannedExpr,
        set: &[SpannedExpr],
        span: Span,
    ) -> error_stack::Result<Option<DataType>, CompileError> {
        let mut expected = if !matches!(operand.inner, Expr::Literal(Literal::Null))
            && unconstrained_numeric(operand).is_none()
        {
            let data_type = self.infer_expr_type_expected(operand, None)?;
            Self::validate_membership_type(&data_type, span)?;
            Some(data_type)
        } else {
            None
        };
        for (index, element) in set.iter().enumerate() {
            if let Some(defect) = SetElementDefect::of_shape(element) {
                return Err(defect.into_compile_error(index, element.span));
            }
            if expected.is_none()
                && !matches!(element.inner, Expr::Literal(Literal::Null))
                && unconstrained_numeric(element).is_none()
            {
                let data_type = self.infer_expr_type_expected(element, None)?;
                Self::validate_membership_type(&data_type, span)?;
                expected = Some(data_type);
            }
        }
        let mut operand_type = self.infer_comparison_operand(operand, expected.as_ref())?;
        if let Some(data_type) = &operand_type {
            Self::validate_membership_type(data_type, span)?;
        }
        for (index, element) in set.iter().enumerate() {
            let target = operand_type.as_ref().or(expected.as_ref());
            let Some(element_type) = self.infer_comparison_operand(element, target)? else {
                continue;
            };
            if let Some(expected_type) = &operand_type {
                // Decimals compare by the numbers they hold, so an element may have other digits.
                let both_decimal = DecimalType::of_arrow(expected_type).is_some()
                    && DecimalType::of_arrow(&element_type).is_some();
                if expected_type != &element_type && !both_decimal {
                    let position = SetElementDefect::position(index);
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "IN set element {position} has type {element_type:?}, but the operand \
                             has type {expected_type:?}"
                        ),
                        span: element.span,
                    }));
                }
            } else {
                Self::validate_membership_type(&element_type, span)?;
                operand_type = Some(element_type);
            }
        }
        Ok(operand_type)
    }

    fn validate_membership_type(
        data_type: &DataType,
        span: Span,
    ) -> error_stack::Result<(), CompileError> {
        if let Some(operand) = RegisterType::from_data_type(data_type)
            && operand.is_scalar()
            && operand != RegisterType::Binary
        {
            return Ok(());
        }
        Err(Report::new(CompileError {
            code: CompileErrorCode::UnsupportedMembership,
            message: format!("IN is not valid for {data_type:?}"),
            span,
        }))
    }

    fn infer_expr_type(&self, expr: &SpannedExpr) -> error_stack::Result<DataType, CompileError> {
        self.infer_expr_type_expected(expr, None)
    }

    fn infer_expr_type_expected(
        &self,
        expr: &SpannedExpr,
        expected: Option<&DataType>,
    ) -> error_stack::Result<DataType, CompileError> {
        if let Some(literal) = NumericLiteralKind::of_expr(expr) {
            let resolved = literal.resolve(expected, expr.span)?;
            return Ok(resolved.register_type().data_type());
        }
        match &expr.inner {
            Expr::Literal(literal) => Ok(match literal {
                Literal::Int64(_) | Literal::Float64(_) => {
                    unreachable!("numeric literals were resolved above")
                }
                Literal::Bool(_) => DataType::Boolean,
                Literal::String(_) => DataType::Utf8,
                Literal::Duration(_) => DataType::Duration(TimeUnit::Nanosecond),
                Literal::Null => {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::UntypedNull,
                        message: "NULL requires a declared optional assignment target".to_string(),
                        span: expr.span,
                    }));
                }
            }),
            Expr::FieldRef(field_ref) => {
                let binding = self.validate_field_ref(field_ref, expr.span)?;
                Ok(binding.data_type.clone())
            }
            Expr::InternalFieldRef(field_ref) => {
                let binding = self.validate_internal_field_ref(field_ref, expr.span)?;
                Ok(binding.data_type.clone())
            }
            Expr::Unary { op, expr: inner } => {
                let inner_expected = match op {
                    UnaryOp::Neg => expected,
                    UnaryOp::Not => None,
                };
                let input_type = self.infer_expr_type_expected(inner, inner_expected)?;
                unary_descriptor(*op)
                    .output_type(&input_type)
                    .ok_or_else(|| {
                        Report::new(CompileError {
                            code: CompileErrorCode::UnsupportedUnary,
                            message: format!("operator {op:?} is not valid for {:?}", input_type),
                            span: expr.span,
                        })
                    })
            }
            Expr::Binary { op, left, right } => {
                let (left_expected, right_expected) =
                    self.binary_operand_expected_types(*op, left, right, expected)?;
                let (left_type, right_type) = if op.equality().is_some() {
                    let left_type = self.infer_comparison_operand(left, left_expected.as_ref())?;
                    let right_type =
                        self.infer_comparison_operand(right, right_expected.as_ref())?;
                    match (left_type, right_type) {
                        (Some(left), Some(right)) => (left, right),
                        (Some(data_type), None) | (None, Some(data_type)) => {
                            (data_type.clone(), data_type)
                        }
                        (None, None) => return Ok(DataType::Boolean),
                    }
                } else {
                    (
                        self.infer_expr_type_expected(left, left_expected.as_ref())?,
                        self.infer_expr_type_expected(right, right_expected.as_ref())?,
                    )
                };

                let Some(output_type) = binary_output_type(*op, &left_type, &right_type) else {
                    let decimal_constant = if op.is_comparison() {
                        decimal_comparison_literal(left, right, &left_type, &right_type)
                    } else {
                        None
                    };
                    if decimal_constant.is_none()
                        && let Some(Err(refusal)) =
                            decimal_operator_type(*op, &left_type, &right_type)
                    {
                        return Err(Report::new(refusal.into_compile_error(
                            *op,
                            &left_type,
                            &right_type,
                            expr.span,
                        )));
                    }
                    let (code, message) = if let Some(decimal) = decimal_constant {
                        (
                            CompileErrorCode::TypeMismatch,
                            format!(
                                "decimal comparison requires a decimal on both sides. Use \
                                 PARSE::<{decimal}>('<original digits>') for an exact decimal \
                                 constant"
                            ),
                        )
                    } else if left_type == right_type {
                        (
                            CompileErrorCode::UnsupportedBinary,
                            format!("operator {op:?} is not valid for {:?}", left_type),
                        )
                    } else if is_temporal_arithmetic(*op, &left_type, &right_type) {
                        // Some forms of this arithmetic combine a DURATION with a DATETIME, so the
                        // refusal names the pair instead of asking for matching types.
                        (
                            CompileErrorCode::UnsupportedBinary,
                            format!(
                                "operator {op:?} is not valid for {:?} and {:?}",
                                left_type, right_type
                            ),
                        )
                    } else {
                        (
                            CompileErrorCode::TypeMismatch,
                            format!(
                                "binary operator {op:?} requires matching operand types, found \
                                 {:?} and {:?}",
                                left_type, right_type
                            ),
                        )
                    };
                    return Err(Report::new(CompileError {
                        code,
                        message,
                        span: expr.span,
                    }));
                };
                Ok(output_type)
            }
            Expr::Cast {
                expr: inner,
                data_type,
                kind,
                on_failure,
            } => {
                let input_type = self.infer_expr_type_expected(inner, None)?;
                cast_descriptor(*on_failure).validate(&input_type, data_type, *kind, expr.span)?;
                if *kind == ConversionKind::Parse
                    && let Some(decimal) = DecimalType::of_arrow(data_type)
                {
                    let _prepared =
                        self.prepare_decimal_constant(inner, decimal, *on_failure, expr.span)?;
                }
                Ok(data_type.clone())
            }
            Expr::Call { function, args } => {
                if let FunctionName::LeakSensitive = function {
                    let [arg] = args.as_slice() else {
                        return Err(Report::new(CompileError {
                            code: CompileErrorCode::InvalidFunctionArity,
                            message: format!(
                                "function 'leak_sensitive' expects exactly 1 argument, found {}",
                                args.len()
                            ),
                            span: expr.span,
                        }));
                    };
                    return self.infer_expr_type_expected(arg, expected);
                }
                if let FunctionName::WindowAggregate(invocation) = function {
                    return self.injected_window_aggregate_call_type(invocation, args, expr.span);
                }
                if let FunctionName::ReadHeader | FunctionName::ReadHeaders = function {
                    return self.injected_header_call_type(function, args, expr.span);
                }
                if let FunctionName::Tag = function {
                    let reference = self.node_tag_reference(args, expr.span)?;
                    return Ok(self
                        .validate_internal_field_ref(&reference, expr.span)?
                        .data_type
                        .clone());
                }
                if let FunctionName::WriteHeader = function {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::InvalidSideEffectCall,
                        message: "write_header must be a top-level call in an INVOKE clause"
                            .to_string(),
                        span: expr.span,
                    }));
                }
                if let FunctionName::Udf(name) = function {
                    return self.udf_call_type(name, args, expr.span);
                }
                let expected_args = self.builtin_arg_expected_types(function, args, expected)?;
                let arg_types = args
                    .iter()
                    .zip(&expected_args)
                    .map(|(arg, arg_expected)| {
                        self.infer_expr_type_expected(arg, arg_expected.as_ref())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                builtin_signature(function, &arg_types, expr.span)
            }
            Expr::Case {
                operand,
                branches,
                else_result,
            } => {
                if branches.is_empty() {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::InvalidCase,
                        message: "CASE requires at least one WHEN branch".to_string(),
                        span: expr.span,
                    }));
                }
                let when_expected = match operand {
                    Some(operand) => self.simple_case_expected_type(operand, branches)?,
                    None => None,
                };
                let mut operand_type = match operand {
                    Some(operand) => {
                        self.infer_simple_case_operand(operand, when_expected.as_ref())?
                    }
                    None => None,
                };
                let result_expected =
                    self.case_result_expected_type(branches, else_result.as_deref(), expected)?;
                let mut result_type = None;
                for branch in branches {
                    if operand.is_some() {
                        if let Some(when_type) = self.infer_simple_case_operand(
                            &branch.when,
                            operand_type.as_ref().or(when_expected.as_ref()),
                        )? {
                            if let Some(expected_operand) = &operand_type
                                && expected_operand != &when_type
                            {
                                return Err(Report::new(CompileError {
                                    code: CompileErrorCode::TypeMismatch,
                                    message: format!(
                                        "simple CASE operand has type {expected_operand:?}, but \
                                         WHEN value has type {when_type:?}"
                                    ),
                                    span: branch.when.span,
                                }));
                            }
                            operand_type.get_or_insert(when_type);
                        }
                    } else {
                        let condition_type = self.infer_expr_type_expected(&branch.when, None)?;
                        if condition_type != DataType::Boolean {
                            return Err(Report::new(CompileError {
                                code: CompileErrorCode::InvalidCondition,
                                message: format!(
                                    "CASE WHEN condition must evaluate to Boolean, found \
                                     {condition_type:?}"
                                ),
                                span: branch.when.span,
                            }));
                        }
                    }
                    if !matches!(branch.result.inner, Expr::Literal(Literal::Null)) {
                        let branch_type = self.infer_expr_type_expected(
                            &branch.result,
                            result_type.as_ref().or(result_expected.as_ref()),
                        )?;
                        if let Some(expected_result) = &result_type
                            && expected_result != &branch_type
                        {
                            return Err(Report::new(CompileError {
                                code: CompileErrorCode::TypeMismatch,
                                message: format!(
                                    "CASE results must have one exact type, found \
                                     {expected_result:?} and {branch_type:?}"
                                ),
                                span: branch.result.span,
                            }));
                        }
                        result_type.get_or_insert(branch_type);
                    }
                }
                if let Some(else_result) = else_result
                    && !matches!(else_result.inner, Expr::Literal(Literal::Null))
                {
                    let else_type = self.infer_expr_type_expected(
                        else_result,
                        result_type.as_ref().or(result_expected.as_ref()),
                    )?;
                    if let Some(expected_result) = &result_type
                        && expected_result != &else_type
                    {
                        return Err(Report::new(CompileError {
                            code: CompileErrorCode::TypeMismatch,
                            message: format!(
                                "CASE results must have one exact type, found {expected_result:?} \
                                 and {else_type:?}"
                            ),
                            span: else_result.span,
                        }));
                    }
                    result_type.get_or_insert(else_type);
                }
                let result_type = result_type.ok_or_else(|| {
                    Report::new(CompileError {
                        code: CompileErrorCode::UntypedNull,
                        message: "CASE with only NULL results has no inferable type".to_string(),
                        span: expr.span,
                    })
                })?;
                if RegisterType::from_data_type(&result_type) == Some(RegisterType::Generic) {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::UnsupportedType,
                        message: format!(
                            "CASE result type {result_type:?} is not supported by conditional \
                             selection"
                        ),
                        span: expr.span,
                    }));
                }
                Ok(result_type)
            }
            Expr::Membership { operand, set } => {
                self.infer_membership_type(operand, set, expr.span)?;
                Ok(DataType::Boolean)
            }
            Expr::Between { operand, low, high } => {
                let target = self.between_expected_type(operand, low, high)?;
                let operand_type = self.infer_expr_type_expected(operand, target.as_ref())?;
                let low_type = self.infer_expr_type_expected(low, target.as_ref())?;
                let high_type = self.infer_expr_type_expected(high, target.as_ref())?;
                // Decimals compare by the numbers they hold, so the bounds may have other digits.
                let all_decimal = [&operand_type, &low_type, &high_type]
                    .into_iter()
                    .all(|data_type| DecimalType::of_arrow(data_type).is_some());
                if !all_decimal && (low_type != operand_type || high_type != operand_type) {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "BETWEEN requires the operand and both bounds to have one exact type, \
                             found {operand_type:?}, {low_type:?} and {high_type:?}"
                        ),
                        span: expr.span,
                    }));
                }
                // The range is the conjunction of `>=` and `<=`, so it accepts exactly the types
                // those comparisons order.
                if binary_output_type(BinaryOp::GtEq, &operand_type, &operand_type).is_none() {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::UnsupportedRange,
                        message: format!("BETWEEN is not valid for {operand_type:?}"),
                        span: expr.span,
                    }));
                }
                Ok(DataType::Boolean)
            }
            Expr::Json {
                document,
                extraction,
            } => {
                let document_type = self.infer_expr_type_expected(document, None)?;
                if document_type != DataType::Utf8 {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::TypeMismatch,
                        message: format!(
                            "{} document must be STRING, found {document_type:?}",
                            extraction.output.operation()
                        ),
                        span: expr.span,
                    }));
                }
                Ok(extraction.output.data_type())
            }
        }
    }

    fn leak_sensitive_arg<'a>(
        &self,
        args: &'a [SpannedExpr],
        span: Span,
    ) -> error_stack::Result<&'a SpannedExpr, CompileError> {
        let [arg] = args else {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidFunctionArity,
                message: format!(
                    "function 'leak_sensitive' expects exactly 1 argument, found {}",
                    args.len()
                ),
                span,
            }));
        };
        self.infer_expr_type(arg)?;
        Ok(arg)
    }

    fn infer_assignment_expr_type(
        &self,
        expr: &SpannedExpr,
        target_type: &DataType,
    ) -> error_stack::Result<DataType, CompileError> {
        if let Expr::Literal(Literal::Null) = expr.inner {
            return Ok(target_type.clone());
        }

        if let Expr::Call {
            function: FunctionName::Vec,
            args,
        } = &expr.inner
            && args.is_empty()
        {
            if let DataType::List(_) = target_type {
                return Ok(target_type.clone());
            }
            return Err(Report::new(CompileError {
                code: CompileErrorCode::TypeMismatch,
                message: "vec() requires a declared VEC assignment target".to_string(),
                span: expr.span,
            }));
        }

        self.infer_expr_type_expected(expr, Some(target_type))
    }

    fn expr_may_be_null(&self, expr: &SpannedExpr) -> error_stack::Result<bool, CompileError> {
        match &expr.inner {
            Expr::Literal(literal) => Ok(matches!(literal, Literal::Null)),
            Expr::FieldRef(field_ref) => {
                let binding = self.validate_field_ref(field_ref, expr.span)?;
                Ok(binding.nullable)
            }
            Expr::InternalFieldRef(field_ref) => {
                let binding = self.validate_internal_field_ref(field_ref, expr.span)?;
                Ok(binding.nullable)
            }
            Expr::Unary { expr, .. } => self.expr_may_be_null(expr),
            // A cast that reports a value it cannot convert fails that row, so its result is null
            // only where its operand is. One that yields null for such a value may be null for
            // any row.
            Expr::Cast {
                expr, on_failure, ..
            } => match on_failure {
                CastFailure::Error => self.expr_may_be_null(expr),
                CastFailure::Null => Ok(true),
            },
            Expr::Binary { op, left, right } => {
                if binary_descriptor(*op).semantics.null_propagation == NullPropagation::NeverNull {
                    return Ok(false);
                }
                Ok(self.expr_may_be_null(left)? || self.expr_may_be_null(right)?)
            }
            Expr::Membership { .. } => Ok(false),
            Expr::Between { operand, low, high } => Ok(self.expr_may_be_null(operand)?
                || self.expr_may_be_null(low)?
                || self.expr_may_be_null(high)?),
            // A path that finds nothing or JSON null reads as null, whatever the document.
            Expr::Json {
                document,
                extraction,
            } => match extraction.output {
                JsonOutput::Value { .. } => Ok(true),
                JsonOutput::Exists => self.expr_may_be_null(document),
            },
            Expr::Call { function, args } => {
                if let FunctionName::LeakSensitive = function {
                    let arg = self.leak_sensitive_arg(args, expr.span)?;
                    return self.expr_may_be_null(arg);
                }
                if let FunctionName::IsNull
                | FunctionName::Now
                | FunctionName::UuidV4
                | FunctionName::UuidV7
                | FunctionName::ReadHeaders = function
                {
                    return Ok(false);
                }
                if let FunctionName::ReadHeader | FunctionName::Tag = function {
                    return Ok(true);
                }
                // A URL can lack each of these components, whatever its arguments hold.
                if let FunctionName::UrlHost
                | FunctionName::UrlPort
                | FunctionName::UrlQuery
                | FunctionName::UrlFragment
                | FunctionName::UrlQueryValue = function
                {
                    return Ok(true);
                }
                if let FunctionName::WindowAggregate(invocation) = function {
                    // An aggregate is null when no retained row contributed to it, and a row
                    // contributes only when every argument it reads is present. A window that
                    // emits retains a row, so present arguments always contribute, except that
                    // sample statistics need two rows and a correlation needs variation.
                    let window_function = invocation.function;
                    if let WindowAggregateFunction::ApproxCountDistinct
                    | WindowAggregateFunction::ApproxTopK
                    | WindowAggregateFunction::CollectArray
                    | WindowAggregateFunction::CollectVec
                    | WindowAggregateFunction::Count
                    | WindowAggregateFunction::CountIf = window_function
                    {
                        return Ok(false);
                    }
                    if let WindowAggregateFunction::Corr
                    | WindowAggregateFunction::CovarSamp
                    | WindowAggregateFunction::StddevSamp
                    | WindowAggregateFunction::VarSamp = window_function
                    {
                        return Ok(true);
                    }
                    let row_arguments = if window_function.reads_argument_pair() {
                        2
                    } else {
                        1
                    };
                    for argument in args.iter().take(row_arguments) {
                        if self.expr_may_be_null(argument)? {
                            return Ok(true);
                        }
                    }
                    return Ok(false);
                }
                if let FunctionName::NullIf = function {
                    return Ok(true);
                }
                if let FunctionName::First
                | FunctionName::Last
                | FunctionName::Nth
                | FunctionName::Total(_)
                | FunctionName::Min
                | FunctionName::Max
                | FunctionName::ListStatistic(_) = function
                {
                    return Ok(true);
                }
                // `greatest` and `least` skip null arguments like `coalesce` does, so one required
                // argument makes the result required.
                if let FunctionName::Coalesce | FunctionName::Greatest | FunctionName::Least =
                    function
                {
                    let mut all_nullable = true;
                    for arg in args {
                        all_nullable &= self.expr_may_be_null(arg)?;
                    }
                    return Ok(all_nullable);
                }
                if let FunctionName::Udf(name) = function {
                    let signature = self.udf_signatures.get(name).ok_or_else(|| {
                        Report::new(CompileError {
                            code: CompileErrorCode::UnknownFunction,
                            message: format!("unknown function '{name}' with arity {}", args.len()),
                            span: expr.span,
                        })
                    })?;
                    if signature.return_optional {
                        return Ok(true);
                    }
                    for (argument, parameter) in args.iter().zip(&signature.arguments) {
                        if !parameter.optional && self.expr_may_be_null(argument)? {
                            return Ok(true);
                        }
                    }
                    return Ok(false);
                }
                for arg in args {
                    if self.expr_may_be_null(arg)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::Case {
                branches,
                else_result,
                ..
            } => {
                if else_result.is_none() {
                    return Ok(true);
                }
                for branch in branches {
                    if self.expr_may_be_null(&branch.result)? {
                        return Ok(true);
                    }
                }
                self.expr_may_be_null(
                    else_result
                        .as_ref()
                        .verified("the branch above returned for the absent case"),
                )
            }
        }
    }

    fn expr_is_sensitive(&self, expr: &SpannedExpr) -> error_stack::Result<bool, CompileError> {
        match &expr.inner {
            Expr::Literal(_) => Ok(false),
            Expr::FieldRef(field_ref) => {
                let binding = self.validate_field_ref(field_ref, expr.span)?;
                Ok(binding.sensitive)
            }
            Expr::InternalFieldRef(field_ref) => {
                let binding = self.validate_internal_field_ref(field_ref, expr.span)?;
                Ok(binding.sensitive)
            }
            Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => self.expr_is_sensitive(expr),
            Expr::Binary { left, right, .. } => {
                Ok(self.expr_is_sensitive(left)? || self.expr_is_sensitive(right)?)
            }
            Expr::Call { function, args } => {
                if let FunctionName::LeakSensitive = function {
                    self.leak_sensitive_arg(args, expr.span)?;
                    return Ok(false);
                }
                for arg in args {
                    if self.expr_is_sensitive(arg)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::Case {
                operand,
                branches,
                else_result,
            } => {
                if let Some(operand) = operand
                    && self.expr_is_sensitive(operand)?
                {
                    return Ok(true);
                }
                for branch in branches {
                    if self.expr_is_sensitive(&branch.when)?
                        || self.expr_is_sensitive(&branch.result)?
                    {
                        return Ok(true);
                    }
                }
                if let Some(else_result) = else_result
                    && self.expr_is_sensitive(else_result)?
                {
                    return Ok(true);
                }
                Ok(false)
            }
            Expr::Membership { operand, set } => {
                if self.expr_is_sensitive(operand)? {
                    return Ok(true);
                }
                for element in set {
                    if self.expr_is_sensitive(element)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::Between { operand, low, high } => Ok(self.expr_is_sensitive(operand)?
                || self.expr_is_sensitive(low)?
                || self.expr_is_sensitive(high)?),
            Expr::Json { document, .. } => self.expr_is_sensitive(document),
        }
    }

    /// What a conversion error shows of `expr`'s value: its value is shown only when every field it
    /// reads discloses its own, or when it leaks its value explicitly.
    fn expr_disclosure(&self, expr: &SpannedExpr) -> error_stack::Result<Disclosure, CompileError> {
        match &expr.inner {
            Expr::Literal(_) => Ok(Disclosure::Shown),
            Expr::FieldRef(field_ref) => {
                let binding = self.validate_field_ref(field_ref, expr.span)?;
                Ok(binding.disclosure)
            }
            Expr::InternalFieldRef(field_ref) => {
                let binding = self.validate_internal_field_ref(field_ref, expr.span)?;
                Ok(binding.disclosure)
            }
            Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => self.expr_disclosure(expr),
            Expr::Binary { left, right, .. } => Ok(self
                .expr_disclosure(left)?
                .and(self.expr_disclosure(right)?)),
            Expr::Call { function, args } => {
                if let FunctionName::LeakSensitive = function {
                    self.leak_sensitive_arg(args, expr.span)?;
                    return Ok(Disclosure::Shown);
                }
                self.exprs_disclosure(args)
            }
            Expr::Case {
                operand,
                branches,
                else_result,
            } => {
                let mut disclosure = Disclosure::Shown;
                if let Some(operand) = operand {
                    disclosure = disclosure.and(self.expr_disclosure(operand)?);
                }
                for branch in branches {
                    disclosure = disclosure
                        .and(self.expr_disclosure(&branch.when)?)
                        .and(self.expr_disclosure(&branch.result)?);
                }
                if let Some(else_result) = else_result {
                    disclosure = disclosure.and(self.expr_disclosure(else_result)?);
                }
                Ok(disclosure)
            }
            Expr::Membership { operand, set } => Ok(self
                .expr_disclosure(operand)?
                .and(self.exprs_disclosure(set)?)),
            Expr::Between { operand, low, high } => Ok(self
                .expr_disclosure(operand)?
                .and(self.expr_disclosure(low)?)
                .and(self.expr_disclosure(high)?)),
            Expr::Json { document, .. } => self.expr_disclosure(document),
        }
    }

    /// What a conversion error shows of a value computed from every expression of `exprs`.
    fn exprs_disclosure(
        &self,
        exprs: &[SpannedExpr],
    ) -> error_stack::Result<Disclosure, CompileError> {
        let mut disclosure = Disclosure::Shown;
        for expr in exprs {
            disclosure = disclosure.and(self.expr_disclosure(expr)?);
        }
        Ok(disclosure)
    }

    fn validate_assignment_expr(
        &self,
        field_name: &str,
        expr: &SpannedExpr,
        target_type: &DataType,
        target_nullable: bool,
        target_sensitive: bool,
        allow_sensitive_output: bool,
    ) -> error_stack::Result<(), CompileError> {
        let expr_type = self.infer_assignment_expr_type(expr, target_type)?;
        if &expr_type != target_type {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::TypeMismatch,
                message: format!(
                    "SET field '{field_name}' has expression type {expr_type:?}, expected \
                     declared output type {target_type:?}"
                ),
                span: expr.span,
            }));
        }
        if !target_nullable && self.expr_may_be_null(expr)? {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::NullForRequiredField,
                message: format!(
                    "SET field '{field_name}' may be null but the output field is required"
                ),
                span: expr.span,
            }));
        }
        if !target_sensitive && !allow_sensitive_output && self.expr_is_sensitive(expr)? {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::SensitiveLeak,
                message: format!(
                    "SET field '{field_name}' would store sensitive data in a non-sensitive \
                     output field; use leak_sensitive(...) to explicitly remove sensitivity"
                ),
                span: expr.span,
            }));
        }
        Ok(())
    }

    fn compile_expr(
        &mut self,
        expr: &SpannedExpr,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        self.compile_expr_expected(expr, None)
    }

    fn compile_expr_expected(
        &mut self,
        expr: &SpannedExpr,
        expected: Option<&DataType>,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        if let Some(literal) = NumericLiteralKind::of_expr(expr) {
            let value = literal.resolve(expected, expr.span)?;
            let ty = value.register_type();
            let cache_key = CachedExpr {
                generation: self.expr_cache_generation,
                expr: ExprKey::from_expr(expr),
                expected: Some(ty.data_type()),
            };
            if let Some(reg) = self.expr_cache.get(&cache_key) {
                return Ok(*reg);
            }
            let dst = self.alloc_temp(ty);
            self.emit(InstructionKind::Literal { dst, value }, expr.span);
            self.expr_cache.insert(cache_key, dst);
            return Ok(dst);
        }
        if let Expr::Call {
            function: FunctionName::Udf(name),
            args,
        } = &expr.inner
        {
            let signature = self.udf_signatures.get(name).ok_or_else(|| {
                Report::new(CompileError {
                    code: CompileErrorCode::UnknownFunction,
                    message: format!("unknown function '{name}'"),
                    span: expr.span,
                })
            })?;
            if !signature.volatile
                && !args.iter().any(|argument| {
                    expression_contains_volatile_udf(argument, &self.udf_signatures)
                })
            {
                let cache_key = CachedExpr {
                    generation: self.expr_cache_generation,
                    expr: ExprKey::from_expr(expr),
                    expected: expected.cloned(),
                };
                if let Some(reg) = self.expr_cache.get(&cache_key) {
                    return Ok(*reg);
                }
                let reg = self.compile_expr_uncached_expected(expr, expected)?;
                if self.register_is_reusable(expr) {
                    self.expr_cache.insert(cache_key, reg);
                }
                return Ok(reg);
            }
            return self.compile_expr_uncached_expected(expr, expected);
        }
        if let Some(semantics) = expr_semantics(expr) {
            let cache_key = if semantics.supports_common_subexpression_elimination() {
                Some(CachedExpr {
                    generation: self.expr_cache_generation,
                    expr: ExprKey::from_expr(expr),
                    expected: expected.cloned(),
                })
            } else {
                None
            };

            if let Some(cache_key) = cache_key.as_ref()
                && let Some(reg) = self.expr_cache.get(cache_key)
            {
                return Ok(*reg);
            }

            let narrows_unconstrained_numeric = expected
                .is_some_and(|data_type| !matches!(data_type, DataType::Int64 | DataType::Float64))
                && unconstrained_numeric(expr).is_some();
            if semantics.supports_constant_folding()
                && !narrows_unconstrained_numeric
                && let Some(value) = fold_constant_expr(expr)?
                && let FoldedValue::NonNull(_) = value
            {
                let reg = self.emit_folded_value(value, expr.span);
                if let Some(cache_key) = cache_key {
                    self.expr_cache.insert(cache_key, reg);
                }
                return Ok(reg);
            }

            let reg = self.compile_expr_uncached_expected(expr, expected)?;
            if let Some(cache_key) = cache_key
                && self.register_is_reusable(expr)
            {
                self.expr_cache.insert(cache_key, reg);
            }
            return Ok(reg);
        }

        self.compile_expr_uncached_expected(expr, expected)
    }

    fn compile_assignment_expr(
        &mut self,
        expr: &SpannedExpr,
        target_type: &DataType,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        if let Expr::Literal(Literal::Null) = expr.inner {
            let ty = Self::register_type_for_data_type(target_type, expr.span, "NULL target")?;
            let dst = self.alloc_temp(ty);
            self.emit(
                InstructionKind::NullLiteral {
                    dst,
                    data_type: target_type.clone(),
                },
                expr.span,
            );
            return Ok(dst);
        }

        if let Expr::Call {
            function: FunctionName::Vec,
            args,
        } = &expr.inner
            && args.is_empty()
            && let DataType::List(_) = target_type
        {
            let dst = self.alloc_temp(RegisterType::Generic);
            self.emit(
                InstructionKind::Builtin {
                    dst,
                    lowering: BuiltinLowering::EmptyVec(target_type.clone()),
                    inputs: Vec::new(),
                },
                expr.span,
            );
            return Ok(dst);
        }

        self.compile_expr_expected(expr, Some(target_type))
    }

    fn compile_binary_operand(
        &mut self,
        operand: &SpannedExpr,
        expected: Option<&DataType>,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        if let Expr::Literal(Literal::Null) = operand.inner {
            let data_type = expected.verified("binary NULL comparison resolved peer type");
            return self.compile_assignment_expr(operand, data_type);
        }
        self.compile_expr_expected(operand, expected)
    }

    fn compile_expr_uncached_expected(
        &mut self,
        expr: &SpannedExpr,
        expected: Option<&DataType>,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        if let Some(literal) = NumericLiteralKind::of_expr(expr) {
            let value = literal.resolve(expected, expr.span)?;
            let dst = self.alloc_temp(value.register_type());
            self.emit(InstructionKind::Literal { dst, value }, expr.span);
            return Ok(dst);
        }
        match &expr.inner {
            Expr::Literal(literal) => {
                let (ty, value) = match literal {
                    Literal::Int64(_) | Literal::Float64(_) => {
                        unreachable!("numeric literals were compiled above")
                    }
                    Literal::Bool(value) => (RegisterType::Boolean, ScalarValue::Boolean(*value)),
                    Literal::String(value) => {
                        (RegisterType::Utf8, ScalarValue::Utf8(value.clone()))
                    }
                    Literal::Duration(value) => {
                        (RegisterType::Duration, ScalarValue::Duration(*value))
                    }
                    Literal::Null => {
                        return Err(Report::new(CompileError {
                            code: CompileErrorCode::UntypedNull,
                            message: "NULL requires a declared optional assignment target"
                                .to_string(),
                            span: expr.span,
                        }));
                    }
                };
                let dst = self.alloc_temp(ty);
                self.emit(InstructionKind::Literal { dst, value }, expr.span);
                Ok(dst)
            }
            Expr::FieldRef(field_ref) => {
                let binding = self.validate_field_ref(field_ref, expr.span)?.clone();
                match binding.value {
                    ColumnValue::Initialized(reg) => Ok(reg),
                    ColumnValue::Uninitialized => self.materialize_uninitialized_field(
                        BoundFieldRef::User(field_ref.clone()),
                        binding,
                        expr.span,
                    ),
                    ColumnValue::Unsupported => Err(Report::new(CompileError {
                        code: CompileErrorCode::UnsupportedIdentifier,
                        message: format!(
                            "input column '{}.{}' has unsupported type {:?}",
                            field_ref.relay, field_ref.field, binding.data_type
                        ),
                        span: expr.span,
                    })),
                }
            }
            Expr::InternalFieldRef(field_ref) => {
                let binding = self
                    .validate_internal_field_ref(field_ref, expr.span)?
                    .clone();
                match binding.value {
                    ColumnValue::Initialized(reg) => Ok(reg),
                    ColumnValue::Uninitialized => self.materialize_uninitialized_field(
                        BoundFieldRef::Internal(field_ref.clone()),
                        binding,
                        expr.span,
                    ),
                    ColumnValue::Unsupported => Err(Report::new(CompileError {
                        code: CompileErrorCode::UnsupportedIdentifier,
                        message: format!(
                            "input column '{}.{}' has unsupported type {:?}",
                            CompileNamespace::Internal(field_ref.namespace).label(),
                            field_ref.field,
                            binding.data_type
                        ),
                        span: expr.span,
                    })),
                }
            }
            Expr::Unary { op, expr: inner } => {
                let inner_expected = match op {
                    UnaryOp::Neg => expected,
                    UnaryOp::Not => None,
                };
                let input = self.compile_expr_expected(inner, inner_expected)?;
                let dst = match op {
                    UnaryOp::Neg => self.alloc_temp(input.ty),
                    UnaryOp::Not => self.alloc_temp(RegisterType::Boolean),
                };
                self.emit(
                    InstructionKind::Unary {
                        dst,
                        input,
                        op: *op,
                    },
                    expr.span,
                );
                Ok(dst)
            }
            Expr::Binary { op, left, right } => {
                let output_type =
                    RegisterType::from_data_type(&self.infer_expr_type_expected(expr, expected)?)
                        .verified(
                            "type inference above rejected every data type that has no register \
                             type",
                        );
                if let Some(equality) = op.equality()
                    && let Expr::Literal(Literal::Null) = left.inner
                    && let Expr::Literal(Literal::Null) = right.inner
                {
                    let value = FoldedValue::NonNull(ScalarValue::Boolean(equality.answer(true)));
                    return Ok(self.emit_folded_value(value, expr.span));
                }
                let (left_expected, right_expected) =
                    self.binary_operand_expected_types(*op, left, right, expected)?;
                let left_reg = self.compile_binary_operand(left, left_expected.as_ref())?;
                let right_reg = self.compile_binary_operand(right, right_expected.as_ref())?;
                let dst = self.alloc_temp(output_type);
                self.emit(
                    InstructionKind::Binary {
                        dst,
                        left: left_reg,
                        right: right_reg,
                        op: *op,
                    },
                    expr.span,
                );
                Ok(dst)
            }
            Expr::Cast {
                expr: inner,
                data_type,
                kind,
                on_failure,
            } => {
                let input_type = self.infer_expr_type_expected(inner, None)?;
                let target = CastTarget::between(&input_type, data_type, *kind).verified(
                    "type inference above accepted only conversions this pair of types takes",
                );
                if *kind == ConversionKind::Parse
                    && let CastTarget::Scalar(RegisterType::Decimal(decimal)) = &target
                    && let Some(prepared) =
                        self.prepare_decimal_constant(inner, *decimal, *on_failure, expr.span)?
                {
                    return Ok(self.emit_folded_value(prepared, expr.span));
                }
                let input = self.compile_expr_expected(inner, None)?;
                let disclosure = self.expr_disclosure(inner)?;
                let dst = self.alloc_temp(target.register_type());
                self.emit(
                    InstructionKind::Cast {
                        dst,
                        input,
                        target,
                        on_failure: *on_failure,
                        disclosure,
                    },
                    expr.span,
                );
                Ok(dst)
            }
            Expr::Call { function, args } => {
                if let FunctionName::LeakSensitive = function {
                    let [arg] = args.as_slice() else {
                        return Err(Report::new(CompileError {
                            code: CompileErrorCode::InvalidFunctionArity,
                            message: format!(
                                "function 'leak_sensitive' expects exactly 1 argument, found {}",
                                args.len()
                            ),
                            span: expr.span,
                        }));
                    };
                    return self.compile_expr_expected(arg, expected);
                }
                if let FunctionName::Tag = function {
                    let reference = self.node_tag_reference(args, expr.span)?;
                    return self.compile_expr(&SpannedNode {
                        inner: Expr::InternalFieldRef(reference),
                        span: expr.span,
                    });
                }
                if let FunctionName::ReadHeader | FunctionName::ReadHeaders = function {
                    let output_type = self.injected_header_call_type(function, args, expr.span)?;
                    let inputs = args
                        .iter()
                        .map(|arg| self.compile_expr(arg))
                        .collect::<Result<Vec<_>, _>>()?;
                    let dst = self.alloc_temp(RegisterType::from_data_type(&output_type).verified(
                        "type inference above rejected every data type that has no register type",
                    ));
                    self.emit(
                        InstructionKind::Inject {
                            dst,
                            function: function.clone(),
                            inputs,
                            output_type,
                        },
                        expr.span,
                    );
                    return Ok(dst);
                }
                if let FunctionName::WindowAggregate(invocation) = function {
                    let output_type =
                        self.injected_window_aggregate_call_type(invocation, args, expr.span)?;
                    let dst = self.alloc_temp(RegisterType::from_data_type(&output_type).verified(
                        "type inference above rejected every data type that has no register type",
                    ));
                    self.emit(
                        InstructionKind::Inject {
                            dst,
                            function: function.clone(),
                            inputs: Vec::new(),
                            output_type,
                        },
                        expr.span,
                    );
                    return Ok(dst);
                }
                if let FunctionName::Udf(name) = function {
                    let output_type = self.udf_call_type(name, args, expr.span)?;
                    let parameter_types = self
                        .udf_signatures
                        .get(name)
                        .verified("udf_call_type verified this UDF signature")
                        .arguments
                        .iter()
                        .map(|parameter| parameter.data_type.clone())
                        .collect::<Vec<_>>();
                    let inputs = args
                        .iter()
                        .zip(&parameter_types)
                        .map(|(argument, parameter_type)| {
                            self.compile_expr_expected(argument, Some(parameter_type))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let dst = self.alloc_temp(RegisterType::from_data_type(&output_type).verified(
                        "type inference above rejected every data type that has no register type",
                    ));
                    self.emit(
                        InstructionKind::Inject {
                            dst,
                            function: function.clone(),
                            inputs,
                            output_type,
                        },
                        expr.span,
                    );
                    return Ok(dst);
                }
                let builtin = self.compile_builtin_call(function, args, expected, expr.span)?;
                let dst = self.alloc_temp(builtin.output_type());
                self.emit(builtin.into_instruction(dst), expr.span);
                Ok(dst)
            }
            Expr::Case {
                operand,
                branches,
                else_result,
            } => {
                let result_type = self.infer_expr_type_expected(expr, expected)?;
                self.compile_case(
                    operand.as_deref(),
                    branches,
                    else_result.as_deref(),
                    &result_type,
                    expr.span,
                )
            }
            // The set's elements are constants, evaluated here once for the program, so a batch
            // computes only the operand and tests it against the prepared set.
            Expr::Membership { operand, set } => {
                let data_type = self.infer_membership_type(operand, set, expr.span)?;
                let mut elements = Vec::with_capacity(set.len());
                let mut includes_null = false;
                for (index, element) in set.iter().enumerate() {
                    let value = evaluate_set_element(self, element, data_type.as_ref())
                        .map_err(|defect| defect.into_compile_error(index, element.span))?;
                    match value {
                        Some(value) => elements.push(value),
                        None => includes_null = true,
                    }
                }
                if let Expr::Literal(Literal::Null) = operand.inner {
                    let value = FoldedValue::NonNull(ScalarValue::Boolean(includes_null));
                    return Ok(self.emit_folded_value(value, expr.span));
                }
                let data_type = data_type.verified("a typed IN operand determined the set type");
                let operand_type = RegisterType::from_data_type(&data_type)
                    .verified("type inference above accepted only supported scalar types");
                let prepared = MembershipSet::prepare(operand_type, &elements, includes_null)
                    .verified(
                        "type inference checked every member, and only present values enter the \
                         lookup",
                    );
                let input = self.compile_expr_expected(operand, Some(&data_type))?;
                let dst = self.alloc_temp(RegisterType::Boolean);
                self.emit(
                    InstructionKind::Builtin {
                        dst,
                        lowering: BuiltinLowering::Membership(prepared),
                        inputs: vec![input],
                    },
                    expr.span,
                );
                Ok(dst)
            }
            // The operand is computed once and compared with each bound, so a failure while
            // computing it is reported once, as it is for the operand of any other comparison.
            Expr::Between { operand, low, high } => {
                self.infer_expr_type_expected(expr, None)?;
                let target = self.between_expected_type(operand, low, high)?;
                let operand = self.compile_expr_expected(operand, target.as_ref())?;
                let low = self.compile_expr_expected(low, target.as_ref())?;
                let high = self.compile_expr_expected(high, target.as_ref())?;
                let at_least_low =
                    self.emit_boolean_binary(BinaryOp::GtEq, operand, low, expr.span);
                let at_most_high =
                    self.emit_boolean_binary(BinaryOp::LtEq, operand, high, expr.span);
                Ok(self.emit_boolean_binary(BinaryOp::And, at_least_low, at_most_high, expr.span))
            }
            Expr::Json {
                document,
                extraction,
            } => {
                let output_type = self.infer_expr_type(expr)?;
                let answer_type =
                    Self::register_type_for_data_type(&output_type, expr.span, "JSON extraction")?;
                let document = self.compile_expr(document)?;
                Ok(self.compile_json_extraction(document, extraction, answer_type, expr.span))
            }
        }
    }

    /// Answers `extraction` from the scan of `document` under the current selection, emitting
    /// that scan when this is the first extraction from those documents, and joining it
    /// otherwise. An extraction one operation repeats is answered once; the same extraction in
    /// another operation is answered again so that its failures are reported against it.
    fn compile_json_extraction(
        &mut self,
        document: RegisterRef,
        extraction: &JsonExtraction,
        answer_type: RegisterType,
        span: Span,
    ) -> RegisterRef {
        let key = JsonScanKey {
            document,
            selection: self.current_selection,
        };
        let site = match self.json_scans.get(&key) {
            Some(site) => *site,
            None => {
                let answers = self.alloc_temp(RegisterType::Generic);
                self.emit(
                    InstructionKind::JsonScan {
                        dst: answers,
                        input: document,
                        outputs: Vec::new(),
                    },
                    span,
                );
                let instruction = self
                    .instructions
                    .len()
                    .checked_sub(1)
                    .verified("the scan was pushed onto the instructions just above");
                let site = JsonScanSite {
                    instruction,
                    answers,
                };
                self.json_scans.insert(key, site);
                site
            }
        };
        let instruction = self
            .instructions
            .get_mut(site.instruction)
            .verified("a scan site records the index of an instruction it emitted");
        let outputs = instruction
            .kind
            .json_scan_outputs_mut()
            .verified("the instruction a scan site records is the scan it emitted");
        let mut answered = None;
        for (index, output) in outputs.iter().enumerate() {
            if output.extraction == *extraction && output.span == span {
                answered = Some(index);
                break;
            }
        }
        let index = match answered {
            Some(index) => index,
            None => {
                outputs.push(JsonScanOutput {
                    extraction: extraction.clone(),
                    span,
                });
                outputs.len() - 1
            }
        };
        let dst = self.alloc_temp(answer_type);
        self.emit(
            InstructionKind::JsonField {
                dst,
                input: site.answers,
                index,
            },
            span,
        );
        dst
    }

    fn compile_case(
        &mut self,
        operand: Option<&SpannedExpr>,
        branches: &[CaseArm],
        else_result: Option<&SpannedExpr>,
        result_type: &DataType,
        span: Span,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        let outer_selection = self.current_selection;
        let folded_operand = match operand {
            Some(operand) => fold_comparison_operand(operand)?,
            None => None,
        };
        let mut row_dependent = Vec::with_capacity(branches.len());
        let mut otherwise_result = else_result;

        // Scan the written branches, dropping the ones that can never match and stopping at the
        // first one that always matches, whose result then answers every row.
        for branch in branches {
            // A simple CASE compares each WHEN value against the operand, while a searched CASE
            // reads each WHEN as a Boolean condition. The written operand decides which form this
            // is, because a folded operand of `None` only says the operand is not a constant.
            let selection = if operand.is_some() {
                match &folded_operand {
                    Some(folded_operand) => {
                        let folded_when = fold_comparison_operand(&branch.when)?;
                        NodeParametrization::for_simple_branch(folded_operand, folded_when)
                    }
                    // A non-constant operand decides nothing, so no WHEN value is folded.
                    None => NodeParametrization::RowDependent,
                }
            } else {
                // Written Boolean and NULL literals are selected directly. Folding them here
                // would do work the branch decision does not inspect.
                let folded_when = match &branch.when.inner {
                    Expr::Literal(Literal::Bool(_) | Literal::Null) => None,
                    _ => fold_constant_expr(&branch.when)?,
                };
                NodeParametrization::for_searched_branch(&branch.when, folded_when)
            };

            match selection {
                NodeParametrization::NeverTaken => {}
                NodeParametrization::AlwaysTaken => {
                    otherwise_result = Some(&branch.result);
                    break;
                }
                NodeParametrization::RowDependent => row_dependent.push(branch),
            }
        }

        if row_dependent.is_empty() {
            return self.compile_case_result(otherwise_result, result_type, outer_selection, span);
        }

        let subject = match operand {
            Some(operand) => {
                let when_expected = self.simple_case_expected_type(operand, branches)?;
                let data_type = match self
                    .infer_comparison_operand(operand, when_expected.as_ref())?
                {
                    Some(data_type) => data_type,
                    None => {
                        let typed_match = row_dependent
                            .iter()
                            .find(|branch| {
                                !matches!(branch.when.inner, Expr::Literal(Literal::Null))
                            })
                            .verified(
                                "a literal null subject folded every literal null comparison",
                            );
                        self.infer_expr_type_expected(&typed_match.when, when_expected.as_ref())?
                    }
                };
                let register = self.compile_assignment_expr(operand, &data_type)?;
                Some((register, data_type))
            }
            None => None,
        };
        let mut matched: Option<RegisterRef> = None;
        let mut select_arms = Vec::with_capacity(row_dependent.len());

        for branch in row_dependent {
            // Rows an earlier branch already answered must not observe this branch at all, so both
            // the condition and the result compile under a mask narrowed to the rows still open.
            let unmatched = matched.map(|matched| self.emit_boolean_not(matched, span));
            let condition_selection = match unmatched {
                Some(unmatched) => Some(self.narrow_selection(outer_selection, unmatched, span)),
                None => outer_selection,
            };
            let condition = self.with_selection(condition_selection, |compiler| {
                let Some((operand, data_type)) = &subject else {
                    return compiler.compile_expr(&branch.when);
                };
                let when = compiler.compile_assignment_expr(&branch.when, data_type)?;
                let compared =
                    compiler.emit_boolean_binary(BinaryOp::Eq, *operand, when, branch.when.span);
                Ok(compared)
            })?;
            // `Select` applies its arms in reverse, so each arm carries the branch's own match and
            // first-match order is resolved there rather than in the arm mask.
            let branch_match = self.normalize_condition(condition, branch.when.span);
            let first_match = match unmatched {
                Some(unmatched) => {
                    self.emit_boolean_binary(BinaryOp::And, unmatched, branch_match, span)
                }
                None => branch_match,
            };
            let selected = self.narrow_selection(outer_selection, first_match, span);
            let value = self.compile_case_result(
                Some(&branch.result),
                result_type,
                Some(selected),
                branch.result.span,
            )?;
            select_arms.push(SelectArm {
                mask: branch_match,
                value,
            });
            matched = match matched {
                Some(previous) => {
                    Some(self.emit_boolean_binary(BinaryOp::Or, previous, branch_match, span))
                }
                None => Some(branch_match),
            };
        }

        let else_selection = match matched {
            Some(matched) => {
                let unmatched = self.emit_boolean_not(matched, span);
                Some(self.narrow_selection(outer_selection, unmatched, span))
            }
            None => outer_selection,
        };
        let otherwise =
            self.compile_case_result(otherwise_result, result_type, else_selection, span)?;
        let output_type = Self::register_type_for_data_type(result_type, span, "CASE result")?;
        let dst = self.alloc_temp(output_type);
        self.emit(
            InstructionKind::Select {
                dst,
                arms: select_arms,
                otherwise,
            },
            span,
        );
        Ok(dst)
    }

    fn compile_case_result(
        &mut self,
        result: Option<&SpannedExpr>,
        result_type: &DataType,
        selection: Option<RegisterRef>,
        span: Span,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        self.with_selection(selection, |compiler| {
            if let Some(result) = result
                && !matches!(result.inner, Expr::Literal(Literal::Null))
            {
                return compiler.compile_expr_expected(result, Some(result_type));
            }

            // An omitted ELSE and a written NULL both produce the same typed null.
            let ty = Self::register_type_for_data_type(result_type, span, "CASE NULL result")?;
            let dst = compiler.alloc_temp(ty);
            compiler.emit(
                InstructionKind::NullLiteral {
                    dst,
                    data_type: result_type.clone(),
                },
                span,
            );
            Ok(dst)
        })
    }

    fn read_decimal_constant(&self, decimal: DecimalType, text: &str) -> DecimalRead {
        let mut cached = self.decimal_constants.borrow_mut();
        let by_text = cached.entry(decimal).or_default();
        if let Some(answer) = by_text.get(text) {
            return *answer;
        }
        *by_text
            .entry(text.into())
            .or_insert_with(|| conversion::read_decimal(text, decimal.digits()))
    }

    fn prepare_decimal_constant(
        &self,
        operand: &SpannedExpr,
        decimal: DecimalType,
        on_failure: CastFailure,
        span: Span,
    ) -> error_stack::Result<Option<FoldedValue>, CompileError> {
        let Some(FoldedValue::NonNull(ScalarValue::Utf8(text))) = fold_constant_expr(operand)?
        else {
            return Ok(None);
        };
        match self.read_decimal_constant(decimal, &text) {
            Ok(value) => Ok(Some(FoldedValue::NonNull(ScalarValue::Decimal(Box::new(
                value,
            ))))),
            Err(_) if on_failure == CastFailure::Null => {
                Ok(Some(FoldedValue::Null(RegisterType::Decimal(decimal))))
            }
            Err(refusal) => {
                let disclosure = self.expr_disclosure(operand)?;
                let failure = ConversionFailure::decimal_text(&text, decimal, refusal, disclosure);
                Err(Report::new(CompileError {
                    code: CompileErrorCode::InvalidArgument,
                    message: failure.to_string(),
                    span,
                }))
            }
        }
    }

    fn emit_folded_value(&mut self, value: FoldedValue, span: Span) -> RegisterRef {
        match value {
            FoldedValue::NonNull(value) => {
                let ty = value.register_type();
                let dst = self.alloc_temp(ty);
                self.emit(InstructionKind::Literal { dst, value }, span);
                dst
            }
            FoldedValue::Null(ty) => {
                let dst = self.alloc_temp(ty);
                self.emit(
                    InstructionKind::NullLiteral {
                        dst,
                        data_type: ty.data_type(),
                    },
                    span,
                );
                dst
            }
        }
    }

    fn compile_builtin_call(
        &mut self,
        function: &FunctionName,
        args: &[SpannedExpr],
        expected: Option<&DataType>,
        span: Span,
    ) -> error_stack::Result<BuiltinPlan, CompileError> {
        let Some(mut descriptor) = builtin_descriptor(function) else {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::UnknownFunction,
                message: format!(
                    "unknown function '{}' with arity {}",
                    function.as_str(),
                    args.len()
                ),
                span,
            }));
        };
        let expected_args = self.builtin_arg_expected_types(function, args, expected)?;
        let arg_types = args
            .iter()
            .zip(&expected_args)
            .map(|(arg, arg_expected)| self.infer_expr_type_expected(arg, arg_expected.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;
        let output_type = builtin_signature(function, &arg_types, span)?;
        let output_type = RegisterType::from_data_type(&output_type)
            .verified("type inference above rejected every data type that has no register type");
        if let BuiltinLowering::ContainsAny(ContainsAnyCall::Dynamic { .. }) =
            &mut descriptor.lowering
        {
            descriptor.lowering = BuiltinLowering::ContainsAny(ContainsAnyCall::Dynamic {
                capacity: self.settings.pattern_sets_per_batch(),
            });
        }
        if let BuiltinLowering::Regexp(call) = descriptor.lowering {
            return self.compile_regexp_call(call.function, args, output_type);
        }
        if let BuiltinLowering::ContainsAny(_) = descriptor.lowering
            && let [text, set] = args
            && let Expr::Call {
                function: FunctionName::Vec | FunctionName::Array,
                args: elements,
            } = &set.inner
        {
            let mut patterns = Vec::with_capacity(elements.len());
            let mut all_constant = true;
            for element in elements {
                match fold_constant_expr(element)? {
                    Some(FoldedValue::NonNull(ScalarValue::Utf8(pattern))) => {
                        patterns.push(pattern);
                    }
                    _ => {
                        all_constant = false;
                        break;
                    }
                }
            }
            if all_constant {
                return Ok(BuiltinPlan {
                    lowering: BuiltinLowering::ContainsAny(ContainsAnyCall::constant(patterns)),
                    inputs: vec![self.compile_expr(text)?],
                    output_type,
                });
            }
        }
        // A network that folds to a constant is parsed here, once for the program, and the call
        // reads only its address. A constant that is no network rejects the program.
        if let BuiltinLowering::IpInNetwork(_) = descriptor.lowering
            && let [address, network] = args
            && let Some(FoldedValue::NonNull(ScalarValue::Utf8(text))) =
                fold_constant_expr(network)?
        {
            let network = match text.parse::<IpNetwork>() {
                Ok(network) => network,
                Err(defect) => {
                    return Err(Report::new(CompileError {
                        code: CompileErrorCode::InvalidIpNetwork,
                        message: format!(
                            "function '{}' network '{text}' {defect}",
                            function.as_str()
                        ),
                        span,
                    }));
                }
            };
            let address = self.compile_expr(address)?;
            return Ok(BuiltinPlan {
                lowering: BuiltinLowering::IpInNetwork(NetworkSource::Constant(network)),
                inputs: vec![address],
                output_type,
            });
        }
        let compiled_args = args
            .iter()
            .zip(&expected_args)
            .map(|(arg, arg_expected)| self.compile_expr_expected(arg, arg_expected.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(BuiltinPlan {
            lowering: descriptor.lowering,
            inputs: compiled_args,
            output_type,
        })
    }

    /// Compiles a regular-expression call.
    ///
    /// A pattern that folds to a constant is compiled here, once for the program, and the call
    /// reads only its remaining arguments. A constant pattern that does not compile is not a
    /// compile error: the call keeps the pattern's error and reports it per row, so a pattern in
    /// a conditional arm no row selects reports nothing. Every other pattern is read from the
    /// pattern argument on each row.
    fn compile_regexp_call(
        &mut self,
        function: RegexpFunction,
        args: &[SpannedExpr],
        output_type: RegisterType,
    ) -> error_stack::Result<BuiltinPlan, CompileError> {
        let text = args
            .first()
            .verified("the signature check above accepted only calls with a text argument");
        let pattern = args
            .get(1)
            .verified("the signature check above accepted only calls with a pattern argument");
        let trailing = args.get(2..).unwrap_or(&[]);
        let call = match fold_constant_expr(pattern)? {
            Some(FoldedValue::NonNull(ScalarValue::Utf8(constant))) => {
                RegexpCall::with_constant_pattern_and_settings(function, &constant, self.settings)
            }
            Some(FoldedValue::NonNull(_) | FoldedValue::Null(_)) | None => {
                RegexpCall::reading_pattern_argument_with_settings(function, self.settings)
            }
        };
        let mut inputs = Vec::with_capacity(args.len());
        inputs.push(self.compile_expr(text)?);
        if let PatternSource::Argument(_) = &call.pattern {
            inputs.push(self.compile_expr(pattern)?);
        }
        for argument in trailing {
            inputs.push(self.compile_expr(argument)?);
        }
        Ok(BuiltinPlan {
            lowering: BuiltinLowering::Regexp(call),
            inputs,
            output_type,
        })
    }

    fn compile_invocation(
        &mut self,
        invocation: &crate::program::SpannedInvocation,
    ) -> error_stack::Result<InvocationBinding, CompileError> {
        let Some(header_values) = self.header_writes else {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::UnsupportedInvokeContext,
                message: "INVOKE is only available to emitters".to_string(),
                span: invocation.span,
            }));
        };
        if invocation.inner.function != FunctionName::WriteHeader {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::UnsupportedInvocation,
                message: format!(
                    "function '{}' cannot be used in INVOKE; expected write_header",
                    invocation.inner.function.as_str()
                ),
                span: invocation.span,
            }));
        }
        let [name, value] = invocation.inner.args.as_slice() else {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidFunctionArity,
                message: format!(
                    "function 'write_header' expects exactly 2 arguments, found {}",
                    invocation.inner.args.len()
                ),
                span: invocation.span,
            }));
        };
        // A header name is text on every transport; its value has a type the emitter's entity
        // declares.
        let name_input = self.compile_header_argument(name, "name", HeaderValues::Text)?;
        let value_input = self.compile_header_argument(value, "value", header_values)?;
        Ok(InvocationBinding {
            function: invocation.inner.function.clone(),
            inputs: vec![name_input, value_input],
            span: invocation.span,
        })
    }

    /// Compiles one `write_header` argument, which must be a non-null, non-sensitive value of an
    /// exact type `values` holds, into a register of that type.
    fn compile_header_argument(
        &mut self,
        arg: &SpannedExpr,
        label: &str,
        values: HeaderValues,
    ) -> error_stack::Result<RegisterRef, CompileError> {
        let data_type = self.infer_expr_type(arg)?;
        if !Self::header_values_hold(values, &data_type) {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::TypeMismatch,
                message: format!(
                    "write_header {label} must be {}, found {data_type:?}",
                    values.listed()
                ),
                span: arg.span,
            }));
        }
        if self.expr_may_be_null(arg)? {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::NullableHeaderArgument,
                message: format!("write_header {label} must not be nullable"),
                span: arg.span,
            }));
        }
        if self.expr_is_sensitive(arg)? {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::SensitiveLeak,
                message: format!(
                    "write_header {label} requires leak_sensitive(...) for sensitive data"
                ),
                span: arg.span,
            }));
        }
        let register =
            Self::register_type_for_data_type(&data_type, arg.span, "write_header argument")?;
        let compiled = self.compile_expr(arg)?;
        let input = self.alloc_condition(register);
        self.emit_move(input, compiled, arg.span);
        Ok(input)
    }

    /// Whether `values` holds a value of the Arrow type `data_type`, as the vocabulary maps each
    /// of its exact types to Arrow.
    fn header_values_hold(values: HeaderValues, data_type: &DataType) -> bool {
        for ty in values.types() {
            if ParseAsType::from(ty).arrow_data_type() == *data_type {
                return true;
            }
        }
        false
    }

    fn emit_move(&mut self, dst: RegisterRef, input: RegisterRef, span: Span) {
        if dst != input {
            self.emit(InstructionKind::Move { dst, input }, span);
        }
    }

    fn emit_assignment(
        &mut self,
        dst: RegisterRef,
        input: RegisterRef,
        fallback: AssignmentFallback,
        span: Span,
    ) {
        self.emit(
            InstructionKind::Assign {
                dst,
                input,
                fallback,
            },
            span,
        );
    }
}

impl ExprKey {
    fn from_expr(expr: &SpannedExpr) -> Self {
        match &expr.inner {
            Expr::Literal(literal) => Self::Literal(LiteralKey::from_literal(literal)),
            Expr::FieldRef(field_ref) => Self::FieldRef(field_ref.clone()),
            Expr::InternalFieldRef(field_ref) => Self::InternalFieldRef(field_ref.clone()),
            Expr::Unary { op, expr } => Self::Unary {
                op: *op,
                expr: Box::new(Self::from_expr(expr.as_ref())),
            },
            Expr::Binary { op, left, right } => Self::Binary {
                op: *op,
                left: Box::new(Self::from_expr(left.as_ref())),
                right: Box::new(Self::from_expr(right.as_ref())),
            },
            Expr::Cast {
                expr,
                data_type,
                kind,
                on_failure,
            } => Self::Cast {
                expr: Box::new(Self::from_expr(expr.as_ref())),
                data_type: data_type.clone(),
                kind: *kind,
                on_failure: *on_failure,
            },
            Expr::Call { function, args } => Self::Call {
                function: function.clone(),
                args: args.iter().map(Self::from_expr).collect(),
            },
            Expr::Case {
                operand,
                branches,
                else_result,
            } => Self::Case {
                operand: operand
                    .as_ref()
                    .map(|operand| Box::new(Self::from_expr(operand))),
                branches: branches
                    .iter()
                    .map(|branch| {
                        (
                            Self::from_expr(&branch.when),
                            Self::from_expr(&branch.result),
                        )
                    })
                    .collect(),
                else_result: else_result
                    .as_ref()
                    .map(|result| Box::new(Self::from_expr(result))),
            },
            Expr::Membership { operand, set } => Self::Membership {
                operand: Box::new(Self::from_expr(operand)),
                set: set.iter().map(Self::from_expr).collect(),
            },
            Expr::Between { operand, low, high } => Self::Between {
                operand: Box::new(Self::from_expr(operand)),
                low: Box::new(Self::from_expr(low)),
                high: Box::new(Self::from_expr(high)),
            },
            Expr::Json {
                document,
                extraction,
            } => Self::Json {
                document: Box::new(Self::from_expr(document)),
                extraction: extraction.clone(),
            },
        }
    }
}

impl LiteralKey {
    fn from_literal(literal: &Literal) -> Self {
        match literal {
            Literal::Int64(value) => Self::Int64(*value),
            Literal::Float64(value) => Self::Float64(value.to_bits()),
            Literal::Bool(value) => Self::Boolean(*value),
            Literal::String(value) => Self::Utf8(value.clone()),
            Literal::Duration(value) => Self::Duration(*value),
            Literal::Null => Self::Null,
        }
    }
}

impl ScalarValue {
    fn register_type(&self) -> RegisterType {
        match self {
            ScalarValue::Int8(_) => RegisterType::Int8,
            ScalarValue::Int16(_) => RegisterType::Int16,
            ScalarValue::Int32(_) => RegisterType::Int32,
            ScalarValue::Int64(_) => RegisterType::Int64,
            ScalarValue::UInt8(_) => RegisterType::UInt8,
            ScalarValue::UInt16(_) => RegisterType::UInt16,
            ScalarValue::UInt32(_) => RegisterType::UInt32,
            ScalarValue::UInt64(_) => RegisterType::UInt64,
            ScalarValue::Float32(_) => RegisterType::Float32,
            ScalarValue::Float64(_) => RegisterType::Float64,
            ScalarValue::Boolean(_) => RegisterType::Boolean,
            ScalarValue::Utf8(_) => RegisterType::Utf8,
            ScalarValue::Duration(_) => RegisterType::Duration,
            ScalarValue::Decimal(value) => RegisterType::Decimal(DecimalType::from(value.digits())),
        }
    }
}

fn is_integer_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn decimal_comparison_literal(
    left: &SpannedExpr,
    right: &SpannedExpr,
    left_type: &DataType,
    right_type: &DataType,
) -> Option<DecimalType> {
    if NumericLiteralKind::of_expr(right).is_some() {
        DecimalType::of_arrow(left_type)
    } else if NumericLiteralKind::of_expr(left).is_some() {
        DecimalType::of_arrow(right_type)
    } else {
        None
    }
}

fn is_float_data_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

fn integer_literal_out_of_range(value: i128, target: &DataType, span: Span) -> CompileError {
    CompileError {
        code: CompileErrorCode::NumericLiteralOutOfRange,
        message: format!("integer literal {value} is out of range for {target:?}"),
        span,
    }
}

fn float_literal_out_of_range(value: f64, target: &DataType, span: Span) -> Report<CompileError> {
    Report::new(CompileError {
        code: CompileErrorCode::NumericLiteralOutOfRange,
        message: format!("floating-point literal {value} is out of range for {target:?}"),
        span,
    })
}

#[derive(Debug, Clone, Copy)]
enum NumericLiteralKind {
    Integer(i128),
    Float(f64),
}

impl NumericLiteralKind {
    fn of_expr(expr: &SpannedExpr) -> Option<Self> {
        match &expr.inner {
            Expr::Literal(Literal::Int64(value)) => Some(Self::Integer(i128::from(*value))),
            Expr::Literal(Literal::Float64(value)) => Some(Self::Float(*value)),
            Expr::Unary {
                op: UnaryOp::Neg,
                expr: inner,
            } => match &inner.inner {
                // Only fold unary minus over a non-negative literal (the form the parser emits
                // for negative literals like `-128`); keep `-i64::MIN` on the runtime checked path.
                Expr::Literal(Literal::Int64(value)) if *value >= 0 => {
                    Some(Self::Integer(-i128::from(*value)))
                }
                Expr::Literal(Literal::Float64(value)) => Some(Self::Float(-*value)),
                _ => None,
            },
            _ => None,
        }
    }

    fn accepts_expected(self, expected: &DataType) -> bool {
        match self {
            Self::Integer(_) => is_integer_data_type(expected),
            Self::Float(_) => is_float_data_type(expected),
        }
    }

    fn default_type(self) -> DataType {
        match self {
            Self::Integer(_) => DataType::Int64,
            Self::Float(_) => DataType::Float64,
        }
    }

    fn resolve(
        self,
        expected: Option<&DataType>,
        span: Span,
    ) -> error_stack::Result<ScalarValue, CompileError> {
        let target = match expected {
            Some(expected) if self.accepts_expected(expected) => expected.clone(),
            _ => self.default_type(),
        };
        match (self, &target) {
            (Self::Integer(value), DataType::Int8) => {
                resolve_integer_literal(value, ScalarValue::Int8, &target, span)
            }
            (Self::Integer(value), DataType::Int16) => {
                resolve_integer_literal(value, ScalarValue::Int16, &target, span)
            }
            (Self::Integer(value), DataType::Int32) => {
                resolve_integer_literal(value, ScalarValue::Int32, &target, span)
            }
            (Self::Integer(value), DataType::Int64) => {
                resolve_integer_literal(value, ScalarValue::Int64, &target, span)
            }
            (Self::Integer(value), DataType::UInt8) => {
                resolve_integer_literal(value, ScalarValue::UInt8, &target, span)
            }
            (Self::Integer(value), DataType::UInt16) => {
                resolve_integer_literal(value, ScalarValue::UInt16, &target, span)
            }
            (Self::Integer(value), DataType::UInt32) => {
                resolve_integer_literal(value, ScalarValue::UInt32, &target, span)
            }
            (Self::Integer(value), DataType::UInt64) => {
                resolve_integer_literal(value, ScalarValue::UInt64, &target, span)
            }
            (Self::Float(value), DataType::Float32) => {
                let Some(narrowed) = conversion::closest_f32(value) else {
                    return Err(float_literal_out_of_range(value, &target, span));
                };
                Ok(ScalarValue::Float32(narrowed))
            }
            (Self::Float(value), DataType::Float64) => Ok(ScalarValue::Float64(value)),
            _ => unreachable!("target was chosen from accepts_expected or default_type"),
        }
    }
}

fn resolve_integer_literal<T: TryFrom<i128, Error = std::num::TryFromIntError>>(
    value: i128,
    wrap: fn(T) -> ScalarValue,
    target: &DataType,
    span: Span,
) -> error_stack::Result<ScalarValue, CompileError> {
    match T::try_from(value) {
        Ok(converted) => Ok(wrap(converted)),
        Err(error) => {
            Err(Report::new(error)
                .change_context(integer_literal_out_of_range(value, target, span)))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnconstrainedNumeric {
    Integer,
    Float,
}

/// Whether `expr` is an array/vec literal whose elements are all unconstrained numeric literals
/// (or nested unconstrained numeric lists), so its leaf element type should be inferred from a
/// sibling list operand or outer assignment target.
fn is_unconstrained_numeric_list(expr: &SpannedExpr) -> bool {
    let Expr::Call {
        function: FunctionName::Array | FunctionName::Vec,
        args,
    } = &expr.inner
    else {
        return false;
    };
    if args.is_empty() {
        return false;
    }
    let mut has_numeric = false;
    for arg in args {
        if matches!(arg.inner, Expr::Literal(Literal::Null)) {
            continue;
        }
        if unconstrained_numeric(arg).is_some() || is_unconstrained_numeric_list(arg) {
            has_numeric = true;
            continue;
        }
        return false;
    }
    has_numeric
}

/// The leaf element type of a (possibly nested) `List` or `FixedSizeList` Arrow type.
fn list_leaf_element_type(data_type: &DataType) -> Option<DataType> {
    let mut current = match data_type {
        DataType::List(field) | DataType::FixedSizeList(field, _) => field.data_type(),
        _ => return None,
    };
    while let DataType::List(field) | DataType::FixedSizeList(field, _) = current {
        current = field.data_type();
    }
    Some(current.clone())
}

fn unconstrained_numeric(expr: &SpannedExpr) -> Option<UnconstrainedNumeric> {
    if let Some(literal) = NumericLiteralKind::of_expr(expr) {
        return Some(match literal {
            NumericLiteralKind::Integer(_) => UnconstrainedNumeric::Integer,
            NumericLiteralKind::Float(_) => UnconstrainedNumeric::Float,
        });
    }
    match &expr.inner {
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => unconstrained_numeric(inner),
        Expr::Binary {
            op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Rem,
            left,
            right,
        } => {
            let left_kind = unconstrained_numeric(left)?;
            let right_kind = unconstrained_numeric(right)?;
            (left_kind == right_kind).then_some(left_kind)
        }
        Expr::Call {
            function: FunctionName::LeakSensitive,
            args,
        } if args.len() == 1 => unconstrained_numeric(&args[0]),
        Expr::Call {
            function:
                FunctionName::Coalesce
                | FunctionName::NullIf
                | FunctionName::Greatest
                | FunctionName::Least
                | FunctionName::Clamp,
            args,
        } if !args.is_empty() => {
            let first = unconstrained_numeric(&args[0])?;
            args[1..]
                .iter()
                .all(|arg| unconstrained_numeric(arg) == Some(first))
                .then_some(first)
        }
        Expr::Call {
            function:
                FunctionName::BitwiseAnd
                | FunctionName::BitwiseOr
                | FunctionName::BitwiseXor
                | FunctionName::BitwiseNot,
            args,
        } if !args.is_empty() => args
            .iter()
            .all(|arg| unconstrained_numeric(arg) == Some(UnconstrainedNumeric::Integer))
            .then_some(UnconstrainedNumeric::Integer),
        Expr::Call {
            function: FunctionName::ShiftLeft | FunctionName::ShiftRight,
            args,
        } if args.len() == 2 => (unconstrained_numeric(&args[0])
            == Some(UnconstrainedNumeric::Integer))
        .then_some(UnconstrainedNumeric::Integer),
        Expr::Call {
            function:
                FunctionName::Abs
                | FunctionName::Ceil
                | FunctionName::Floor
                | FunctionName::Sign
                | FunctionName::Trunc
                | FunctionName::Round
                | FunctionName::RoundHalfEven,
            args,
        } if !args.is_empty() => unconstrained_numeric(&args[0]),
        Expr::Case {
            branches,
            else_result,
            ..
        } if !branches.is_empty() => {
            let mut kind = None;
            for branch in branches {
                if matches!(branch.result.inner, Expr::Literal(Literal::Null)) {
                    continue;
                }
                let branch_kind = unconstrained_numeric(&branch.result)?;
                if let Some(prev) = kind
                    && prev != branch_kind
                {
                    return None;
                }
                kind = Some(branch_kind);
            }
            if let Some(else_result) = else_result
                && !matches!(else_result.inner, Expr::Literal(Literal::Null))
            {
                let else_kind = unconstrained_numeric(else_result)?;
                if let Some(prev) = kind
                    && prev != else_kind
                {
                    return None;
                }
                kind = Some(else_kind);
            }
            kind
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq)]
struct BuiltinPlan {
    lowering: BuiltinLowering,
    inputs: Vec<RegisterRef>,
    output_type: RegisterType,
}

impl BuiltinPlan {
    fn output_type(&self) -> RegisterType {
        self.output_type
    }

    fn into_instruction(self, dst: RegisterRef) -> InstructionKind {
        InstructionKind::Builtin {
            dst,
            lowering: self.lowering,
            inputs: self.inputs,
        }
    }
}

/// Why a written `IN` set element cannot be one of the set's values.
#[derive(Debug)]
enum SetElementDefect {
    /// The element reads something other than a literal, such as a field or a function call.
    NotConstant,
    /// Computing the element fails as it would fail for a row, such as a cast out of range.
    Unevaluable(SideErrorReason),
    /// A numeric literal falls outside the range of the set's inferred type.
    OutOfRange(Report<CompileError>),
}

impl SetElementDefect {
    /// What the element's shape alone rules out. An element is a literal, optionally negated or
    /// cast any number of times.
    fn of_shape(element: &SpannedExpr) -> Option<Self> {
        match &element.inner {
            Expr::Literal(_) => None,
            Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => Self::of_shape(expr),
            Expr::FieldRef(_)
            | Expr::InternalFieldRef(_)
            | Expr::Binary { .. }
            | Expr::Call { .. }
            | Expr::Case { .. }
            | Expr::Membership { .. }
            | Expr::Between { .. }
            | Expr::Json { .. } => Some(Self::NotConstant),
        }
    }

    /// The element's position as written, counting from `1`.
    fn position(index: usize) -> usize {
        index
            .checked_add(1)
            .assured("a set held in memory has fewer than usize::MAX elements")
    }

    fn into_compile_error(self, index: usize, span: Span) -> Report<CompileError> {
        let position = Self::position(index);
        match self {
            Self::NotConstant => Report::new(CompileError {
                code: CompileErrorCode::NonConstantSetElement,
                message: format!(
                    "IN set element {position} is not a constant; write a literal, optionally \
                     negated with '-' or NOT and converted with a written type"
                ),
                span,
            }),
            Self::Unevaluable(reason) => Report::new(CompileError {
                code: CompileErrorCode::InvalidSetElement,
                message: format!("IN set element {position} cannot be evaluated: {reason}"),
                span,
            }),
            Self::OutOfRange(error) => error,
        }
    }
}

/// The value of an `IN` set element, computed once when its program is compiled.
///
/// Negation and casts run the kernels execution runs, so the element holds exactly the value the
/// same expression computes for a row, and an element that would fail for every row fails the
/// statement instead.
fn evaluate_set_element(
    compiler: &Compiler,
    element: &SpannedExpr,
    expected: Option<&DataType>,
) -> Result<Option<TypedArray>, SetElementDefect> {
    if let Some(literal) = NumericLiteralKind::of_expr(element) {
        let value = literal
            .resolve(expected, element.span)
            .map_err(SetElementDefect::OutOfRange)?;
        return Ok(Some(scalar_to_typed_array(&value)));
    }
    let value = match &element.inner {
        Expr::Literal(Literal::Int64(_) | Literal::Float64(_)) => {
            unreachable!("numeric literals were evaluated above")
        }
        Expr::Literal(Literal::Bool(value)) => {
            TypedArray::Boolean(BooleanArray::from(vec![*value]))
        }
        Expr::Literal(Literal::String(value)) => {
            TypedArray::Utf8(StringArray::from_iter_values([value.as_str()]))
        }
        Expr::Literal(Literal::Duration(value)) => {
            TypedArray::Duration(DurationNanosecondArray::from_value(*value, 1))
        }
        Expr::Literal(Literal::Null) => return Ok(None),
        Expr::Unary { op, expr } => {
            let Some(value) = evaluate_set_element(compiler, expr, None)? else {
                return Ok(None);
            };
            unary_constant(*op, &value)
                .verified("type inference accepted only operators with a kernel for the element")
                .map_err(SetElementDefect::Unevaluable)?
        }
        Expr::Cast {
            expr,
            data_type,
            kind,
            on_failure,
        } => {
            let Some(value) = evaluate_set_element(compiler, expr, None)? else {
                return Ok(None);
            };
            let target = CastTarget::between(&value.data_type(), data_type, *kind)
                .verified("type inference accepted only conversions this pair of types takes");
            // A list is never a constant element of a set.
            let CastTarget::Scalar(target) = target else {
                return Err(SetElementDefect::NotConstant);
            };
            let converted = match (target, value.as_utf8()) {
                (RegisterType::Decimal(decimal), Some(text)) => {
                    let text = text.value(0);
                    match compiler.read_decimal_constant(decimal, text) {
                        Ok(value) => Ok(conversion::decimal_literal(value)),
                        Err(refusal) => Err(SideErrorReason::Conversion(
                            ConversionFailure::decimal_text(
                                text,
                                decimal,
                                refusal,
                                Disclosure::Shown,
                            ),
                        )),
                    }
                }
                _ => cast_constant(value, target),
            };
            match converted {
                Ok(converted) => converted,
                Err(_) if *on_failure == CastFailure::Null => return Ok(None),
                Err(reason) => return Err(SetElementDefect::Unevaluable(reason)),
            }
        }
        Expr::FieldRef(_)
        | Expr::InternalFieldRef(_)
        | Expr::Binary { .. }
        | Expr::Call { .. }
        | Expr::Case { .. }
        | Expr::Membership { .. }
        | Expr::Between { .. }
        | Expr::Json { .. } => return Err(SetElementDefect::NotConstant),
    };
    Ok(Some(value))
}

fn fold_comparison_operand(
    expr: &SpannedExpr,
) -> error_stack::Result<Option<FoldedComparisonOperand>, CompileError> {
    if let Expr::Literal(Literal::Null) = expr.inner {
        return Ok(Some(FoldedComparisonOperand(None)));
    }
    let Some(value) = fold_constant_expr(expr)? else {
        return Ok(None);
    };
    let value = match value {
        FoldedValue::NonNull(value) => Some(value),
        FoldedValue::Null(_) => None,
    };
    Ok(Some(FoldedComparisonOperand(value)))
}

fn fold_constant_expr(
    expr: &SpannedExpr,
) -> error_stack::Result<Option<FoldedValue>, CompileError> {
    match &expr.inner {
        Expr::Literal(literal) => Ok(match literal {
            Literal::Int64(value) => Some(FoldedValue::NonNull(ScalarValue::Int64(*value))),
            Literal::Float64(value) => Some(FoldedValue::NonNull(ScalarValue::Float64(*value))),
            Literal::Bool(value) => Some(FoldedValue::NonNull(ScalarValue::Boolean(*value))),
            Literal::String(value) => Some(FoldedValue::NonNull(ScalarValue::Utf8(value.clone()))),
            Literal::Duration(value) => Some(FoldedValue::NonNull(ScalarValue::Duration(*value))),
            Literal::Null => None,
        }),
        Expr::FieldRef(_) | Expr::InternalFieldRef(_) => Ok(None),
        Expr::Unary { op, expr: inner } => {
            let Some(value) = fold_constant_expr(inner.as_ref())? else {
                return Ok(None);
            };
            Ok(fold_unary_expr(*op, value))
        }
        Expr::Binary { op, left, right } => {
            if let Some(equality) = op.equality() {
                let Some(left) = fold_comparison_operand(left)? else {
                    return Ok(None);
                };
                let Some(right) = fold_comparison_operand(right)? else {
                    return Ok(None);
                };
                let answer = equality.answer(left == right);
                return Ok(Some(FoldedValue::NonNull(ScalarValue::Boolean(answer))));
            }
            let Some(left) = fold_constant_expr(left.as_ref())? else {
                return Ok(None);
            };
            let Some(right) = fold_constant_expr(right.as_ref())? else {
                return Ok(None);
            };
            Ok(fold_binary_expr(*op, left, right))
        }
        Expr::Cast { .. } => Ok(None),
        Expr::Call { function, args } => {
            let mut folded_args = Vec::with_capacity(args.len());
            for arg in args {
                let Some(value) = fold_constant_expr(arg)? else {
                    return Ok(None);
                };
                folded_args.push(value);
            }
            Ok(fold_builtin_call(function, &folded_args))
        }
        Expr::Case {
            operand,
            branches,
            else_result,
        } => {
            let operand = match operand {
                Some(operand) => {
                    let Some(folded) = fold_comparison_operand(operand)? else {
                        return Ok(None);
                    };
                    Some(folded)
                }
                None => None,
            };
            for branch in branches {
                let matches = if let Some(operand) = &operand {
                    let Some(when) = fold_comparison_operand(&branch.when)? else {
                        return Ok(None);
                    };
                    operand == &when
                } else {
                    let Some(condition) = fold_constant_expr(&branch.when)? else {
                        return Ok(None);
                    };
                    matches!(condition, FoldedValue::NonNull(ScalarValue::Boolean(true)))
                };
                if matches {
                    return fold_constant_expr(&branch.result);
                }
            }
            else_result
                .as_ref()
                .map(|result| fold_constant_expr(result))
                .transpose()
                .map(Option::flatten)
        }
        Expr::Membership { .. } | Expr::Between { .. } | Expr::Json { .. } => Ok(None),
    }
}

/// The value a unary operator over a folded value folds to, or `None` when it does not fold.
fn fold_unary_expr(op: UnaryOp, value: FoldedValue) -> Option<FoldedValue> {
    match (op, value) {
        (UnaryOp::Not, FoldedValue::NonNull(ScalarValue::Boolean(value))) => {
            Some(FoldedValue::NonNull(ScalarValue::Boolean(!value)))
        }
        // A duration's negation folds through the lane contract the checked kernel applies, and
        // declines for the shortest duration, whose negation the operator then reports.
        (UnaryOp::Neg, FoldedValue::NonNull(ScalarValue::Duration(value))) => {
            folded_duration(value.lane_negation())
        }
        _ => None,
    }
}

fn fold_binary_expr(op: BinaryOp, left: FoldedValue, right: FoldedValue) -> Option<FoldedValue> {
    match (op, left, right) {
        // A duration's sum and difference fold through the lane contract the checked kernels
        // apply, and decline where that contract fails the lane, so the operator then executes and
        // reports its error. No DATETIME is a literal, so no other temporal form meets two folded
        // values.
        (
            BinaryOp::Add,
            FoldedValue::NonNull(ScalarValue::Duration(left)),
            FoldedValue::NonNull(ScalarValue::Duration(right)),
        ) => folded_duration(Arithmetic::Add.integer_lane(left, right)),
        (
            BinaryOp::Sub,
            FoldedValue::NonNull(ScalarValue::Duration(left)),
            FoldedValue::NonNull(ScalarValue::Duration(right)),
        ) => folded_duration(Arithmetic::Sub.integer_lane(left, right)),
        (
            BinaryOp::Gt,
            FoldedValue::NonNull(ScalarValue::Int64(left)),
            FoldedValue::NonNull(ScalarValue::Int64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left > right))),
        (
            BinaryOp::Gt,
            FoldedValue::NonNull(ScalarValue::Float64(left)),
            FoldedValue::NonNull(ScalarValue::Float64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left > right))),
        (
            BinaryOp::Gt,
            FoldedValue::NonNull(ScalarValue::Utf8(left)),
            FoldedValue::NonNull(ScalarValue::Utf8(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left > right))),
        (
            BinaryOp::Lt,
            FoldedValue::NonNull(ScalarValue::Int64(left)),
            FoldedValue::NonNull(ScalarValue::Int64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left < right))),
        (
            BinaryOp::Lt,
            FoldedValue::NonNull(ScalarValue::Float64(left)),
            FoldedValue::NonNull(ScalarValue::Float64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left < right))),
        (
            BinaryOp::Lt,
            FoldedValue::NonNull(ScalarValue::Utf8(left)),
            FoldedValue::NonNull(ScalarValue::Utf8(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left < right))),
        (
            BinaryOp::GtEq,
            FoldedValue::NonNull(ScalarValue::Int64(left)),
            FoldedValue::NonNull(ScalarValue::Int64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left >= right))),
        (
            BinaryOp::GtEq,
            FoldedValue::NonNull(ScalarValue::Float64(left)),
            FoldedValue::NonNull(ScalarValue::Float64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left >= right))),
        (
            BinaryOp::GtEq,
            FoldedValue::NonNull(ScalarValue::Utf8(left)),
            FoldedValue::NonNull(ScalarValue::Utf8(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left >= right))),
        (
            BinaryOp::LtEq,
            FoldedValue::NonNull(ScalarValue::Int64(left)),
            FoldedValue::NonNull(ScalarValue::Int64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left <= right))),
        (
            BinaryOp::LtEq,
            FoldedValue::NonNull(ScalarValue::Float64(left)),
            FoldedValue::NonNull(ScalarValue::Float64(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left <= right))),
        (
            BinaryOp::LtEq,
            FoldedValue::NonNull(ScalarValue::Utf8(left)),
            FoldedValue::NonNull(ScalarValue::Utf8(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left <= right))),
        (
            BinaryOp::And,
            FoldedValue::NonNull(ScalarValue::Boolean(left)),
            FoldedValue::NonNull(ScalarValue::Boolean(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left && right))),
        (
            BinaryOp::Or,
            FoldedValue::NonNull(ScalarValue::Boolean(left)),
            FoldedValue::NonNull(ScalarValue::Boolean(right)),
        ) => Some(FoldedValue::NonNull(ScalarValue::Boolean(left || right))),
        _ => None,
    }
}

/// The DURATION a checked lane computed, or `None` where the lane failed, so that the operation
/// executes and reports its error for every row that evaluates it.
fn folded_duration((nanoseconds, failed): (i64, bool)) -> Option<FoldedValue> {
    if failed {
        return None;
    }
    Some(FoldedValue::NonNull(ScalarValue::Duration(nanoseconds)))
}

/// The value a call of a datetime builtin over literals folds to, through the lane contract of its
/// kernel. Only the duration conversions fold: every other datetime builtin reads a DATETIME, and
/// no DATETIME is a literal.
fn fold_datetime_call(function: &DatetimeFunction, args: &[FoldedValue]) -> Option<FoldedValue> {
    match function {
        DatetimeFunction::DurationUnits { unit, rounding } => {
            let [FoldedValue::NonNull(ScalarValue::Duration(value))] = args else {
                return None;
            };
            let units = rounding.whole_units(*value, UnitLength::of(*unit));
            Some(FoldedValue::NonNull(ScalarValue::Int64(units)))
        }
        DatetimeFunction::ToDuration(unit) => {
            let [FoldedValue::NonNull(ScalarValue::Int64(count))] = args else {
                return None;
            };
            folded_duration(UnitLength::of(*unit).duration(*count))
        }
        DatetimeFunction::DatePart { .. }
        | DatetimeFunction::DateTrunc { .. }
        | DatetimeFunction::DateBin(_)
        | DatetimeFunction::DateAdd { .. }
        | DatetimeFunction::DateDiff { .. }
        | DatetimeFunction::ToUnix(_)
        | DatetimeFunction::FromUnix(_)
        | DatetimeFunction::FormatDatetime { .. }
        | DatetimeFunction::ParseDatetime(_) => None,
    }
}

/// The value a builtin call folds to at compile time, or `None` when it does not fold.
///
/// Folding is an optimisation, so declining is always safe: the VM evaluates the call per row
/// instead. Every arm here declines the same way, for an argument that is not a literal of the
/// shape the builtin needs.
fn fold_builtin_call(function: &FunctionName, args: &[FoldedValue]) -> Option<FoldedValue> {
    match function {
        FunctionName::Lower => {
            let [FoldedValue::NonNull(ScalarValue::Utf8(value))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Utf8(
                CaseMapping::Lower.apply(value),
            )))
        }
        FunctionName::Upper => {
            let [FoldedValue::NonNull(ScalarValue::Utf8(value))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Utf8(
                CaseMapping::Upper.apply(value),
            )))
        }
        FunctionName::Trim => {
            let [FoldedValue::NonNull(ScalarValue::Utf8(value))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Utf8(
                value.trim().to_string(),
            )))
        }
        FunctionName::Length => {
            let [FoldedValue::NonNull(ScalarValue::Utf8(value))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Int64(
                i64::try_from(value.chars().count()).assured(
                    "a string literal is at most isize::MAX bytes, so its character count fits in \
                     an i64",
                ),
            )))
        }
        FunctionName::Coalesce => args.iter().find_map(|arg| match arg {
            FoldedValue::NonNull(value) => Some(FoldedValue::NonNull(value.clone())),
            FoldedValue::Null(_) => None,
        }),
        FunctionName::IsNull => {
            let [value] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Boolean(matches!(
                value,
                FoldedValue::Null(_)
            ))))
        }
        FunctionName::NullIf => {
            let [left, right] = args else {
                return None;
            };
            if left.present() != right.present() {
                return Some(left.clone());
            }
            let register_type = match left {
                FoldedValue::NonNull(value) => value.register_type(),
                FoldedValue::Null(register_type) => *register_type,
            };
            Some(FoldedValue::Null(register_type))
        }
        FunctionName::LeakSensitive => {
            let [value] = args else {
                return None;
            };
            Some(value.clone())
        }
        FunctionName::Abs => None,
        FunctionName::IsNan => fold_float_classification(FloatClass::Nan, args),
        FunctionName::IsFinite => fold_float_classification(FloatClass::Finite, args),
        FunctionName::IsInfinite => fold_float_classification(FloatClass::Infinite, args),
        FunctionName::BitwiseAnd => fold_bitwise(BitwiseOperation::And, args),
        FunctionName::BitwiseOr => fold_bitwise(BitwiseOperation::Or, args),
        FunctionName::BitwiseXor => fold_bitwise(BitwiseOperation::Xor, args),
        FunctionName::BitwiseNot => {
            let [FoldedValue::NonNull(ScalarValue::Int64(value))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Int64(value.complement())))
        }
        FunctionName::BitCount => {
            let [FoldedValue::NonNull(ScalarValue::Int64(value))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Int64(value.one_bits())))
        }
        FunctionName::Contains => {
            let [
                FoldedValue::NonNull(ScalarValue::Utf8(string)),
                FoldedValue::NonNull(ScalarValue::Utf8(substring)),
            ] = args
            else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Boolean(
                string.contains(substring),
            )))
        }
        FunctionName::StartsWith => {
            let [
                FoldedValue::NonNull(ScalarValue::Utf8(string)),
                FoldedValue::NonNull(ScalarValue::Utf8(prefix)),
            ] = args
            else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Boolean(
                string.starts_with(prefix),
            )))
        }
        FunctionName::EndsWith => {
            let [
                FoldedValue::NonNull(ScalarValue::Utf8(string)),
                FoldedValue::NonNull(ScalarValue::Utf8(suffix)),
            ] = args
            else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Boolean(
                string.ends_with(suffix),
            )))
        }
        FunctionName::IsIpAddress => {
            let [FoldedValue::NonNull(ScalarValue::Utf8(text))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Boolean(
                ip_address::is_address_text(text),
            )))
        }
        FunctionName::IsUrl => {
            let [FoldedValue::NonNull(ScalarValue::Utf8(text))] = args else {
                return None;
            };
            Some(FoldedValue::NonNull(ScalarValue::Boolean(
                url_component::is_url_text(text),
            )))
        }
        FunctionName::Udf(_)
        | FunctionName::Unknown(_)
        | FunctionName::WindowAggregate(_)
        | FunctionName::LookupHashMap
        | FunctionName::ReadHeader
        | FunctionName::ReadHeaders
        | FunctionName::Tag
        | FunctionName::WriteHeader
        | FunctionName::Now
        | FunctionName::UuidV4
        | FunctionName::UuidV7
        | FunctionName::Btrim
        | FunctionName::Ltrim
        | FunctionName::Rtrim
        | FunctionName::CharLength
        | FunctionName::BitLength
        | FunctionName::OctetLength
        | FunctionName::Ascii
        | FunctionName::Acos
        | FunctionName::Asin
        | FunctionName::Atan
        | FunctionName::Ceil
        | FunctionName::Concat
        | FunctionName::ConcatWs
        | FunctionName::Split
        | FunctionName::Join
        | FunctionName::Like
        | FunctionName::ILike
        | FunctionName::ContainsAny
        | FunctionName::NormalizeNfc
        | FunctionName::Total(_)
        | FunctionName::Last
        | FunctionName::First
        | FunctionName::Count
        | FunctionName::Nth
        | FunctionName::Cos
        | FunctionName::Exp
        | FunctionName::Floor
        | FunctionName::Initcap
        | FunctionName::Left
        | FunctionName::Ln
        | FunctionName::Log
        | FunctionName::Lpad
        | FunctionName::Md5
        | FunctionName::BytesFromUtf8
        | FunctionName::BytesToUtf8
        | FunctionName::Base64Encode
        | FunctionName::Base64Decode
        | FunctionName::HexEncode
        | FunctionName::HexDecode
        | FunctionName::Sha256
        | FunctionName::Xxh3_64
        | FunctionName::IpFromString
        | FunctionName::IpToString
        | FunctionName::IpFamily
        | FunctionName::IpTrunc
        | FunctionName::IpInNetwork
        | FunctionName::IpUnmap
        | FunctionName::UrlScheme
        | FunctionName::UrlHost
        | FunctionName::UrlPort
        | FunctionName::UrlPath
        | FunctionName::UrlQuery
        | FunctionName::UrlFragment
        | FunctionName::UrlQueryValue
        | FunctionName::UrlQueryValues
        | FunctionName::UrlDecode
        | FunctionName::Pow
        | FunctionName::RegexpLike
        | FunctionName::RegexpReplace
        | FunctionName::RegexpSubstr
        | FunctionName::RegexpExtract
        | FunctionName::Repeat
        | FunctionName::Replace
        | FunctionName::Reverse
        | FunctionName::Right
        | FunctionName::Round
        | FunctionName::RoundHalfEven
        | FunctionName::Rpad
        | FunctionName::SplitPart
        | FunctionName::Sqrt
        | FunctionName::Strpos
        | FunctionName::Substr
        | FunctionName::Tan
        | FunctionName::ToHex
        | FunctionName::Translate
        | FunctionName::Sin
        | FunctionName::Atan2
        | FunctionName::Log2
        | FunctionName::Radians
        | FunctionName::Degrees
        | FunctionName::Sign
        | FunctionName::Trunc
        | FunctionName::ShiftLeft
        | FunctionName::ShiftRight
        | FunctionName::Greatest
        | FunctionName::Least
        | FunctionName::Clamp
        | FunctionName::Array
        | FunctionName::Vec
        | FunctionName::Overlap
        | FunctionName::ListRange
        | FunctionName::Min
        | FunctionName::Max
        | FunctionName::ListAdd
        | FunctionName::ListSub
        | FunctionName::ListMul
        | FunctionName::ListDiv
        | FunctionName::ListAddScalar
        | FunctionName::ListSubScalar
        | FunctionName::ListMulScalar
        | FunctionName::ListDivScalar
        | FunctionName::ListAbs
        | FunctionName::Dot
        | FunctionName::Distance
        | FunctionName::ListShape(_)
        | FunctionName::ListStatistic(_) => None,
        FunctionName::Datetime(function) => fold_datetime_call(function, args),
    }
}

/// Folds `is_nan`, `is_finite` or `is_infinite` over a float literal with the classification
/// execution applies to a column.
fn fold_float_classification(class: FloatClass, args: &[FoldedValue]) -> Option<FoldedValue> {
    let [FoldedValue::NonNull(ScalarValue::Float64(value))] = args else {
        return None;
    };
    Some(FoldedValue::NonNull(ScalarValue::Boolean(
        class.contains(*value),
    )))
}

/// Folds `bitwise_and`, `bitwise_or` or `bitwise_xor` over two integer literals with the operator
/// execution applies to columns.
fn fold_bitwise(operation: BitwiseOperation, args: &[FoldedValue]) -> Option<FoldedValue> {
    let [
        FoldedValue::NonNull(ScalarValue::Int64(left)),
        FoldedValue::NonNull(ScalarValue::Int64(right)),
    ] = args
    else {
        return None;
    };
    Some(FoldedValue::NonNull(ScalarValue::Int64(
        operation.apply(*left, *right),
    )))
}

pub fn compile_program(
    program: &SpannedNode<Program>,
    schema: StdArc<Schema>,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_for_relay(program, schema, "input")
}

pub fn compile_program_for_relay(
    program: &SpannedNode<Program>,
    schema: StdArc<Schema>,
    relay_name: &str,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_for_bindings(
        program,
        schema.clone(),
        [CompileBinding::writable(relay_name, schema)],
    )
}

pub fn compile_program_for_relays<'a>(
    program: &SpannedNode<Program>,
    schema: StdArc<Schema>,
    relay_names: impl IntoIterator<Item = &'a str>,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_with_options_for_relays(program, schema, relay_names, CompileOptions::default())
}

pub fn compile_program_with_options(
    program: &SpannedNode<Program>,
    schema: StdArc<Schema>,
    options: CompileOptions,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_with_options_for_relay(program, schema, "input", options)
}

pub fn compile_program_with_options_for_relay(
    program: &SpannedNode<Program>,
    schema: StdArc<Schema>,
    relay_name: &str,
    options: CompileOptions,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_with_options_for_bindings(
        program,
        schema.clone(),
        [CompileBinding::writable(relay_name, schema)],
        options,
    )
}

pub fn compile_program_with_options_for_relays<'a>(
    program: &SpannedNode<Program>,
    schema: StdArc<Schema>,
    relay_names: impl IntoIterator<Item = &'a str>,
    options: CompileOptions,
) -> error_stack::Result<CompiledProgram, CompileError> {
    let bindings = relay_names
        .into_iter()
        .map(|relay_name| CompileBinding::writable(relay_name, schema.clone()))
        .collect::<Vec<_>>();
    compile_program_with_options_for_bindings(program, schema, bindings, options)
}

pub fn compile_program_for_bindings(
    program: &SpannedNode<Program>,
    output_schema: StdArc<Schema>,
    bindings: impl IntoIterator<Item = CompileBinding>,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_with_options_for_bindings_with_sensitivity(
        program,
        output_schema,
        SchemaSensitivity::default(),
        bindings,
        CompileOptions::default(),
    )
}

pub fn compile_program_for_bindings_with_sensitivity(
    program: &SpannedNode<Program>,
    output_schema: StdArc<Schema>,
    output_sensitivity: SchemaSensitivity,
    bindings: impl IntoIterator<Item = CompileBinding>,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_with_options_for_bindings_with_sensitivity(
        program,
        output_schema,
        output_sensitivity,
        bindings,
        CompileOptions::default(),
    )
}

/// Compiles one Boolean expression into an opaque predicate capability.
///
/// Every supplied binding must be read-only. The returned handle exposes neither the general
/// program nor a construction result, so callers cannot add assignments or invocations and cannot
/// substitute a general [`CompiledProgram`] at execution time.
pub fn compile_predicate_with_options_for_bindings(
    predicate: &SpannedExpr,
    bindings: impl IntoIterator<Item = CompileBinding>,
    options: PredicateCompileOptions,
) -> error_stack::Result<CompiledPredicate, CompileError> {
    let mut bindings = bindings.into_iter().collect::<Vec<_>>();
    if bindings.is_empty() {
        return Err(Report::new(CompileError {
            code: CompileErrorCode::MissingPredicateBinding,
            message: "at least one read-only predicate input namespace is required".to_string(),
            span: predicate.span,
        }));
    }
    for binding in &bindings {
        if !binding.readable || binding.writable {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidPredicateBinding,
                message: format!(
                    "predicate namespace '{}' must be read-only",
                    binding.namespace.label()
                ),
                span: predicate.span,
            }));
        }
    }

    let Some(primary_binding) = bindings
        .iter_mut()
        .find(|binding| matches!(binding.namespace, CompileNamespace::User(_)))
    else {
        return Err(Report::new(CompileError {
            code: CompileErrorCode::MissingPredicateInputNamespace,
            message: "a predicate requires a user input namespace".to_string(),
            span: predicate.span,
        }));
    };
    let output_schema = StdArc::new(Schema::empty());
    let output_sensitivity = SchemaSensitivity::default();

    // The shared compiler represents filtering as one phase of a construction program and
    // therefore requires an internal output binding. This writable bit never crosses the
    // predicate API: callers supplied only read-only bindings, the output schema is empty so no
    // unreferenced input columns are copied or required to pass through, and the opaque result
    // exposes only row selection and predicate errors.
    primary_binding.writable = true;
    let program = SpannedNode {
        inner: Program {
            filter: Some(predicate.clone()),
            set: Vec::new(),
            invoke: Vec::new(),
        },
        span: predicate.span,
    };
    let compiled = compile_program_with_options_for_bindings_with_sensitivity(
        &program,
        output_schema,
        output_sensitivity,
        bindings,
        CompileOptions {
            settings: options.settings,
            optimize_temp_registers: options.optimize_temp_registers,
            output_mode: OutputMode::PassthroughByName,
            allow_sensitive_output: false,
            allow_header_reads: options.allow_header_reads,
            header_writes: None,
            udf_signatures: options.udf_signatures,
            window_message_width: None,
            injector: options.injector,
        },
    )?;
    Ok(CompiledPredicate::new(nervix_primitives::sync::Arc::new(
        compiled,
    )))
}

/// Compiles a predicate whose only inputs are columns and literals.
pub fn compile_deterministic_predicate(
    expression: &SpannedExpr,
    bindings: impl IntoIterator<Item = CompileBinding>,
) -> error_stack::Result<crate::DeterministicPredicate, CompileError> {
    // Use the ordinary compiler first so a bad field, function or result type keeps its own refusal.
    let predicate = compile_predicate_with_options_for_bindings(
        expression,
        bindings,
        PredicateCompileOptions::default(),
    )?;
    if let Some(semantics) = crate::expr_semantics(expression)
        && semantics.volatility == crate::Volatility::Immutable
        && semantics.dependency_scope != crate::DependencyScope::ExecutionLocal
        && !semantics.has_side_effects
    {
        return Ok(crate::DeterministicPredicate::new(predicate));
    }
    Err(Report::new(CompileError {
        code: CompileErrorCode::UnsupportedFunctionContext,
        message: "this predicate must depend only on its input fields and literals".to_string(),
        span: expression.span,
    }))
}

/// One field a program's `SET` list writes, as inferred without compiling the program: the field
/// the assignment targets and the type that assignment produces.
#[derive(Debug, Clone, PartialEq)]
pub struct InferredSetField {
    pub field: String,
    pub data_type: DataType,
    pub nullable: bool,
    /// Whether the inferred expression still carries sensitive input data.
    pub sensitive: bool,
}

pub fn infer_set_expr_types_for_bindings(
    program: &SpannedNode<Program>,
    bindings: impl IntoIterator<Item = CompileBinding>,
) -> error_stack::Result<Vec<InferredSetField>, CompileError> {
    infer_set_expr_types_for_bindings_with_udfs(program, bindings, UdfSignatures::default())
}

pub fn infer_set_expr_types_for_bindings_with_udfs(
    program: &SpannedNode<Program>,
    bindings: impl IntoIterator<Item = CompileBinding>,
    udf_signatures: UdfSignatures,
) -> error_stack::Result<Vec<InferredSetField>, CompileError> {
    let bindings = bindings.into_iter().collect::<Vec<_>>();
    let (mut compiler, _input_schema) = Compiler::new(&bindings)?;
    compiler.udf_signatures = udf_signatures;
    for namespace in compiler.writable_namespaces.iter().cloned() {
        compiler
            .readable_namespaces
            .insert(CompileNamespace::User(namespace));
    }
    let mut output = Vec::with_capacity(program.inner.set.len());
    for (field_ref, expr) in &program.inner.set {
        compiler.validate_target_field_ref(field_ref, expr.span)?;
        let data_type = compiler.infer_expr_type(expr)?;
        let nullable = compiler.expr_may_be_null(expr)?;
        let sensitive = compiler.expr_is_sensitive(expr)?;
        compiler.update_writable_field(
            &field_ref.field,
            ColumnBinding {
                data_type: data_type.clone(),
                nullable,
                sensitive,
                // Type inference compiles no conversion, so nothing reads this disclosure.
                disclosure: Disclosure::Withheld,
                value: ColumnValue::Unsupported,
            },
        );
        if let Some(existing) = output
            .iter_mut()
            .find(|inferred: &&mut InferredSetField| inferred.field == field_ref.field)
        {
            existing.data_type = data_type;
            existing.nullable = nullable;
            existing.sensitive = sensitive;
        } else {
            output.push(InferredSetField {
                field: field_ref.field.clone(),
                data_type,
                nullable,
                sensitive,
            });
        }
    }
    Ok(output)
}

pub fn compile_program_with_options_for_bindings(
    program: &SpannedNode<Program>,
    output_schema: StdArc<Schema>,
    bindings: impl IntoIterator<Item = CompileBinding>,
    options: CompileOptions,
) -> error_stack::Result<CompiledProgram, CompileError> {
    compile_program_with_options_for_bindings_with_sensitivity(
        program,
        output_schema,
        SchemaSensitivity::default(),
        bindings,
        options,
    )
}

pub fn compile_program_with_options_for_bindings_with_sensitivity(
    program: &SpannedNode<Program>,
    output_schema: StdArc<Schema>,
    output_sensitivity: SchemaSensitivity,
    bindings: impl IntoIterator<Item = CompileBinding>,
    options: CompileOptions,
) -> error_stack::Result<CompiledProgram, CompileError> {
    let bindings = bindings.into_iter().collect::<Vec<_>>();
    let (mut compiler, input_schema) = Compiler::new(&bindings)?;
    compiler.apply_options(&options);
    output_sensitivity.validate_against_schema(&output_schema, "output")?;
    let output_field_names = output_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<HashSet<_>>();

    for (field_ref, expr) in &program.inner.set {
        let name = compiler.validate_target_field_ref(field_ref, expr.span)?;
        if !output_field_names.contains(name) {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::UnknownSet,
                message: format!("SET field '{name}' is not declared in the output schema"),
                span: expr.span,
            }));
        }
    }

    compiler.enter_set_scope(&output_schema, &output_sensitivity);
    if let OutputMode::PassthroughByName = options.output_mode {
        for field in output_schema.fields() {
            if let Ok(source) = compiler
                .passthrough_binding_for_output_field(field.name(), program.span)
                .cloned()
            {
                compiler.update_writable_field(field.name(), source);
            }
        }
    }

    for (field_ref, expr) in &program.inner.set {
        let field = output_schema
            .field_with_name(&field_ref.field)
            .verified("the SET targets were validated against this same output schema above");
        let field_sensitive = output_sensitivity.is_sensitive(field.name());
        compiler.validate_assignment_expr(
            field.name(),
            expr,
            field.data_type(),
            field.is_nullable(),
            field_sensitive,
            options.allow_sensitive_output,
        )?;
        let nullable = compiler.expr_may_be_null(expr)?;
        // The field holds exactly the assigned value from here on, so it shows what that value
        // shows, and nothing at all when it is a sensitive field.
        let field_disclosure = if field_sensitive {
            Disclosure::Withheld
        } else {
            Disclosure::Shown
        };
        let disclosure = field_disclosure.and(compiler.expr_disclosure(expr)?);
        let previous_binding = compiler.validate_field_ref(field_ref, expr.span)?.clone();
        let fallback = match previous_binding.value {
            ColumnValue::Initialized(reg) => AssignmentFallback::Register(reg),
            ColumnValue::Uninitialized => {
                AssignmentFallback::Uninitialized(previous_binding.data_type.clone())
            }
            ColumnValue::Unsupported => {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::UnsupportedAssignmentTarget,
                    message: format!(
                        "SET target '{}.{}' has unsupported type {:?}",
                        field_ref.relay, field_ref.field, previous_binding.data_type
                    ),
                    span: expr.span,
                }));
            }
        };
        let compiled = compiler.compile_assignment_expr(expr, field.data_type())?;
        let reg = compiler.alloc_output(compiled.ty);
        if expr_semantics(expr).is_some_and(|semantics| semantics.can_error)
            || expression_contains_udf(expr)
        {
            compiler.emit_assignment(reg, compiled, fallback, expr.span);
        } else {
            compiler.emit_move(reg, compiled, expr.span);
        }
        compiler.update_writable_field(
            field.name(),
            ColumnBinding {
                data_type: field.data_type().clone(),
                nullable,
                sensitive: field_sensitive,
                disclosure,
                value: ColumnValue::Initialized(reg),
            },
        );
    }

    let filter = if let Some(filter_expr) = &program.inner.filter {
        let filter_type = compiler.infer_expr_type(filter_expr)?;
        if filter_type != DataType::Boolean {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::InvalidFilter,
                message: "WHERE expression must evaluate to Boolean".to_string(),
                span: filter_expr.span,
            }));
        }
        let filter_reg = compiler.alloc_condition(RegisterType::Boolean);
        let compiled = compiler.compile_expr(filter_expr)?;
        compiler.emit_move(filter_reg, compiled, filter_expr.span);
        Some(filter_reg)
    } else {
        None
    };

    let invocations = program
        .inner
        .invoke
        .iter()
        .map(|invocation| compiler.compile_invocation(invocation))
        .collect::<Result<Vec<_>, _>>()?;

    let output_namespace = compiler
        .writable_namespaces
        .iter()
        .next()
        .verified(
            "the compiler is constructed with exactly one writable namespace for a SET program",
        )
        .clone();
    let mut outputs = Vec::with_capacity(output_schema.fields().len());
    for (output_index, field) in output_schema.fields().iter().enumerate() {
        let binding = compiler
            .columns
            .get(&BoundFieldRef::User(FieldRef {
                relay: output_namespace.clone(),
                field: field.name().clone(),
            }))
            .verified("every output-schema field was installed as a column in the SET scope above")
            .clone();
        if binding.data_type != *field.data_type() {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::TypeMismatch,
                message: format!(
                    "output field '{}' has expression type {:?}, expected declared output type \
                     {:?}",
                    field.name(),
                    binding.data_type,
                    field.data_type()
                ),
                span: program.span,
            }));
        }
        if binding.nullable && !field.is_nullable() {
            let (code, message) = if let ColumnValue::Uninitialized = binding.value {
                (
                    CompileErrorCode::UninitializedRequiredField,
                    format!(
                        "required output field '{}' remains uninitialized",
                        field.name()
                    ),
                )
            } else {
                (
                    CompileErrorCode::NullForRequiredField,
                    format!(
                        "output field '{}' may be null but the output field is required",
                        field.name()
                    ),
                )
            };
            return Err(Report::new(CompileError {
                code,
                message,
                span: program.span,
            }));
        }
        if binding.sensitive
            && !output_sensitivity.is_sensitive(field.name())
            && !options.allow_sensitive_output
        {
            return Err(Report::new(CompileError {
                code: CompileErrorCode::SensitiveLeak,
                message: format!(
                    "output field '{}' would store sensitive data in a non-sensitive output \
                     field; use SET with leak_sensitive(...) to explicitly remove sensitivity",
                    field.name()
                ),
                span: program.span,
            }));
        }
        let reg = match binding.value {
            ColumnValue::Initialized(reg) => reg,
            ColumnValue::Uninitialized => {
                let ty = Compiler::register_type_for_data_type(
                    field.data_type(),
                    program.span,
                    "uninitialized output",
                )?;
                let reg = compiler.alloc_output(ty);
                compiler.emit(
                    InstructionKind::Uninitialized {
                        dst: reg,
                        data_type: field.data_type().clone(),
                    },
                    program.span,
                );
                reg
            }
            ColumnValue::Unsupported => {
                return Err(Report::new(CompileError {
                    code: CompileErrorCode::UnsupportedPassthrough,
                    message: format!(
                        "output field '{}' has unsupported type for FILTER-MAP execution",
                        field.name()
                    ),
                    span: program.span,
                }));
            }
        };
        outputs.push(OutputBinding {
            output_index,
            name: field.name().clone(),
            reg,
        });
    }

    optimize_instructions(&mut compiler.instructions, &outputs, filter);
    if options.optimize_temp_registers {
        remap_temp_registers(&mut compiler.instructions, &mut compiler.layouts.temps);
    }

    Ok(CompiledProgram {
        settings: options.settings,
        input_schema,
        output_schema,
        inputs: compiler.inputs,
        instructions: compiler.instructions,
        filter,
        outputs,
        invocations,
        layouts: compiler.layouts,
        injector: compiler.injector,
    })
}

fn optimize_instructions(
    instructions: &mut Vec<Instruction>,
    outputs: &[OutputBinding],
    filter: Option<RegisterRef>,
) {
    eliminate_redundant_moves(instructions);
    eliminate_dead_removable_temps(instructions, outputs, filter);
}

fn eliminate_redundant_moves(instructions: &mut Vec<Instruction>) {
    loop {
        let use_counts = collect_register_use_counts(instructions);
        let definitions = collect_register_definitions(instructions);
        let mut changed = false;
        let mut removed = vec![false; instructions.len()];

        for inst_idx in 0..instructions.len() {
            let InstructionKind::Move { dst, input } = instructions[inst_idx].kind else {
                continue;
            };

            if let Some(&definition_idx) = definitions.get(&input)
                && input.space == RegisterSpace::Temp
                && use_counts.get(&input) == Some(&1)
                && definition_idx < inst_idx
            {
                let producer = &mut instructions[definition_idx];
                rewrite_instruction_output(&mut producer.kind, dst);
                removed[inst_idx] = true;
                changed = true;
            }
        }

        *instructions = instructions
            .iter()
            .cloned()
            .enumerate()
            .filter_map(|(idx, instruction)| (!removed[idx]).then_some(instruction))
            .collect();
        if !changed {
            break;
        }
    }
}

fn expression_contains_udf(expr: &SpannedExpr) -> bool {
    match &expr.inner {
        Expr::Call { function, args } => {
            matches!(function, FunctionName::Udf(_)) || args.iter().any(expression_contains_udf)
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => expression_contains_udf(expr),
        Expr::Binary { left, right, .. } => {
            expression_contains_udf(left) || expression_contains_udf(right)
        }
        Expr::Case {
            operand,
            branches,
            else_result,
        } => {
            operand.as_deref().is_some_and(expression_contains_udf)
                || branches.iter().any(|branch| {
                    expression_contains_udf(&branch.when) || expression_contains_udf(&branch.result)
                })
                || else_result.as_deref().is_some_and(expression_contains_udf)
        }
        Expr::Membership { operand, set } => {
            expression_contains_udf(operand) || set.iter().any(expression_contains_udf)
        }
        Expr::Between { operand, low, high } => {
            expression_contains_udf(operand)
                || expression_contains_udf(low)
                || expression_contains_udf(high)
        }
        Expr::Json { document, .. } => expression_contains_udf(document),
        Expr::Literal(_) | Expr::FieldRef(_) | Expr::InternalFieldRef(_) => false,
    }
}

fn expression_contains_volatile_udf(expr: &SpannedExpr, signatures: &UdfSignatures) -> bool {
    match &expr.inner {
        Expr::Call { function, args } => {
            matches!(
                function,
                FunctionName::Udf(name)
                    if signatures.get(name).is_some_and(|signature| signature.volatile)
            ) || args
                .iter()
                .any(|argument| expression_contains_volatile_udf(argument, signatures))
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => {
            expression_contains_volatile_udf(expr, signatures)
        }
        Expr::Binary { left, right, .. } => {
            expression_contains_volatile_udf(left, signatures)
                || expression_contains_volatile_udf(right, signatures)
        }
        Expr::Case {
            operand,
            branches,
            else_result,
        } => {
            operand
                .as_deref()
                .is_some_and(|operand| expression_contains_volatile_udf(operand, signatures))
                || branches.iter().any(|branch| {
                    expression_contains_volatile_udf(&branch.when, signatures)
                        || expression_contains_volatile_udf(&branch.result, signatures)
                })
                || else_result
                    .as_deref()
                    .is_some_and(|result| expression_contains_volatile_udf(result, signatures))
        }
        Expr::Membership { operand, set } => {
            expression_contains_volatile_udf(operand, signatures)
                || set
                    .iter()
                    .any(|element| expression_contains_volatile_udf(element, signatures))
        }
        Expr::Between { operand, low, high } => {
            expression_contains_volatile_udf(operand, signatures)
                || expression_contains_volatile_udf(low, signatures)
                || expression_contains_volatile_udf(high, signatures)
        }
        Expr::Json { document, .. } => expression_contains_volatile_udf(document, signatures),
        Expr::Literal(_) | Expr::FieldRef(_) | Expr::InternalFieldRef(_) => false,
    }
}

fn eliminate_dead_removable_temps(
    instructions: &mut Vec<Instruction>,
    outputs: &[OutputBinding],
    filter: Option<RegisterRef>,
) {
    let mut live = outputs
        .iter()
        .map(|output| output.reg)
        .collect::<HashSet<_>>();
    if let Some(filter) = filter {
        live.insert(filter);
    }

    let mut retained = Vec::with_capacity(instructions.len());
    for instruction in instructions.iter().rev() {
        let output = instruction.kind.output();
        let dead_temp = output.space == RegisterSpace::Temp && !live.contains(&output);
        if dead_temp && instruction_is_removable_if_dead(&instruction.kind) {
            continue;
        }

        live.remove(&output);
        for input in instruction_inputs(instruction) {
            live.insert(input);
        }
        retained.push(instruction.clone());
    }

    retained.reverse();
    *instructions = retained;
}

fn collect_register_use_counts(instructions: &[Instruction]) -> HashMap<RegisterRef, usize> {
    let mut counts = HashMap::new();
    for instruction in instructions {
        for input in instruction_inputs(instruction) {
            *counts.entry(input).or_default() += 1;
        }
    }
    counts
}

fn collect_register_definitions(instructions: &[Instruction]) -> HashMap<RegisterRef, usize> {
    instructions
        .iter()
        .enumerate()
        .map(|(idx, instruction)| (instruction.kind.output(), idx))
        .collect()
}

fn instruction_is_removable_if_dead(kind: &InstructionKind) -> bool {
    match kind {
        InstructionKind::Move { .. }
        | InstructionKind::Assign { .. }
        | InstructionKind::Literal { .. }
        | InstructionKind::NullLiteral { .. }
        | InstructionKind::Uninitialized { .. } => true,
        InstructionKind::Unary { op, .. } => unary_descriptor(*op)
            .semantics
            .supports_common_subexpression_elimination(),
        InstructionKind::Binary { op, .. } => binary_descriptor(*op)
            .semantics
            .supports_common_subexpression_elimination(),
        InstructionKind::Cast { on_failure, .. } => cast_descriptor(*on_failure)
            .semantics
            .supports_common_subexpression_elimination(),
        InstructionKind::Builtin { lowering, .. } => {
            builtin_semantics_for_lowering(lowering).supports_common_subexpression_elimination()
        }
        InstructionKind::Inject { .. } => false,
        InstructionKind::Select { .. } | InstructionKind::JsonField { .. } => true,
        // A scan whose every answer yields null for what it cannot read reports nothing that
        // matters once no answer is read.
        InstructionKind::JsonScan { outputs, .. } => {
            let mut reports = false;
            for output in outputs {
                reports |= output.extraction.output.reports_defects();
            }
            !reports
        }
    }
}

/// Whether a conditional arm confines this instruction to the rows it selects. An instruction
/// that cannot report a per-row error and does not call out of the VM runs over the whole batch:
/// its result on an unselected row is never observed, and nothing else it does is observable.
/// A cast that yields null for a failure is the exception: when it parses or formats text, the
/// arm confines it to the rows it selects so that no other row pays for the conversion.
fn instruction_observes_selection(kind: &InstructionKind) -> bool {
    match kind {
        InstructionKind::Unary { op, .. } => unary_descriptor(*op).semantics.can_error,
        InstructionKind::Binary { op, .. } => binary_descriptor(*op).semantics.can_error,
        InstructionKind::Cast {
            input,
            target,
            on_failure,
            ..
        } => {
            let converts_text =
                matches!(target.arm_execution(input.ty), ArmExecution::SelectedRows);
            cast_descriptor(*on_failure).semantics.can_error || converts_text
        }
        InstructionKind::Builtin { lowering, .. } => {
            builtin_semantics_for_lowering(lowering).can_error
        }
        InstructionKind::Move { .. }
        | InstructionKind::Assign { .. }
        | InstructionKind::Literal { .. }
        | InstructionKind::NullLiteral { .. }
        | InstructionKind::Uninitialized { .. }
        | InstructionKind::Select { .. }
        | InstructionKind::JsonField { .. } => false,
        // Parsing a document costs far more than narrowing to the rows that need it.
        InstructionKind::Inject { .. } | InstructionKind::JsonScan { .. } => true,
    }
}

fn remap_temp_registers(instructions: &mut [Instruction], layout: &mut crate::ir::RegisterLayout) {
    let last_uses = collect_temp_last_uses(instructions);
    let mut active = HashMap::<RegisterRef, usize>::new();
    let mut free = FreeTempSlots::default();
    let mut peak = crate::ir::RegisterLayout::default();

    for (inst_idx, instruction) in instructions.iter_mut().enumerate() {
        let logical_selection = instruction.selection;
        let inputs = instruction_inputs(instruction);
        let mut dead_inputs = HashSet::new();
        let mut deferred_dead_inputs = HashSet::new();

        for input in &inputs {
            if input.space == RegisterSpace::Temp {
                let physical_index = *active.get(input).verified(
                    "instructions are walked in order, so a temp input was written by an earlier \
                     instruction",
                );
                rewrite_temp_input(instruction, *input, physical_index);
                if last_uses.get(input) == Some(&inst_idx) {
                    if Some(*input) == logical_selection {
                        deferred_dead_inputs.insert(*input);
                    } else {
                        dead_inputs.insert(*input);
                    }
                }
            }
        }

        for dead in dead_inputs {
            let physical_index = active.remove(&dead).verified(
                "a register is only recorded as dead while it is active, and it is released once",
            );
            free.release(dead.ty, physical_index);
        }

        let output = instruction.kind.output();
        if output.space == RegisterSpace::Temp {
            let physical_index = free.acquire(output.ty, &mut peak);
            active.insert(output, physical_index);
            rewrite_temp_output(&mut instruction.kind, physical_index);
        }

        for dead in deferred_dead_inputs {
            let physical_index = active.remove(&dead).verified(
                "a register is only recorded as dead while it is active, and it is released once",
            );
            free.release(dead.ty, physical_index);
        }
    }

    *layout = peak;
}

fn collect_temp_last_uses(instructions: &[Instruction]) -> HashMap<RegisterRef, usize> {
    let mut last_uses = HashMap::new();
    for (inst_idx, instruction) in instructions.iter().enumerate() {
        for input in instruction_inputs(instruction) {
            if input.space == RegisterSpace::Temp {
                last_uses.insert(input, inst_idx);
            }
        }
    }
    last_uses
}

/// The registers an instruction reads: its operands, then the selection that holds the rows it
/// computes.
fn instruction_inputs(instruction: &Instruction) -> Vec<RegisterRef> {
    let mut inputs = instruction.kind.operands();
    if let Some(selection) = instruction.selection {
        inputs.push(selection);
    }
    inputs
}

fn rewrite_instruction_output(kind: &mut InstructionKind, dst: RegisterRef) {
    match kind {
        InstructionKind::Move { dst: output, .. }
        | InstructionKind::Assign { dst: output, .. }
        | InstructionKind::Literal { dst: output, .. }
        | InstructionKind::NullLiteral { dst: output, .. }
        | InstructionKind::Uninitialized { dst: output, .. }
        | InstructionKind::Unary { dst: output, .. }
        | InstructionKind::Binary { dst: output, .. }
        | InstructionKind::Cast { dst: output, .. }
        | InstructionKind::Builtin { dst: output, .. }
        | InstructionKind::Inject { dst: output, .. }
        | InstructionKind::Select { dst: output, .. }
        | InstructionKind::JsonScan { dst: output, .. }
        | InstructionKind::JsonField { dst: output, .. } => *output = dst,
    }
}

fn rewrite_temp_input(instruction: &mut Instruction, from: RegisterRef, to_index: usize) {
    let rewrite = |reg: &mut RegisterRef| {
        if *reg == from {
            reg.index = to_index;
        }
    };

    match &mut instruction.kind {
        InstructionKind::Move { input, .. }
        | InstructionKind::Unary { input, .. }
        | InstructionKind::Cast { input, .. }
        | InstructionKind::JsonScan { input, .. }
        | InstructionKind::JsonField { input, .. } => rewrite(input),
        InstructionKind::Assign {
            input, fallback, ..
        } => {
            rewrite(input);
            if let AssignmentFallback::Register(previous) = fallback {
                rewrite(previous);
            }
        }
        InstructionKind::Literal { .. }
        | InstructionKind::NullLiteral { .. }
        | InstructionKind::Uninitialized { .. } => {}
        InstructionKind::Binary { left, right, .. } => {
            rewrite(left);
            rewrite(right);
        }
        InstructionKind::Builtin { inputs, .. } | InstructionKind::Inject { inputs, .. } => {
            for input in inputs {
                rewrite(input);
            }
        }
        InstructionKind::Select {
            arms, otherwise, ..
        } => {
            for arm in arms {
                rewrite(&mut arm.mask);
                rewrite(&mut arm.value);
            }
            rewrite(otherwise);
        }
    }
    if let Some(selection) = &mut instruction.selection {
        rewrite(selection);
    }
}

fn rewrite_temp_output(kind: &mut InstructionKind, to_index: usize) {
    let output = match kind {
        InstructionKind::Move { dst, .. }
        | InstructionKind::Assign { dst, .. }
        | InstructionKind::Literal { dst, .. }
        | InstructionKind::NullLiteral { dst, .. }
        | InstructionKind::Uninitialized { dst, .. }
        | InstructionKind::Unary { dst, .. }
        | InstructionKind::Binary { dst, .. }
        | InstructionKind::Cast { dst, .. }
        | InstructionKind::Builtin { dst, .. }
        | InstructionKind::Inject { dst, .. }
        | InstructionKind::Select { dst, .. }
        | InstructionKind::JsonScan { dst, .. }
        | InstructionKind::JsonField { dst, .. } => dst,
    };
    output.index = to_index;
}

#[derive(Default)]
struct FreeTempSlots {
    slots: HashMap<RegisterType, Vec<usize>>,
}

impl FreeTempSlots {
    fn acquire(&mut self, ty: RegisterType, peak: &mut crate::ir::RegisterLayout) -> usize {
        self.slots
            .entry(ty)
            .or_default()
            .pop()
            .unwrap_or_else(|| peak.alloc(ty))
    }

    fn release(&mut self, ty: RegisterType, index: usize) {
        self.slots.entry(ty).or_default().push(index);
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};
    use nervix_primitives::sync::StdArc;
    use rstest::{fixture, rstest};

    use super::*;
    use crate::{
        program::{
            DurationUnit, Expr, FieldRef, FixedTimeUnit, InternalFieldNamespace, InternalFieldRef,
            Program, SpannedNode, UnitRounding,
        },
        test_support::parse_program,
    };

    fn has_builtin(compiled: &CompiledProgram, lowering: BuiltinLowering) -> bool {
        compiled.instructions.iter().any(|instruction| {
            matches!(
                &instruction.kind,
                InstructionKind::Builtin {
                    lowering: builtin,
                    ..
                } if *builtin == lowering
            )
        })
    }

    fn select_arm_count(compiled: &CompiledProgram) -> usize {
        let mut arm_count = 0;
        for instruction in &compiled.instructions {
            if let InstructionKind::Select { arms, .. } = &instruction.kind {
                arm_count += arms.len();
            }
        }
        arm_count
    }

    fn schema(fields: Vec<Field>) -> StdArc<Schema> {
        StdArc::new(Schema::new(fields))
    }

    #[test]
    fn predicate_compilation_accepts_only_a_boolean_expression_and_readonly_bindings() {
        let schema = schema(vec![Field::new("active", DataType::Boolean, false)]);
        let parsed = parse_program("WHERE input.active").expect("predicate must parse");
        let predicate = parsed
            .inner
            .filter
            .as_ref()
            .expect("WHERE must lower to one predicate expression");
        let compiled = compile_predicate_with_options_for_bindings(
            predicate,
            [CompileBinding::readonly("input", schema.clone())],
            PredicateCompileOptions::default(),
        )
        .expect("Boolean predicate over a read-only input must compile");
        assert!(compiled.program().filter.is_some());
        assert!(compiled.program().invocations.is_empty());

        let error = compile_predicate_with_options_for_bindings(
            predicate,
            [CompileBinding::writable("input", schema)],
            PredicateCompileOptions::default(),
        )
        .expect_err("predicate callers must not supply a writable input");
        assert_eq!(error.current_context().code(), "invalid_predicate_binding");
    }

    #[test]
    fn predicate_compilation_rejects_non_boolean_expressions() {
        let schema = schema(vec![Field::new("value", DataType::Int64, false)]);
        let parsed = parse_program("WHERE input.value").expect("expression must parse");
        let predicate = parsed
            .inner
            .filter
            .as_ref()
            .expect("WHERE must lower to one predicate expression");
        let error = compile_predicate_with_options_for_bindings(
            predicate,
            [CompileBinding::readonly("input", schema)],
            PredicateCompileOptions::default(),
        )
        .expect_err("a predicate must evaluate to Boolean");
        assert_eq!(error.current_context().code(), "invalid_filter");
    }

    #[test]
    fn binding_failures_keep_specific_diagnostics_at_the_compile_boundary() {
        let input = schema(vec![Field::new("value", DataType::Int64, false)]);
        let program = parse_program("SET value = input.value")
            .assured("the fixed assignment has valid Plexus syntax");
        let duplicate = compile_program_for_bindings(
            &program,
            input.clone(),
            [
                CompileBinding::writable("input", input.clone()),
                CompileBinding::readonly("input", input.clone()),
            ],
        )
        .expect_err("the same readable namespace cannot be bound twice");
        assert_eq!(duplicate.current_context().code(), "duplicate_namespace");
        assert!(duplicate.current_context().message.contains("input"));
        assert_eq!(duplicate.current_context().span, (0..0).into());

        let missing_output = compile_program_for_bindings(
            &program,
            input.clone(),
            [CompileBinding::readonly("input", input.clone())],
        )
        .expect_err("a program needs a writable output namespace");
        assert_eq!(
            missing_output.current_context().code(),
            "missing_output_namespace"
        );

        let mut internal =
            CompileBinding::internal_readonly(InternalFieldNamespace::LookupHashMap, input.clone());
        internal.writable = true;
        let invalid_internal = compile_program_for_bindings(&program, input.clone(), [internal])
            .expect_err("internal execution state cannot be written by a program");
        assert_eq!(
            invalid_internal.current_context().code(),
            "internal_namespace_not_writable"
        );

        let unknown_sensitivity =
            compile_program_for_bindings(
                &program,
                input.clone(),
                [CompileBinding::writable("input", input)
                    .with_sensitivity(sensitivity(&["missing"]))],
            )
            .expect_err("a sensitivity declaration must name an input field");
        assert_eq!(
            unknown_sensitivity.current_context().code(),
            "unknown_sensitive_field"
        );
    }

    #[test]
    fn predicate_binding_errors_preserve_the_input_expression_span() {
        let input = schema(vec![Field::new("active", DataType::Boolean, false)]);
        let program = parse_program("WHERE input.active")
            .assured("the fixed predicate has valid Plexus syntax");
        let predicate = program
            .inner
            .filter
            .as_ref()
            .assured("the parsed WHERE clause contains a predicate");

        let missing = compile_predicate_with_options_for_bindings(
            predicate,
            [],
            PredicateCompileOptions::default(),
        )
        .expect_err("the predicate needs an input namespace");
        assert_eq!(
            missing.current_context().code(),
            "missing_predicate_binding"
        );
        assert_eq!(missing.current_context().span, predicate.span);

        let internal = compile_predicate_with_options_for_bindings(
            predicate,
            [CompileBinding::internal_readonly(
                InternalFieldNamespace::LookupHashMap,
                input,
            )],
            PredicateCompileOptions::default(),
        )
        .expect_err("a predicate needs a user input namespace");
        assert_eq!(
            internal.current_context().code(),
            "missing_predicate_input_namespace"
        );
        assert_eq!(internal.current_context().span, predicate.span);
    }

    fn sensitivity(fields: &[&str]) -> SchemaSensitivity {
        SchemaSensitivity::from_sensitive_fields(fields.iter().copied())
    }

    #[fixture]
    fn sensitive_string_input_schema() -> StdArc<Schema> {
        schema(vec![Field::new("secret", DataType::Utf8, true)])
    }

    fn with_output_fields(input_schema: &StdArc<Schema>, fields: Vec<Field>) -> StdArc<Schema> {
        let mut output_fields = input_schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        output_fields.extend(fields);
        schema(output_fields)
    }

    fn compile_program_with_output(
        program: &SpannedNode<Program>,
        input_schema: StdArc<Schema>,
        output_schema: StdArc<Schema>,
    ) -> error_stack::Result<CompiledProgram, CompileError> {
        compile_program_with_sensitive_output(
            program,
            input_schema,
            SchemaSensitivity::default(),
            output_schema,
            SchemaSensitivity::default(),
        )
    }

    fn compile_program_with_sensitive_output(
        program: &SpannedNode<Program>,
        input_schema: StdArc<Schema>,
        input_sensitivity: SchemaSensitivity,
        output_schema: StdArc<Schema>,
        output_sensitivity: SchemaSensitivity,
    ) -> error_stack::Result<CompiledProgram, CompileError> {
        compile_program_for_bindings_with_sensitivity(
            program,
            output_schema,
            output_sensitivity,
            [CompileBinding::writable("input", input_schema).with_sensitivity(input_sensitivity)],
        )
    }

    fn compile_program_with_output_fields(
        program: &SpannedNode<Program>,
        input_schema: StdArc<Schema>,
        fields: Vec<Field>,
    ) -> error_stack::Result<CompiledProgram, CompileError> {
        let output_schema = with_output_fields(&input_schema, fields);
        compile_program_with_output(program, input_schema, output_schema)
    }

    #[test]
    fn resolves_udfs_only_through_the_udf_namespace() {
        let schema = schema(vec![Field::new("value", DataType::Int64, true)]);
        let mut udf_signatures = UdfSignatures::default();
        udf_signatures.insert(
            "add_one",
            UdfSignature {
                arguments: vec![UdfParameter {
                    data_type: DataType::Int64,
                    optional: false,
                }],
                return_type: DataType::Int64,
                return_optional: false,
                volatile: false,
            },
        );
        let options = CompileOptions {
            udf_signatures,
            ..CompileOptions::default()
        };
        let qualified = parse_program("SET value = udf::add_one(input.value)")
            .expect("qualified call must parse");
        compile_program_with_options(&qualified, schema.clone(), options.clone())
            .expect("qualified call must resolve");

        let bare = parse_program("SET value = add_one(input.value)")
            .expect("bare call remains syntactically valid");
        let error = compile_program_with_options(&bare, schema, options)
            .expect_err("bare call must not resolve against the UDF catalog");
        assert_eq!(error.current_context().code(), "unknown_function");
    }

    #[test]
    fn udf_call_failures_keep_function_name_and_argument_span() {
        let input = schema(vec![Field::new("value", DataType::Int64, false)]);
        let mut signatures = UdfSignatures::default();
        signatures.insert(
            "add_one",
            UdfSignature {
                arguments: vec![UdfParameter {
                    data_type: DataType::Int64,
                    optional: false,
                }],
                return_type: DataType::Int64,
                return_optional: false,
                volatile: false,
            },
        );
        let options = CompileOptions {
            udf_signatures: signatures,
            ..CompileOptions::default()
        };
        for (source, code, detail) in [
            (
                "SET result = udf::missing(input.value)",
                "unknown_function",
                "missing",
            ),
            (
                "SET result = udf::add_one()",
                "invalid_function_arity",
                "add_one",
            ),
            (
                "SET result = udf::add_one('forty-two')",
                "type_mismatch",
                "add_one",
            ),
        ] {
            let program = parse_program(source).assured("each fixed UDF call has valid syntax");
            let report = compile_program_with_options_for_bindings(
                &program,
                schema(vec![Field::new("result", DataType::Int64, false)]),
                [CompileBinding::writable("input", input.clone())],
                options.clone(),
            )
            .expect_err("the UDF call violates its declared signature");
            assert_eq!(report.current_context().code(), code);
            assert!(report.current_context().message.contains(detail));
            assert!(report.current_context().span.start < report.current_context().span.end);
        }
    }

    #[test]
    fn header_read_failures_preserve_context_and_argument_detail() {
        let input = schema(vec![Field::new("value", DataType::Int64, false)]);
        let output = schema(vec![Field::new("result", DataType::Utf8, true)]);
        for (source, allow_header_reads, code, detail) in [
            (
                "SET result = read_header('tag')",
                false,
                "unsupported_function_context",
                "read_header",
            ),
            (
                "SET result = read_header()",
                true,
                "invalid_function_arity",
                "read_header",
            ),
            (
                "SET result = read_header(input.value)",
                true,
                "type_mismatch",
                "STRING header name",
            ),
        ] {
            let program = parse_program(source).assured("each fixed header call has valid syntax");
            let report = compile_program_with_options_for_bindings(
                &program,
                output.clone(),
                [CompileBinding::writable("input", input.clone())],
                CompileOptions {
                    allow_header_reads,
                    ..CompileOptions::default()
                },
            )
            .expect_err("the header call violates its connector context or signature");
            assert_eq!(report.current_context().code(), code);
            assert!(report.current_context().message.contains(detail));
            assert!(report.current_context().span.start < report.current_context().span.end);
        }
    }

    #[test]
    fn rejects_mixed_operand_types() {
        let program =
            parse_program("SET total = input.quantity + input.price").expect("must parse");
        let schema = schema(vec![
            Field::new("quantity", DataType::Int64, true),
            Field::new("price", DataType::Float64, true),
        ]);

        let error = compile_program_with_output_fields(
            &program,
            schema,
            vec![Field::new("total", DataType::Int64, true)],
        )
        .expect_err("must fail");
        assert_eq!(error.current_context().code(), "type_mismatch");
    }

    #[test]
    fn validates_conditional_expression_types_and_nullability() {
        let schema = schema(vec![
            Field::new("number", DataType::Int64, true),
            Field::new("kind", DataType::Utf8, true),
        ]);
        let invalid_condition =
            parse_program("SET result = CASE WHEN input.number THEN 1 ELSE 0 END")
                .expect("program must parse");
        let error = compile_program_with_output_fields(
            &invalid_condition,
            schema.clone(),
            vec![Field::new("result", DataType::Int64, true)],
        )
        .expect_err("non-Boolean condition must fail");
        assert_eq!(error.current_context().code(), "invalid_condition");

        let mismatched_results =
            parse_program("SET result = CASE input.kind WHEN \"number\" THEN 1 ELSE \"text\" END")
                .expect("program must parse");
        let error = compile_program_with_output_fields(
            &mismatched_results,
            schema.clone(),
            vec![Field::new("result", DataType::Int64, true)],
        )
        .expect_err("mixed CASE results must fail");
        assert_eq!(error.current_context().code(), "type_mismatch");

        let untyped =
            parse_program("SET result = CASE WHEN input.number = 0 THEN NULL ELSE NULL END")
                .expect("program must parse");
        let error = compile_program_with_output_fields(
            &untyped,
            schema.clone(),
            vec![Field::new("result", DataType::Int64, true)],
        )
        .expect_err("all-NULL CASE must fail");
        assert_eq!(error.current_context().code(), "untyped_null");

        let omitted_else = parse_program("SET result = CASE WHEN input.number = 0 THEN 1 END")
            .expect("program must parse");
        let error = compile_program_with_output_fields(
            &omitted_else,
            schema,
            vec![Field::new("result", DataType::Int64, false)],
        )
        .expect_err("omitted CASE ELSE must require an optional output");
        assert_eq!(error.current_context().code(), "null_for_required_field");
    }

    #[test]
    fn folds_constant_if_without_emitting_select() {
        let program =
            parse_program("SET result = IF TRUE THEN 1 ELSE 2 END").expect("program must parse");
        let schema = schema(vec![Field::new("source", DataType::Int64, false)]);
        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![Field::new("result", DataType::Int64, false)],
        )
        .expect("constant IF must compile");

        assert!(
            compiled
                .instructions
                .iter()
                .all(|instruction| !matches!(instruction.kind, InstructionKind::Select { .. }))
        );
    }

    #[test]
    fn folds_statically_decided_case_branches() {
        let schema = schema(vec![
            Field::new("number", DataType::Int64, false),
            Field::new("kind", DataType::Utf8, false),
        ]);
        let result_field = vec![Field::new("result", DataType::Int64, false)];

        let dropped_false = parse_program(
            "SET result = CASE WHEN FALSE THEN 1 WHEN input.number = 0 THEN 2 ELSE 3 END",
        )
        .expect("program must parse");
        let compiled = compile_program_with_output_fields(
            &dropped_false,
            schema.clone(),
            result_field.clone(),
        )
        .expect("a statically false branch must compile");
        assert_eq!(select_arm_count(&compiled), 1);

        let stops_at_true = parse_program(
            "SET result = CASE WHEN input.number = 0 THEN 1 WHEN TRUE THEN 2 WHEN input.number = \
             1 THEN 3 ELSE 4 END",
        )
        .expect("program must parse");
        let compiled = compile_program_with_output_fields(
            &stops_at_true,
            schema.clone(),
            result_field.clone(),
        )
        .expect("a statically true branch must compile");
        assert_eq!(select_arm_count(&compiled), 1);

        let constant_operand =
            parse_program("SET result = CASE \"b\" WHEN \"a\" THEN 1 WHEN \"b\" THEN 2 ELSE 3 END")
                .expect("program must parse");
        let compiled = compile_program_with_output_fields(
            &constant_operand,
            schema.clone(),
            result_field.clone(),
        )
        .expect("a constant simple CASE must compile");
        assert_eq!(select_arm_count(&compiled), 0);

        let constant_operand_with_row_branch = parse_program(
            "SET result = CASE \"z\" WHEN \"a\" THEN 1 WHEN input.kind THEN 2 ELSE 3 END",
        )
        .expect("program must parse");
        let compiled = compile_program_with_output_fields(
            &constant_operand_with_row_branch,
            schema,
            result_field,
        )
        .expect("a partly folded simple CASE must compile");
        assert_eq!(select_arm_count(&compiled), 1);
    }

    #[test]
    fn propagates_sensitivity_from_conditional_conditions() {
        let program = parse_program("SET result = IF input.secret THEN 1 ELSE 0 END")
            .expect("program must parse");
        let input_schema = schema(vec![Field::new("secret", DataType::Boolean, false)]);
        let output_schema = with_output_fields(
            &input_schema,
            vec![Field::new("result", DataType::Int64, false)],
        );
        let error = compile_program_with_sensitive_output(
            &program,
            input_schema,
            sensitivity(&["secret"]),
            output_schema,
            SchemaSensitivity::default(),
        )
        .expect_err("sensitive condition must taint the CASE result");

        assert_eq!(error.current_context().code(), "sensitive_leak");
    }

    #[test]
    fn lowers_builtin_to_dedicated_instruction() {
        let program = parse_program("SET lowered = lower(input.name)").expect("must parse");
        let schema = schema(vec![Field::new("name", DataType::Utf8, true)]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![Field::new("lowered", DataType::Utf8, true)],
        )
        .expect("must compile");

        assert!(has_builtin(&compiled, BuiltinLowering::Lower));
    }

    #[test]
    fn compiles_internal_lookup_hash_map_binding_without_user_namespace() {
        let program = SpannedNode {
            inner: Program {
                filter: None,
                set: vec![(
                    FieldRef {
                        relay: "input".to_string(),
                        field: "enriched".to_string(),
                    },
                    SpannedNode {
                        inner: Expr::InternalFieldRef(InternalFieldRef {
                            namespace: InternalFieldNamespace::LookupHashMap,
                            field: "value_0".to_string(),
                        }),
                        span: (0..0).into(),
                    },
                )],
                invoke: Vec::new(),
            },
            span: (0..0).into(),
        };
        let input_schema = StdArc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)]));
        let output_schema = StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("enriched", DataType::Utf8, true),
        ]));
        let lookup_schema = StdArc::new(Schema::new(vec![Field::new(
            "value_0",
            DataType::Utf8,
            true,
        )]));

        let compiled = compile_program_for_bindings(
            &program,
            output_schema,
            [
                CompileBinding::writable("input", input_schema),
                CompileBinding::internal_readonly(
                    InternalFieldNamespace::LookupHashMap,
                    lookup_schema,
                ),
            ],
        )
        .expect("internal lookup binding must compile");

        assert!(
            compiled
                .input_schema
                .field_with_name("internal LOOKUP_HASH_MAP.value_0")
                .is_ok()
        );
    }

    #[test]
    fn header_functions_are_contextual_and_plural_reads_are_typed_vectors() {
        let parsed = parse_program("SET headers = read_headers(lower(input.name))")
            .expect("program must parse");
        let input_schema = schema(vec![Field::new("name", DataType::Utf8, false)]);
        let headers_type = DataType::List(StdArc::new(Field::new("item", DataType::Utf8, false)));
        let output_schema = with_output_fields(
            &input_schema,
            vec![Field::new("headers", headers_type.clone(), false)],
        );

        let error = compile_program_for_bindings(
            &parsed,
            output_schema.clone(),
            [CompileBinding::writable("input", input_schema.clone())],
        )
        .expect_err("header reads must be rejected outside an ingestor context");
        assert_eq!(
            error.current_context().code(),
            "unsupported_function_context"
        );

        let compiled = compile_program_with_options_for_bindings(
            &parsed,
            output_schema,
            [CompileBinding::writable("input", input_schema)],
            CompileOptions {
                allow_header_reads: true,
                ..CompileOptions::default()
            },
        )
        .expect("header reads must compile for a supported ingestor");
        assert_eq!(
            compiled
                .output_schema
                .field_with_name("headers")
                .unwrap()
                .data_type(),
            &headers_type
        );
    }

    #[test]
    fn write_header_is_only_valid_as_an_emitter_invocation() {
        let schema = schema(vec![Field::new("value", DataType::Utf8, false)]);
        let expression = parse_program("SET value = write_header(\"name\", input.value)")
            .expect("program must parse");
        let error = compile_program_with_options_for_bindings(
            &expression,
            schema.clone(),
            [CompileBinding::writable("input", schema.clone())],
            CompileOptions {
                header_writes: Some(HeaderValues::Text),
                ..CompileOptions::default()
            },
        )
        .expect_err("write_header must not be an expression");
        assert_eq!(error.current_context().code(), "invalid_side_effect_call");

        let invocation = parse_program("INVOKE write_header(\"name\", input.value)")
            .expect("program must parse");
        let error = compile_program_for_bindings(
            &invocation,
            schema,
            [CompileBinding::writable(
                "input",
                StdArc::new(Schema::new(vec![Field::new(
                    "value",
                    DataType::Utf8,
                    false,
                )])),
            )],
        )
        .expect_err("INVOKE must be rejected outside an emitter context");
        assert_eq!(error.current_context().code(), "unsupported_invoke_context");
    }

    #[test]
    fn write_header_values_take_exactly_the_types_the_emitter_declares() {
        const TYPED: &[nervix_models::HeaderValueType] = &[
            nervix_models::HeaderValueType {
                ty: nervix_models::PropertyType::String,
                carried_as: "String",
            },
            nervix_models::HeaderValueType {
                ty: nervix_models::PropertyType::I64,
                carried_as: "Number",
            },
            nervix_models::HeaderValueType {
                ty: nervix_models::PropertyType::Bytes,
                carried_as: "Binary",
            },
        ];
        let input_schema = schema(vec![
            Field::new("count", DataType::Int64, false),
            Field::new("flag", DataType::Boolean, false),
            Field::new("maybe", DataType::Int64, true),
        ]);
        let output_schema = schema(Vec::<Field>::new());
        let compile = |source: &str, values: HeaderValues| {
            let program = parse_program(source).assured("each test invocation parses");
            compile_program_with_options_for_bindings(
                &program,
                output_schema.clone(),
                [
                    CompileBinding::readonly("input", input_schema.clone()),
                    CompileBinding::writable("output", output_schema.clone()),
                ],
                CompileOptions {
                    header_writes: Some(values),
                    ..CompileOptions::default()
                },
            )
        };

        compile(
            "INVOKE write_header('count', input.count), write_header('digest', hex_decode('00'))",
            HeaderValues::Typed(TYPED),
        )
        .assured("an emitter that declares I64 and BYTES values accepts both");

        let text = compile(
            "INVOKE write_header('count', input.count)",
            HeaderValues::Text,
        )
        .expect_err("an emitter with text values refuses an integer value");
        assert_eq!(text.current_context().code(), "type_mismatch");
        assert_eq!(
            text.current_context().message,
            "write_header value must be STRING, found Int64"
        );

        let flag = compile(
            "INVOKE write_header('flag', input.flag)",
            HeaderValues::Typed(TYPED),
        )
        .expect_err("a value of an undeclared type is refused");
        assert_eq!(
            flag.current_context().message,
            "write_header value must be STRING, I64 or BYTES, found Boolean"
        );

        let name = compile(
            "INVOKE write_header(input.count, 'value')",
            HeaderValues::Typed(TYPED),
        )
        .expect_err("a header name is text whatever its values are");
        assert_eq!(
            name.current_context().message,
            "write_header name must be STRING, found Int64"
        );

        let nullable = compile(
            "INVOKE write_header('maybe', input.maybe)",
            HeaderValues::Typed(TYPED),
        )
        .expect_err("a header value of a declared type must be present for every row");
        assert_eq!(
            nullable.current_context().code(),
            "nullable_header_argument"
        );
        assert_eq!(
            nullable.current_context().message,
            "write_header value must not be nullable"
        );
    }

    #[test]
    fn write_header_requires_explicit_leakage_for_sensitive_arguments() {
        let input_schema = schema(vec![Field::new("secret", DataType::Utf8, false)]);
        let output_schema = schema(Vec::<Field>::new());
        for source in [
            "INVOKE write_header(input.secret, 'value')",
            "INVOKE write_header('Authorization', input.secret)",
        ] {
            let program = parse_program(source)
                .assured("each test invocation has two valid string expressions");
            let error = compile_program_with_options_for_bindings_with_sensitivity(
                &program,
                output_schema.clone(),
                SchemaSensitivity::default(),
                [
                    CompileBinding::readonly("input", input_schema.clone())
                        .with_sensitivity(sensitivity(&["secret"])),
                    CompileBinding::writable("output", output_schema.clone()),
                ],
                CompileOptions {
                    header_writes: Some(HeaderValues::Text),
                    ..CompileOptions::default()
                },
            )
            .expect_err("an implicit sensitive header leak must fail");
            assert_eq!(error.current_context().code(), "sensitive_leak");
        }

        let program = parse_program(
            "INVOKE write_header(leak_sensitive(input.secret), leak_sensitive(input.secret))",
        )
        .assured("the explicit leak test has two valid string expressions");
        compile_program_with_options_for_bindings_with_sensitivity(
            &program,
            output_schema,
            SchemaSensitivity::default(),
            [
                CompileBinding::readonly("input", input_schema)
                    .with_sensitivity(sensitivity(&["secret"])),
                CompileBinding::writable("output", schema(Vec::<Field>::new())),
            ],
            CompileOptions {
                header_writes: Some(HeaderValues::Text),
                ..CompileOptions::default()
            },
        )
        .assured("leak_sensitive explicitly permits sensitive header arguments");
    }

    #[test]
    fn rejects_set_target_missing_from_declared_output_schema() {
        let program = parse_program("SET extra = input.value").expect("must parse");
        let input_schema = StdArc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let output_schema = StdArc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));

        let error = compile_program_for_bindings(
            &program,
            output_schema,
            [CompileBinding::writable("input", input_schema)],
        )
        .expect_err("SET target outside declared output schema must fail");

        assert_eq!(error.current_context().code(), "unknown_set");
    }

    #[test]
    fn allows_declared_target_only_field() {
        let program = parse_program("SET total = input.value").expect("must parse");
        let input_schema = StdArc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, true),
            Field::new("unused_input", DataType::Utf8, true),
        ]));
        let output_schema = StdArc::new(Schema::new(vec![Field::new(
            "total",
            DataType::Int64,
            true,
        )]));

        let compiled = compile_program_for_bindings(
            &program,
            output_schema,
            [CompileBinding::writable("input", input_schema)],
        )
        .expect("declared computed output must compile");

        assert!(compiled.output_schema.field_with_name("total").is_ok());
    }

    #[derive(Clone, Copy)]
    enum SensitivityExpectation {
        Accepted,
        Rejected,
    }

    #[rstest]
    #[case::rejects_derived_sensitive_value_in_normal_output(
        "SET public_value = lower(input.secret)",
        "public_value",
        false,
        false,
        SensitivityExpectation::Rejected
    )]
    #[case::rejects_encoded_and_hashed_sensitive_value_in_normal_output(
        "SET public_value = hex_encode(sha256(bytes_from_utf8(input.secret)))",
        "public_value",
        false,
        false,
        SensitivityExpectation::Rejected
    )]
    #[case::accepts_sensitive_value_in_sensitive_output(
        "SET copy = input.secret",
        "copy",
        true,
        false,
        SensitivityExpectation::Accepted
    )]
    #[case::accepts_explicit_sensitive_leak(
        "SET public_value = leak_sensitive(input.secret)",
        "public_value",
        false,
        false,
        SensitivityExpectation::Accepted
    )]
    #[case::accepts_sensitive_external_output(
        "SET public_value = input.secret",
        "public_value",
        false,
        true,
        SensitivityExpectation::Accepted
    )]
    fn validates_assignment_sensitivity_policy(
        sensitive_string_input_schema: StdArc<Schema>,
        #[case] source: &str,
        #[case] output_field: &str,
        #[case] output_sensitive: bool,
        #[case] allow_sensitive_output: bool,
        #[case] expected: SensitivityExpectation,
    ) {
        let program = parse_program(source)
            .unwrap_or_else(|error| panic!("sensitivity case must parse: {error:#?}"));
        let output_schema = schema(vec![Field::new(output_field, DataType::Utf8, true)]);
        let output_sensitivity = if output_sensitive {
            sensitivity(&[output_field])
        } else {
            SchemaSensitivity::default()
        };
        let result = compile_program_with_options_for_bindings_with_sensitivity(
            &program,
            output_schema,
            output_sensitivity,
            [
                CompileBinding::writable("input", sensitive_string_input_schema)
                    .with_sensitivity(sensitivity(&["secret"])),
            ],
            CompileOptions {
                allow_sensitive_output,
                ..CompileOptions::default()
            },
        );

        match (expected, result) {
            (SensitivityExpectation::Accepted, Ok(_)) => {}
            (SensitivityExpectation::Rejected, Err(error)) => {
                assert_eq!(error.current_context().code(), "sensitive_leak");
            }
            (SensitivityExpectation::Accepted, Err(error)) => {
                panic!("sensitivity case should compile: {error:#}");
            }
            (SensitivityExpectation::Rejected, Ok(_)) => {
                panic!("sensitivity case should reject an implicit downgrade");
            }
        }
    }

    #[test]
    fn rejects_sensitive_passthrough_to_non_sensitive_output() {
        let program = SpannedNode {
            inner: Program {
                filter: None,
                set: Vec::new(),
                invoke: Vec::new(),
            },
            span: (0..0).into(),
        };
        let input_schema = schema(vec![Field::new("secret", DataType::Utf8, true)]);
        let output_schema = schema(vec![Field::new("secret", DataType::Utf8, true)]);

        let error = compile_program_with_sensitive_output(
            &program,
            input_schema,
            sensitivity(&["secret"]),
            output_schema,
            SchemaSensitivity::default(),
        )
        .expect_err("automatic sensitive passthrough into normal output must fail");

        assert_eq!(error.current_context().code(), "sensitive_leak");
    }

    #[test]
    fn allows_null_assignment_to_declared_optional_output_field() {
        let program = parse_program("SET maybe = NULL").expect("must parse");
        let input_schema = schema(Vec::<Field>::new());
        let output_schema = schema(vec![Field::new("maybe", DataType::Utf8, true)]);

        let compiled = compile_program_with_output(&program, input_schema, output_schema)
            .expect("must compile");

        assert!(compiled.instructions.iter().any(|instruction| {
            matches!(
                instruction.kind,
                InstructionKind::NullLiteral {
                    dst,
                    data_type: DataType::Utf8,
                } if dst.ty == RegisterType::Utf8
            )
        }));
    }

    #[test]
    fn rejects_null_assignment_to_required_output_field() {
        let program = parse_program("SET maybe = NULL").expect("must parse");
        let input_schema = schema(Vec::<Field>::new());
        let output_schema = schema(vec![Field::new("maybe", DataType::Utf8, false)]);

        let error = compile_program_with_output(&program, input_schema, output_schema)
            .expect_err("NULL cannot assign required output field");

        assert_eq!(error.current_context().code(), "null_for_required_field");
    }

    #[test]
    fn rejects_null_without_assignment_target_type() {
        let program = parse_program("WHERE NULL").expect("must parse");
        let schema = schema(Vec::<Field>::new());

        let error = compile_program(&program, schema).expect_err("untyped NULL must fail");

        assert_eq!(error.current_context().code(), "untyped_null");
    }

    #[test]
    fn lowers_upper_trim_and_length_builtins() {
        let schema = schema(vec![Field::new("name", DataType::Utf8, true)]);

        let upper_program = parse_program("SET uppered = upper(input.name)").expect("must parse");
        let upper = compile_program_with_output_fields(
            &upper_program,
            schema.clone(),
            vec![Field::new("uppered", DataType::Utf8, true)],
        )
        .expect("upper must compile");
        assert!(has_builtin(&upper, BuiltinLowering::Upper));

        let trim_program = parse_program("SET trimmed = trim(input.name)").expect("must parse");
        let trim = compile_program_with_output_fields(
            &trim_program,
            schema.clone(),
            vec![Field::new("trimmed", DataType::Utf8, true)],
        )
        .expect("trim must compile");
        assert!(has_builtin(&trim, BuiltinLowering::Trim));

        let length_program = parse_program("SET len = length(input.name)").expect("must parse");
        let length = compile_program_with_output_fields(
            &length_program,
            schema,
            vec![Field::new("len", DataType::Int64, true)],
        )
        .expect("length must compile");
        assert!(has_builtin(&length, BuiltinLowering::Length));
    }

    #[test]
    fn lowers_extended_builtins_to_dedicated_instructions() {
        let program = parse_program(
            "SET chosen = coalesce(input.primary, input.fallback), was_null = \
             is_null(input.primary), maybe = nullif(input.primary, input.fallback), magnitude = \
             abs(input.amount), has = contains(input.text, input.needle), starts = \
             starts_with(input.text, input.prefix), ends = ends_with(input.text, input.suffix)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("primary", DataType::Utf8, true),
            Field::new("fallback", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
            Field::new("text", DataType::Utf8, true),
            Field::new("needle", DataType::Utf8, true),
            Field::new("prefix", DataType::Utf8, true),
            Field::new("suffix", DataType::Utf8, true),
        ]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![
                Field::new("chosen", DataType::Utf8, true),
                Field::new("was_null", DataType::Boolean, true),
                Field::new("maybe", DataType::Utf8, true),
                Field::new("magnitude", DataType::Int64, true),
                Field::new("has", DataType::Boolean, true),
                Field::new("starts", DataType::Boolean, true),
                Field::new("ends", DataType::Boolean, true),
            ],
        )
        .expect("must compile");

        assert!(has_builtin(&compiled, BuiltinLowering::Coalesce));
        assert!(has_builtin(&compiled, BuiltinLowering::IsNull));
        assert!(has_builtin(&compiled, BuiltinLowering::NullIf));
        assert!(has_builtin(&compiled, BuiltinLowering::Abs));
        assert!(has_builtin(&compiled, BuiltinLowering::Contains));
        assert!(has_builtin(&compiled, BuiltinLowering::StartsWith));
        assert!(has_builtin(&compiled, BuiltinLowering::EndsWith));
    }

    #[test]
    fn remaps_single_live_temp_chain_to_one_slot() {
        let program =
            parse_program("SET lowered = lower(trim(upper(input.name)))").expect("must parse");
        let schema = schema(vec![Field::new("name", DataType::Utf8, true)]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![Field::new("lowered", DataType::Utf8, true)],
        )
        .expect("must compile");

        assert_eq!(compiled.layouts.temps.utf8, 1);
        assert_eq!(compiled.layouts.temps.int64, 0);
        assert_eq!(compiled.layouts.temps.float64, 0);
        assert_eq!(compiled.layouts.temps.boolean, 0);
    }

    #[test]
    fn keeps_multiple_temp_slots_when_values_are_live_together() {
        let program = parse_program("SET equal = lower(input.left) = lower(input.right)")
            .expect("must parse");
        let schema = schema(vec![
            Field::new("left", DataType::Utf8, true),
            Field::new("right", DataType::Utf8, true),
        ]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![Field::new("equal", DataType::Boolean, true)],
        )
        .expect("must compile");

        assert_eq!(compiled.layouts.temps.utf8, 2);
        assert_eq!(compiled.layouts.temps.boolean, 0);
    }

    #[test]
    fn invalidates_expression_cache_after_each_assignment() {
        let program =
            parse_program("SET lowered = lower(input.name), normalized = lower(input.name)")
                .expect("must parse");
        let schema = schema(vec![Field::new("name", DataType::Utf8, true)]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![
                Field::new("lowered", DataType::Utf8, true),
                Field::new("normalized", DataType::Utf8, true),
            ],
        )
        .expect("must compile");

        assert_eq!(
            compiled
                .instructions
                .iter()
                .filter(|instruction| {
                    matches!(
                        instruction.kind,
                        InstructionKind::Builtin {
                            lowering: BuiltinLowering::Lower,
                            ..
                        }
                    )
                })
                .count(),
            2
        );
    }

    #[test]
    fn compiles_repeated_set_targets_in_source_order() {
        let program = parse_program("SET output.amount = 1, output.amount = output.amount + 1")
            .expect("must parse");
        let input_schema = schema(Vec::<Field>::new());
        let output_schema = schema(vec![Field::new("amount", DataType::Int64, false)]);

        let compiled = compile_program_for_bindings(
            &program,
            output_schema,
            [
                CompileBinding::writeonly(
                    "output",
                    schema(vec![Field::new("amount", DataType::Int64, false)]),
                ),
                CompileBinding::readonly("input", input_schema),
            ],
        )
        .expect("sequential SET must compile");

        assert_eq!(
            compiled
                .instructions
                .iter()
                .filter(|instruction| {
                    matches!(
                        instruction.kind,
                        InstructionKind::Binary {
                            op: BinaryOp::Add,
                            ..
                        }
                    )
                })
                .count(),
            1
        );
    }

    #[test]
    fn rejects_required_output_that_stays_symbolically_uninitialized() {
        let program = parse_program("WHERE true").expect("must parse");
        let output_schema = schema(vec![Field::new("amount", DataType::Int64, false)]);

        let error = compile_program_for_bindings(
            &program,
            output_schema.clone(),
            [CompileBinding::writeonly("output", output_schema)],
        )
        .expect_err("required uninitialized output must fail validation");

        assert_eq!(
            error.current_context().code(),
            "uninitialized_required_field"
        );
    }

    #[test]
    fn folds_constant_pure_expressions_into_literals() {
        let program = parse_program("SET lowered = lower(' ABC '), has = contains('abc', 'b')")
            .expect("must parse");
        let schema = schema(Vec::<Field>::new());

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![
                Field::new("lowered", DataType::Utf8, true),
                Field::new("has", DataType::Boolean, true),
            ],
        )
        .expect("must compile");

        assert_eq!(
            compiled
                .instructions
                .iter()
                .filter(|instruction| matches!(instruction.kind, InstructionKind::Literal { .. }))
                .count(),
            2
        );
        assert!(compiled.instructions.iter().all(|instruction| {
            !matches!(
                instruction.kind,
                InstructionKind::Builtin {
                    lowering: BuiltinLowering::Lower | BuiltinLowering::Contains,
                    ..
                }
            )
        }));
    }

    #[test]
    fn folds_duration_arithmetic_through_its_lane_contracts_and_declines_where_a_lane_fails() {
        let duration = |nanoseconds| FoldedValue::NonNull(ScalarValue::Duration(nanoseconds));
        let integer = |value| FoldedValue::NonNull(ScalarValue::Int64(value));
        let second = 1_000_000_000;

        assert_eq!(
            fold_binary_expr(BinaryOp::Add, duration(10 * second), duration(5 * second)),
            Some(duration(15 * second))
        );
        assert_eq!(
            fold_binary_expr(BinaryOp::Sub, duration(5 * second), duration(10 * second)),
            Some(duration(-5 * second))
        );
        // A result the kernel's lane fails is not folded, so the operator executes and reports it.
        assert_eq!(
            fold_binary_expr(BinaryOp::Add, duration(i64::MAX), duration(1)),
            None
        );
        assert_eq!(
            fold_binary_expr(BinaryOp::Sub, duration(i64::MIN), duration(1)),
            None
        );
        assert_eq!(
            fold_unary_expr(UnaryOp::Neg, duration(30 * second)),
            Some(duration(-30 * second))
        );
        assert_eq!(fold_unary_expr(UnaryOp::Neg, duration(i64::MIN)), None);
        // Integer negation can fail too and has no folding arm, so it always executes.
        assert_eq!(fold_unary_expr(UnaryOp::Neg, integer(5)), None);
        assert_eq!(
            fold_unary_expr(
                UnaryOp::Not,
                FoldedValue::NonNull(ScalarValue::Boolean(true))
            ),
            Some(FoldedValue::NonNull(ScalarValue::Boolean(false)))
        );

        let floor = DatetimeFunction::DurationUnits {
            unit: DurationUnit::Second,
            rounding: UnitRounding::Floor,
        };
        let round = DatetimeFunction::DurationUnits {
            unit: DurationUnit::Second,
            rounding: UnitRounding::Round,
        };
        let to_days = DatetimeFunction::ToDuration(DurationUnit::Day);
        assert_eq!(
            fold_datetime_call(&floor, &[duration(-1_500_000_000)]),
            Some(integer(-2))
        );
        assert_eq!(
            fold_datetime_call(&round, &[duration(-1_500_000_000)]),
            Some(integer(-2))
        );
        assert_eq!(
            fold_datetime_call(&to_days, &[integer(2)]),
            Some(duration(2 * 86_400 * second))
        );
        assert_eq!(fold_datetime_call(&to_days, &[integer(106_752)]), None);
        // An argument of another shape declines to fold instead of guessing.
        assert_eq!(fold_datetime_call(&floor, &[integer(1)]), None);
        assert_eq!(fold_datetime_call(&to_days, &[duration(1)]), None);
        // No other datetime builtin folds: each reads a DATETIME, and no DATETIME is a literal.
        assert_eq!(
            fold_datetime_call(
                &DatetimeFunction::ToUnix(FixedTimeUnit::Second),
                &[integer(1)]
            ),
            None
        );
    }

    #[test]
    fn folds_nullif_with_the_equality_execution_uses() {
        // NaN is unequal to itself, so `nullif` keeps its first argument.
        let not_a_number = fold_builtin_call(
            &FunctionName::NullIf,
            &[
                FoldedValue::NonNull(ScalarValue::Float64(f64::NAN)),
                FoldedValue::NonNull(ScalarValue::Float64(f64::NAN)),
            ],
        );
        let Some(FoldedValue::NonNull(ScalarValue::Float64(value))) = &not_a_number else {
            panic!("nullif(NaN, NaN) must fold to its first argument, got {not_a_number:?}");
        };
        assert!(value.is_nan());

        // `0.0` equals `-0.0`, so `nullif` folds to a null of the argument type.
        assert_eq!(
            fold_builtin_call(
                &FunctionName::NullIf,
                &[
                    FoldedValue::NonNull(ScalarValue::Float64(0.0)),
                    FoldedValue::NonNull(ScalarValue::Float64(-0.0)),
                ],
            ),
            Some(FoldedValue::Null(RegisterType::Float64))
        );
        assert_eq!(
            fold_builtin_call(
                &FunctionName::NullIf,
                &[
                    FoldedValue::NonNull(ScalarValue::Utf8("ß".to_string())),
                    FoldedValue::NonNull(ScalarValue::Utf8("ß".to_string())),
                ],
            ),
            Some(FoldedValue::Null(RegisterType::Utf8))
        );
    }

    #[test]
    fn keeps_repeated_erroring_expressions_separate() {
        let program = parse_program(
            "SET first = input.amount / input.divisor, second = input.amount / input.divisor",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("amount", DataType::Int64, true),
            Field::new("divisor", DataType::Int64, true),
        ]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![
                Field::new("first", DataType::Int64, true),
                Field::new("second", DataType::Int64, true),
            ],
        )
        .expect("must compile");

        assert_eq!(
            compiled
                .instructions
                .iter()
                .filter(|instruction| {
                    matches!(
                        instruction.kind,
                        InstructionKind::Binary {
                            op: BinaryOp::Div,
                            ..
                        }
                    )
                })
                .count(),
            2
        );
    }

    #[test]
    fn can_disable_temp_register_remap() {
        let program =
            parse_program("SET lowered = lower(trim(upper(input.name)))").expect("must parse");
        let schema = schema(vec![Field::new("name", DataType::Utf8, true)]);
        let output_schema =
            with_output_fields(&schema, vec![Field::new("lowered", DataType::Utf8, true)]);

        let optimized =
            compile_program_with_output(&program, schema.clone(), output_schema.clone())
                .expect("must compile");
        let unoptimized = compile_program_with_options_for_bindings(
            &program,
            output_schema,
            [CompileBinding::writable("input", schema)],
            CompileOptions {
                optimize_temp_registers: false,
                ..CompileOptions::default()
            },
        )
        .expect("must compile");

        assert_eq!(optimized.layouts.temps.utf8, 1);
        assert_eq!(unoptimized.layouts.temps.utf8, 3);
    }

    #[test]
    fn eliminates_single_use_moves_and_dead_pure_temps() {
        let literal = RegisterRef::new(RegisterSpace::Temp, RegisterType::Utf8, 0);
        let lowered = RegisterRef::new(RegisterSpace::Temp, RegisterType::Utf8, 1);
        let dead = RegisterRef::new(RegisterSpace::Temp, RegisterType::Utf8, 2);
        let output = RegisterRef::new(RegisterSpace::Output, RegisterType::Utf8, 0);
        let outputs = vec![OutputBinding {
            output_index: 0,
            name: "lowered".to_string(),
            reg: output,
        }];
        let mut instructions = vec![
            Instruction {
                kind: InstructionKind::Literal {
                    dst: literal,
                    value: ScalarValue::Utf8("ABC".to_string()),
                },
                span: (0..0).into(),
                selection: None,
            },
            Instruction {
                kind: InstructionKind::Builtin {
                    dst: lowered,
                    lowering: BuiltinLowering::Lower,
                    inputs: vec![literal],
                },
                span: (0..0).into(),
                selection: None,
            },
            Instruction {
                kind: InstructionKind::Move {
                    dst: output,
                    input: lowered,
                },
                span: (0..0).into(),
                selection: None,
            },
            Instruction {
                kind: InstructionKind::Literal {
                    dst: dead,
                    value: ScalarValue::Utf8("unused".to_string()),
                },
                span: (0..0).into(),
                selection: None,
            },
        ];

        optimize_instructions(&mut instructions, &outputs, None);

        assert_eq!(instructions.len(), 2);
        assert!(
            instructions
                .iter()
                .all(|instruction| { !matches!(instruction.kind, InstructionKind::Move { .. }) })
        );
        assert!(instructions.iter().any(|instruction| {
            matches!(
                instruction.kind,
                InstructionKind::Builtin {
                    dst,
                    lowering: BuiltinLowering::Lower,
                    ..
                } if dst == output
            )
        }));
        assert!(
            instructions
                .iter()
                .all(|instruction| { instruction.kind.output() != dead })
        );
    }

    #[test]
    fn keeps_dead_erroring_temps_to_preserve_side_effects() {
        let lhs = RegisterRef::new(RegisterSpace::Input, RegisterType::Int64, 0);
        let rhs = RegisterRef::new(RegisterSpace::Input, RegisterType::Int64, 1);
        let dead = RegisterRef::new(RegisterSpace::Temp, RegisterType::Int64, 0);
        let mut instructions = vec![Instruction {
            kind: InstructionKind::Binary {
                dst: dead,
                left: lhs,
                right: rhs,
                op: BinaryOp::Div,
            },
            span: (0..0).into(),
            selection: None,
        }];

        optimize_instructions(&mut instructions, &[], None);

        assert_eq!(instructions.len(), 1);
        assert!(matches!(
            instructions[0].kind,
            InstructionKind::Binary {
                dst,
                op: BinaryOp::Div,
                ..
            } if dst == dead
        ));
    }

    #[test]
    fn temp_remapping_keeps_the_selection_live_through_boolean_output() {
        let mask = RegisterRef::new(RegisterSpace::Temp, RegisterType::Boolean, 0);
        let output = RegisterRef::new(RegisterSpace::Temp, RegisterType::Boolean, 1);
        let text = RegisterRef::new(RegisterSpace::Input, RegisterType::Utf8, 0);
        let pattern = RegisterRef::new(RegisterSpace::Input, RegisterType::Utf8, 1);
        let mut instructions = vec![
            Instruction {
                kind: InstructionKind::Literal {
                    dst: mask,
                    value: ScalarValue::Boolean(true),
                },
                span: (0..0).into(),
                selection: None,
            },
            Instruction {
                kind: InstructionKind::Builtin {
                    dst: output,
                    lowering: BuiltinLowering::Regexp(RegexpCall::reading_pattern_argument(
                        RegexpFunction::Like,
                    )),
                    inputs: vec![text, pattern],
                },
                span: (0..0).into(),
                selection: Some(mask),
            },
        ];
        let mut layout = crate::ir::RegisterLayout {
            boolean: 2,
            ..crate::ir::RegisterLayout::default()
        };

        remap_temp_registers(&mut instructions, &mut layout);

        let Instruction {
            kind: InstructionKind::Builtin { dst, .. },
            selection: Some(selection),
            ..
        } = &instructions[1]
        else {
            panic!("masked Boolean instruction must remain");
        };
        assert_ne!(*dst, *selection);
    }

    #[test]
    fn compiles_supported_unary_operations() {
        let program =
            parse_program("SET neg = -input.amount, inv = NOT input.active").expect("must parse");
        let schema = schema(vec![
            Field::new("amount", DataType::Int64, true),
            Field::new("active", DataType::Boolean, true),
        ]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![
                Field::new("neg", DataType::Int64, true),
                Field::new("inv", DataType::Boolean, true),
            ],
        )
        .expect("must compile");

        assert!(compiled.instructions.iter().any(|instruction| {
            matches!(
                instruction.kind,
                InstructionKind::Unary {
                    op: UnaryOp::Neg,
                    ..
                }
            )
        }));
        assert!(compiled.instructions.iter().any(|instruction| {
            matches!(
                instruction.kind,
                InstructionKind::Unary {
                    op: UnaryOp::Not,
                    ..
                }
            )
        }));
    }

    #[test]
    fn rejects_unsupported_cast_source_type() {
        let program =
            parse_program("SET created = CAST::<I64>(input.created)").expect("must parse");
        let schema = StdArc::new(Schema::new(vec![Field::new(
            "created",
            DataType::Date32,
            true,
        )]));

        let error = compile_program(&program, schema).expect_err("must fail");
        assert_eq!(error.current_context().code(), "unsupported_cast");
    }

    #[test]
    fn bytes_and_text_require_explicit_conversion_functions() {
        let program = parse_program("SET raw = CAST::<BYTES>(input.text)")
            .assured("the cast expression uses valid Plexus syntax");
        let input = schema(vec![Field::new("text", DataType::Utf8, false)]);
        let result = compile_program_with_output_fields(
            &program,
            input,
            vec![Field::new("raw", DataType::Binary, false)],
        );
        let Err(error) = result else {
            panic!("implicit text to BYTES conversion must fail");
        };
        assert_eq!(error.current_context().code(), "unsupported_cast");
    }

    #[test]
    fn rejects_non_boolean_filter() {
        let program =
            parse_program("SET value = input.amount WHERE input.amount").expect("must parse");
        let schema = schema(vec![Field::new("amount", DataType::Int64, true)]);

        let error = compile_program_with_output_fields(
            &program,
            schema,
            vec![Field::new("value", DataType::Int64, true)],
        )
        .expect_err("must fail");
        assert_eq!(error.current_context().code(), "invalid_filter");
    }

    #[test]
    fn rejects_non_utf8_builtin_argument() {
        let program = parse_program("SET bad = upper(input.amount)").expect("must parse");
        let schema = schema(vec![Field::new("amount", DataType::Int64, true)]);

        let error = compile_program_with_output_fields(
            &program,
            schema,
            vec![Field::new("bad", DataType::Utf8, true)],
        )
        .expect_err("must fail");
        assert_eq!(error.current_context().code(), "unsupported_function");
        assert!(
            error
                .current_context()
                .message
                .contains("requires Utf8 input")
        );
    }

    #[test]
    fn rejects_invalid_extended_builtin_arguments() {
        let mixed =
            parse_program("SET bad = coalesce(input.amount, input.name)").expect("must parse");
        let mixed_schema = schema(vec![
            Field::new("amount", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]);
        let mixed_error = compile_program_with_output_fields(
            &mixed,
            mixed_schema,
            vec![Field::new("bad", DataType::Utf8, true)],
        )
        .expect_err("must fail");
        assert_eq!(mixed_error.current_context().code(), "type_mismatch");

        let abs = parse_program("SET bad = abs(input.name)").expect("must parse");
        let abs_schema = schema(vec![Field::new("name", DataType::Utf8, true)]);
        let abs_error = compile_program_with_output_fields(
            &abs,
            abs_schema,
            vec![Field::new("bad", DataType::Int64, true)],
        )
        .expect_err("must fail");
        assert_eq!(abs_error.current_context().code(), "unsupported_function");
        assert!(
            abs_error
                .current_context()
                .message
                .contains("requires numeric input")
        );

        let unknown = parse_program("SET bad = mystery(input.name)").expect("must parse");
        let unknown_schema = schema(vec![Field::new("name", DataType::Utf8, true)]);
        let unknown_error = compile_program_with_output_fields(
            &unknown,
            unknown_schema,
            vec![Field::new("bad", DataType::Utf8, true)],
        )
        .expect_err("must fail");
        assert_eq!(unknown_error.current_context().code(), "unknown_function");
        assert!(unknown_error.current_context().message.contains("mystery"));
    }

    #[test]
    fn rejects_invalid_binary_operators_for_operand_type() {
        let bool_program = parse_program("SET bad = input.left > input.right").expect("must parse");
        let bool_schema = schema(vec![
            Field::new("left", DataType::Boolean, true),
            Field::new("right", DataType::Boolean, true),
        ]);
        let bool_error = compile_program_with_output_fields(
            &bool_program,
            bool_schema,
            vec![Field::new("bad", DataType::Boolean, true)],
        )
        .expect_err("must fail");
        assert_eq!(bool_error.current_context().code(), "unsupported_binary");

        let numeric_program =
            parse_program("SET bad = input.left AND input.right").expect("must parse");
        let numeric_schema = schema(vec![
            Field::new("left", DataType::Int64, true),
            Field::new("right", DataType::Int64, true),
        ]);
        let numeric_error = compile_program_with_output_fields(
            &numeric_program,
            numeric_schema,
            vec![Field::new("bad", DataType::Boolean, true)],
        )
        .expect_err("must fail");
        assert_eq!(numeric_error.current_context().code(), "unsupported_binary");
    }

    #[test]
    fn regex_calls_prepare_constant_patterns_once_and_read_the_rest_per_row() {
        let program = parse_program(
            "SET literal = regexp_like(input.text, 'a+'), folded = regexp_substr(input.text, \
             lower('B+')), per_message = regexp_replace(input.text, input.pattern, 'x'), unclosed \
             = regexp_like(input.text, '(')",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("pattern", DataType::Utf8, true),
        ]);

        let compiled = compile_program_with_output_fields(
            &program,
            schema,
            vec![
                Field::new("literal", DataType::Boolean, true),
                Field::new("folded", DataType::Utf8, true),
                Field::new("per_message", DataType::Utf8, true),
                Field::new("unclosed", DataType::Boolean, true),
            ],
        )
        .expect("an invalid constant pattern is reported per row, not when compiling");

        let mut calls = Vec::new();
        for instruction in &compiled.instructions {
            if let InstructionKind::Builtin {
                lowering: BuiltinLowering::Regexp(call),
                inputs,
                ..
            } = &instruction.kind
            {
                calls.push((call, inputs.len()));
            }
        }
        let [literal, folded, per_message, unclosed] = calls.as_slice() else {
            panic!("four regex calls lower to four regex builtins, found {calls:?}");
        };

        let PatternSource::Constant(pattern) = &literal.0.pattern else {
            panic!("a literal pattern is prepared when the program is compiled");
        };
        assert_eq!(literal.0.function, RegexpFunction::Like);
        assert_eq!(pattern.text(), "a+");
        assert!(pattern.is_valid());
        assert_eq!(literal.1, 1, "a prepared pattern is not read from an input");

        let PatternSource::Constant(pattern) = &folded.0.pattern else {
            panic!("a pattern folded from literals is prepared when the program is compiled");
        };
        assert_eq!(folded.0.function, RegexpFunction::Substr);
        assert_eq!(pattern.text(), "b+");
        assert_eq!(folded.1, 1);

        assert_eq!(per_message.0.function, RegexpFunction::Replace);
        assert!(matches!(per_message.0.pattern, PatternSource::Argument(_)));
        assert_eq!(per_message.1, 3, "a per-row pattern is read from its input");

        let PatternSource::Constant(pattern) = &unclosed.0.pattern else {
            panic!("an invalid literal pattern is still a constant pattern");
        };
        assert_eq!(pattern.text(), "(");
        assert!(!pattern.is_valid());
        assert_eq!(unclosed.1, 1);
    }

    #[test]
    fn numeric_literals_infer_exact_types_from_context_and_check_range() {
        let input = schema(vec![
            Field::new("i8_col", DataType::Int8, false),
            Field::new("i16_col", DataType::Int16, false),
            Field::new("i32_col", DataType::Int32, false),
            Field::new("i64_col", DataType::Int64, false),
            Field::new("u8_col", DataType::UInt8, false),
            Field::new("u16_col", DataType::UInt16, false),
            Field::new("u32_col", DataType::UInt32, false),
            Field::new("u64_col", DataType::UInt64, false),
            Field::new("f32_col", DataType::Float32, false),
            Field::new("f64_col", DataType::Float64, false),
            Field::new("flag", DataType::Boolean, false),
        ]);

        for filter in [
            "WHERE input.i8_col = -128 AND input.i8_col <= 127",
            "WHERE input.i16_col = -32768 AND input.i16_col <= 32767",
            "WHERE input.i32_col = -2147483648 AND input.i32_col <= 2147483647",
            "WHERE input.i64_col = 42 AND -1 < input.i64_col",
            "WHERE input.u8_col = 0 AND input.u8_col = 255",
            "WHERE input.u16_col = 65535",
            "WHERE input.u32_col = 3 AND 3 = input.u32_col",
            "WHERE input.u32_col = 1 + 2 AND input.u32_col + 1 = 4",
            "WHERE input.u32_col IN (0, 1, 2, 4294967295)",
            "WHERE input.u32_col BETWEEN 0 AND 10",
            "WHERE CASE input.u32_col WHEN 0 THEN TRUE WHEN 3 THEN FALSE ELSE TRUE END",
            "WHERE input.u32_col = CASE WHEN input.flag THEN 1 ELSE 2 END",
            "WHERE input.u32_col = coalesce(input.u32_col, 7)",
            "WHERE input.u32_col = greatest(input.u32_col, 5)",
            "WHERE input.u32_col = clamp(input.u32_col, 0, 10)",
            "WHERE input.u32_col = nullif(input.u32_col, 7)",
            "WHERE bitwise_and(input.u16_col, 255) = 0",
            "WHERE contains([input.u8_col, 0], 1)",
            "WHERE input.f32_col * 0.5 > 1.0",
            "WHERE input.u64_col = 9223372036854775807",
            "WHERE input.f32_col = 1.5 AND input.f32_col > -0.25",
            "WHERE input.f64_col = 1.5",
            // Unconstrained literals fall back to I64 / F64.
            "WHERE 1 + 2 = 3 AND 1.5 < 2.5",
            // Same literal inferred at two different types keeps distinct CSE entries.
            "WHERE input.u32_col = 3 AND input.i64_col = 3",
            // Explicit CAST retains its own inner literal type (I64 -> U32).
            "WHERE input.u32_col = CAST::<U32>(3)",
        ] {
            let parsed = parse_program(filter).unwrap_or_else(|e| panic!("{filter}: {e:?}"));
            let predicate = parsed
                .inner
                .filter
                .as_ref()
                .assured("WHERE lowers to a filter");
            compile_predicate_with_options_for_bindings(
                predicate,
                [CompileBinding::readonly("input", input.clone())],
                PredicateCompileOptions::default(),
            )
            .unwrap_or_else(|e| panic!("{filter} must compile: {e:?}"));
        }

        // Range checks fail at compile time with numeric_literal_out_of_range.
        for filter in [
            "WHERE input.i8_col = 128",
            "WHERE input.i8_col = -129",
            "WHERE input.u8_col = -1",
            "WHERE input.u8_col = 256",
            "WHERE input.u32_col = -1",
            "WHERE input.u32_col = 4294967296",
            "WHERE input.u32_col IN (0, -1)",
            "WHERE input.u32_col BETWEEN -1 AND 3",
            "WHERE input.f32_col = 350000000000000000000000000000000000000.0",
            // A nonzero literal never becomes zero, exactly as a conversion into F32 refuses it.
            "WHERE input.f32_col = 0.00000000000000000000000000000000000000000000000001",
            "WHERE input.f32_col = -0.00000000000000000000000000000000000000000000000001",
        ] {
            let parsed = parse_program(filter).unwrap_or_else(|e| panic!("{filter}: {e:?}"));
            let predicate = parsed
                .inner
                .filter
                .as_ref()
                .assured("WHERE lowers to a filter");
            let error = compile_predicate_with_options_for_bindings(
                predicate,
                [CompileBinding::readonly("input", input.clone())],
                PredicateCompileOptions::default(),
            )
            .expect_err(&format!("{filter} must fail range check"));
            assert_eq!(
                error.current_context().code(),
                "numeric_literal_out_of_range",
                "{filter}"
            );
        }

        // Cross-family literals (int vs float) and typed-vs-typed remain strict TypeMismatch.
        for filter in [
            "WHERE input.f32_col = 1",
            "WHERE input.u32_col = 1.5",
            "WHERE input.u32_col = input.i64_col",
            "WHERE input.f32_col = input.f64_col",
        ] {
            let parsed = parse_program(filter).unwrap_or_else(|e| panic!("{filter}: {e:?}"));
            let predicate = parsed
                .inner
                .filter
                .as_ref()
                .assured("WHERE lowers to a filter");
            let error = compile_predicate_with_options_for_bindings(
                predicate,
                [CompileBinding::readonly("input", input.clone())],
                PredicateCompileOptions::default(),
            )
            .expect_err(&format!("{filter} must fail strict type check"));
            assert_eq!(error.current_context().code(), "type_mismatch", "{filter}");
        }

        // SET assignments infer target numeric types directly, a list's elements included.
        let assign =
            parse_program("SET out_u32 = 7, out_i8 = -128, out_f32 = 2.5, out_pair = [0.0, -1.5]")
                .expect("must parse");
        compile_program_with_output_fields(
            &assign,
            input.clone(),
            vec![
                Field::new("out_u32", DataType::UInt32, false),
                Field::new("out_i8", DataType::Int8, false),
                Field::new("out_f32", DataType::Float32, false),
                Field::new(
                    "out_pair",
                    DataType::FixedSizeList(
                        StdArc::new(Field::new("item", DataType::Float32, false)),
                        2,
                    ),
                    false,
                ),
            ],
        )
        .expect("SET numeric literal assignments must infer target types");

        // UDF arguments infer parameter numeric types directly.
        let mut udf_signatures = UdfSignatures::default();
        udf_signatures.insert(
            "takes_u32",
            UdfSignature {
                arguments: vec![UdfParameter {
                    data_type: DataType::UInt32,
                    optional: false,
                }],
                return_type: DataType::Boolean,
                return_optional: false,
                volatile: false,
            },
        );
        let udf_call = parse_program("WHERE udf::takes_u32(3)").expect("must parse");
        compile_predicate_with_options_for_bindings(
            udf_call.inner.filter.as_ref().assured("WHERE filter"),
            [CompileBinding::readonly("input", input)],
            PredicateCompileOptions {
                udf_signatures,
                ..PredicateCompileOptions::default()
            },
        )
        .expect("UDF argument must infer U32 literal");
    }
}

#[cfg(test)]
#[path = "compiler_comparison_tests.rs"]
mod comparison_tests;
#[cfg(test)]
#[path = "compiler_numeric_function_tests.rs"]
mod numeric_function_tests;

#[cfg(test)]
#[path = "compiler_collection_function_tests.rs"]
mod collection_function_tests;

#[cfg(test)]
#[path = "compiler_text_search_tests.rs"]
mod text_search_tests;
