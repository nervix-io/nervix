//! The Nervix expression VM: compile an expression program once, execute it over Arrow batches.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The instruction IR and its register layout, compilation into it, the semantics of
//!   every operator, cast and builtin, and execution over a typed batch with per-row error masks.
//! - **Depends on.** The vocabulary, and the bounded executor that admits the executions it runs
//!   off the caller's task.
//! - **Must not know.** Relays, branches, connectors, schedules or the registry. It runs one
//!   program against the bindings it was handed.
//!
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

/// Expands a consumer over the ordinary scalar types stored in typed VM registers.
///
/// Each type's Arrow data type is written as tokens, so a consumer can match it as a pattern and
/// build it as a value. Datetime and generic arrays have distinct Arrow type and ownership rules,
/// so their handling remains next to those rules in each consumer.
macro_rules! with_typed_registers {
    ($consumer:ident) => {
        $consumer! {
            UInt8 => uint8, set_uint8, as_uint8, UInt8Array, [DataType::UInt8];
            Int8 => int8, set_int8, as_int8, Int8Array, [DataType::Int8];
            UInt16 => uint16, set_uint16, as_uint16, UInt16Array, [DataType::UInt16];
            Int16 => int16, set_int16, as_int16, Int16Array, [DataType::Int16];
            UInt32 => uint32, set_uint32, as_uint32, UInt32Array, [DataType::UInt32];
            Int32 => int32, set_int32, as_int32, Int32Array, [DataType::Int32];
            UInt64 => uint64, set_uint64, as_uint64, UInt64Array, [DataType::UInt64];
            Int64 => int64, set_int64, as_int64, Int64Array, [DataType::Int64];
            Float32 => float32, set_float32, as_float32, Float32Array, [DataType::Float32];
            Float64 => float64, set_float64, as_float64, Float64Array, [DataType::Float64];
            Boolean => boolean, set_boolean, as_boolean, BooleanArray, [DataType::Boolean];
            Utf8 => utf8, set_utf8, as_utf8, StringArray, [DataType::Utf8];
            Binary => binary, set_binary, as_binary, BinaryArray, [DataType::Binary];
            Duration => duration, set_duration, as_duration, DurationNanosecondArray,
                [DataType::Duration(arrow_schema::TimeUnit::Nanosecond)];
        }
    };
}

mod batch;
mod bytes;
mod cast;
mod compiler;
mod conversion;
mod count;
mod datetime;
mod decimal;
mod error;
mod extremum;
mod frontend;
mod ip_address;
mod ir;
mod json;
mod list_shape;
mod list_statistics;
mod membership;
mod node_predicate;
mod numeric;
mod operand;
pub mod program;
mod regexp;
mod runtime;
mod semantics;
mod settings;
mod text_column;
mod text_search;
mod total;
mod url_component;
pub mod window;

pub use batch::{TypedArray, TypedBatch};
pub use cast::{CastTarget, ConversionKind, ListCast};
pub use compiler::{
    CompileBinding, CompileNamespace, CompileOptions, InferredSetField, OutputMode,
    PredicateCompileOptions, SchemaSensitivity, UdfParameter, UdfSignature, UdfSignatures,
    compile_deterministic_predicate, compile_predicate_with_options_for_bindings, compile_program,
    compile_program_for_bindings, compile_program_for_bindings_with_sensitivity,
    compile_program_for_relay, compile_program_for_relays, compile_program_with_options,
    compile_program_with_options_for_bindings,
    compile_program_with_options_for_bindings_with_sensitivity,
    compile_program_with_options_for_relay, compile_program_with_options_for_relays,
    infer_set_expr_types_for_bindings, infer_set_expr_types_for_bindings_with_udfs,
};
pub use conversion::{
    ClosestFloat, ConversionFailure, Disclosure, closest_f32, read_datetime, read_decimal,
};
pub use datetime::{
    DatetimeField, DatetimeFormat, DatetimeParser, DayPadding, FormatDefect, FormatDirective,
    FractionDigits, NameLength, OffsetStyle, Padding, ParseFormat, ParserZoneMismatch,
    TextExpectation, UnreadableText, Zone, ZoneDirective,
};
pub use error::{
    BytesOperation, CollectionLimit, CompileError, CompileErrorCode, DatetimeOperation,
    DecimalOperation, DivisionOperation, DurationOperation, ErrorCode, FloatOperation,
    IntegerOperation, IpOperation, RowErrorLengths, RowErrorMask, RowErrors, RuntimeError,
    ShiftOperation, SideError, SideErrorReason, TextOperation, UrlOperation,
};
pub use extremum::{ClampBoundsDefect, Extremum};
pub use frontend::{
    ArgumentCount, AssignmentTargetSet, AssignmentTypes, DatetimeLiteral, DeclaredResult,
    FrontendError, FrontendErrorKind, FrontendResult, KeyInput, SemanticScopePolicy,
    lower_assignment_value, lower_declared_route_construction, lower_expression,
    lower_finalized_output_filter, lower_generated_route, lower_parametrization,
    lower_processor_key, lower_route_construction, lower_set_only_route, lower_state_row_update,
    lower_transforming_route,
};
pub use ip_address::{IpFamily, IpNetwork, NetworkDefect, NetworkSource};
pub use ir::{
    CompiledPredicate, CompiledProgram, DeterministicPredicate, InputBinding, Instruction,
    InstructionKind, InvocationBinding, OutputBinding, RegisterLayout, RegisterLayouts,
    RegisterRef, RegisterSpace, RegisterType, ScalarValue,
};
pub use json::{
    JsonDefect, JsonExtraction, JsonKind, JsonOperation, JsonOutput, JsonPlace, JsonScanOutput,
    JsonTarget, JsonTargetDefect, MAX_DOCUMENT_BYTES, MAX_DOCUMENT_DEPTH,
};
pub use list_statistics::{
    FloatListStatistic, ListDispersion, ListExtremum, ListPercentile, ListQuantile, ListStatistic,
    ListStatisticName,
};
pub use membership::{MembershipSet, SMALL_SET_CAPACITY};
pub use node_predicate::{NodePredicate, NodePredicateError};
pub use regexp::{
    COMPILED_PATTERN_SIZE_LIMIT, ConstantPattern, DynamicPatternStatistics, DynamicPatterns,
    PatternSource, RegexpCall, RegexpFunction,
};
pub use runtime::{
    DeterministicPredicateResult, ExecutionContext, ExecutionResult, FunctionExecutionPolicy,
    FunctionInjector, FunctionInvocation, InjectedResult, PredicateExecutionResult, RowSelection,
    execute_deterministic_predicate, execute_predicate_in_context,
    execute_program_with_selection_in_context,
};
pub use semantics::{
    BinaryDescriptor, BuiltinDescriptor, BuiltinLowering, CastDescriptor, DependencyScope,
    ExpressionSemantics, ListArithmetic, NullPropagation, OperationSemantics, UnaryDescriptor,
    Volatility, binary_descriptor, binary_op_semantics, binary_output_type, builtin_descriptor,
    builtin_function_semantics, builtin_signature, cast_descriptor, cast_semantics, expr_semantics,
    unary_descriptor, unary_op_semantics,
};
pub use settings::{
    VmDynamicPatternCacheCapacity, VmInlineRowLimit, VmPatternSetsPerBatch,
    VmRegexSearchCacheBytes, VmSettingOverrides, VmSettings, VmSettingsError,
};

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_support {
    use crate::{
        SemanticScopePolicy, lower_route_construction,
        program::{Program, SpannedNode},
    };

    pub(crate) fn parse_program(source: &str) -> Result<SpannedNode<Program>, String> {
        let construction =
            nervix_plexus::parse_route_construction(source).map_err(|error| error.to_string())?;
        lower_route_construction(
            &construction,
            SemanticScopePolicy::read_write("input", "input"),
        )
        .map_err(|error| error.to_string())
    }
}
