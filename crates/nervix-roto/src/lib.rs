//! The Roto host for user-defined functions, injected into the expression VM.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Compiling a planned UDF program within the compile budget its caller commits, the
//!   watchdog setting and the check that bounds a call, and the `FunctionInjector` that returns
//!   results to the VM as typed Arrow arrays.
//! - **Depends on.** The VM, the vocabulary, and the node's bounded executor, whose control
//!   semaphore admits its compilations off the caller's task.
//! - **Must not know.** Relays, branches or the graph a UDF is invoked from. It answers a call.
//!
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

#[cfg(test)]
mod properties;
mod settings;

use std::{cell::RefCell, fmt, panic::AssertUnwindSafe, time::Duration};

use ahash::{HashMap, HashMapExt};
use arch_into::ArchInto as _;
use arrow_arith::boolean;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Datum, DurationNanosecondArray, FixedSizeListArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray,
    StringArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    new_null_array,
    types::{
        ArrowPrimitiveType, DurationNanosecondType, Float32Type, Float64Type, Int8Type, Int16Type,
        Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_schema::{DataType, TimeUnit};
use arrow_select::{nullif::nullif, zip::zip};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto;
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, MemoryClass};
use nervix_models::{
    DurationLiteralUnit, DurationValue, ParseAsType, Timestamp, UdfArgument, UdfLanguage, UdfName,
    UdfReturn,
};
use nervix_primitives::{
    sync::{Arc, StdArc, blocking::Mutex},
    time::Instant,
};
use nervix_recovery::Discarded as _;
use nervix_vm::{
    ErrorCode, FunctionExecutionPolicy, FunctionInjector, InjectedResult, RowErrorMask,
    RowSelection, RuntimeError, SideError, SideErrorReason, TypedArray, UdfParameter, UdfSignature,
    UdfSignatures,
    program::{FunctionName, Span},
};
use regex::Regex;
use roto::{
    Runtime, TypedFunc, library,
    load::FileTree,
    runtime::{RegistrationError, context::NoCtx, items::Registerable},
    value::{RotoString, Val},
};
pub use settings::{UdfSettings, UdfSettingsError, UdfWatchdog};
use thiserror::Error;

const RESERVED_PREFIX: &str = "__nervix_";

/// Engine input selected from a validated UDF declaration before runtime activation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdfProgram {
    pub name: UdfName,
    pub language: UdfLanguage,
    pub arguments: Vec<UdfArgument>,
    pub returns: UdfReturn,
    pub volatile: bool,
    pub code: String,
    pub code_hash: String,
}

impl UdfProgram {
    /// Non-security BLAKE3: identifies admitted UDF source; execution policy remains independent.
    pub fn new(
        name: UdfName,
        language: UdfLanguage,
        arguments: Vec<UdfArgument>,
        returns: UdfReturn,
        volatile: bool,
        code: String,
    ) -> Self {
        let code_hash = blake3::hash(code.as_bytes()).to_hex().to_string();
        Self {
            name,
            language,
            arguments,
            returns,
            volatile,
            code,
            code_hash,
        }
    }
}

#[derive(Debug, Error)]
pub enum UdfError {
    #[error("failed to initialize the ROTO_0_13 runtime")]
    RuntimeRegistration {
        #[source]
        source: RegistrationError,
    },
    #[error("UDF '{name}' uses reserved identifier prefix '__nervix_'")]
    ReservedIdentifier { name: String },
    #[error("{function}() requires VOLATILE")]
    VolatileRequired { function: &'static str },
    #[error("Roto compilation failed:\n{diagnostics}")]
    Compile { diagnostics: String },
    #[error("Roto test block failed")]
    TestsFailed,
    #[error(
        "Roto compile and test budget {} ({limit:?}) was exceeded",
        nervix_models::ClusterParameterKey::UdfCompileBudget
    )]
    CompileBudgetExceeded { limit: Duration },
    #[error("the node's bounded execution did not compile the UDFs")]
    CompileExecution,
    #[error("the caller stopped waiting between two UDF compilations")]
    CompileCancelled,
    #[error("Roto entry signature is invalid: {0}")]
    Signature(String),
    /// An argument of a `DECIMAL` type, which no Roto column bridge reads.
    #[error(
        "UDF '{name}' cannot take DECIMAL argument '{argument}': a UDF does not read a DECIMAL"
    )]
    DecimalArgument { name: String, argument: String },
    /// A `DECIMAL` result, which no Roto column bridge writes.
    #[error("UDF '{name}' cannot return a DECIMAL: a UDF does not write a DECIMAL")]
    DecimalReturn { name: String },
}

#[derive(Clone)]
struct Column(ArrayRef);

impl fmt::Debug for Column {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Column")
            .field("data_type", self.0.data_type())
            .field("len", &self.0.len())
            .finish()
    }
}

impl PartialEq for Column {
    fn eq(&self, other: &Self) -> bool {
        StdArc::ptr_eq(&self.0, &other.0)
    }
}

macro_rules! column_type {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq)]
        struct $name(Column);
    };
}

column_type!(U8Column);
column_type!(I8Column);
column_type!(U16Column);
column_type!(I16Column);
column_type!(U32Column);
column_type!(I32Column);
column_type!(U64Column);
column_type!(I64Column);
column_type!(F32Column);
column_type!(F64Column);
column_type!(BoolColumn);
column_type!(StringColumn);
column_type!(BytesColumn);
column_type!(DatetimeColumn);
column_type!(DurationColumn);
column_type!(VecU8Column);
column_type!(VecI8Column);
column_type!(VecU16Column);
column_type!(VecI16Column);
column_type!(VecU32Column);
column_type!(VecI32Column);
column_type!(VecU64Column);
column_type!(VecI64Column);
column_type!(VecF32Column);
column_type!(VecF64Column);
column_type!(VecBoolColumn);
column_type!(VecStringColumn);
column_type!(VecBytesColumn);
column_type!(VecDatetimeColumn);
column_type!(VecDurationColumn);
column_type!(AnyColumn);

#[derive(Clone, PartialEq)]
struct StringWhen {
    arms: Vec<(BoolColumn, RotoString)>,
}

impl fmt::Debug for StringWhen {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StringWhen")
            .field("arms", &self.arms.len())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ColumnBuilderFactory;

#[derive(Clone)]
struct BoolColumnBuilder(Arc<Mutex<Vec<Option<bool>>>>);

impl fmt::Debug for BoolColumnBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("BoolColumnBuilder").finish()
    }
}

impl PartialEq for BoolColumnBuilder {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

#[derive(Clone, Debug)]
struct UdfArgs(Vec<ArrayRef>);

impl PartialEq for UdfArgs {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(&other.0)
                .all(|(left, right)| StdArc::ptr_eq(left, right))
    }
}

#[derive(Debug)]
struct CallState {
    udf_name: String,
    span: Span,
    row_count: usize,
    now: Timestamp,
    side_errors: Vec<(usize, SideError)>,
    fatal: Option<String>,
}

nervix_primitives::thread_local! {
    static CALL_STATE: RefCell<Option<CallState>> = const { RefCell::new(None) };
}

fn with_state<R>(operation: impl FnOnce(&mut CallState) -> R) -> Option<R> {
    CALL_STATE.with(|state| state.borrow_mut().as_mut().map(operation))
}

fn fatal(message: impl Into<String>) {
    let message = message.into();
    with_state(|state| {
        if state.fatal.is_none() {
            state.fatal = Some(message);
        }
    });
}

fn side_error(row: usize, code: ErrorCode, operation: &str, detail: &str) {
    with_state(|state| {
        state.side_errors.push((
            row,
            SideError {
                reason: SideErrorReason::Injected {
                    code,
                    message: format!("UDF '{}': {operation} failed: {detail}", state.udf_name),
                },
                span: state.span,
            },
        ));
    });
}

fn row_count() -> usize {
    with_state(|state| state.row_count).unwrap_or(0)
}

fn call_timestamp() -> Timestamp {
    with_state(|state| state.now)
        .assured("every Roto call installs its explicit VM execution context")
}

fn column_arg(args: Val<UdfArgs>, index: u64, expected: &DataType) -> Column {
    let Some(column) = args.0.0.get(index.arch_into()) else {
        fatal(format!(
            "generated UDF bridge requested missing argument {index}"
        ));
        return Column(new_null_array(expected, row_count()));
    };
    if column.data_type() != expected {
        fatal(format!(
            "generated UDF bridge expected argument {index} to be {expected:?}, found {:?}",
            column.data_type()
        ));
        return Column(new_null_array(expected, column.len()));
    }
    Column(column.clone())
}

fn untyped_column_arg(args: Val<UdfArgs>, index: u64) -> Column {
    let Some(column) = args.0.0.get(index.arch_into()) else {
        fatal(format!(
            "generated UDF bridge requested missing argument {index}"
        ));
        return Column(new_null_array(&DataType::Null, row_count()));
    };
    Column(column.clone())
}

fn primitive<T: ArrowPrimitiveType>(column: &Column) -> &arrow_array::PrimitiveArray<T> {
    column
        .0
        .as_any()
        .downcast_ref::<arrow_array::PrimitiveArray<T>>()
        .verified("the bridge builds this column wrapper only around the matching Arrow array")
}

fn numeric_binary<T>(
    left: &Column,
    right: &Column,
    operation: &str,
    calculate: impl Fn(T::Native, T::Native) -> Option<T::Native>,
) -> Column
where
    T: ArrowPrimitiveType,
    arrow_array::PrimitiveArray<T>: FromIterator<Option<T::Native>>,
{
    let left = primitive::<T>(left);
    let right = primitive::<T>(right);
    if left.len() != right.len() {
        fatal(format!(
            "{operation} received columns with {} and {} rows",
            left.len(),
            right.len()
        ));
        return Column(new_null_array(left.data_type(), left.len()));
    }
    let output = left
        .iter()
        .zip(right.iter())
        .enumerate()
        .map(|(row, values)| match values {
            (Some(left), Some(right)) => match calculate(left, right) {
                Some(value) => Some(value),
                None => {
                    let (code, detail) = if operation == "div" {
                        (
                            ErrorCode::DivisionByZero,
                            "division by zero or signed overflow",
                        )
                    } else {
                        (ErrorCode::Overflow, "numeric overflow")
                    };
                    side_error(row, code, operation, detail);
                    None
                }
            },
            _ => None,
        })
        .collect::<arrow_array::PrimitiveArray<T>>();
    Column(StdArc::new(output))
}

fn numeric_scalar<T>(
    left: &Column,
    right: T::Native,
    operation: &str,
    calculate: impl Fn(T::Native, T::Native) -> Option<T::Native>,
) -> Column
where
    T: ArrowPrimitiveType,
    arrow_array::PrimitiveArray<T>: FromIterator<Option<T::Native>>,
    T::Native: Copy,
{
    let left = primitive::<T>(left);
    let output = left
        .iter()
        .enumerate()
        .map(|(row, value)| {
            let left = value?;
            match calculate(left, right) {
                Some(value) => Some(value),
                None => {
                    let (code, detail) = if operation == "div" {
                        (
                            ErrorCode::DivisionByZero,
                            "division by zero or signed overflow",
                        )
                    } else {
                        (ErrorCode::Overflow, "numeric overflow")
                    };
                    side_error(row, code, operation, detail);
                    None
                }
            }
        })
        .collect::<arrow_array::PrimitiveArray<T>>();
    Column(StdArc::new(output))
}

fn numeric_compare<T>(
    left: &Column,
    right: &Column,
    operation: &str,
    compare: impl Fn(T::Native, T::Native) -> bool,
) -> BoolColumn
where
    T: ArrowPrimitiveType,
{
    let left = primitive::<T>(left);
    let right = primitive::<T>(right);
    if left.len() != right.len() {
        fatal(format!(
            "{operation} received columns with {} and {} rows",
            left.len(),
            right.len()
        ));
        return BoolColumn(Column(StdArc::new(BooleanArray::new_null(left.len()))));
    }
    BoolColumn(Column(StdArc::new(BooleanArray::from_iter(
        left.iter().zip(right.iter()).map(|values| match values {
            (Some(left), Some(right)) => Some(compare(left, right)),
            _ => None,
        }),
    ))))
}

fn numeric_compare_scalar<T>(
    left: &Column,
    right: T::Native,
    compare: impl Fn(T::Native, T::Native) -> bool,
) -> BoolColumn
where
    T: ArrowPrimitiveType,
    T::Native: Copy,
{
    let left = primitive::<T>(left);
    BoolColumn(Column(StdArc::new(BooleanArray::from_iter(
        left.iter()
            .map(|left| left.map(|left| compare(left, right))),
    ))))
}

macro_rules! integer_column_library {
    ($wrapper:ident, $arrow:ty, $scalar:ty) => {
        library! {
            impl Val<$wrapper> {
                fn len(value: Val<$wrapper>) -> u64 { value.0.0.0.len().arch_into() }
                fn add(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "add", <$scalar>::checked_add)))
                }
                fn add_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "add", <$scalar>::checked_add)))
                }
                fn sub(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "sub", <$scalar>::checked_sub)))
                }
                fn sub_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "sub", <$scalar>::checked_sub)))
                }
                fn mul(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "mul", <$scalar>::checked_mul)))
                }
                fn mul_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "mul", <$scalar>::checked_mul)))
                }
                fn div(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "div", <$scalar>::checked_div)))
                }
                fn div_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "div", <$scalar>::checked_div)))
                }
                fn eq(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<BoolColumn> {
                    Val(numeric_compare::<$arrow>(&value.0.0, &other.0.0, "eq", |a, b| a == b))
                }
                fn eq_s(value: Val<$wrapper>, other: $scalar) -> Val<BoolColumn> {
                    Val(numeric_compare_scalar::<$arrow>(&value.0.0, other, |a, b| a == b))
                }
                fn lt(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<BoolColumn> {
                    Val(numeric_compare::<$arrow>(&value.0.0, &other.0.0, "lt", |a, b| a < b))
                }
                fn lt_s(value: Val<$wrapper>, other: $scalar) -> Val<BoolColumn> {
                    Val(numeric_compare_scalar::<$arrow>(&value.0.0, other, |a, b| a < b))
                }
                fn gt(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<BoolColumn> {
                    Val(numeric_compare::<$arrow>(&value.0.0, &other.0.0, "gt", |a, b| a > b))
                }
                fn gt_s(value: Val<$wrapper>, other: $scalar) -> Val<BoolColumn> {
                    Val(numeric_compare_scalar::<$arrow>(&value.0.0, other, |a, b| a > b))
                }
                fn min(value: Val<$wrapper>) -> Option<$scalar> {
                    primitive::<$arrow>(&value.0.0).iter().flatten().reduce(<$scalar>::min)
                }
                fn max(value: Val<$wrapper>) -> Option<$scalar> {
                    primitive::<$arrow>(&value.0.0).iter().flatten().reduce(<$scalar>::max)
                }
            }
        }
    };
}

macro_rules! float_column_library {
    ($wrapper:ident, $arrow:ty, $scalar:ty) => {
        library! {
            impl Val<$wrapper> {
                fn len(value: Val<$wrapper>) -> u64 { value.0.0.0.len().arch_into() }
                fn add(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "add", |a, b| Some(a + b))))
                }
                fn add_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "add", |a, b| Some(a + b))))
                }
                fn sub(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "sub", |a, b| Some(a - b))))
                }
                fn sub_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "sub", |a, b| Some(a - b))))
                }
                fn mul(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "mul", |a, b| Some(a * b))))
                }
                fn mul_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "mul", |a, b| Some(a * b))))
                }
                fn div(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<$wrapper> {
                    Val($wrapper(numeric_binary::<$arrow>(&value.0.0, &other.0.0, "div", |a, b| (b != 0.0).then_some(a / b))))
                }
                fn div_s(value: Val<$wrapper>, other: $scalar) -> Val<$wrapper> {
                    Val($wrapper(numeric_scalar::<$arrow>(&value.0.0, other, "div", |a, b| (b != 0.0).then_some(a / b))))
                }
                fn eq(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<BoolColumn> {
                    Val(numeric_compare::<$arrow>(&value.0.0, &other.0.0, "eq", |a, b| a == b))
                }
                fn eq_s(value: Val<$wrapper>, other: $scalar) -> Val<BoolColumn> {
                    Val(numeric_compare_scalar::<$arrow>(&value.0.0, other, |a, b| a == b))
                }
                fn lt(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<BoolColumn> {
                    Val(numeric_compare::<$arrow>(&value.0.0, &other.0.0, "lt", |a, b| a < b))
                }
                fn lt_s(value: Val<$wrapper>, other: $scalar) -> Val<BoolColumn> {
                    Val(numeric_compare_scalar::<$arrow>(&value.0.0, other, |a, b| a < b))
                }
                fn gt(value: Val<$wrapper>, other: Val<$wrapper>) -> Val<BoolColumn> {
                    Val(numeric_compare::<$arrow>(&value.0.0, &other.0.0, "gt", |a, b| a > b))
                }
                fn gt_s(value: Val<$wrapper>, other: $scalar) -> Val<BoolColumn> {
                    Val(numeric_compare_scalar::<$arrow>(&value.0.0, other, |a, b| a > b))
                }
                fn min(value: Val<$wrapper>) -> Option<$scalar> {
                    primitive::<$arrow>(&value.0.0).iter().flatten().reduce(<$scalar>::min)
                }
                fn max(value: Val<$wrapper>) -> Option<$scalar> {
                    primitive::<$arrow>(&value.0.0).iter().flatten().reduce(<$scalar>::max)
                }
            }
        }
    };
}

fn base_library() -> impl Registerable {
    library! {
        #[clone] type NervixArgs = Val<UdfArgs>;
        #[copy] type Timestamp = Val<Timestamp>;
        #[copy] type Duration = Val<DurationValue>;
        #[copy] type ColumnBuilder = Val<ColumnBuilderFactory>;
        #[clone] type BoolColumnBuilder = Val<BoolColumnBuilder>;
        #[clone] type AnyColumn = Val<AnyColumn>;
        #[clone] type U8Column = Val<U8Column>;
        #[clone] type I8Column = Val<I8Column>;
        #[clone] type U16Column = Val<U16Column>;
        #[clone] type I16Column = Val<I16Column>;
        #[clone] type U32Column = Val<U32Column>;
        #[clone] type I32Column = Val<I32Column>;
        #[clone] type U64Column = Val<U64Column>;
        #[clone] type I64Column = Val<I64Column>;
        #[clone] type F32Column = Val<F32Column>;
        #[clone] type F64Column = Val<F64Column>;
        #[clone] type BoolColumn = Val<BoolColumn>;
        #[clone] type StringColumn = Val<StringColumn>;
        #[clone] type BytesColumn = Val<BytesColumn>;
        #[clone] type DatetimeColumn = Val<DatetimeColumn>;
        #[clone] type DurationColumn = Val<DurationColumn>;
        #[clone] type VecU8Column = Val<VecU8Column>;
        #[clone] type VecI8Column = Val<VecI8Column>;
        #[clone] type VecU16Column = Val<VecU16Column>;
        #[clone] type VecI16Column = Val<VecI16Column>;
        #[clone] type VecU32Column = Val<VecU32Column>;
        #[clone] type VecI32Column = Val<VecI32Column>;
        #[clone] type VecU64Column = Val<VecU64Column>;
        #[clone] type VecI64Column = Val<VecI64Column>;
        #[clone] type VecF32Column = Val<VecF32Column>;
        #[clone] type VecF64Column = Val<VecF64Column>;
        #[clone] type VecBoolColumn = Val<VecBoolColumn>;
        #[clone] type VecStringColumn = Val<VecStringColumn>;
        #[clone] type VecBytesColumn = Val<VecBytesColumn>;
        #[clone] type VecDatetimeColumn = Val<VecDatetimeColumn>;
        #[clone] type VecDurationColumn = Val<VecDurationColumn>;

        impl Val<UdfArgs> {
            fn u8(args: Val<UdfArgs>, index: u64) -> Val<U8Column> { Val(U8Column(column_arg(args, index, &DataType::UInt8))) }
            fn i8(args: Val<UdfArgs>, index: u64) -> Val<I8Column> { Val(I8Column(column_arg(args, index, &DataType::Int8))) }
            fn u16(args: Val<UdfArgs>, index: u64) -> Val<U16Column> { Val(U16Column(column_arg(args, index, &DataType::UInt16))) }
            fn i16(args: Val<UdfArgs>, index: u64) -> Val<I16Column> { Val(I16Column(column_arg(args, index, &DataType::Int16))) }
            fn u32(args: Val<UdfArgs>, index: u64) -> Val<U32Column> { Val(U32Column(column_arg(args, index, &DataType::UInt32))) }
            fn i32(args: Val<UdfArgs>, index: u64) -> Val<I32Column> { Val(I32Column(column_arg(args, index, &DataType::Int32))) }
            fn u64(args: Val<UdfArgs>, index: u64) -> Val<U64Column> { Val(U64Column(column_arg(args, index, &DataType::UInt64))) }
            fn i64(args: Val<UdfArgs>, index: u64) -> Val<I64Column> { Val(I64Column(column_arg(args, index, &DataType::Int64))) }
            fn f32(args: Val<UdfArgs>, index: u64) -> Val<F32Column> { Val(F32Column(column_arg(args, index, &DataType::Float32))) }
            fn f64(args: Val<UdfArgs>, index: u64) -> Val<F64Column> { Val(F64Column(column_arg(args, index, &DataType::Float64))) }
            fn bool(args: Val<UdfArgs>, index: u64) -> Val<BoolColumn> { Val(BoolColumn(column_arg(args, index, &DataType::Boolean))) }
            fn string(args: Val<UdfArgs>, index: u64) -> Val<StringColumn> { Val(StringColumn(column_arg(args, index, &DataType::Utf8))) }
            fn bytes(args: Val<UdfArgs>, index: u64) -> Val<BytesColumn> { Val(BytesColumn(column_arg(args, index, &DataType::Binary))) }
            fn datetime(args: Val<UdfArgs>, index: u64) -> Val<DatetimeColumn> {
                Val(DatetimeColumn(column_arg(args, index, &DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())))))
            }
            fn duration(args: Val<UdfArgs>, index: u64) -> Val<DurationColumn> {
                Val(DurationColumn(column_arg(args, index, &DataType::Duration(TimeUnit::Nanosecond))))
            }
            fn vec_u8(args: Val<UdfArgs>, index: u64) -> Val<VecU8Column> { Val(VecU8Column(untyped_column_arg(args, index))) }
            fn vec_i8(args: Val<UdfArgs>, index: u64) -> Val<VecI8Column> { Val(VecI8Column(untyped_column_arg(args, index))) }
            fn vec_u16(args: Val<UdfArgs>, index: u64) -> Val<VecU16Column> { Val(VecU16Column(untyped_column_arg(args, index))) }
            fn vec_i16(args: Val<UdfArgs>, index: u64) -> Val<VecI16Column> { Val(VecI16Column(untyped_column_arg(args, index))) }
            fn vec_u32(args: Val<UdfArgs>, index: u64) -> Val<VecU32Column> { Val(VecU32Column(untyped_column_arg(args, index))) }
            fn vec_i32(args: Val<UdfArgs>, index: u64) -> Val<VecI32Column> { Val(VecI32Column(untyped_column_arg(args, index))) }
            fn vec_u64(args: Val<UdfArgs>, index: u64) -> Val<VecU64Column> { Val(VecU64Column(untyped_column_arg(args, index))) }
            fn vec_i64(args: Val<UdfArgs>, index: u64) -> Val<VecI64Column> { Val(VecI64Column(untyped_column_arg(args, index))) }
            fn vec_f32(args: Val<UdfArgs>, index: u64) -> Val<VecF32Column> { Val(VecF32Column(untyped_column_arg(args, index))) }
            fn vec_f64(args: Val<UdfArgs>, index: u64) -> Val<VecF64Column> { Val(VecF64Column(untyped_column_arg(args, index))) }
            fn vec_bool(args: Val<UdfArgs>, index: u64) -> Val<VecBoolColumn> { Val(VecBoolColumn(untyped_column_arg(args, index))) }
            fn vec_string(args: Val<UdfArgs>, index: u64) -> Val<VecStringColumn> { Val(VecStringColumn(untyped_column_arg(args, index))) }
            fn vec_bytes(args: Val<UdfArgs>, index: u64) -> Val<VecBytesColumn> { Val(VecBytesColumn(untyped_column_arg(args, index))) }
            fn vec_datetime(args: Val<UdfArgs>, index: u64) -> Val<VecDatetimeColumn> { Val(VecDatetimeColumn(untyped_column_arg(args, index))) }
            fn vec_duration(args: Val<UdfArgs>, index: u64) -> Val<VecDurationColumn> { Val(VecDurationColumn(untyped_column_arg(args, index))) }
            fn any(args: Val<UdfArgs>, index: u64) -> Val<AnyColumn> { Val(AnyColumn(untyped_column_arg(args, index))) }
        }

        impl Val<AnyColumn> {
            fn from_u8(value: Val<U8Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_i8(value: Val<I8Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_u16(value: Val<U16Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_i16(value: Val<I16Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_u32(value: Val<U32Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_i32(value: Val<I32Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_u64(value: Val<U64Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_i64(value: Val<I64Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_f32(value: Val<F32Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_f64(value: Val<F64Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_bool(value: Val<BoolColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_string(value: Val<StringColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_bytes(value: Val<BytesColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_datetime(value: Val<DatetimeColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_duration(value: Val<DurationColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_u8(value: Val<VecU8Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_i8(value: Val<VecI8Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_u16(value: Val<VecU16Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_i16(value: Val<VecI16Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_u32(value: Val<VecU32Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_i32(value: Val<VecI32Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_u64(value: Val<VecU64Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_i64(value: Val<VecI64Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_f32(value: Val<VecF32Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_f64(value: Val<VecF64Column>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_bool(value: Val<VecBoolColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_string(value: Val<VecStringColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_bytes(value: Val<VecBytesColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_datetime(value: Val<VecDatetimeColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_vec_duration(value: Val<VecDurationColumn>) -> Self { Val(AnyColumn(value.0.0)) }
            fn from_any(value: Val<AnyColumn>) -> Self { value }
        }

        impl Val<ColumnBuilderFactory> {
            fn bool(capacity: u64) -> Val<BoolColumnBuilder> {
                Val(BoolColumnBuilder(Arc::new(Mutex::new(Vec::with_capacity(
                    capacity.arch_into().min(row_count())
                )))))
            }
        }

        impl Val<BoolColumnBuilder> {
            #[cfg_attr(nervix_lint, nervix::context(bounded, reason = "Roto callbacks share the builder required by the external value API", key = "one admitted UDF call column builder", bound = "one synchronous builder transition per callback; the data-path semaphore bounds the admitted call"))]
            fn push(builder: Val<BoolColumnBuilder>, value: bool) {
                builder.0.0.lock().push(Some(value));
            }
            #[cfg_attr(nervix_lint, nervix::context(bounded, reason = "Roto callbacks share the builder required by the external value API", key = "one admitted UDF call column builder", bound = "one synchronous builder transition per callback; the data-path semaphore bounds the admitted call"))]
            fn push_null(builder: Val<BoolColumnBuilder>) {
                builder.0.0.lock().push(None);
            }
            #[cfg_attr(nervix_lint, nervix::context(bounded, reason = "Roto callbacks share the builder required by the external value API", key = "one admitted UDF call column builder", bound = "one synchronous builder transition per callback; the data-path semaphore bounds the admitted call"))]
            fn finish(builder: Val<BoolColumnBuilder>) -> Val<BoolColumn> {
                let values = std::mem::take(
                    &mut *builder.0.0.lock()
                );
                Val(BoolColumn(Column(StdArc::new(BooleanArray::from(values)))))
            }
        }
    }
}

fn bool_library() -> impl Registerable {
    library! {
        impl Val<BoolColumn> {
            fn len(value: Val<BoolColumn>) -> u64 { value.0.0.0.len().arch_into() }
            fn not(value: Val<BoolColumn>) -> Val<BoolColumn> {
                let input = value.0.0.0.as_any().downcast_ref::<BooleanArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                match boolean::not(input) {
                    Ok(output) => Val(BoolColumn(Column(StdArc::new(output)))),
                    Err(error) => {
                        fatal(format!("not failed: {error}"));
                        Val(BoolColumn(Column(StdArc::new(BooleanArray::new_null(input.len())))))
                    }
                }
            }
            fn and(value: Val<BoolColumn>, other: Val<BoolColumn>) -> Val<BoolColumn> {
                let left = value.0.0.0.as_any().downcast_ref::<BooleanArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                let right = other.0.0.0.as_any().downcast_ref::<BooleanArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                match boolean::and(left, right) {
                    Ok(output) => Val(BoolColumn(Column(StdArc::new(output)))),
                    Err(error) => {
                        fatal(format!("and failed: {error}"));
                        Val(BoolColumn(Column(StdArc::new(BooleanArray::new_null(left.len())))))
                    }
                }
            }
            fn or(value: Val<BoolColumn>, other: Val<BoolColumn>) -> Val<BoolColumn> {
                let left = value.0.0.0.as_any().downcast_ref::<BooleanArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                let right = other.0.0.0.as_any().downcast_ref::<BooleanArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                match boolean::or(left, right) {
                    Ok(output) => Val(BoolColumn(Column(StdArc::new(output)))),
                    Err(error) => {
                        fatal(format!("or failed: {error}"));
                        Val(BoolColumn(Column(StdArc::new(BooleanArray::new_null(left.len())))))
                    }
                }
            }
            fn select(value: Val<BoolColumn>, truthy: Val<StringColumn>, falsy: Val<StringColumn>) -> Val<StringColumn> {
                let mask = value.0.0.0.as_any().downcast_ref::<BooleanArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                let truthy = truthy.0.0.0.as_ref();
                let falsy = falsy.0.0.0.as_ref();
                let truthy_datum: &dyn Datum = &truthy;
                let falsy_datum: &dyn Datum = &falsy;
                match zip(mask, truthy_datum, falsy_datum) {
                    Ok(output) => Val(StringColumn(Column(output))),
                    Err(error) => {
                        fatal(format!("select failed: {error}"));
                        Val(StringColumn(Column(new_null_array(&DataType::Utf8, mask.len()))))
                    }
                }
            }
        }

        fn reject_where_s(condition: Val<BoolColumn>, message: RotoString) {
            let condition = condition.0.0.0.as_any().downcast_ref::<BooleanArray>()
                .verified("the bridge builds this column wrapper only around the matching Arrow array");
            for (row, reject) in condition.iter().enumerate() {
                if reject == Some(true) {
                    side_error(row, ErrorCode::InvalidArgument, "reject_where", message.as_ref());
                }
            }
        }
    }
}

fn string_library() -> impl Registerable {
    library! {
        #[clone] type StringWhen = Val<StringWhen>;

        impl Val<StringColumn> {
            fn len(value: Val<StringColumn>) -> u64 { value.0.0.0.len().arch_into() }
            fn trim(value: Val<StringColumn>) -> Val<StringColumn> {
                let input = value.0.0.0.as_any().downcast_ref::<StringArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                Val(StringColumn(Column(StdArc::new(StringArray::from_iter(
                    input.iter().map(|value| value.map(str::trim))
                )))))
            }
            fn contains_s(value: Val<StringColumn>, needle: RotoString) -> Val<BoolColumn> {
                let input = value.0.0.0.as_any().downcast_ref::<StringArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                Val(BoolColumn(Column(StdArc::new(BooleanArray::from_iter(
                    input.iter().map(|value| value.map(|value| value.contains(needle.as_ref())))
                )))))
            }
            fn regexp_replace(value: Val<StringColumn>, pattern: RotoString, replacement: RotoString) -> Val<StringColumn> {
                let input = value.0.0.0.as_any().downcast_ref::<StringArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                let regex = match Regex::new(pattern.as_ref()) {
                    Ok(regex) => regex,
                    Err(error) => {
                        fatal(format!("invalid regexp_replace pattern: {error}"));
                        return Val(StringColumn(Column(new_null_array(&DataType::Utf8, input.len()))));
                    }
                };
                Val(StringColumn(Column(StdArc::new(StringArray::from_iter(
                    input.iter().map(|value| value.map(|value| regex.replace_all(value, replacement.as_ref()).into_owned()))
                )))))
            }
            fn get(value: Val<StringColumn>, index: u64) -> Option<RotoString> {
                let input = value.0.0.0.as_any().downcast_ref::<StringArray>()
                    .verified("the bridge builds this column wrapper only around the matching Arrow array");
                let index = index.arch_into();
                (index < input.len() && input.is_valid(index))
                    .then(|| RotoString::new(input.value(index)))
            }
        }

        fn coalesce(left: Val<StringColumn>, right: Val<StringColumn>) -> Val<StringColumn> {
            let left = left.0.0.0.as_any().downcast_ref::<StringArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
            let right = right.0.0.0.as_any().downcast_ref::<StringArray>().verified("the bridge builds this column wrapper only around the matching Arrow array");
            if left.len() != right.len() {
                fatal(format!("coalesce received columns with {} and {} rows", left.len(), right.len()));
                return Val(StringColumn(Column(new_null_array(&DataType::Utf8, left.len()))));
            }
            Val(StringColumn(Column(StdArc::new(StringArray::from_iter(
                left.iter().zip(right.iter()).map(|(left, right)| left.or(right))
            )))))
        }

        fn when_s(condition: Val<BoolColumn>, value: RotoString) -> Val<StringWhen> {
            Val(StringWhen { arms: vec![(condition.0, value)] })
        }

        impl Val<StringWhen> {
            fn when_s(mut chain: Val<StringWhen>, condition: Val<BoolColumn>, value: RotoString) -> Val<StringWhen> {
                chain.0.arms.push((condition.0, value));
                chain
            }

            fn otherwise_s(chain: Val<StringWhen>, fallback: RotoString) -> Val<StringColumn> {
                let expected_rows = match chain.0.arms.first() {
                    Some((condition, _)) => condition.0.0.len(),
                    None => row_count(),
                };
                let conditions = chain.0.arms.iter().map(|(condition, value)| {
                    let condition = condition.0.0.as_any().downcast_ref::<BooleanArray>()
                        .verified("the bridge builds this column wrapper only around the matching Arrow array");
                    if condition.len() != expected_rows {
                        fatal(format!(
                            "when chain received columns with {expected_rows} and {} rows",
                            condition.len()
                        ));
                    }
                    (condition, value)
                }).collect::<Vec<_>>();
                Val(StringColumn(Column(StdArc::new(StringArray::from_iter(
                    (0..expected_rows).map(|row| {
                        conditions.iter().find_map(|(condition, value)| {
                            (condition.is_valid(row) && condition.value(row))
                                .then(|| value.as_ref().to_string())
                        }).or_else(|| Some(fallback.as_ref().to_string()))
                    })
                )))))
            }
        }
    }
}

fn cast_library() -> impl Registerable {
    library! {
        impl Val<I64Column> {
            fn cast_f64(value: Val<I64Column>) -> Val<F64Column> {
                let input = value.0.0.0.as_any().downcast_ref::<Int64Array>().verified("the bridge builds this column wrapper only around the matching Arrow array");
                Val(F64Column(Column(StdArc::new(Float64Array::from_iter(
                    input.iter().map(|value| value.map(ApproxInto::approx_into))
                )))))
            }
        }
    }
}

fn list_library() -> impl Registerable {
    library! {
        impl Val<VecStringColumn> {
            fn len(value: Val<VecStringColumn>) -> u64 { value.0.0.0.len().arch_into() }
            fn contains_s(value: Val<VecStringColumn>, needle: RotoString) -> Val<BoolColumn> {
                let column = &value.0.0.0;
                let output = match column.data_type() {
                    DataType::List(_) => {
                        let lists = column.as_any().downcast_ref::<ListArray>()
                            .verified("the bridge builds this column wrapper only around the matching Arrow array");
                        let values = lists.values().as_any().downcast_ref::<StringArray>()
                            .verified("the bridge builds this column wrapper only around the matching Arrow array");
                        BooleanArray::from_iter((0..lists.len()).map(|row| {
                            if lists.is_null(row) {
                                return None;
                            }
                            let offsets = lists.value_offsets();
                            let start = usize::try_from(offsets[row]).assured(
                                "Arrow ListArray offsets are non-negative",
                            );
                            let end = usize::try_from(offsets[row + 1]).assured(
                                "Arrow ListArray offsets are non-negative",
                            );
                            Some((start..end).any(|index| {
                                values.is_valid(index) && values.value(index) == needle.as_ref()
                            }))
                        }))
                    }
                    DataType::FixedSizeList(_, size) => {
                        let lists = column.as_any().downcast_ref::<FixedSizeListArray>()
                            .verified("the bridge builds this column wrapper only around the matching Arrow array");
                        let values = lists.values().as_any().downcast_ref::<StringArray>()
                            .verified("the bridge builds this column wrapper only around the matching Arrow array");
                        let size = usize::try_from(*size)
                            .assured("Arrow FixedSizeListArray sizes are non-negative");
                        BooleanArray::from_iter((0..lists.len()).map(|row| {
                            if lists.is_null(row) {
                                return None;
                            }
                            let start = row * size;
                            Some((start..start + size).any(|index| {
                                values.is_valid(index) && values.value(index) == needle.as_ref()
                            }))
                        }))
                    }
                    actual => {
                        fatal(format!("VecStringColumn contains_s received {actual:?}"));
                        BooleanArray::new_null(column.len())
                    }
                };
                Val(BoolColumn(Column(StdArc::new(output))))
            }
        }
    }
}

fn datetime_library() -> impl Registerable {
    library! {
        impl Val<DatetimeColumn> {
            fn len(value: Val<DatetimeColumn>) -> u64 { value.0.0.0.len().arch_into() }
            fn lt_s(value: Val<DatetimeColumn>, other: Val<Timestamp>) -> Val<BoolColumn> {
                let input = value.0.0.0.as_any().downcast_ref::<TimestampNanosecondArray>()
                    .verified("the bridge builds this column wrapper only around the matching Arrow array");
                let other = other.0.unix_nanos();
                Val(BoolColumn(Column(StdArc::new(BooleanArray::from_iter(
                    input.iter().map(|value| value.map(|value| value < other))
                )))))
            }
        }
    }
}

/// The `Duration` constant of `count` whole `unit`s. A constant beyond the 64-bit nanosecond
/// range is invalid scalar configuration: it fails the batch, and the column operation it feeds
/// sees no time at all.
fn duration_constant(count: i64, unit: DurationLiteralUnit) -> Val<DurationValue> {
    match DurationValue::of_whole_units(count, unit) {
        Some(duration) => Val(duration),
        None => {
            fatal(format!(
                "a Duration of {count}{} lies beyond the 64-bit nanosecond range",
                unit.spelling()
            ));
            Val(DurationValue::ZERO)
        }
    }
}

/// A duration column's values as the `I64Column` of nanoseconds they are, sharing its buffers.
fn duration_nanoseconds(column: &Column) -> Column {
    let durations = primitive::<DurationNanosecondType>(column);
    Column(StdArc::new(durations.reinterpret_cast::<Int64Type>()))
}

/// The DURATION column catalog: what a length of time supports, on the checked kernels the
/// integer columns use, with a `Duration` scalar for the `_s` forms. A duration times a duration
/// is no length of time, so only `mul_s` and `div_s` by a whole number scale one.
fn duration_library() -> impl Registerable {
    library! {
        impl Val<DurationColumn> {
            fn len(value: Val<DurationColumn>) -> u64 { value.0.0.0.len().arch_into() }
            fn add(value: Val<DurationColumn>, other: Val<DurationColumn>) -> Val<DurationColumn> {
                Val(DurationColumn(numeric_binary::<DurationNanosecondType>(&value.0.0, &other.0.0, "add", i64::checked_add)))
            }
            fn add_s(value: Val<DurationColumn>, other: Val<DurationValue>) -> Val<DurationColumn> {
                Val(DurationColumn(numeric_scalar::<DurationNanosecondType>(&value.0.0, other.0.nanoseconds(), "add", i64::checked_add)))
            }
            fn sub(value: Val<DurationColumn>, other: Val<DurationColumn>) -> Val<DurationColumn> {
                Val(DurationColumn(numeric_binary::<DurationNanosecondType>(&value.0.0, &other.0.0, "sub", i64::checked_sub)))
            }
            fn sub_s(value: Val<DurationColumn>, other: Val<DurationValue>) -> Val<DurationColumn> {
                Val(DurationColumn(numeric_scalar::<DurationNanosecondType>(&value.0.0, other.0.nanoseconds(), "sub", i64::checked_sub)))
            }
            fn mul_s(value: Val<DurationColumn>, factor: i64) -> Val<DurationColumn> {
                Val(DurationColumn(numeric_scalar::<DurationNanosecondType>(&value.0.0, factor, "mul", i64::checked_mul)))
            }
            fn div_s(value: Val<DurationColumn>, divisor: i64) -> Val<DurationColumn> {
                Val(DurationColumn(numeric_scalar::<DurationNanosecondType>(&value.0.0, divisor, "div", i64::checked_div)))
            }
            fn eq(value: Val<DurationColumn>, other: Val<DurationColumn>) -> Val<BoolColumn> {
                Val(numeric_compare::<DurationNanosecondType>(&value.0.0, &other.0.0, "eq", |a, b| a == b))
            }
            fn eq_s(value: Val<DurationColumn>, other: Val<DurationValue>) -> Val<BoolColumn> {
                Val(numeric_compare_scalar::<DurationNanosecondType>(&value.0.0, other.0.nanoseconds(), |a, b| a == b))
            }
            fn lt(value: Val<DurationColumn>, other: Val<DurationColumn>) -> Val<BoolColumn> {
                Val(numeric_compare::<DurationNanosecondType>(&value.0.0, &other.0.0, "lt", |a, b| a < b))
            }
            fn lt_s(value: Val<DurationColumn>, other: Val<DurationValue>) -> Val<BoolColumn> {
                Val(numeric_compare_scalar::<DurationNanosecondType>(&value.0.0, other.0.nanoseconds(), |a, b| a < b))
            }
            fn gt(value: Val<DurationColumn>, other: Val<DurationColumn>) -> Val<BoolColumn> {
                Val(numeric_compare::<DurationNanosecondType>(&value.0.0, &other.0.0, "gt", |a, b| a > b))
            }
            fn gt_s(value: Val<DurationColumn>, other: Val<DurationValue>) -> Val<BoolColumn> {
                Val(numeric_compare_scalar::<DurationNanosecondType>(&value.0.0, other.0.nanoseconds(), |a, b| a > b))
            }
            fn min(value: Val<DurationColumn>) -> Option<Val<DurationValue>> {
                let shortest = primitive::<DurationNanosecondType>(&value.0.0).iter().flatten().reduce(i64::min)?;
                Some(Val(DurationValue::from_nanoseconds(shortest)))
            }
            fn max(value: Val<DurationColumn>) -> Option<Val<DurationValue>> {
                let longest = primitive::<DurationNanosecondType>(&value.0.0).iter().flatten().reduce(i64::max)?;
                Some(Val(DurationValue::from_nanoseconds(longest)))
            }
            fn nanos(value: Val<DurationColumn>) -> Val<I64Column> {
                Val(I64Column(duration_nanoseconds(&value.0.0)))
            }
        }

        fn nanos(count: i64) -> Val<DurationValue> { duration_constant(count, DurationLiteralUnit::Nanosecond) }
        fn micros(count: i64) -> Val<DurationValue> { duration_constant(count, DurationLiteralUnit::Microsecond) }
        fn millis(count: i64) -> Val<DurationValue> { duration_constant(count, DurationLiteralUnit::Millisecond) }
        fn seconds(count: i64) -> Val<DurationValue> { duration_constant(count, DurationLiteralUnit::Second) }
        fn minutes(count: i64) -> Val<DurationValue> { duration_constant(count, DurationLiteralUnit::Minute) }
        fn hours(count: i64) -> Val<DurationValue> { duration_constant(count, DurationLiteralUnit::Hour) }
        fn days(count: i64) -> Val<DurationValue> { duration_constant(count, DurationLiteralUnit::Day) }
    }
}

fn deterministic_runtime() -> error_stack::Result<Runtime<NoCtx>, UdfError> {
    let mut runtime = Runtime::from_lib(base_library())
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    for library in [
        integer_column_library!(U8Column, UInt8Type, u8),
        integer_column_library!(I8Column, Int8Type, i8),
        integer_column_library!(U16Column, UInt16Type, u16),
        integer_column_library!(I16Column, Int16Type, i16),
        integer_column_library!(U32Column, UInt32Type, u32),
        integer_column_library!(I32Column, Int32Type, i32),
        integer_column_library!(U64Column, UInt64Type, u64),
        integer_column_library!(I64Column, Int64Type, i64),
    ] {
        runtime
            .add(library)
            .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    }
    runtime
        .add(float_column_library!(F32Column, Float32Type, f32))
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    runtime
        .add(float_column_library!(F64Column, Float64Type, f64))
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    runtime
        .add(bool_library())
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    runtime
        .add(string_library())
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    runtime
        .add(cast_library())
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    runtime
        .add(list_library())
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    runtime
        .add(datetime_library())
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    runtime
        .add(duration_library())
        .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    Ok(runtime)
}

fn volatile_library() -> impl Registerable {
    library! {
        fn now() -> Val<Timestamp> {
            Val(call_timestamp())
        }
        fn rand_f64() -> Val<F64Column> {
            Val(F64Column(Column(StdArc::new(Float64Array::from_iter(
                (0..row_count()).map(|_| Some(fastrand::f64()))
            )))))
        }
        fn uuid_v4() -> Val<StringColumn> {
            Val(StringColumn(Column(StdArc::new(StringArray::from_iter(
                (0..row_count()).map(|_| Some(uuid::Uuid::new_v4().to_string()))
            )))))
        }
    }
}

type EntryFunction = TypedFunc<NoCtx, fn(Val<UdfArgs>) -> Val<AnyColumn>>;

#[derive(Clone)]
struct CompiledUdf {
    program: UdfProgram,
    entry: EntryFunction,
    watchdog: Duration,
}

impl fmt::Debug for CompiledUdf {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CompiledUdf")
            .field("name", &self.program.name)
            .field("code_hash", &self.program.code_hash)
            .finish_non_exhaustive()
    }
}

impl CompiledUdf {
    /// Runs the function over the rows `rows` names. A UDF is pure, so it reads the rows' values
    /// and never their identities.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted Roto extension and external Arrow values own \
                                   their dynamic effects")
    )]
    fn execute(
        &self,
        arguments: &[TypedArray],
        rows: &RowSelection,
        span: Span,
        now: Timestamp,
        prior_error_rows: RowErrorMask<'_>,
    ) -> error_stack::Result<InjectedResult, RuntimeError> {
        let row_count = rows.len();
        if arguments.len() != self.program.arguments.len() {
            return Err(Report::new(RuntimeError::InjectedFunctionFailed {
                function: self.program.name.to_string(),
                message: format!(
                    "expected {} arguments, found {}",
                    self.program.arguments.len(),
                    arguments.len()
                ),
            }));
        }
        let mut argument_arrays = Vec::with_capacity(arguments.len());
        for (index, (argument, declaration)) in
            arguments.iter().zip(&self.program.arguments).enumerate()
        {
            let argument = argument.to_array_ref();
            let expected_type = declaration.ty.arrow_data_type();
            if argument.data_type() != &expected_type || argument.len() != row_count {
                return Err(Report::new(RuntimeError::InjectedFunctionFailed {
                    function: self.program.name.to_string(),
                    message: format!(
                        "argument {index} expected {expected_type:?} with {row_count} rows, found \
                         {:?} with {} rows",
                        argument.data_type(),
                        argument.len()
                    ),
                }));
            }
            argument_arrays.push(argument);
        }
        let mut propagation = prior_error_rows.iter().collect::<Vec<_>>();
        if propagation.len() != row_count {
            return Err(Report::new(RuntimeError::InjectedFunctionFailed {
                function: self.program.name.to_string(),
                message: format!(
                    "received {} prior-error rows for a {row_count}-row batch",
                    propagation.len()
                ),
            }));
        }
        for (argument, declaration) in argument_arrays.iter().zip(&self.program.arguments) {
            if !declaration.optional {
                for (row, masked) in propagation.iter_mut().enumerate() {
                    *masked |= argument.is_null(row);
                }
            }
        }
        if propagation.iter().all(|masked| *masked) {
            return Ok(InjectedResult::success(typed_array_from_ref(
                new_null_array(&self.program.returns.ty.arrow_data_type(), row_count),
            )?));
        }
        if propagation.iter().any(|masked| *masked) {
            let mask = BooleanArray::from(propagation.clone());
            argument_arrays = argument_arrays
                .into_iter()
                .map(|argument| {
                    let mapping_input = nullif(argument.as_ref(), &mask);
                    match mapping_input {
                        Ok(mapped_value) => Ok(mapped_value),
                        Err(error) => Err({
                            let message = format!(
                                "failed to hide strict-propagation rows from the UDF: {error}"
                            );
                            Report::new(error).change_context(
                                RuntimeError::InjectedFunctionFailed {
                                    function: self.program.name.to_string(),
                                    message,
                                },
                            )
                        }),
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
        }

        CALL_STATE.with(|state| {
            let mut state = state.borrow_mut();
            if state.is_some() {
                return Err(Report::new(RuntimeError::InjectedFunctionFailed {
                    function: self.program.name.to_string(),
                    message: "nested Roto execution context is not supported".to_string(),
                }));
            }
            *state = Some(CallState {
                udf_name: self.program.name.to_string(),
                span,
                row_count,
                now,
                side_errors: Vec::new(),
                fatal: None,
            });
            Ok(())
        })?;
        let started = Instant::now();
        let call = std::panic::catch_unwind(AssertUnwindSafe(|| {
            self.entry.call(Val(UdfArgs(argument_arrays))).0.0.0
        }));
        let state = CALL_STATE.with(|state| {
            state.borrow_mut().take().verified(
                "the caller installs the call state before entering the guest and takes it here",
            )
        });
        let output = {
            let mapping_input = call;
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(panic) => Err({
                    let message = if let Some(message) = panic.downcast_ref::<&str>() {
                        format!("Roto execution trapped: {message}")
                    } else if let Some(message) = panic.downcast_ref::<String>() {
                        format!("Roto execution trapped: {message}")
                    } else {
                        "Roto execution trapped".to_string()
                    };
                    Report::new(RuntimeError::InjectedFunctionFailed {
                        function: self.program.name.to_string(),
                        message,
                    })
                }),
            }
        }?;
        if started.elapsed() > self.watchdog {
            return Err(Report::new(RuntimeError::InjectedFunctionFailed {
                function: self.program.name.to_string(),
                message: format!("watchdog expired after {:?}", self.watchdog),
            }));
        }
        if let Some(message) = state.fatal {
            return Err(Report::new(RuntimeError::InjectedFunctionFailed {
                function: self.program.name.to_string(),
                message,
            }));
        }
        let expected_type = self.program.returns.ty.arrow_data_type();
        if output.data_type() != &expected_type || output.len() != row_count {
            return Err(Report::new(RuntimeError::InvalidInjectedResult {
                function: self.program.name.to_string(),
                expected_type,
                actual_type: output.data_type().clone(),
                expected_rows: row_count,
                actual_rows: output.len(),
            }));
        }
        let output = if propagation.iter().any(|masked| *masked) {
            let mask = BooleanArray::from(propagation.clone());
            {
                let mapping_input = nullif(output.as_ref(), &mask);
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(error) => Err({
                        let message =
                            format!("failed to apply required-argument null mask: {error}");
                        Report::new(error).change_context(RuntimeError::InjectedFunctionFailed {
                            function: self.program.name.to_string(),
                            message,
                        })
                    }),
                }
            }?
        } else {
            output
        };
        if !self.program.returns.optional {
            for (row, propagated) in propagation.iter().copied().enumerate() {
                let error_row = state
                    .side_errors
                    .iter()
                    .any(|(error_row, _)| *error_row == row);
                if output.is_null(row) && !propagated && !error_row {
                    return Err(Report::new(RuntimeError::InjectedFunctionFailed {
                        function: self.program.name.to_string(),
                        message: format!(
                            "non-OPTIONAL return contains an unexplained null at row {row}"
                        ),
                    }));
                }
            }
        }
        Ok(InjectedResult {
            output: typed_array_from_ref(output)?,
            side_errors: state.side_errors,
        })
    }
}

/// Executes domain UDFs with the caller's execution time and prior row errors.
///
/// Injection supplies the complete execution context:
///
/// ```no_run
/// use nervix_models::Timestamp;
/// use nervix_roto::UdfExecutor;
/// use nervix_vm::{
///     FunctionInjector, RowErrorMask, RowSelection, TypedArray,
///     program::{FunctionName, Span},
/// };
///
/// fn inject(
///     injector: &UdfExecutor,
///     function: &FunctionName,
///     arguments: &[TypedArray],
///     rows: &RowSelection,
///     span: Span,
///     now: Timestamp,
///     prior_error_rows: RowErrorMask<'_>,
/// ) {
///     drop(injector.inject_with_context(function, arguments, rows, span, now, prior_error_rows));
/// }
/// ```
///
/// The current injection API cannot be called without the execution time:
///
/// ```compile_fail
/// use nervix_roto::UdfExecutor;
/// use nervix_vm::{
///     FunctionInjector, RowErrorMask, RowSelection, TypedArray,
///     program::{FunctionName, Span},
/// };
///
/// fn inject(
///     injector: &UdfExecutor,
///     function: &FunctionName,
///     arguments: &[TypedArray],
///     rows: &RowSelection,
///     span: Span,
///     prior_error_rows: RowErrorMask<'_>,
/// ) {
///     drop(injector.inject_with_context(function, arguments, rows, span, prior_error_rows));
/// }
/// ```
#[derive(Debug, Clone, Default)]
pub struct UdfExecutor {
    functions: HashMap<String, Arc<CompiledUdf>>,
    signatures: UdfSignatures,
}

/// What one compilation of a domain's UDFs runs under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UdfCompileLimits {
    /// The compiling node's UDF settings, whose watchdog every function it compiles keeps.
    pub settings: UdfSettings,
    /// The committed `UDF_COMPILE_BUDGET`: how long compiling one function and running its `test`
    /// blocks may take on the compiling node's wall clock.
    pub budget: Duration,
}

impl UdfExecutor {
    /// Compile `models` behind the node's control semaphore under `limits`, checking between two
    /// programs whether the caller stopped waiting.
    pub async fn compile(
        executor: &Executor,
        models: Vec<UdfProgram>,
        limits: UdfCompileLimits,
    ) -> error_stack::Result<Self, UdfError> {
        // Roto's compiler allocates the code it generates itself and the executor keeps it for as
        // long as the domain does, which no transient budget can stand for, so the compilation
        // takes only the admission token behind the control semaphore.
        let reservation = match executor.reserve_admission(MemoryClass::Bulk).await {
            Ok(reservation) => reservation,
            Err(error) => return Err(error.change_context(UdfError::CompileExecution)),
        };
        let compiled = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                reservation,
                move |_charge, cancellation| Self::compile_sync(models, limits, Some(cancellation)),
            )
            .await;
        match compiled {
            Ok(compiled) => compiled,
            Err(error) => Err(error.change_context(UdfError::CompileExecution)),
        }
    }

    /// Compile `models` on the calling thread under `limits`. Each function's compilation and
    /// `test` blocks are measured on this thread's wall clock once they finish, so the budget
    /// cannot interrupt a test that never ends. An admitted compilation passes the `cancellation`
    /// its worker checks between programs; a test has none.
    fn compile_sync(
        models: impl IntoIterator<Item = UdfProgram>,
        limits: UdfCompileLimits,
        cancellation: Option<&Cancellation>,
    ) -> error_stack::Result<Self, UdfError> {
        let mut functions = HashMap::new();
        let mut signatures = UdfSignatures::default();
        for model in models {
            if let Some(cancellation) = cancellation
                && cancellation.is_cancelled()
            {
                return Err(Report::new(UdfError::CompileCancelled));
            }
            let started = Instant::now();
            let compiled = compile_udf(model.clone(), limits.settings.watchdog())?;
            if started.elapsed() > limits.budget {
                return Err(Report::new(UdfError::CompileBudgetExceeded {
                    limit: limits.budget,
                }));
            }
            signatures.insert(model.name.as_str(), signature_for(&model));
            functions.insert(model.name.as_str().to_ascii_lowercase(), Arc::new(compiled));
        }
        Ok(Self {
            functions,
            signatures,
        })
    }

    pub fn signatures(&self) -> &UdfSignatures {
        &self.signatures
    }

    pub fn is_empty(&self) -> bool {
        self.functions.is_empty()
    }
}

impl FunctionInjector for UdfExecutor {
    fn execution_policy(&self, function: &FunctionName) -> FunctionExecutionPolicy {
        if matches!(function, FunctionName::Udf(_)) {
            FunctionExecutionPolicy::Unbounded
        } else {
            FunctionExecutionPolicy::Inline
        }
    }

    fn inject_with_context(
        &self,
        function: &FunctionName,
        arguments: &[TypedArray],
        rows: &RowSelection,
        span: Span,
        now: Timestamp,
        prior_error_rows: RowErrorMask<'_>,
    ) -> error_stack::Result<InjectedResult, RuntimeError> {
        let FunctionName::Udf(name) = function else {
            return Err(Report::new(RuntimeError::MissingFunctionInjector {
                function: function.as_str().to_string(),
            }));
        };
        let Some(compiled) = self.functions.get(&name.to_ascii_lowercase()) else {
            return Err(Report::new(RuntimeError::MissingFunctionInjector {
                function: function.as_str().to_string(),
            }));
        };
        compiled.execute(arguments, rows, span, now, prior_error_rows)
    }
}

pub fn signature_for(model: &UdfProgram) -> UdfSignature {
    UdfSignature {
        arguments: model
            .arguments
            .iter()
            .map(|argument| UdfParameter {
                data_type: argument.ty.arrow_data_type(),
                optional: argument.optional,
            })
            .collect(),
        return_type: model.returns.ty.arrow_data_type(),
        return_optional: model.returns.optional,
        volatile: model.volatile,
    }
}

pub fn signatures_for<'a>(models: impl IntoIterator<Item = &'a UdfProgram>) -> UdfSignatures {
    let mut signatures = UdfSignatures::default();
    for model in models {
        signatures.insert(model.name.as_str(), signature_for(model));
    }
    signatures
}

fn compile_udf(
    model: UdfProgram,
    watchdog: Duration,
) -> error_stack::Result<CompiledUdf, UdfError> {
    if model.code.contains(RESERVED_PREFIX) {
        return Err(Report::new(UdfError::ReservedIdentifier {
            name: model.name.to_string(),
        }));
    }
    let mut runtime = deterministic_runtime()?;
    if model.volatile {
        runtime
            .add(volatile_library())
            .map_err(|error| Report::new(UdfError::RuntimeRegistration { source: error }))?;
    }
    let wrapper = generated_wrapper(&model)?;
    let source = format!("{}\n{wrapper}", model.code);
    let mut blob = match runtime.compile(FileTree::test_file("udf.roto", &source, 0)) {
        Ok(blob) => blob,
        Err(report) => {
            let mut diagnostics = String::new();
            report.write(&mut diagnostics, false).discarded(
                "the compile error below is returned whether or not its diagnostics could be \
                 rendered",
            );
            if !model.volatile {
                for function in ["now", "rand_f64", "uuid_v4"] {
                    if contains_call(&model.code, function) && diagnostics.contains(function) {
                        return Err(Report::new(UdfError::VolatileRequired { function }));
                    }
                }
            }
            return Err(Report::new(UdfError::Compile { diagnostics }));
        }
    };
    if blob.run_tests().is_err() {
        return Err(Report::new(UdfError::TestsFailed));
    }
    let entry = {
        let mapping_input =
            blob.get_function::<fn(Val<UdfArgs>) -> Val<AnyColumn>>("__nervix_entry");
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let reason = error.to_string();
                Report::new(error).change_context(UdfError::Signature(reason))
            }),
        }
    }?;
    Ok(CompiledUdf {
        program: model,
        entry,
        watchdog,
    })
}

fn contains_call(source: &str, function: &str) -> bool {
    let pattern = format!(r"\b{}\s*\(", regex::escape(function));
    Regex::new(&pattern)
        .assured(
            "the pattern is built here from regex::escape output, which is always a valid pattern",
        )
        .is_match(source)
}

/// The entry the host calls, which reads each argument through its column bridge and writes the
/// result through the bridge of its type. A `DECIMAL` has no bridge, so a signature that names one,
/// alone or as a list element at any depth, is refused with the argument or the result it names.
fn generated_wrapper(model: &UdfProgram) -> error_stack::Result<String, UdfError> {
    let mut arguments = Vec::with_capacity(model.arguments.len());
    for (index, argument) in model.arguments.iter().enumerate() {
        let Some(accessor) = bridge_accessor(&argument.ty) else {
            return Err(Report::new(UdfError::DecimalArgument {
                name: model.name.to_string(),
                argument: argument.name.as_str().to_string(),
            }));
        };
        arguments.push(format!("__nervix_args.{accessor}({index})"));
    }
    let arguments = arguments.join(", ");
    let Some(conversion) = bridge_conversion(&model.returns.ty) else {
        return Err(Report::new(UdfError::DecimalReturn {
            name: model.name.to_string(),
        }));
    };
    Ok(format!(
        "fn __nervix_entry(__nervix_args: NervixArgs) -> AnyColumn {{\n    \
         AnyColumn.{conversion}({}({arguments}))\n}}\n",
        model.name.as_str()
    ))
}

fn bridge_accessor(ty: &ParseAsType) -> Option<&'static str> {
    let accessor = match ty {
        ParseAsType::U8 => "u8",
        ParseAsType::I8 => "i8",
        ParseAsType::U16 => "u16",
        ParseAsType::I16 => "i16",
        ParseAsType::U32 => "u32",
        ParseAsType::I32 => "i32",
        ParseAsType::U64 => "u64",
        ParseAsType::I64 => "i64",
        ParseAsType::F32 => "f32",
        ParseAsType::F64 => "f64",
        ParseAsType::Bool => "bool",
        ParseAsType::String => "string",
        ParseAsType::Bytes => "bytes",
        ParseAsType::Datetime => "datetime",
        ParseAsType::Duration => "duration",
        ParseAsType::Decimal(_) => return None,
        ParseAsType::Array { element, .. } | ParseAsType::Vec { element } => {
            return list_bridge_accessor(element);
        }
    };
    Some(accessor)
}

fn bridge_conversion(ty: &ParseAsType) -> Option<&'static str> {
    let conversion = match ty {
        ParseAsType::U8 => "from_u8",
        ParseAsType::I8 => "from_i8",
        ParseAsType::U16 => "from_u16",
        ParseAsType::I16 => "from_i16",
        ParseAsType::U32 => "from_u32",
        ParseAsType::I32 => "from_i32",
        ParseAsType::U64 => "from_u64",
        ParseAsType::I64 => "from_i64",
        ParseAsType::F32 => "from_f32",
        ParseAsType::F64 => "from_f64",
        ParseAsType::Bool => "from_bool",
        ParseAsType::String => "from_string",
        ParseAsType::Bytes => "from_bytes",
        ParseAsType::Datetime => "from_datetime",
        ParseAsType::Duration => "from_duration",
        ParseAsType::Decimal(_) => return None,
        ParseAsType::Array { element, .. } | ParseAsType::Vec { element } => {
            return list_bridge_conversion(element);
        }
    };
    Some(conversion)
}

fn list_bridge_accessor(element: &ParseAsType) -> Option<&'static str> {
    let accessor = match element {
        ParseAsType::U8 => "vec_u8",
        ParseAsType::I8 => "vec_i8",
        ParseAsType::U16 => "vec_u16",
        ParseAsType::I16 => "vec_i16",
        ParseAsType::U32 => "vec_u32",
        ParseAsType::I32 => "vec_i32",
        ParseAsType::U64 => "vec_u64",
        ParseAsType::I64 => "vec_i64",
        ParseAsType::F32 => "vec_f32",
        ParseAsType::F64 => "vec_f64",
        ParseAsType::Bool => "vec_bool",
        ParseAsType::String => "vec_string",
        ParseAsType::Bytes => "vec_bytes",
        ParseAsType::Datetime => "vec_datetime",
        ParseAsType::Duration => "vec_duration",
        ParseAsType::Decimal(_) => return None,
        // A nested list reads through the generic column, unless a DECIMAL lies beneath it.
        ParseAsType::Array { .. } | ParseAsType::Vec { .. } if element.holds_decimal() => {
            return None;
        }
        ParseAsType::Array { .. } | ParseAsType::Vec { .. } => "any",
    };
    Some(accessor)
}

fn list_bridge_conversion(element: &ParseAsType) -> Option<&'static str> {
    let conversion = match element {
        ParseAsType::U8 => "from_vec_u8",
        ParseAsType::I8 => "from_vec_i8",
        ParseAsType::U16 => "from_vec_u16",
        ParseAsType::I16 => "from_vec_i16",
        ParseAsType::U32 => "from_vec_u32",
        ParseAsType::I32 => "from_vec_i32",
        ParseAsType::U64 => "from_vec_u64",
        ParseAsType::I64 => "from_vec_i64",
        ParseAsType::F32 => "from_vec_f32",
        ParseAsType::F64 => "from_vec_f64",
        ParseAsType::Bool => "from_vec_bool",
        ParseAsType::String => "from_vec_string",
        ParseAsType::Bytes => "from_vec_bytes",
        ParseAsType::Datetime => "from_vec_datetime",
        ParseAsType::Duration => "from_vec_duration",
        ParseAsType::Decimal(_) => return None,
        // A nested list writes through the generic column, unless a DECIMAL lies beneath it.
        ParseAsType::Array { .. } | ParseAsType::Vec { .. } if element.holds_decimal() => {
            return None;
        }
        ParseAsType::Array { .. } | ParseAsType::Vec { .. } => "from_any",
    };
    Some(conversion)
}

fn typed_array_from_ref(array: ArrayRef) -> error_stack::Result<TypedArray, RuntimeError> {
    macro_rules! downcast {
        ($array_ty:ty, $variant:ident) => {
            match array.as_any().downcast_ref::<$array_ty>() {
                Some(typed) => Ok(TypedArray::$variant(typed.clone())),
                None => Err(Report::new(RuntimeError::InvalidBatch {
                    message: format!(
                        "Arrow array has invalid physical type for {:?}",
                        array.data_type()
                    ),
                })),
            }
        };
    }
    match array.data_type() {
        DataType::UInt8 => downcast!(UInt8Array, UInt8),
        DataType::Int8 => downcast!(Int8Array, Int8),
        DataType::UInt16 => downcast!(UInt16Array, UInt16),
        DataType::Int16 => downcast!(Int16Array, Int16),
        DataType::UInt32 => downcast!(UInt32Array, UInt32),
        DataType::Int32 => downcast!(Int32Array, Int32),
        DataType::UInt64 => downcast!(UInt64Array, UInt64),
        DataType::Int64 => downcast!(Int64Array, Int64),
        DataType::Float32 => downcast!(Float32Array, Float32),
        DataType::Float64 => downcast!(Float64Array, Float64),
        DataType::Boolean => downcast!(BooleanArray, Boolean),
        DataType::Utf8 => downcast!(StringArray, Utf8),
        DataType::Binary => downcast!(BinaryArray, Binary),
        DataType::Timestamp(TimeUnit::Nanosecond, Some(timezone))
            if timezone.as_ref() == "+00:00" || timezone.as_ref() == "UTC" =>
        {
            downcast!(TimestampNanosecondArray, Datetime)
        }
        DataType::Duration(TimeUnit::Nanosecond) => downcast!(DurationNanosecondArray, Duration),
        DataType::List(_) | DataType::FixedSizeList(_, _) => Ok(TypedArray::Generic(array)),
        data_type => Err(Report::new(RuntimeError::InvalidBatch {
            message: format!("unsupported UDF Arrow type {data_type:?}"),
        })),
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{FieldName, UdfArgument, UdfLanguage, UdfName, UdfReturn};

    use super::*;

    fn add_one_model() -> UdfProgram {
        UdfProgram::new(
            UdfName::parse("add_one").expect("valid udf name"),
            UdfLanguage::Roto0_13,
            vec![UdfArgument {
                name: FieldName::parse("value").expect("valid field name"),
                ty: ParseAsType::I64,
                optional: false,
            }],
            UdfReturn {
                ty: ParseAsType::I64,
                optional: false,
            },
            false,
            "fn add_one(value: I64Column) -> I64Column { value.add_s(1) }".to_string(),
        )
    }

    /// The limits a node compiles under with every default: the five-second watchdog and the
    /// ten-second compile budget the cluster commits unless an operator changes it.
    fn default_limits() -> UdfCompileLimits {
        UdfCompileLimits {
            settings: UdfSettings::default(),
            budget:
                <nervix_models::UdfCompileBudget as nervix_models::SettingDefinition>::default_value(
                    &(),
                ),
        }
    }

    #[test]
    fn a_failed_runtime_registration_names_its_cause_once() {
        // Without the base library the column types are unregistered, so an impl block for one of
        // them cannot register.
        let unregistered = match Runtime::<NoCtx>::from_lib(bool_library()) {
            Ok(_) => panic!("an impl block for an unregistered type must not register"),
            Err(error) => error,
        };
        let cause = unregistered.to_string();
        let report = Report::new(UdfError::RuntimeRegistration {
            source: unregistered,
        });

        assert_eq!(
            format!("{report:#}"),
            format!("failed to initialize the ROTO_0_13 runtime: {cause}")
        );
    }

    /// One declared argument of a test UDF, before its name is parsed into a `FieldName`.
    struct TestArgument {
        name: &'static str,
        ty: ParseAsType,
        optional: bool,
    }

    fn model(
        name: &str,
        arguments: impl IntoIterator<Item = TestArgument>,
        returns: ParseAsType,
        volatile: bool,
        code: &str,
    ) -> UdfProgram {
        UdfProgram::new(
            UdfName::parse(name).expect("valid udf name"),
            UdfLanguage::Roto0_13,
            arguments
                .into_iter()
                .map(|argument| UdfArgument {
                    name: FieldName::parse(argument.name).expect("valid field name"),
                    ty: argument.ty,
                    optional: argument.optional,
                })
                .collect(),
            UdfReturn {
                ty: returns,
                optional: false,
            },
            volatile,
            code.to_string(),
        )
    }

    /// A one-argument UDF over a `DURATION`, compiled with the default limits. Its argument is
    /// required, so a null row reaches the result by strict propagation.
    fn duration_udf(name: &str, ty: ParseAsType, returns: ParseAsType, code: &str) -> UdfExecutor {
        UdfExecutor::compile_sync(
            [model(
                name,
                [TestArgument {
                    name: "wait",
                    ty,
                    optional: false,
                }],
                returns,
                false,
                code,
            )],
            default_limits(),
            None,
        )
        .assured("the DURATION bridge registers its Roto column types and catalog")
    }

    /// Runs `name` over `arguments`, every row selected.
    fn run(
        executor: &UdfExecutor,
        name: &str,
        arguments: &[TypedArray],
    ) -> error_stack::Result<InjectedResult, RuntimeError> {
        let rows = arguments.first().map_or(0, TypedArray::len);
        executor.inject_with_context(
            &FunctionName::Udf(name.to_string()),
            arguments,
            &RowSelection::All(rows),
            (0..7).into(),
            Timestamp::from_unix_nanos(123),
            RowErrorMask::none(rows),
        )
    }

    fn durations(values: Vec<Option<i64>>) -> TypedArray {
        TypedArray::Duration(DurationNanosecondArray::from(values))
    }

    #[test]
    fn a_duration_bridge_returns_every_nanosecond_and_null_it_reads() {
        let executor = duration_udf(
            "copy_wait",
            ParseAsType::Duration,
            ParseAsType::Duration,
            "fn copy_wait(wait: DurationColumn) -> DurationColumn { wait }",
        );
        let input = durations(vec![
            Some(i64::MIN),
            Some(-1),
            Some(0),
            Some(1),
            Some(i64::MAX),
            None,
        ]);
        let result = run(&executor, "copy_wait", std::slice::from_ref(&input))
            .assured("a DURATION column passes through its bridge");
        assert_eq!(result.output, input);
        assert!(result.side_errors.is_empty());
    }

    #[test]
    fn duration_columns_add_subtract_and_scale_lengths_of_time_directly() {
        let executor = duration_udf(
            "reshape",
            ParseAsType::Duration,
            ParseAsType::Duration,
            "fn reshape(wait: DurationColumn) -> DurationColumn {
                wait.add(wait).sub_s(millis(250)).mul_s(3).div_s(2).sub(wait)
            }",
        );
        let second = 1_000_000_000;
        let quarter = 250_000_000;
        let result = run(
            &executor,
            "reshape",
            &[durations(vec![
                Some(second),
                Some(quarter),
                Some(-second),
                None,
            ])],
        )
        .assured("duration arithmetic stays inside 64 bits here");
        // ((2w - 250ms) * 3) / 2 - w
        assert_eq!(
            result.output,
            durations(vec![
                Some(1_625_000_000),
                Some(125_000_000),
                Some(-2_375_000_000),
                None,
            ])
        );
        assert!(result.side_errors.is_empty());
    }

    #[test]
    fn duration_columns_compare_with_columns_and_typed_constants() {
        let longer = duration_udf(
            "longer",
            ParseAsType::Duration,
            ParseAsType::Bool,
            "fn longer(wait: DurationColumn) -> BoolColumn { wait.gt_s(seconds(1)) }",
        );
        let input = durations(vec![
            Some(999_999_999),
            Some(1_000_000_000),
            Some(1_000_000_001),
            None,
        ]);
        let result =
            run(&longer, "longer", std::slice::from_ref(&input)).assured("comparisons never fail");
        assert_eq!(
            result.output,
            TypedArray::Boolean(BooleanArray::from(vec![
                Some(false),
                Some(false),
                Some(true),
                None
            ]))
        );
        for (name, code, expected) in [
            (
                "shorter",
                "fn shorter(wait: DurationColumn) -> BoolColumn { wait.lt_s(seconds(1)) }",
                vec![Some(true), Some(false), Some(false), None],
            ),
            (
                "exact",
                "fn exact(wait: DurationColumn) -> BoolColumn { wait.eq_s(millis(1000)) }",
                vec![Some(false), Some(true), Some(false), None],
            ),
            (
                "unchanged",
                "fn unchanged(wait: DurationColumn) -> BoolColumn { \
                 wait.eq(wait).and(wait.lt(wait).not()).and(wait.gt(wait).not()) }",
                vec![Some(true), Some(true), Some(true), None],
            ),
        ] {
            let executor = duration_udf(name, ParseAsType::Duration, ParseAsType::Bool, code);
            let result = run(&executor, name, std::slice::from_ref(&input))
                .assured("comparisons never fail");
            assert_eq!(
                result.output,
                TypedArray::Boolean(BooleanArray::from(expected)),
                "{name}"
            );
        }
    }

    #[test]
    fn each_unit_constant_is_its_whole_number_of_nanoseconds() {
        let executor = duration_udf(
            "all_units",
            ParseAsType::Duration,
            ParseAsType::Duration,
            "fn all_units(wait: DurationColumn) -> DurationColumn {
                wait.add_s(nanos(1)).add_s(micros(1)).add_s(millis(1)).add_s(seconds(1))
                    .add_s(minutes(1)).add_s(hours(1)).add_s(days(1)).add_s(days(-1))
            }",
        );
        let result =
            run(&executor, "all_units", &[durations(vec![Some(0)])]).assured("the sum fits");
        assert_eq!(result.output, durations(vec![Some(3_661_001_001_001)]));
    }

    #[test]
    fn a_duration_result_beyond_64_bits_is_an_error_of_that_row_only() {
        let doubled = duration_udf(
            "doubled",
            ParseAsType::Duration,
            ParseAsType::Duration,
            "fn doubled(wait: DurationColumn) -> DurationColumn { wait.mul_s(2) }",
        );
        let result = run(
            &doubled,
            "doubled",
            &[durations(vec![Some(i64::MAX), Some(1), None])],
        )
        .assured("an overflow is a row error, not a batch failure");
        assert_eq!(result.output, durations(vec![None, Some(2), None]));
        assert_eq!(result.side_errors.len(), 1);
        let (row, error) = &result.side_errors[0];
        assert_eq!(*row, 0);
        assert!(
            matches!(
                &error.reason,
                SideErrorReason::Injected {
                    code: ErrorCode::Overflow,
                    ..
                }
            ),
            "{error:?}"
        );
        let halved = duration_udf(
            "halved",
            ParseAsType::Duration,
            ParseAsType::Duration,
            "fn halved(wait: DurationColumn) -> DurationColumn { wait.div_s(0) }",
        );
        let result = run(&halved, "halved", &[durations(vec![Some(1)])]).assured("a row error");
        assert_eq!(result.output, durations(vec![None]));
        assert!(
            matches!(
                &result.side_errors[0].1.reason,
                SideErrorReason::Injected {
                    code: ErrorCode::DivisionByZero,
                    ..
                }
            ),
            "{:?}",
            result.side_errors
        );
    }

    #[test]
    fn a_duration_constant_beyond_64_bits_fails_the_batch() {
        let executor = duration_udf(
            "far",
            ParseAsType::Duration,
            ParseAsType::Duration,
            "fn far(wait: DurationColumn) -> DurationColumn { wait.add_s(days(200000)) }",
        );
        let failure = run(&executor, "far", &[durations(vec![Some(0)])])
            .expect_err("200000 days lie beyond 64 bits of nanoseconds");
        assert!(
            matches!(
                failure.current_context(),
                RuntimeError::InjectedFunctionFailed { function, message }
                    if function == "far"
                        && message == "a Duration of 200000d lies beyond the 64-bit nanosecond range"
            ),
            "{failure:?}"
        );
    }

    #[test]
    fn duration_min_max_and_nanos_read_the_batch_as_lengths_of_time() {
        let spread = duration_udf(
            "spread",
            ParseAsType::Duration,
            ParseAsType::Duration,
            "fn spread(wait: DurationColumn) -> DurationColumn {
                match wait.min() {
                    None => wait,
                    Some(shortest) => match wait.max() {
                        None => wait,
                        Some(longest) => wait.sub_s(shortest).add_s(longest),
                    }
                }
            }",
        );
        let input = durations(vec![Some(-5), Some(7), None, Some(3)]);
        let result =
            run(&spread, "spread", std::slice::from_ref(&input)).assured("the spread fits");
        assert_eq!(
            result.output,
            durations(vec![Some(7), Some(19), None, Some(15)])
        );
        let nanos = duration_udf(
            "wait_nanos",
            ParseAsType::Duration,
            ParseAsType::I64,
            "fn wait_nanos(wait: DurationColumn) -> I64Column { wait.nanos() }",
        );
        let result =
            run(&nanos, "wait_nanos", std::slice::from_ref(&input)).assured("nanos never fails");
        assert_eq!(
            result.output,
            TypedArray::Int64(Int64Array::from(vec![Some(-5), Some(7), None, Some(3)]))
        );
    }

    #[test]
    fn duration_lists_pass_through_their_bridges() {
        let field = StdArc::new(arrow_schema::Field::new(
            "item",
            DataType::Duration(TimeUnit::Nanosecond),
            false,
        ));
        let mut builder = arrow_array::builder::ListBuilder::new(
            arrow_array::builder::DurationNanosecondBuilder::new(),
        )
        .with_field(field);
        builder.values().append_value(i64::MIN);
        builder.values().append_value(0);
        builder.append(true);
        builder.append(false);
        builder.values().append_value(i64::MAX);
        builder.append(true);
        let list = builder.finish();
        let executor = duration_udf(
            "copy_waits",
            ParseAsType::Vec {
                element: Box::new(ParseAsType::Duration),
            },
            ParseAsType::Vec {
                element: Box::new(ParseAsType::Duration),
            },
            "fn copy_waits(wait: VecDurationColumn) -> VecDurationColumn { wait }",
        );
        let input = TypedArray::Generic(StdArc::new(list));
        let result = run(&executor, "copy_waits", std::slice::from_ref(&input))
            .assured("a VEC<DURATION> passes through its bridge");
        assert_eq!(result.output, input);
        let two = std::num::NonZeroU32::new(2).assured("two is not zero");
        let nested = ParseAsType::Vec {
            element: Box::new(ParseAsType::Array {
                element: Box::new(ParseAsType::Duration),
                len: two,
            }),
        };
        assert_eq!(bridge_accessor(&nested), Some("any"));
        assert_eq!(bridge_conversion(&nested), Some("from_any"));
    }

    #[test]
    fn a_udf_function_named_like_a_duration_unit_keeps_its_own_definition() {
        let executor = UdfExecutor::compile_sync(
            [model(
                "shadowed",
                [TestArgument {
                    name: "value",
                    ty: ParseAsType::I64,
                    optional: false,
                }],
                ParseAsType::I64,
                false,
                "fn shadowed(value: I64Column) -> I64Column { seconds(value) }
                fn seconds(value: I64Column) -> I64Column { value.add_s(1) }",
            )],
            default_limits(),
            None,
        )
        .assured("a UDF's own function shadows the catalog's constant of the same name");
        let result = run(
            &executor,
            "shadowed",
            &[TypedArray::Int64(Int64Array::from(vec![Some(41)]))],
        )
        .assured("the UDF's own seconds runs");
        assert_eq!(
            result.output,
            TypedArray::Int64(Int64Array::from(vec![Some(42)]))
        );
    }

    #[test]
    fn compiles_and_executes_i64_column_udf() {
        let executor = UdfExecutor::compile_sync([add_one_model()], default_limits(), None)
            .expect("UDF should compile");
        let function = FunctionName::Udf("add_one".to_string());
        assert_eq!(
            executor.execution_policy(&function),
            FunctionExecutionPolicy::Unbounded
        );
        let result = executor
            .inject_with_context(
                &function,
                &[TypedArray::Int64(Int64Array::from(vec![
                    Some(1),
                    None,
                    Some(41),
                ]))],
                &RowSelection::All(3),
                (0..7).into(),
                Timestamp::from_unix_nanos(123),
                RowErrorMask::none(3),
            )
            .expect("UDF should execute");
        assert_eq!(
            result.output,
            TypedArray::Int64(Int64Array::from(vec![Some(2), None, Some(42)]))
        );
        assert!(result.side_errors.is_empty());
    }

    #[test]
    fn bytes_bridge_preserves_binary_columns_and_list_eligibility() {
        let executor = UdfExecutor::compile_sync(
            [model(
                "copy_bytes",
                [TestArgument {
                    name: "value",
                    ty: ParseAsType::Bytes,
                    optional: false,
                }],
                ParseAsType::Bytes,
                false,
                "fn copy_bytes(value: BytesColumn) -> BytesColumn { value }",
            )],
            default_limits(),
            None,
        )
        .assured("the BYTES bridge registers a Roto column type");
        let input = BinaryArray::from(vec![Some(&[0, 255][..]), Some(&[][..]), None]);
        let result = executor
            .inject_with_context(
                &FunctionName::Udf("copy_bytes".to_string()),
                &[TypedArray::Binary(input.clone())],
                &RowSelection::All(3),
                (0..7).into(),
                Timestamp::from_unix_nanos(123),
                RowErrorMask::none(3),
            )
            .assured("a BYTES UDF returns the supplied Arrow binary column");
        assert_eq!(result.output, TypedArray::Binary(input));
        assert_eq!(
            bridge_accessor(&ParseAsType::Vec {
                element: Box::new(ParseAsType::Bytes),
            }),
            Some("vec_bytes")
        );
        assert_eq!(
            bridge_conversion(&ParseAsType::Vec {
                element: Box::new(ParseAsType::Bytes),
            }),
            Some("from_vec_bytes")
        );
    }

    #[test]
    fn every_type_has_a_column_bridge_both_ways() {
        struct Bridge {
            ty: ParseAsType,
            accessor: &'static str,
            conversion: &'static str,
            list_accessor: &'static str,
            list_conversion: &'static str,
        }
        fn entry(
            ty: ParseAsType,
            accessor: &'static str,
            conversion: &'static str,
            list_accessor: &'static str,
            list_conversion: &'static str,
        ) -> Bridge {
            Bridge {
                ty,
                accessor,
                conversion,
                list_accessor,
                list_conversion,
            }
        }
        let two = std::num::NonZeroU32::new(2).assured("two is positive");
        let bridges = [
            entry(ParseAsType::U8, "u8", "from_u8", "vec_u8", "from_vec_u8"),
            entry(ParseAsType::I8, "i8", "from_i8", "vec_i8", "from_vec_i8"),
            entry(
                ParseAsType::U16,
                "u16",
                "from_u16",
                "vec_u16",
                "from_vec_u16",
            ),
            entry(
                ParseAsType::I16,
                "i16",
                "from_i16",
                "vec_i16",
                "from_vec_i16",
            ),
            entry(
                ParseAsType::U32,
                "u32",
                "from_u32",
                "vec_u32",
                "from_vec_u32",
            ),
            entry(
                ParseAsType::I32,
                "i32",
                "from_i32",
                "vec_i32",
                "from_vec_i32",
            ),
            entry(
                ParseAsType::U64,
                "u64",
                "from_u64",
                "vec_u64",
                "from_vec_u64",
            ),
            entry(
                ParseAsType::I64,
                "i64",
                "from_i64",
                "vec_i64",
                "from_vec_i64",
            ),
            entry(
                ParseAsType::F32,
                "f32",
                "from_f32",
                "vec_f32",
                "from_vec_f32",
            ),
            entry(
                ParseAsType::F64,
                "f64",
                "from_f64",
                "vec_f64",
                "from_vec_f64",
            ),
            entry(
                ParseAsType::Bool,
                "bool",
                "from_bool",
                "vec_bool",
                "from_vec_bool",
            ),
            entry(
                ParseAsType::String,
                "string",
                "from_string",
                "vec_string",
                "from_vec_string",
            ),
            entry(
                ParseAsType::Bytes,
                "bytes",
                "from_bytes",
                "vec_bytes",
                "from_vec_bytes",
            ),
            entry(
                ParseAsType::Datetime,
                "datetime",
                "from_datetime",
                "vec_datetime",
                "from_vec_datetime",
            ),
            entry(
                ParseAsType::Duration,
                "duration",
                "from_duration",
                "vec_duration",
                "from_vec_duration",
            ),
        ];
        // Every scalar kind has a bridge decision: a bridge both ways, or for a DECIMAL none.
        for kind in nervix_models::ScalarKind::ALL {
            let decided = kind == nervix_models::ScalarKind::Decimal
                || bridges
                    .iter()
                    .any(|bridge| nervix_models::ScalarKind::of(&bridge.ty) == Some(kind));
            assert!(decided, "{kind} has no column bridge decision");
        }
        for bridge in &bridges {
            let ty = &bridge.ty;
            assert_eq!(bridge_accessor(ty), Some(bridge.accessor), "{ty}");
            assert_eq!(bridge_conversion(ty), Some(bridge.conversion), "{ty}");
            let vec = ParseAsType::Vec {
                element: Box::new(ty.clone()),
            };
            let array = ParseAsType::Array {
                element: Box::new(ty.clone()),
                len: two,
            };
            for list in [&vec, &array] {
                assert_eq!(bridge_accessor(list), Some(bridge.list_accessor), "{list}");
                assert_eq!(
                    bridge_conversion(list),
                    Some(bridge.list_conversion),
                    "{list}"
                );
            }
            let nested = ParseAsType::Vec {
                element: Box::new(array),
            };
            assert_eq!(bridge_accessor(&nested), Some("any"), "{nested}");
            assert_eq!(bridge_conversion(&nested), Some("from_any"), "{nested}");
        }
        let decimal = ParseAsType::Decimal(
            nervix_models::DecimalType::new(10, 2).assured("ten digits, two after the point"),
        );
        let decimals = [
            decimal.clone(),
            ParseAsType::Vec {
                element: Box::new(decimal.clone()),
            },
            ParseAsType::Array {
                element: Box::new(decimal.clone()),
                len: two,
            },
            ParseAsType::Vec {
                element: Box::new(ParseAsType::Array {
                    element: Box::new(decimal),
                    len: two,
                }),
            },
        ];
        for ty in &decimals {
            assert_eq!(bridge_accessor(ty), None, "{ty}");
            assert_eq!(bridge_conversion(ty), None, "{ty}");
        }
    }

    #[test]
    fn a_udf_signature_that_names_a_decimal_is_refused_with_its_argument_or_result() {
        let decimal = ParseAsType::Decimal(
            nervix_models::DecimalType::new(40, 4).assured("forty digits, four after the point"),
        );
        let list = ParseAsType::Vec {
            element: Box::new(decimal.clone()),
        };
        let nested = ParseAsType::Vec {
            element: Box::new(list.clone()),
        };
        for ty in [decimal.clone(), list, nested] {
            let mut argument = add_one_model();
            argument.arguments[0].ty = ty;
            let refusal = UdfExecutor::compile_sync([argument], default_limits(), None)
                .err()
                .assured("no column bridge reads a DECIMAL argument");
            assert!(
                matches!(
                    refusal.current_context(),
                    UdfError::DecimalArgument { name, argument }
                        if name == "add_one" && argument == "value"
                ),
                "{refusal:?}"
            );
        }
        let mut result = add_one_model();
        result.returns.ty = decimal;
        let refusal = UdfExecutor::compile_sync([result], default_limits(), None)
            .err()
            .assured("no column bridge writes a DECIMAL result");
        assert!(
            matches!(
                refusal.current_context(),
                UdfError::DecimalReturn { name } if name == "add_one"
            ),
            "{refusal:?}"
        );
    }

    #[test]
    fn compiles_independent_udfs_concurrently() {
        const COMPILER_COUNT: usize = 16;

        let barrier = StdArc::new(nervix_primitives::sync::blocking::Barrier::new(
            COMPILER_COUNT,
        ));
        nervix_primitives::thread::scope(|scope| {
            let compilers = (0..COMPILER_COUNT)
                .map(|_| {
                    let barrier = barrier.clone();
                    scope.spawn(move || {
                        barrier.wait();
                        UdfExecutor::compile_sync([add_one_model()], default_limits(), None)
                    })
                })
                .collect::<Vec<_>>();

            for compiler in compilers {
                compiler
                    .join()
                    .expect("Roto compiler thread should not panic")
                    .expect("concurrent UDF compilation should succeed");
            }
        });
    }

    #[test]
    fn deterministic_udf_rejects_volatile_api_with_specific_error() {
        let mut model = add_one_model();
        model.code = "fn add_one(value: I64Column) -> I64Column { value.add_s(now()) }".to_string();
        assert!(matches!(
            UdfExecutor::compile_sync([model], default_limits(), None),
            Err(error) if matches!(error.current_context(), UdfError::VolatileRequired { function: "now" })
        ));
    }

    #[test]
    fn udf_execution_reports_invalid_argument_shapes_with_function_context() {
        let executor = UdfExecutor::compile_sync([add_one_model()], default_limits(), None)
            .assured("the fixed add_one function and its wrapper compile");
        let function = FunctionName::Udf("add_one".to_string());
        let rows = RowSelection::All(2);
        let span = (0..7).into();
        let now = Timestamp::from_unix_nanos(123);
        let cases = [
            (
                vec![],
                RowErrorMask::none(2),
                "expected 1 arguments, found 0",
            ),
            (
                vec![TypedArray::Boolean(BooleanArray::from(vec![true, false]))],
                RowErrorMask::none(2),
                "expected Int64 with 2 rows, found Boolean with 2 rows",
            ),
            (
                vec![TypedArray::Int64(Int64Array::from(vec![1]))],
                RowErrorMask::none(2),
                "expected Int64 with 2 rows, found Int64 with 1 rows",
            ),
            (
                vec![TypedArray::Int64(Int64Array::from(vec![1, 2]))],
                RowErrorMask::none(1),
                "received 1 prior-error rows for a 2-row batch",
            ),
        ];
        for (arguments, prior_errors, reason) in cases {
            let report = executor
                .inject_with_context(&function, &arguments, &rows, span, now, prior_errors)
                .expect_err("invalid call shape must fail before guest execution");
            assert!(matches!(
                report.current_context(),
                RuntimeError::InjectedFunctionFailed { function, message }
                    if function == "add_one" && message.contains(reason)
            ));
        }
    }

    #[test]
    fn udf_reports_missing_injectors_and_reserved_guest_identifiers() {
        let executor = UdfExecutor::default();
        let report = executor
            .inject_with_context(
                &FunctionName::Udf("missing".to_string()),
                &[],
                &RowSelection::All(0),
                (0..0).into(),
                Timestamp::from_unix_nanos(0),
                RowErrorMask::none(0),
            )
            .expect_err("an unregistered UDF has no implementation");
        assert!(matches!(
            report.current_context(),
            RuntimeError::MissingFunctionInjector { function } if function == "missing"
        ));

        let mut guest = add_one_model();
        guest.code.push_str("\n// __nervix_entry is reserved");
        let report = UdfExecutor::compile_sync([guest], default_limits(), None)
            .expect_err("guest source cannot claim the host's private namespace");
        assert!(matches!(
            report.current_context(),
            UdfError::ReservedIdentifier { name } if name == "add_one"
        ));
    }

    #[test]
    fn udf_watchdog_and_unsupported_arrow_type_keep_typed_failures() {
        let compiled = compile_udf(add_one_model(), Duration::ZERO)
            .assured("the fixed add_one guest compiles with any watchdog duration");
        let report = compiled
            .execute(
                &[TypedArray::Int64(Int64Array::from(vec![1]))],
                &RowSelection::All(1),
                (0..7).into(),
                Timestamp::from_unix_nanos(123),
                RowErrorMask::none(1),
            )
            .expect_err("a zero-duration watchdog expires after guest execution");
        assert!(matches!(
            report.current_context(),
            RuntimeError::InjectedFunctionFailed { function, message }
                if function == "add_one" && message.contains("watchdog expired")
        ));

        let date_array: ArrayRef = StdArc::new(arrow_array::Date32Array::from(vec![1]));
        let unsupported = typed_array_from_ref(date_array)
            .expect_err("the Roto bridge cannot accept an undeclared Arrow type");
        assert!(matches!(
            unsupported.current_context(),
            RuntimeError::InvalidBatch { message } if message.contains("Date32")
        ));
    }

    #[test]
    fn failing_roto_test_rejects_udf_compilation() {
        let mut model = add_one_model();
        model.code = r#"
fn add_one(value: I64Column) -> I64Column {
    value
}

fn increment_scalar(value: i64) -> i64 {
    value
}

test increments_by_one {
    if increment_scalar(41) == 42 {
        accept
    } else {
        reject
    }
}
"#
        .to_string();
        assert!(matches!(
            UdfExecutor::compile_sync([model], default_limits(), None),
            Err(error) if matches!(error.current_context(), UdfError::TestsFailed)
        ));
    }

    #[test]
    fn generated_wrapper_enforces_exact_signature() {
        let mut model = add_one_model();
        model.code = "fn add_one(value: StringColumn) -> StringColumn { value.trim() }".to_string();
        assert!(matches!(
            UdfExecutor::compile_sync([model], default_limits(), None),
            Err(error) if matches!(error.current_context(), UdfError::Compile { .. })
        ));
    }

    #[test]
    fn documented_columnar_udf_shapes_compile() {
        let models = vec![
            model(
                "display_name",
                [
                    TestArgument {
                        name: "nick",
                        ty: ParseAsType::String,
                        optional: true,
                    },
                    TestArgument {
                        name: "email",
                        ty: ParseAsType::String,
                        optional: false,
                    },
                ],
                ParseAsType::String,
                false,
                r#"fn display_name(nick: StringColumn, email: StringColumn) -> StringColumn {
    coalesce(nick.trim(), email.regexp_replace("@.*$", ""))
}"#,
            ),
            model(
                "risk_band",
                [TestArgument {
                    name: "score",
                    ty: ParseAsType::F64,
                    optional: false,
                }],
                ParseAsType::String,
                false,
                r#"fn risk_band(score: F64Column) -> StringColumn {
    when_s(score.gt_s(0.9), "critical")
        .when_s(score.gt_s(0.7), "high")
        .when_s(score.gt_s(0.4), "medium")
        .otherwise_s("low")
}"#,
            ),
            model(
                "unit_price",
                [
                    TestArgument {
                        name: "total",
                        ty: ParseAsType::F64,
                        optional: false,
                    },
                    TestArgument {
                        name: "qty",
                        ty: ParseAsType::I64,
                        optional: false,
                    },
                ],
                ParseAsType::F64,
                false,
                r#"fn unit_price(total: F64Column, qty: I64Column) -> F64Column {
    reject_where_s(total.lt_s(0.0), "negative total");
    total.div(qty.cast_f64())
}"#,
            ),
            model(
                "minmax_norm",
                [TestArgument {
                    name: "x",
                    ty: ParseAsType::F64,
                    optional: false,
                }],
                ParseAsType::F64,
                false,
                r#"fn minmax_norm(x: F64Column) -> F64Column {
    match x.min() {
        None => x,
        Some(mn) => match x.max() {
            None => x,
            Some(mx) => {
                if mx == mn {
                    x.mul_s(0.0)
                } else {
                    x.sub_s(mn).div_s(mx - mn)
                }
            }
        }
    }
}"#,
            ),
            model(
                "has_pii_tag",
                [TestArgument {
                    name: "tags",
                    ty: ParseAsType::Vec {
                        element: Box::new(ParseAsType::String),
                    },
                    optional: false,
                }],
                ParseAsType::Bool,
                false,
                r#"fn has_pii_tag(tags: VecStringColumn) -> BoolColumn {
    tags.contains_s("ssn").or(tags.contains_s("dob"))
}"#,
            ),
            model(
                "sample_flag",
                [TestArgument {
                    name: "rate",
                    ty: ParseAsType::F64,
                    optional: false,
                }],
                ParseAsType::Bool,
                true,
                r#"fn sample_flag(rate: F64Column) -> BoolColumn {
    rand_f64().lt(rate)
}"#,
            ),
            model(
                "is_expired",
                [TestArgument {
                    name: "expires",
                    ty: ParseAsType::Datetime,
                    optional: false,
                }],
                ParseAsType::Bool,
                true,
                r#"fn is_expired(expires: DatetimeColumn) -> BoolColumn {
    expires.lt_s(now())
}"#,
            ),
        ];

        UdfExecutor::compile_sync(models, default_limits(), None)
            .expect("documented UDF shapes should compile");
    }

    fn i64_model(name: &str, code: &str) -> UdfProgram {
        model(
            name,
            [TestArgument {
                name: "value",
                ty: ParseAsType::I64,
                optional: false,
            }],
            ParseAsType::I64,
            false,
            code,
        )
    }

    /// Counts to a hundred million before it returns its argument, which no host does within a
    /// millisecond.
    const SLOW_COPY: &str = r#"fn slow_copy(value: I64Column) -> I64Column {
    let count = 0;
    while count < 100000000 {
        count = count + 1;
    }
    value.add_s(count - 100000000)
}"#;

    /// Its test block counts to a hundred million, which no host compiles and runs within a
    /// millisecond.
    const COUNTED: &str = r#"fn counted(value: I64Column) -> I64Column {
    value
}

fn count_to(limit: i64) -> i64 {
    let count = 0;
    while count < limit {
        count = count + 1;
    }
    count
}

test counts_to_its_limit {
    if count_to(100000000) == 100000000 {
        accept
    } else {
        reject
    }
}"#;

    fn call_slow_copy(executor: &UdfExecutor) -> error_stack::Result<InjectedResult, RuntimeError> {
        executor.inject_with_context(
            &FunctionName::Udf("slow_copy".to_string()),
            &[TypedArray::Int64(Int64Array::from(vec![41]))],
            &RowSelection::All(1),
            (0..9).into(),
            Timestamp::from_unix_nanos(123),
            RowErrorMask::none(1),
        )
    }

    #[test]
    fn a_call_that_outlasts_the_node_watchdog_fails_its_batch() {
        let watchdog = Duration::from_millis(1);
        let limits = UdfCompileLimits {
            settings: UdfSettings::resolve(Some(watchdog))
                .assured("a millisecond is a positive watchdog"),
            ..default_limits()
        };
        let executor = UdfExecutor::compile_sync([i64_model("slow_copy", SLOW_COPY)], limits, None)
            .assured("the counting function compiles");
        let report = call_slow_copy(&executor)
            .expect_err("no host counts to a hundred million within a millisecond");
        assert!(
            matches!(
                report.current_context(),
                RuntimeError::InjectedFunctionFailed { function, message }
                    if function == "slow_copy" && message == "watchdog expired after 1ms"
            ),
            "{report:#}"
        );

        let executor =
            UdfExecutor::compile_sync([i64_model("slow_copy", SLOW_COPY)], default_limits(), None)
                .assured("the counting function compiles");
        let result =
            call_slow_copy(&executor).assured("the count ends well within the default watchdog");
        assert_eq!(result.output, TypedArray::Int64(Int64Array::from(vec![41])));
    }

    #[test]
    fn the_compile_budget_refuses_a_function_whose_tests_outlast_it() {
        let budget = Duration::from_millis(1);
        let report = UdfExecutor::compile_sync(
            [i64_model("counted", COUNTED)],
            UdfCompileLimits {
                budget,
                ..default_limits()
            },
            None,
        )
        .expect_err("no host counts to a hundred million within a millisecond");
        assert!(matches!(
            report.current_context(),
            UdfError::CompileBudgetExceeded { limit } if *limit == budget
        ));
        assert_eq!(
            format!("{report:#}"),
            "Roto compile and test budget udf-compile-budget (1ms) was exceeded"
        );
        UdfExecutor::compile_sync([i64_model("counted", COUNTED)], default_limits(), None)
            .assured("the tests end well within the default budget");
    }

    #[nervix_primitives::test]
    async fn udfs_compile_on_the_bulk_workers() {
        let executor = Executor::default();

        let compiled = UdfExecutor::compile(&executor, vec![add_one_model()], default_limits())
            .await
            .expect("the control semaphore admits the UDF's compilation");

        assert!(!compiled.is_empty());
        let snapshot = executor.snapshot();
        assert_eq!(snapshot.control.admitted, 1);
        assert_eq!(snapshot.control.completed, 1);
        assert_eq!(snapshot.bulk_memory.reserved_bytes, 0);
    }
}
