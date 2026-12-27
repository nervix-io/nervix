//! Columnar expression execution.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Executing compiled VM programs against typed Arrow batches and calling injected
//!   functions with one explicit execution context.
//! - **Depends on.** Compiled VM IR, Arrow kernels, vocabulary timestamps, and the node's bounded
//!   executor, which admits, charges and cancels an execution that leaves the caller's task.
//! - **Must not know.** Domains, branches, runtime clock installation or physical deadlines.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{cell::OnceCell, fmt, fmt::Write as _, num::NonZeroUsize, ops::Range};

use ahash::{HashMap, HashMapExt};
use arch_into::ArchInto as _;
use arrow_arith::{
    aggregate::sum_checked as arrow_sum_checked,
    boolean::{and_kleene, is_null, not, or_kleene},
    numeric::mul as arrow_mul,
};
use arrow_array::{
    Array, ArrayRef, ArrowNumericType, BinaryArray, BooleanArray, Datum, Decimal128Array,
    Decimal256Array, DurationNanosecondArray, FixedSizeListArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, PrimitiveArray, Scalar, StringArray,
    StructArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    builder::{BooleanBuilder, Int64Builder, PrimitiveBuilder, StringBuilder},
    new_empty_array, new_null_array,
    types::{
        ArrowPrimitiveType, DurationNanosecondType, Float32Type, Float64Type, Int8Type, Int16Type,
        Int32Type, Int64Type, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
        UInt64Type,
    },
};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_ord::cmp::{distinct, eq, gt, gt_eq, lt, lt_eq, not_distinct};
use arrow_schema::{ArrowError, DataType, Field};
use arrow_select::{
    filter::{FilterBuilder, FilterPredicate, prep_null_mask_filter},
    interleave::interleave,
    nullif::nullif,
    take::{TakeOptions, take},
    zip::zip,
};
use arrow_string::like::{
    contains as string_contains, ends_with as string_ends_with, starts_with as string_starts_with,
};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_execution::{Cancellation, CpuSemaphore, DataKind, ExecutionError, Executor};
use nervix_models::{DecimalType, DecimalWidth, Timestamp};
use nervix_primitives::sync::StdArc;
use nervix_recovery::Reported as _;
use uuid::{NoContext, Timestamp as UuidTimestamp, Uuid};

use crate::{
    batch::{TypedArray, TypedBatch},
    bytes,
    cast::{CastTarget, without_null_elements},
    conversion::{self, Disclosure},
    count::{CountOperand, SignedCount},
    datetime::{self, FormattedColumn, TextFailure, UnitCounts, UnresolvedLocalTime},
    decimal,
    error::{
        CollectionLimit, DatetimeOperation, DurationOperation, FloatOperation, IntegerOperation,
        RowErrorMask, RowErrors, RuntimeError, SideError, SideErrorReason, TextOperation,
    },
    extremum::{self, ClampBoundsDefect},
    ip_address::{self, NetworkSource},
    ir::{
        AssignmentFallback, CompiledPredicate, CompiledProgram, InputBinding, Instruction,
        InstructionKind, RegisterLayout, RegisterLayouts, RegisterRef, RegisterSpace, RegisterType,
        ScalarValue, SelectArm,
    },
    json::{self, JsonScanOutput},
    numeric::{
        self, Arithmetic, BinaryMathFunction, Checked, CheckedFloat, CheckedInteger, Comparison,
        DecimalRounding, F64Operand, Halves, IntegerRounding, MathFunction, Rounding,
        RoundingDigits, Shift, ShiftCounts, ShiftedInteger, SignedInteger,
    },
    operand::{Broadcast, Operand},
    program::{
        BinaryOp, CastFailure, DatetimeFunction, FixedTimeUnit, FunctionName, Span, UnaryOp,
    },
    regexp::{ActivePattern, BatchPatterns, PatternSource, RegexpCall, RegexpFunction},
    semantics::{
        ArmExecution, BitwiseOperation, BuiltinLowering, CaseMapping, Equality, FloatClass,
        TemporalArithmetic, Volatility, binary_arm_execution, builtin_arm_execution,
        builtin_semantics_for_lowering, unary_arm_execution,
    },
    text_column::TextColumnBuilder,
    text_search,
    url_component::{self, UrlComponent},
};

mod list_decimal;
mod list_statistics;
#[cfg(test)]
mod list_total_tests;

/// One register's value during an execution.
#[derive(Clone)]
enum Register<A> {
    /// One value per row of the batch.
    Column(A),
    /// One value every row of the batch shares, held as a one-row array.
    ///
    /// The column repeating it over the batch's rows is built at most once, the first time a
    /// kernel without a scalar form reads the register, and is dropped with the register.
    Scalar { value: A, column: OnceCell<A> },
}

/// Whether a value written to a register is a column of the batch or one scalar every row shares.
#[derive(Clone, Copy)]
enum Shape {
    Column,
    Scalar,
}

/// The rows of a batch one computation of an instruction produces values for.
#[derive(Clone, Copy)]
enum Extent {
    /// One value for each of this many rows.
    PerRow(usize),
    /// One value that each of this many rows shares, computed over a single row.
    Shared(usize),
}

impl Extent {
    /// How many values the computation produces.
    fn values(self) -> usize {
        match self {
            Self::PerRow(rows) => rows,
            Self::Shared(_) => 1,
        }
    }

    /// How many rows of the batch each value the computation produces stands for.
    fn rows_per_value(self) -> NonZeroUsize {
        match self {
            Self::PerRow(_) => NonZeroUsize::MIN,
            // An empty batch still computes the value its rows would share, once.
            Self::Shared(rows) => NonZeroUsize::new(rows).unwrap_or(NonZeroUsize::MIN),
        }
    }
}

impl<A: Broadcast> Register<A> {
    fn with_shape(value: A, shape: Shape) -> Self {
        match shape {
            Shape::Column => Self::Column(value),
            Shape::Scalar => Self::Scalar {
                value,
                column: OnceCell::new(),
            },
        }
    }

    fn is_scalar(&self) -> bool {
        match self {
            Self::Column(_) => false,
            Self::Scalar { .. } => true,
        }
    }

    /// The value a scalar register holds, or `None` for a column.
    fn scalar_value(&self) -> Option<&A> {
        match self {
            Self::Column(_) => None,
            Self::Scalar { value, .. } => Some(value),
        }
    }

    /// The register as a column of `rows` rows. A scalar read as one row is that row itself;
    /// otherwise it is expanded once and the expansion kept.
    fn column(&self, rows: usize) -> &A {
        match self {
            Self::Column(array) => array,
            Self::Scalar { value, .. } if rows == 1 => value,
            Self::Scalar { value, column } => column.get_or_init(|| value.broadcast(rows)),
        }
    }

    /// The register as a kernel operand: a column as it is, and a scalar as a scalar, except that
    /// a scalar read as one row is a one-row column.
    fn operand(&self, rows: usize) -> Operand<'_, A> {
        match self {
            Self::Column(array) => Operand::Column(array),
            Self::Scalar { value, .. } if rows == 1 => Operand::Column(value),
            Self::Scalar { value, .. } => Operand::Scalar(value),
        }
    }
}

/// An array type a register bank stores, which knows the bank slots of its type and the typed
/// array variant that holds it.
trait RegisterArray: Broadcast + Clone {
    const LABEL: &'static str;

    /// Whether a register of `ty` holds an array of this type: the one type of its bank, or a
    /// decimal of any digits of the width the array stores.
    fn admits(ty: RegisterType) -> bool;

    fn slot(bank: &TypedBank, index: usize) -> Option<&Register<Self>>;

    fn slot_mut(bank: &mut TypedBank, index: usize) -> Option<&mut Option<Register<Self>>>;

    /// The array `typed` holds when it holds one of this type.
    fn from_typed(typed: &TypedArray) -> Option<&Self>;

    fn into_typed(self) -> TypedArray;
}

/// One operand of an instruction narrowed to the rows its arm selects, as that instruction reads
/// it.
enum NarrowedRegister {
    /// A column of the batch narrowed to the selected rows.
    Column(TypedArray),
    /// A scalar, which stays a scalar. The column repeating it over the selected rows is built the
    /// first time a kernel without a scalar form reads it, and dropped with the narrowing.
    Scalar(OnceCell<TypedArray>),
}

/// The decimal registers of one bank, by the width their values are stored in.
struct DecimalBank {
    narrow: Vec<Option<Register<Decimal128Array>>>,
    wide: Vec<Option<Register<Decimal256Array>>>,
}

impl DecimalBank {
    /// The registers `layout` declares. A program without a decimal has no decimal bank, so running
    /// it neither sets up nor drops one.
    fn new(layout: &RegisterLayout) -> Option<Self> {
        if layout.decimal128 == 0 && layout.decimal256 == 0 {
            return None;
        }
        Some(Self {
            narrow: vec![None; layout.decimal128],
            wide: vec![None; layout.decimal256],
        })
    }
}

macro_rules! declare_typed_bank {
    ($($Variant:ident => $field:ident, $setter:ident, $accessor:ident, $Array:ty, [$($data_type:tt)+];)+) => {
        struct TypedBank {
            $($field: Vec<Option<Register<$Array>>>,)+
            datetime: Vec<Option<Register<TimestampNanosecondArray>>>,
            decimals: Option<DecimalBank>,
            generic: Vec<Option<Register<ArrayRef>>>,
        }

        impl TypedBank {
            fn new(layout: &RegisterLayout) -> Self {
                Self {
                    $($field: vec![None; layout.$field],)+
                    datetime: vec![None; layout.datetime],
                    decimals: DecimalBank::new(layout),
                    generic: vec![None; layout.generic],
                }
            }
        }

        $(impl RegisterArray for $Array {
            const LABEL: &'static str = stringify!($Array);

            fn admits(ty: RegisterType) -> bool {
                matches!(ty, RegisterType::$Variant)
            }

            fn slot(bank: &TypedBank, index: usize) -> Option<&Register<Self>> {
                bank.$field.get(index).and_then(Option::as_ref)
            }

            fn slot_mut(
                bank: &mut TypedBank,
                index: usize,
            ) -> Option<&mut Option<Register<Self>>> {
                bank.$field.get_mut(index)
            }

            fn from_typed(typed: &TypedArray) -> Option<&Self> {
                typed.$accessor()
            }

            fn into_typed(self) -> TypedArray {
                TypedArray::$Variant(self)
            }
        })+
    };
}

with_typed_registers!(declare_typed_bank);

impl RegisterArray for TimestampNanosecondArray {
    const LABEL: &'static str = "TimestampNanosecondArray";

    fn admits(ty: RegisterType) -> bool {
        matches!(ty, RegisterType::Datetime)
    }

    fn slot(bank: &TypedBank, index: usize) -> Option<&Register<Self>> {
        bank.datetime.get(index).and_then(Option::as_ref)
    }

    fn slot_mut(bank: &mut TypedBank, index: usize) -> Option<&mut Option<Register<Self>>> {
        bank.datetime.get_mut(index)
    }

    fn from_typed(typed: &TypedArray) -> Option<&Self> {
        typed.as_datetime()
    }

    fn into_typed(self) -> TypedArray {
        TypedArray::Datetime(self)
    }
}

impl RegisterArray for Decimal128Array {
    const LABEL: &'static str = "Decimal128Array";

    fn admits(ty: RegisterType) -> bool {
        matches!(ty, RegisterType::Decimal(decimal) if decimal.width() == DecimalWidth::Bits128)
    }

    fn slot(bank: &TypedBank, index: usize) -> Option<&Register<Self>> {
        let decimals = bank.decimals.as_ref()?;
        decimals.narrow.get(index).and_then(Option::as_ref)
    }

    fn slot_mut(bank: &mut TypedBank, index: usize) -> Option<&mut Option<Register<Self>>> {
        let decimals = bank.decimals.as_mut()?;
        decimals.narrow.get_mut(index)
    }

    fn from_typed(typed: &TypedArray) -> Option<&Self> {
        typed.as_decimal128()
    }

    fn into_typed(self) -> TypedArray {
        TypedArray::Decimal128(self)
    }
}

impl RegisterArray for Decimal256Array {
    const LABEL: &'static str = "Decimal256Array";

    fn admits(ty: RegisterType) -> bool {
        matches!(ty, RegisterType::Decimal(decimal) if decimal.width() == DecimalWidth::Bits256)
    }

    fn slot(bank: &TypedBank, index: usize) -> Option<&Register<Self>> {
        let decimals = bank.decimals.as_ref()?;
        decimals.wide.get(index).and_then(Option::as_ref)
    }

    fn slot_mut(bank: &mut TypedBank, index: usize) -> Option<&mut Option<Register<Self>>> {
        let decimals = bank.decimals.as_mut()?;
        decimals.wide.get_mut(index)
    }

    fn from_typed(typed: &TypedArray) -> Option<&Self> {
        typed.as_decimal256()
    }

    fn into_typed(self) -> TypedArray {
        TypedArray::Decimal256(self)
    }
}

impl RegisterArray for ArrayRef {
    const LABEL: &'static str = "ArrayRef";

    fn admits(ty: RegisterType) -> bool {
        matches!(ty, RegisterType::Generic)
    }

    fn slot(bank: &TypedBank, index: usize) -> Option<&Register<Self>> {
        bank.generic.get(index).and_then(Option::as_ref)
    }

    fn slot_mut(bank: &mut TypedBank, index: usize) -> Option<&mut Option<Register<Self>>> {
        bank.generic.get_mut(index)
    }

    fn from_typed(typed: &TypedArray) -> Option<&Self> {
        match typed {
            TypedArray::Generic(array) => Some(array),
            _ => None,
        }
    }

    fn into_typed(self) -> TypedArray {
        TypedArray::Generic(self)
    }
}

struct RegisterBank {
    inputs: TypedBank,
    temps: TypedBank,
    condition: TypedBank,
    outputs: TypedBank,
    uninitialized: HashMap<RegisterRef, DataType>,
    /// How many rows a column read from the bank has: the batch's rows, one while an instruction
    /// whose operands are all scalars computes its shared value over a single row, or the rows a
    /// conditional arm selects while an instruction narrowed to them runs.
    rows: usize,
    /// The operands of the instruction narrowed to the rows its arm selects, while that
    /// instruction runs. Empty otherwise, so an ordinary read costs one empty lookup.
    narrowed: HashMap<RegisterRef, NarrowedRegister>,
}

impl RegisterBank {
    /// Narrows the column operands among `operands` to the rows `narrowing` selects, so that the
    /// instruction reading them computes those rows only. A scalar operand stays a scalar, and an
    /// operand read twice is narrowed once.
    fn narrow_operands(
        &mut self,
        operands: &[RegisterRef],
        narrowing: &Narrowing,
    ) -> error_stack::Result<(), RuntimeError> {
        for operand in operands {
            if self.narrowed.contains_key(operand) {
                continue;
            }
            let narrowed = if self.is_scalar(*operand) {
                NarrowedRegister::Scalar(OnceCell::new())
            } else {
                let column = self.read_array(*operand)?;
                let selected = narrowing
                    .filter
                    .filter(column.as_array())
                    .map_err(|error| arrow_kernel_error("operand narrowing failed", error))?;
                NarrowedRegister::Column(array_ref_to_typed_array(selected)?)
            };
            self.narrowed.insert(*operand, narrowed);
        }
        Ok(())
    }

    /// Reads every register over the batch's rows again once a narrowed instruction has run.
    fn clear_narrowing(&mut self) {
        self.narrowed.clear();
    }
}

macro_rules! impl_register_bank {
    ($($Variant:ident => $field:ident, $setter:ident, $accessor:ident, $Array:ty, [$($data_type:tt)+];)+) => {
        impl RegisterBank {
            fn new(layouts: &RegisterLayouts, rows: usize) -> Self {
                Self {
                    inputs: TypedBank::new(&layouts.inputs),
                    temps: TypedBank::new(&layouts.temps),
                    condition: TypedBank::new(&layouts.condition),
                    outputs: TypedBank::new(&layouts.outputs),
                    uninitialized: HashMap::new(),
                    rows,
                    narrowed: HashMap::new(),
                }
            }

            fn load_input_batch(
                &mut self,
                inputs: &[InputBinding],
                batch: &TypedBatch,
            ) -> error_stack::Result<(), RuntimeError> {
                for input in inputs {
                    self.set(input.reg, batch.column(input.column_index).clone(), Shape::Column)?;
                }
                Ok(())
            }

            fn bank(&self, space: RegisterSpace) -> &TypedBank {
                match space {
                    RegisterSpace::Input => &self.inputs,
                    RegisterSpace::Temp => &self.temps,
                    RegisterSpace::Condition => &self.condition,
                    RegisterSpace::Output => &self.outputs,
                }
            }

            fn bank_mut(&mut self, space: RegisterSpace) -> &mut TypedBank {
                match space {
                    RegisterSpace::Input => &mut self.inputs,
                    RegisterSpace::Temp => &mut self.temps,
                    RegisterSpace::Condition => &mut self.condition,
                    RegisterSpace::Output => &mut self.outputs,
                }
            }

            fn register<A: RegisterArray>(
                &self,
                reg: RegisterRef,
            ) -> error_stack::Result<&Register<A>, RuntimeError> {
                if !A::admits(reg.ty) {
                    return Err(Self::wrong_type(reg, A::LABEL));
                }
                A::slot(self.bank(reg.space), reg.index)
                    .ok_or_else(|| Report::new(RuntimeError::MissingRegister { reg }))
            }

            /// The register as a column of the current row count. While an instruction narrowed
            /// to the rows its arm selects runs, a column operand reads as its narrowed copy and a
            /// scalar operand as a column repeating it over those rows.
            fn column<A: RegisterArray>(&self, reg: RegisterRef) -> error_stack::Result<&A, RuntimeError> {
                let register = self.register::<A>(reg)?;
                let narrowed = match self.narrowed.get(&reg) {
                    None => return Ok(register.column(self.rows)),
                    Some(NarrowedRegister::Column(array)) => array,
                    Some(NarrowedRegister::Scalar(column)) => column.get_or_init(|| {
                        let value = register.scalar_value().verified(
                            "narrow_operands narrows a register as a scalar only when it holds one",
                        );
                        value.broadcast(self.rows).into_typed()
                    }),
                };
                A::from_typed(narrowed).ok_or_else(|| Report::new(RuntimeError::InvalidRegisterType {
                    reg,
                    expected: A::LABEL,
                }))
            }

            /// The register as a kernel operand, which keeps a scalar a scalar. While an
            /// instruction narrowed to the rows its arm selects runs, a column operand reads as
            /// its narrowed copy.
            fn operand<A: RegisterArray>(
                &self,
                reg: RegisterRef,
            ) -> error_stack::Result<Operand<'_, A>, RuntimeError> {
                if let Some(NarrowedRegister::Column(array)) = self.narrowed.get(&reg) {
                    let array = A::from_typed(array).ok_or_else(|| Report::new(RuntimeError::InvalidRegisterType {
                        reg,
                        expected: A::LABEL,
                    }))?;
                    return Ok(Operand::Column(array));
                }
                Ok(self.register::<A>(reg)?.operand(self.rows))
            }

            fn store<A: RegisterArray>(
                &mut self,
                reg: RegisterRef,
                value: Register<A>,
            ) -> error_stack::Result<(), RuntimeError> {
                if !A::admits(reg.ty) {
                    return Err(Self::wrong_type(reg, A::LABEL));
                }
                let slot = A::slot_mut(self.bank_mut(reg.space), reg.index)
                    .ok_or_else(|| Report::new(RuntimeError::MissingRegister { reg }))?;
                *slot = Some(value);
                Ok(())
            }

            /// Whether the register holds one value every row shares. A register nothing has
            /// written yet holds no scalar; reading it reports the missing register.
            fn is_scalar(&self, reg: RegisterRef) -> bool {
                let register_is_scalar = match reg.ty {
                    $(RegisterType::$Variant => {
                        self.register::<$Array>(reg).map(Register::is_scalar)
                    })+
                    RegisterType::Datetime => self
                        .register::<TimestampNanosecondArray>(reg)
                        .map(Register::is_scalar),
                    RegisterType::Decimal(decimal) => match decimal.width() {
                        DecimalWidth::Bits128 => {
                            self.register::<Decimal128Array>(reg).map(Register::is_scalar)
                        }
                        DecimalWidth::Bits256 => {
                            self.register::<Decimal256Array>(reg).map(Register::is_scalar)
                        }
                    },
                    RegisterType::Generic => self.register::<ArrayRef>(reg).map(Register::is_scalar),
                };
                match register_is_scalar {
                    Ok(is_scalar) => is_scalar,
                    Err(error) => {
                        Err::<(), _>(error).reported("inspect VM register shape");
                        false
                    }
                }
            }

            /// Copies `src` into `dst`, shape included.
            fn copy(&mut self, dst: RegisterRef, src: RegisterRef) -> error_stack::Result<(), RuntimeError> {
                self.uninitialized.remove(&dst);
                match src.ty {
                    $(RegisterType::$Variant => {
                        let value = self.register::<$Array>(src)?.clone();
                        self.store(dst, value)
                    })+
                    RegisterType::Datetime => {
                        let value = self.register::<TimestampNanosecondArray>(src)?.clone();
                        self.store(dst, value)
                    }
                    RegisterType::Decimal(decimal) => match decimal.width() {
                        DecimalWidth::Bits128 => {
                            let value = self.register::<Decimal128Array>(src)?.clone();
                            self.store(dst, value)
                        }
                        DecimalWidth::Bits256 => {
                            let value = self.register::<Decimal256Array>(src)?.clone();
                            self.store(dst, value)
                        }
                    },
                    RegisterType::Generic => {
                        let value = self.register::<ArrayRef>(src)?.clone();
                        self.store(dst, value)
                    }
                }
            }

            /// The register as an operand of whatever array type it holds.
            fn any_operand(
                &self,
                reg: RegisterRef,
            ) -> error_stack::Result<Operand<'_, dyn Array>, RuntimeError> {
                match reg.ty {
                    $(RegisterType::$Variant => Ok(self.operand::<$Array>(reg)?.erased()),)+
                    RegisterType::Datetime => {
                        Ok(self.operand::<TimestampNanosecondArray>(reg)?.erased())
                    }
                    RegisterType::Decimal(decimal) => match decimal.width() {
                        DecimalWidth::Bits128 => Ok(self.operand::<Decimal128Array>(reg)?.erased()),
                        DecimalWidth::Bits256 => Ok(self.operand::<Decimal256Array>(reg)?.erased()),
                    },
                    RegisterType::Generic => Ok(self.operand::<ArrayRef>(reg)?.erased()),
                }
            }

            /// Writes `value` as a column of the batch, or as one scalar every row shares when
            /// it is a one-row array holding that value.
            fn set(
                &mut self,
                reg: RegisterRef,
                value: TypedArray,
                shape: Shape,
            ) -> error_stack::Result<(), RuntimeError> {
                self.uninitialized.remove(&reg);
                match value {
                    $(TypedArray::$Variant(array) => {
                        self.store(reg, Register::with_shape(array, shape))
                    })+
                    TypedArray::Datetime(array) => {
                        self.store(reg, Register::with_shape(array, shape))
                    }
                    TypedArray::Decimal128(array) => {
                        self.store(reg, Register::with_shape(array, shape))
                    }
                    TypedArray::Decimal256(array) => {
                        self.store(reg, Register::with_shape(array, shape))
                    }
                    TypedArray::Generic(array) => {
                        self.store(reg, Register::with_shape(array, shape))
                    }
                    TypedArray::Uninitialized { data_type, len } => {
                        let materialized =
                            array_ref_to_typed_array(new_null_array(&data_type, len))?;
                        self.set(reg, materialized, shape)?;
                        self.uninitialized.insert(reg, data_type);
                        Ok(())
                    }
                }
            }

            fn output_array(&self, reg: RegisterRef) -> error_stack::Result<TypedArray, RuntimeError> {
                if let Some(data_type) = self.uninitialized.get(&reg) {
                    return Ok(TypedArray::uninitialized(
                        data_type.clone(),
                        self.read_array(reg)?.len(),
                    ));
                }
                self.read_array(reg)
            }

            /// The register as a column of the current row count.
            fn read_array(&self, reg: RegisterRef) -> error_stack::Result<TypedArray, RuntimeError> {
                match reg.ty {
                    $(RegisterType::$Variant => {
                        Ok(TypedArray::$Variant(self.column::<$Array>(reg)?.clone()))
                    },)+
                    RegisterType::Datetime => Ok(TypedArray::Datetime(
                        self.column::<TimestampNanosecondArray>(reg)?.clone(),
                    )),
                    RegisterType::Decimal(decimal) => match decimal.width() {
                        DecimalWidth::Bits128 => Ok(TypedArray::Decimal128(
                            self.column::<Decimal128Array>(reg)?.clone(),
                        )),
                        DecimalWidth::Bits256 => Ok(TypedArray::Decimal256(
                            self.column::<Decimal256Array>(reg)?.clone(),
                        )),
                    },
                    RegisterType::Generic => {
                        Ok(TypedArray::Generic(self.column::<ArrayRef>(reg)?.clone()))
                    }
                }
            }

            /// The error for a register read or written as an array its type does not admit. It
            /// stays out of line, so each access pays one comparison with a constant.
            #[cold]
            fn wrong_type(reg: RegisterRef, expected: &'static str) -> Report<RuntimeError> {
                Report::new(RuntimeError::InvalidRegisterType { reg, expected })
            }
        }
    };
}

with_typed_registers!(impl_register_bank);

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionResult {
    pub batch: TypedBatch,
    pub selected_rows: RowSelection,
    pub invocations: Vec<FunctionInvocation>,
}

/// The only execution result exposed by a compiled predicate.
#[derive(Debug, Clone, PartialEq)]
pub struct PredicateExecutionResult {
    selected_rows: RowSelection,
    errors: RowErrors,
}

impl PredicateExecutionResult {
    pub fn selected_rows(&self) -> &RowSelection {
        &self.selected_rows
    }

    pub fn errors(&self) -> &RowErrors {
        &self.errors
    }
}

/// Maps output rows back to input rows without allocating for the identity case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowSelection {
    All(usize),
    Selected(Vec<usize>),
}

impl RowSelection {
    pub fn len(&self) -> usize {
        match self {
            Self::All(row_count) => *row_count,
            Self::Selected(rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_single(&self, row: usize) -> bool {
        match self {
            Self::All(1) => row == 0,
            Self::Selected(rows) => rows.as_slice() == [row],
            Self::All(_) => false,
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        let (all, selected) = match self {
            Self::All(row_count) => (0..*row_count, &[][..]),
            Self::Selected(rows) => (0..0, rows.as_slice()),
        };
        all.chain(selected.iter().copied())
    }

    /// Whether this selection names rows of a batch of `row_count` rows: every row of that batch
    /// when it selects all rows, and rows below `row_count` otherwise.
    pub fn fits(&self, row_count: usize) -> bool {
        match self {
            Self::All(rows) => *rows == row_count,
            Self::Selected(rows) => rows.iter().all(|row| *row < row_count),
        }
    }

    /// The errors of the selected rows of `errors`, a channel over the batch, as a channel over
    /// the selected rows in selection order.
    pub fn select_errors(&self, errors: &RowErrors) -> RowErrors {
        match self {
            Self::All(_) => errors.clone(),
            Self::Selected(rows) => errors.select_rows(rows),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FunctionInvocation {
    pub function: FunctionName,
    pub arguments: Vec<TypedArray>,
    pub span: Span,
}

/// Where a program that calls a function may run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionExecutionPolicy {
    /// The function is bounded work: a program that calls it runs inline over a small batch.
    Inline,
    /// The function runs operator-supplied code the node cannot bound, such as a user-defined
    /// function, so every program that calls it runs behind the node's data-path semaphore,
    /// whatever its batch size.
    Unbounded,
}

/// Answers the calls a program makes out of the VM.
///
/// A call names the rows it is made for by their identity in the batch. Its arguments hold one
/// value per named row, in selection order, and so does the mask of rows that already carry an
/// error. The answer holds one output row per named row, in the same order, and reports a per-row
/// error by the row's position in the selection. A conditional arm calls a function for the rows
/// it selects only, so a function that looks a row up in context it holds, such as the headers of
/// the message a row was decoded from, reads the row's identity from the selection.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each VM invocation executes the selected injected function in its supplied \
                  execution context"
    )
)]
pub trait FunctionInjector: Send + Sync + fmt::Debug {
    fn execution_policy(&self, _function: &FunctionName) -> FunctionExecutionPolicy {
        FunctionExecutionPolicy::Inline
    }

    /// Injection receives the current domain timestamp and the selected rows' prior errors.
    ///
    /// ```
    /// use nervix_models::Timestamp;
    /// use nervix_vm::{FunctionInjector, RowErrorMask, RowSelection, TypedArray, program::{FunctionName, Span}};
    /// fn invoke(injector: &dyn FunctionInjector, function: &FunctionName,
    ///     arguments: &[TypedArray], rows: &RowSelection, span: Span,
    ///     now: Timestamp, errors: RowErrorMask<'_>) {
    ///     let _ = injector.inject_with_context(function, arguments, rows, span, now, errors);
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use nervix_vm::{FunctionInjector, RowErrorMask, RowSelection, TypedArray, program::{FunctionName, Span}};
    /// fn invoke(injector: &dyn FunctionInjector, function: &FunctionName,
    ///     arguments: &[TypedArray], rows: &RowSelection, span: Span,
    ///     now: u64, errors: RowErrorMask<'_>) {
    ///     let _ = injector.inject_with_context(function, arguments, rows, span, now, errors);
    /// }
    /// ```
    fn inject_with_context(
        &self,
        function: &FunctionName,
        arguments: &[TypedArray],
        rows: &RowSelection,
        span: Span,
        now: Timestamp,
        prior_error_rows: RowErrorMask<'_>,
    ) -> error_stack::Result<InjectedResult, RuntimeError>;
}

/// The answer to one call out of the VM.
#[derive(Debug, Clone)]
pub struct InjectedResult {
    /// One value per row the call was made for, in selection order.
    pub output: TypedArray,
    /// Per-row failures, each on a row's position in the selection the call was made for.
    pub side_errors: Vec<(usize, SideError)>,
}

impl InjectedResult {
    pub fn success(output: TypedArray) -> Self {
        Self {
            output,
            side_errors: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionContext {
    pub now: Timestamp,
    pub injector: Option<nervix_primitives::sync::Arc<Box<dyn FunctionInjector>>>,
}

impl ExecutionContext {
    pub const fn new(now: Timestamp) -> Self {
        Self {
            now,
            injector: None,
        }
    }
}

/// Executes a predicate without exposing constructed columns or invocations.
///
/// The execution entry point accepts the compiled predicate capability:
///
/// ```
/// use nervix_execution::Executor;
/// use nervix_vm::{CompiledPredicate, ExecutionContext, TypedBatch, execute_predicate_in_context};
///
/// async fn execute(
///     executor: &Executor,
///     predicate: &CompiledPredicate,
///     batch: &TypedBatch,
///     context: &ExecutionContext,
/// ) {
///     let _ = execute_predicate_in_context(executor, predicate, batch, context).await;
/// }
/// ```
///
/// A construction-capable program cannot be passed through this entry point:
///
/// ```compile_fail
/// use nervix_execution::Executor;
/// use nervix_vm::{CompiledProgram, ExecutionContext, TypedBatch, execute_predicate_in_context};
///
/// async fn execute(
///     executor: &Executor,
///     program: &CompiledProgram,
///     batch: &TypedBatch,
///     context: &ExecutionContext,
/// ) {
///     let _ = execute_predicate_in_context(executor, program, batch, context).await;
/// }
/// ```
pub async fn execute_predicate_in_context(
    executor: &Executor,
    predicate: &CompiledPredicate,
    batch: &TypedBatch,
    context: &ExecutionContext,
) -> error_stack::Result<PredicateExecutionResult, RuntimeError> {
    let result =
        execute_program_with_selection_in_context(executor, predicate.program(), batch, context)
            .await?;
    Ok(PredicateExecutionResult {
        selected_rows: result.selected_rows,
        errors: result.batch.errors().clone(),
    })
}

/// Executes `program` over `batch`, deciding where it runs.
///
/// A small batch whose program calls no function that must leave the caller's task runs inline. A
/// program that calls operator-supplied code, which the node cannot bound, runs behind the node's
/// data-path semaphore whatever the batch size, so code that never returns holds only its own
/// permit and never an async worker. Any other large batch runs behind the data-path semaphore too.
/// Either way it runs through `executor` under a completion charge of the bytes the batch's columns
/// hold, which is the usual order of what the program builds from them. The charge never exceeds
/// what one relay batch may decode into, so a program over any batch the node accepted can be
/// admitted, and a batch Arrow cannot measure is charged that bound. An admitted execution checks
/// between its instructions whether its caller stopped waiting, and stops there if it did.
pub async fn execute_program_with_selection_in_context(
    executor: &Executor,
    program: &nervix_primitives::sync::Arc<CompiledProgram>,
    batch: &TypedBatch,
    context: &ExecutionContext,
) -> error_stack::Result<ExecutionResult, RuntimeError> {
    execute_program_for_work(executor, program, batch, context).await
}

async fn execute_program_for_work(
    executor: &Executor,
    program: &nervix_primitives::sync::Arc<CompiledProgram>,
    batch: &TypedBatch,
    context: &ExecutionContext,
) -> error_stack::Result<ExecutionResult, RuntimeError> {
    let calls_unbounded = program_calls_unbounded(program, context);
    if batch.row_count() <= program.settings.inline_row_limit() && !calls_unbounded {
        return execute_program_with_selection_in_context_sync(program, batch, context, None);
    }

    let decoded_limit = executor.limits().relay_decoded_bytes.as_u64();
    let charge = match batch.payload_bytes() {
        Some(bytes) => bytes.min(decoded_limit),
        None => decoded_limit,
    };
    let reservation = match executor.reserve(DataKind::Completion, charge).await {
        Ok(reservation) => reservation,
        Err(error) => return Err(error.change_context(RuntimeError::ExecutionNotAdmitted)),
    };
    let program = program.clone();
    let batch = batch.clone();
    let context = context.clone();
    let job = move |_charge, cancellation: &Cancellation| {
        execute_program_with_selection_in_context_sync(
            &program,
            &batch,
            &context,
            Some(cancellation),
        )
    };
    let executed = executor
        .run_behind(CpuSemaphore::DataPath, reservation, job)
        .await;
    match executed {
        Ok(result) => result,
        Err(error) => {
            let failure = match error.current_context() {
                ExecutionError::PoolClosed { .. } => RuntimeError::ExecutionNotAdmitted,
            };
            Err(error.change_context(failure))
        }
    }
}

fn program_calls_unbounded(program: &CompiledProgram, context: &ExecutionContext) -> bool {
    program.instructions.iter().any(|instruction| {
        let InstructionKind::Inject { function, .. } = &instruction.kind else {
            return false;
        };
        context.injector.as_ref().is_some_and(|injector| {
            injector.execution_policy(function) == FunctionExecutionPolicy::Unbounded
        }) || program.injector.as_ref().is_some_and(|injector| {
            injector.execution_policy(function) == FunctionExecutionPolicy::Unbounded
        })
    })
}

/// Synchronous execution entry points for the tests of this module and its sibling test modules.
#[cfg(test)]
mod test_execution {
    use nervix_models::Timestamp;

    use super::{
        CompiledProgram, ExecutionContext, ExecutionResult, RuntimeError, TypedBatch,
        execute_program_with_selection_in_context_sync,
    };

    pub(super) fn execute_program_sync(
        program: &CompiledProgram,
        batch: &TypedBatch,
    ) -> error_stack::Result<TypedBatch, RuntimeError> {
        let context = ExecutionContext::new(Timestamp::from_unix_nanos(0));
        execute_program_in_context_sync(program, batch, &context).map(|result| result.batch)
    }

    pub(super) fn execute_program_in_context_sync(
        program: &CompiledProgram,
        batch: &TypedBatch,
        context: &ExecutionContext,
    ) -> error_stack::Result<ExecutionResult, RuntimeError> {
        execute_program_with_selection_in_context_sync(program, batch, context, None)
    }

    pub(super) fn execute_program_with_selection_sync(
        program: &CompiledProgram,
        batch: &TypedBatch,
    ) -> error_stack::Result<ExecutionResult, RuntimeError> {
        let context = ExecutionContext::new(Timestamp::from_unix_nanos(0));
        execute_program_with_selection_in_context_sync(program, batch, &context, None)
    }
}

#[cfg(test)]
use test_execution::{
    execute_program_in_context_sync, execute_program_sync, execute_program_with_selection_sync,
};

struct EvaluatedRegisters {
    registers: RegisterBank,
    row_errors: RowErrors,
}

/// Runs the instructions on the calling thread. An admitted execution checks cancellation
/// between instructions.
fn evaluate_registers(
    program: &CompiledProgram,
    batch: &TypedBatch,
    context: &ExecutionContext,
    cancellation: Option<&Cancellation>,
) -> error_stack::Result<EvaluatedRegisters, RuntimeError> {
    if batch.schema().as_ref() != program.input_schema.as_ref() {
        return Err(Report::new(RuntimeError::SchemaMismatch));
    }

    let mut registers = RegisterBank::new(&program.layouts, batch.row_count());
    registers.load_input_batch(&program.inputs, batch)?;

    let mut row_errors = batch.errors().clone();
    let every_row = ArmRows::All;
    // The rows the current arm selects, read from its mask register once and reused by every
    // instruction that mask governs.
    let mut arm: Option<ArmSelection> = None;

    for instruction in &program.instructions {
        // Each instruction is one bounded pass over the batch, so a caller that stopped waiting
        // costs at most the instruction already running.
        if let Some(cancellation) = cancellation
            && cancellation.is_cancelled()
        {
            return Err(Report::new(RuntimeError::ExecutionCancelled));
        }
        let rows = match instruction.selection {
            None => &every_row,
            Some(mask) => {
                let reusable = arm.as_ref().is_some_and(|current| current.mask == mask);
                if !reusable {
                    let operand = registers.operand::<BooleanArray>(mask)?;
                    arm = Some(ArmSelection::read(mask, operand));
                }
                &arm.as_ref()
                    .verified("the arm selection was read or reused just above")
                    .rows
            }
        };
        instruction.execute(
            &mut registers,
            rows,
            &mut row_errors,
            Injectors {
                context,
                program: program.injector.as_ref(),
            },
        )?;
        // A register the instruction rewrote no longer holds the mask that was read from it.
        if arm
            .as_ref()
            .is_some_and(|current| current.mask == instruction.kind.output())
        {
            arm = None;
        }
    }

    Ok(EvaluatedRegisters {
        registers,
        row_errors,
    })
}

/// The selected rows and the errors indexed by the original input row.
#[derive(Debug, Clone, PartialEq)]
pub struct DeterministicPredicateResult {
    pub selected_rows: RowSelection,
    pub input_errors: RowErrors,
}

/// Runs a predicate over a bounded input batch on the calling thread.
/// Its compiled capability guarantees that evaluation never uses time or injected functions.
pub fn execute_deterministic_predicate(
    predicate: &crate::DeterministicPredicate,
    batch: &TypedBatch,
) -> error_stack::Result<DeterministicPredicateResult, RuntimeError> {
    let program = predicate.program();
    let context = ExecutionContext::new(Timestamp::from_unix_nanos(0));
    let evaluated = evaluate_registers(program, batch, &context, None)?;
    let filter = program
        .filter
        .verified("predicate compilation always produces a Boolean filter");
    let values = evaluated.registers.column::<BooleanArray>(filter)?;
    let holds = predicate_true_rows(values);
    let matched = match evaluated.row_errors.failed_rows() {
        Some(failed) => &holds & &!&failed,
        None => holds,
    };
    Ok(DeterministicPredicateResult {
        selected_rows: RowSelection::Selected(matched.set_indices().collect()),
        input_errors: evaluated.row_errors,
    })
}

fn execute_program_with_selection_in_context_sync(
    program: &CompiledProgram,
    batch: &TypedBatch,
    context: &ExecutionContext,
    cancellation: Option<&Cancellation>,
) -> error_stack::Result<ExecutionResult, RuntimeError> {
    let EvaluatedRegisters {
        registers,
        row_errors,
    } = evaluate_registers(program, batch, context, cancellation)?;
    let mut columns = Vec::with_capacity(program.outputs.len());
    for output in &program.outputs {
        columns.push(registers.output_array(output.reg)?);
    }
    let mut invocations = Vec::with_capacity(program.invocations.len());
    for invocation in &program.invocations {
        // The function name is owned before any fallible argument lookup, which fixes the binding
        // materialization order for both successful and failed invocations.
        let function = invocation.function.clone();
        let span = invocation.span;
        let mut arguments = Vec::with_capacity(invocation.inputs.len());
        for input in &invocation.inputs {
            arguments.push(registers.output_array(*input)?);
        }
        invocations.push(FunctionInvocation {
            function,
            arguments,
            span,
        });
    }

    let global_predicate = if let Some(filter_reg) = program.filter {
        Some(registers.column::<BooleanArray>(filter_reg)?.clone())
    } else {
        None
    };

    /// The program output after the global filter has been applied, which narrows the columns and
    /// the per-row errors together with the selection that says which input rows survived.
    struct FilteredOutput {
        columns: Vec<TypedArray>,
        row_errors: RowErrors,
        selected_rows: RowSelection,
    }

    let filtered = if let Some(predicate) = global_predicate.as_ref() {
        let kept = BooleanArray::new(kept_rows(predicate, &row_errors), None);
        let selected = RowSelection::Selected(kept.values().set_indices().collect());
        for invocation in &mut invocations {
            invocation.arguments = filter_columns(&invocation.arguments, &kept, selected.len())?;
        }
        FilteredOutput {
            columns: filter_columns(&columns, &kept, selected.len())?,
            row_errors: selected.select_errors(&row_errors),
            selected_rows: selected,
        }
    } else {
        FilteredOutput {
            columns,
            row_errors,
            selected_rows: RowSelection::All(batch.row_count()),
        }
    };

    Ok(ExecutionResult {
        batch: TypedBatch::with_errors(
            program.output_schema.clone(),
            filtered.columns,
            filtered.row_errors,
        )?,
        selected_rows: filtered.selected_rows,
        invocations,
    })
}

/// The rows a conditional arm selects, read from the arm's mask register once and shared by every
/// instruction that register governs until an instruction rewrites it.
struct ArmSelection {
    mask: RegisterRef,
    rows: ArmRows,
}

impl ArmSelection {
    fn read(mask: RegisterRef, operand: Operand<'_, BooleanArray>) -> Self {
        let rows = match operand {
            Operand::Scalar(value) => {
                if row_selected(value, 0) {
                    ArmRows::All
                } else {
                    ArmRows::None
                }
            }
            Operand::Column(mask) => ArmRows::read(mask),
        };
        Self { mask, rows }
    }
}

/// Which rows of the batch a conditional arm selects for the instructions it governs.
enum ArmRows {
    /// Every row, so an instruction runs over the batch as written.
    All,
    /// No row, so an instruction does not run and yields a null on every row.
    None,
    /// Some rows of the batch, but not all of them.
    Some(Box<SelectedRows>),
}

impl ArmRows {
    fn read(mask: &BooleanArray) -> Self {
        let selected = mask.true_count();
        if selected == mask.len() {
            Self::All
        } else if selected == 0 {
            Self::None
        } else {
            Self::Some(Box::new(SelectedRows::new(mask)))
        }
    }
}

/// The rows an arm selects when it selects some rows of the batch but not all of them.
struct SelectedRows {
    /// The arm's mask with every null read as not selected.
    mask: BooleanArray,
    /// What narrowing an instruction to the selected rows takes, built the first time an
    /// instruction the arm confines to those rows runs.
    narrowing: OnceCell<Narrowing>,
}

impl SelectedRows {
    fn new(mask: &BooleanArray) -> Self {
        let mask = match mask.nulls() {
            Some(_) => prep_null_mask_filter(mask),
            None => mask.clone(),
        };
        Self {
            mask,
            narrowing: OnceCell::new(),
        }
    }

    fn contains(&self, row: usize) -> bool {
        self.mask.value(row)
    }

    /// The selected rows in batch order.
    fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.mask.values().set_indices()
    }

    fn narrowing(&self) -> &Narrowing {
        self.narrowing.get_or_init(|| Narrowing::new(&self.mask))
    }
}

/// Narrows an instruction's operands to the selected rows and scatters its result back over the
/// batch.
struct Narrowing {
    /// The selected rows by their identity in the batch, in batch order.
    selection: RowSelection,
    /// Keeps the selected rows of a column.
    filter: FilterPredicate,
    /// The narrowed index of every selected row and a null for every other row, so that `take`
    /// spreads a narrowed column back over the batch with a null wherever no row was selected.
    scatter: UInt64Array,
}

impl Narrowing {
    fn new(mask: &BooleanArray) -> Self {
        let rows = mask.values().set_indices().collect::<Vec<_>>();
        let mut narrowed_indices = vec![0_u64; mask.len()];
        for (narrowed, row) in rows.iter().enumerate() {
            narrowed_indices[*row] = narrowed.arch_into();
        }
        let scatter = UInt64Array::new(
            ScalarBuffer::from(narrowed_indices),
            Some(NullBuffer::new(mask.values().clone())),
        );
        Self {
            selection: RowSelection::Selected(rows),
            filter: FilterBuilder::new(mask).optimize().build(),
            scatter,
        }
    }

    fn row_count(&self) -> usize {
        self.selection.len()
    }

    /// Spreads a column over the selected rows back over the batch, with a null on every row
    /// that was not selected.
    fn scatter(&self, narrowed: &TypedArray) -> TypedArray {
        let spread = take(narrowed.as_array(), &self.scatter, None).assured(
            "every narrowed index lies within the narrowed column, and take is defined for every \
             array type a register can hold",
        );
        array_ref_to_typed_array(spread)
            .assured("take keeps the narrowed column's data type, which is a register type")
    }
}

/// A one-row null of a register type, which an instruction in an arm no row selects writes in
/// place of computing. A generic register's element type lives in its arrays rather than in the
/// register type, so no null can be written for it without computing.
fn unselected_null(ty: RegisterType) -> Option<TypedArray> {
    if let RegisterType::Generic = ty {
        return None;
    }
    let null = array_ref_to_typed_array(new_null_array(&ty.data_type(), 1))
        .assured("every register type but the generic one names the data type its arrays hold");
    Some(null)
}

/// Where an instruction finds the injector to call: the execution context's, and then the
/// program's own for a function the context's does not know.
#[derive(Clone, Copy)]
struct Injectors<'a> {
    context: &'a ExecutionContext,
    program: Option<&'a nervix_primitives::sync::Arc<Box<dyn FunctionInjector>>>,
}

impl Instruction {
    fn execute(
        &self,
        registers: &mut RegisterBank,
        rows: &ArmRows,
        row_errors: &mut RowErrors,
        injectors: Injectors<'_>,
    ) -> error_stack::Result<(), RuntimeError> {
        let row_count = registers.rows;
        match &self.kind {
            InstructionKind::Move { dst, input } => registers.copy(*dst, *input),
            InstructionKind::Assign {
                dst,
                input,
                fallback,
            } => self.execute_assign(registers, *dst, *input, fallback, row_errors),
            InstructionKind::Literal { dst, value } => write_literal(registers, *dst, value),
            InstructionKind::NullLiteral { dst, data_type } => {
                write_null_literal(registers, *dst, data_type)
            }
            InstructionKind::Uninitialized { dst, data_type } => registers.set(
                *dst,
                TypedArray::uninitialized(data_type.clone(), row_count),
                Shape::Column,
            ),
            InstructionKind::Unary { dst, input, op } => self.write_computed(
                registers,
                *dst,
                false,
                rows,
                row_errors,
                |registers, _, row_errors| self.execute_unary(registers, *input, *op, row_errors),
            ),
            InstructionKind::Binary {
                dst,
                left,
                right,
                op,
            } => self.write_computed(
                registers,
                *dst,
                false,
                rows,
                row_errors,
                |registers, _, row_errors| {
                    self.execute_binary(registers, *left, *right, *op, row_errors)
                },
            ),
            InstructionKind::Cast {
                dst,
                input,
                target,
                on_failure,
                disclosure,
            } => self.write_computed(
                registers,
                *dst,
                false,
                rows,
                row_errors,
                |registers, extent, row_errors| match target {
                    CastTarget::Scalar(target) => cast_typed_array(
                        registers.read_array(*input)?,
                        *target,
                        *on_failure,
                        *disclosure,
                        extent.rows_per_value(),
                        row_errors,
                        self.span,
                    ),
                    CastTarget::List(plan) => plan.convert(
                        registers.read_array(*input)?,
                        *on_failure,
                        *disclosure,
                        extent.rows_per_value(),
                        row_errors,
                        self.span,
                    ),
                },
            ),
            InstructionKind::Builtin {
                dst,
                lowering,
                inputs,
            } => {
                let volatile =
                    builtin_semantics_for_lowering(lowering).volatility == Volatility::Volatile;
                self.write_computed(
                    registers,
                    *dst,
                    volatile,
                    rows,
                    row_errors,
                    |registers, extent, row_errors| {
                        execute_builtin(
                            lowering,
                            registers,
                            inputs,
                            extent,
                            row_errors,
                            self.span,
                            injectors.context,
                        )
                    },
                )
            }
            InstructionKind::Inject {
                dst,
                function,
                inputs,
                output_type,
            } => match rows {
                // An arm no row selects does not call out of the VM at all.
                ArmRows::None => write_null_literal(registers, *dst, output_type),
                ArmRows::All => {
                    let arguments = inputs
                        .iter()
                        .map(|input| registers.read_array(*input))
                        .collect::<Result<Vec<_>, _>>()?;
                    let selection = RowSelection::All(row_count);
                    let injected = self.call_injected_function(
                        function,
                        &arguments,
                        &selection,
                        row_errors.mask(),
                        output_type,
                        injectors,
                    )?;
                    for (row, side_error) in injected.side_errors {
                        row_errors.push(row, side_error);
                    }
                    registers.set(*dst, injected.output, Shape::Column)
                }
                ArmRows::Some(selected) => {
                    let narrowing = selected.narrowing();
                    registers.narrow_operands(inputs, narrowing)?;
                    registers.rows = narrowing.row_count();
                    let arguments = inputs
                        .iter()
                        .map(|input| registers.read_array(*input))
                        .collect::<Result<Vec<_>, _>>();
                    registers.rows = row_count;
                    registers.clear_narrowing();
                    let arguments = arguments?;
                    let prior_errors = narrowing.selection.select_errors(row_errors);
                    let injected = self.call_injected_function(
                        function,
                        &arguments,
                        &narrowing.selection,
                        prior_errors.mask(),
                        output_type,
                        injectors,
                    )?;
                    let mut narrowed_errors = RowErrors::new(narrowing.row_count());
                    for (row, side_error) in injected.side_errors {
                        narrowed_errors.push(row, side_error);
                    }
                    narrowed_errors.scatter_into(row_errors, narrowing.selection.iter());
                    registers.set(*dst, narrowing.scatter(&injected.output), Shape::Column)
                }
            },
            InstructionKind::Select {
                dst,
                arms,
                otherwise,
            } => self.write_computed(
                registers,
                *dst,
                false,
                rows,
                row_errors,
                |registers, _, _| execute_select(registers, arms, *otherwise),
            ),
            InstructionKind::JsonScan {
                dst,
                input,
                outputs,
            } => {
                let documents = registers.operand::<StringArray>(*input)?;
                let (answers, shape) =
                    scan_json_documents(documents, rows, row_count, outputs, row_errors);
                let answers: ArrayRef = nervix_primitives::sync::StdArc::new(answers);
                registers.set(*dst, TypedArray::Generic(answers), shape)
            }
            InstructionKind::JsonField { dst, input, index } => {
                let (answer, shape) = match registers.operand::<ArrayRef>(*input)? {
                    Operand::Scalar(answers) => (json_answer(answers, *index), Shape::Scalar),
                    Operand::Column(answers) => (json_answer(answers, *index), Shape::Column),
                };
                let Some(answer) = answer else {
                    return Err(Report::new(RuntimeError::InvalidRegisterType {
                        reg: *input,
                        expected: "the answers of a JSON scan",
                    }));
                };
                registers.set(*dst, array_ref_to_typed_array(answer)?, shape)
            }
        }
    }

    /// Calls `function` out of the VM for the rows `selection` names, through the execution
    /// context's injector and then the program's own, and checks that the answer covers exactly
    /// those rows.
    fn call_injected_function(
        &self,
        function: &FunctionName,
        arguments: &[TypedArray],
        selection: &RowSelection,
        prior_error_rows: RowErrorMask<'_>,
        output_type: &DataType,
        injectors: Injectors<'_>,
    ) -> error_stack::Result<InjectedResult, RuntimeError> {
        let inject = |injector: &nervix_primitives::sync::Arc<Box<dyn FunctionInjector>>| {
            injector.inject_with_context(
                function,
                arguments,
                selection,
                self.span,
                injectors.context.now,
                prior_error_rows,
            )
        };
        let injected = if let Some(injector) = injectors.context.injector.as_ref() {
            match inject(injector) {
                Err(error)
                    if matches!(
                        error.current_context(),
                        RuntimeError::MissingFunctionInjector { .. }
                    ) && injectors.program.is_some() =>
                {
                    inject(injectors.program.verified(
                        "the match guard above requires the program's injector to be present",
                    ))?
                }
                result => result?,
            }
        } else if let Some(injector) = injectors.program {
            inject(injector)?
        } else {
            return Err(Report::new(RuntimeError::MissingFunctionInjector {
                function: function.as_str().to_string(),
            }));
        };
        let row_count = selection.len();
        if injected.output.data_type() != *output_type || injected.output.len() != row_count {
            return Err(Report::new(RuntimeError::InvalidInjectedResult {
                function: function.as_str().to_string(),
                expected_type: output_type.clone(),
                actual_type: injected.output.data_type(),
                expected_rows: row_count,
                actual_rows: injected.output.len(),
            }));
        }
        for (row, _) in &injected.side_errors {
            if *row >= row_count {
                return Err(Report::new(RuntimeError::InvalidInjectedSideError {
                    function: function.as_str().to_string(),
                    row: *row,
                    row_count,
                }));
            }
        }
        Ok(injected)
    }

    /// How a conditional arm executes this instruction for the rows it selects.
    fn arm_execution(&self) -> ArmExecution {
        match &self.kind {
            InstructionKind::Unary { op, .. } => unary_arm_execution(*op),
            InstructionKind::Binary { op, .. } => binary_arm_execution(*op),
            InstructionKind::Cast { input, target, .. } => target.arm_execution(input.ty),
            InstructionKind::Builtin { lowering, .. } => builtin_arm_execution(lowering),
            // Calling out of the VM, or parsing a document, costs far more per row than
            // narrowing.
            InstructionKind::Inject { .. } | InstructionKind::JsonScan { .. } => {
                ArmExecution::SelectedRows
            }
            // These never carry a selection, so over the whole batch is how they always run.
            InstructionKind::Move { .. }
            | InstructionKind::Assign { .. }
            | InstructionKind::Literal { .. }
            | InstructionKind::NullLiteral { .. }
            | InstructionKind::Uninitialized { .. }
            | InstructionKind::Select { .. }
            | InstructionKind::JsonField { .. } => ArmExecution::WholeBatch,
        }
    }

    /// Writes the value `compute` yields to `dst`, for the rows the arm selects.
    ///
    /// When every operand is a scalar and the computation is not volatile, computing it once is
    /// computing it for every row: it runs over a single row and `dst` becomes a scalar, and a
    /// failure of that row is a failure of every selected row. Otherwise `dst` becomes a column,
    /// computed over the batch when the arm selects every row; over the selected rows only, and
    /// scattered back, when the kernel is worth narrowing; and over the batch with the errors of
    /// unselected rows discarded when it is not. An arm no row selects writes a null instead.
    fn write_computed(
        &self,
        registers: &mut RegisterBank,
        dst: RegisterRef,
        volatile: bool,
        rows: &ArmRows,
        row_errors: &mut RowErrors,
        compute: impl FnOnce(
            &RegisterBank,
            Extent,
            &mut RowErrors,
        ) -> error_stack::Result<TypedArray, RuntimeError>,
    ) -> error_stack::Result<(), RuntimeError> {
        /// The rows whose errors a computation over the whole batch keeps.
        enum Kept<'a> {
            Every,
            NoRow,
            Selected(&'a SelectedRows),
        }

        /// How the instruction computes its rows.
        enum Plan<'a> {
            /// No row selects the arm, so the register takes a null without computing.
            Null(TypedArray),
            /// Every operand is a scalar, so one row is computed and every row shares it.
            Shared,
            /// The whole batch is computed and the errors of the rows outside `Kept` discarded.
            Batch(Kept<'a>),
            /// The selected rows alone are computed, then scattered back over the batch.
            Narrowed(&'a Narrowing),
        }

        let row_count = registers.rows;
        let shared = !volatile
            && self
                .kind
                .operands()
                .iter()
                .all(|operand| registers.is_scalar(*operand));
        let plan = match rows {
            ArmRows::None => match unselected_null(dst.ty) {
                Some(null) => Plan::Null(null),
                None if shared => Plan::Shared,
                None => Plan::Batch(Kept::NoRow),
            },
            ArmRows::All if shared => Plan::Shared,
            ArmRows::All => Plan::Batch(Kept::Every),
            ArmRows::Some(_) if shared => Plan::Shared,
            ArmRows::Some(selected) => match self.arm_execution() {
                ArmExecution::WholeBatch => Plan::Batch(Kept::Selected(selected)),
                ArmExecution::SelectedRows => Plan::Narrowed(selected.narrowing()),
            },
        };

        match plan {
            Plan::Null(null) => registers.set(dst, null, Shape::Scalar),
            Plan::Shared => {
                let mut shared_errors = RowErrors::new(1);
                registers.rows = 1;
                let computed = compute(registers, Extent::Shared(row_count), &mut shared_errors);
                registers.rows = row_count;
                let output = computed?;
                for error in shared_errors.row(0) {
                    match rows {
                        ArmRows::All => {
                            for row in 0..row_count {
                                row_errors.push(row, error.clone());
                            }
                        }
                        ArmRows::None => {}
                        ArmRows::Some(selected) => {
                            for row in selected.iter() {
                                row_errors.push(row, error.clone());
                            }
                        }
                    }
                }
                registers.set(dst, output, Shape::Scalar)
            }
            Plan::Batch(kept) => {
                let baseline = match kept {
                    Kept::Every => None,
                    Kept::NoRow | Kept::Selected(_) => Some(row_errors.row_lengths()),
                };
                let output = compute(registers, Extent::PerRow(row_count), row_errors)?;
                match (kept, baseline) {
                    (Kept::NoRow, Some(baseline)) => {
                        row_errors.restore_unselected(&baseline, |_| false);
                    }
                    (Kept::Selected(selected), Some(baseline)) => {
                        row_errors.restore_unselected(&baseline, |row| selected.contains(row));
                    }
                    (Kept::Every, _) | (Kept::NoRow | Kept::Selected(_), None) => {}
                }
                registers.set(dst, output, Shape::Column)
            }
            Plan::Narrowed(narrowing) => {
                registers.narrow_operands(&self.kind.operands(), narrowing)?;
                registers.rows = narrowing.row_count();
                let mut narrowed_errors = RowErrors::new(narrowing.row_count());
                let computed = compute(
                    registers,
                    Extent::PerRow(narrowing.row_count()),
                    &mut narrowed_errors,
                );
                registers.rows = row_count;
                registers.clear_narrowing();
                let output = narrowing.scatter(&computed?);
                narrowed_errors.scatter_into(row_errors, narrowing.selection.iter());
                registers.set(dst, output, Shape::Column)
            }
        }
    }

    fn execute_assign(
        &self,
        registers: &mut RegisterBank,
        dst: RegisterRef,
        input: RegisterRef,
        fallback: &AssignmentFallback,
        row_errors: &RowErrors,
    ) -> error_stack::Result<(), RuntimeError> {
        let Some(failed) = row_errors.rows_failed_within(self.span) else {
            return registers.copy(dst, input);
        };
        match fallback {
            // The destination held no value before this assignment, so a failed row is null.
            // Marking those rows null reuses the input's values instead of copying them into a
            // new array.
            AssignmentFallback::Uninitialized(_) => {
                let failed = BooleanArray::new(failed, None);
                let input = registers.read_array(input)?;
                let output = nullif(input.as_array(), &failed)
                    .map_err(|error| arrow_kernel_error("assignment fallback failed", error))?;
                registers.set(dst, array_ref_to_typed_array(output)?, Shape::Column)
            }
            AssignmentFallback::Register(previous) => {
                let success = BooleanArray::new(!&failed, None);
                let input = registers.any_operand(input)?;
                let previous = registers.any_operand(*previous)?;
                let output = zip(&success, &input, &previous)
                    .map_err(|error| arrow_kernel_error("assignment fallback failed", error))?;
                registers.set(dst, array_ref_to_typed_array(output)?, Shape::Column)
            }
        }
    }

    fn execute_unary(
        &self,
        registers: &RegisterBank,
        input: RegisterRef,
        op: UnaryOp,
        row_errors: &mut RowErrors,
    ) -> error_stack::Result<TypedArray, RuntimeError> {
        let value = registers.read_array(input)?;
        if let Some(output) = unary_kernel(op, &value, row_errors, self.span) {
            return Ok(output);
        }
        let expected = match op {
            UnaryOp::Neg => "numeric array",
            UnaryOp::Not => "BooleanArray",
        };
        Err(Report::new(RuntimeError::InvalidRegisterType {
            reg: input,
            expected,
        }))
    }

    fn execute_binary(
        &self,
        registers: &RegisterBank,
        left: RegisterRef,
        right: RegisterRef,
        op: BinaryOp,
        row_errors: &mut RowErrors,
    ) -> error_stack::Result<TypedArray, RuntimeError> {
        if let Some(arithmetic) = TemporalArithmetic::of(op, left.ty, right.ty) {
            return execute_temporal_arithmetic(
                registers, left, right, arithmetic, row_errors, self.span,
            );
        }
        let operator = NumericBinary::of(op);
        match (left.ty, operator) {
            (RegisterType::UInt8, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<UInt8Array>(left)?,
                registers.operand::<UInt8Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::Int8, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<Int8Array>(left)?,
                registers.operand::<Int8Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::UInt16, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<UInt16Array>(left)?,
                registers.operand::<UInt16Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::Int16, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<Int16Array>(left)?,
                registers.operand::<Int16Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::UInt32, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<UInt32Array>(left)?,
                registers.operand::<UInt32Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::Int32, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<Int32Array>(left)?,
                registers.operand::<Int32Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::UInt64, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<UInt64Array>(left)?,
                registers.operand::<UInt64Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::Int64, Some(operator)) => Ok(execute_integer_binary(
                registers.operand::<Int64Array>(left)?,
                registers.operand::<Int64Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::Float32, Some(operator)) => Ok(execute_float_binary(
                registers.operand::<Float32Array>(left)?,
                registers.operand::<Float32Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (RegisterType::Float64, Some(operator)) => Ok(execute_float_binary(
                registers.operand::<Float64Array>(left)?,
                registers.operand::<Float64Array>(right)?,
                operator,
                row_errors,
                self.span,
            )),
            (
                RegisterType::UInt8
                | RegisterType::Int8
                | RegisterType::UInt16
                | RegisterType::Int16
                | RegisterType::UInt32
                | RegisterType::Int32
                | RegisterType::UInt64
                | RegisterType::Int64
                | RegisterType::Float32
                | RegisterType::Float64
                | RegisterType::Decimal(_),
                None,
            ) => Err(Report::new(RuntimeError::InvalidRegisterType {
                reg: left,
                expected: "BooleanArray",
            })),
            (RegisterType::Boolean, _) => execute_binary_bool(registers, left, right, op),
            (RegisterType::Utf8, _) => Ok(TypedArray::Boolean(compare_with_arrow_ord(
                &registers.operand::<StringArray>(left)?,
                &registers.operand::<StringArray>(right)?,
                op,
                "utf8 comparison",
            )?)),
            (RegisterType::Binary, _) => Ok(TypedArray::Boolean(compare_with_arrow_ord(
                &registers.operand::<BinaryArray>(left)?,
                &registers.operand::<BinaryArray>(right)?,
                op,
                "binary comparison",
            )?)),
            (RegisterType::Datetime, _) => Ok(TypedArray::Boolean(compare_with_arrow_ord(
                &registers.operand::<TimestampNanosecondArray>(left)?,
                &registers.operand::<TimestampNanosecondArray>(right)?,
                op,
                "datetime comparison",
            )?)),
            (RegisterType::Duration, _) => Ok(TypedArray::Boolean(compare_with_arrow_ord(
                &registers.operand::<DurationNanosecondArray>(left)?,
                &registers.operand::<DurationNanosecondArray>(right)?,
                op,
                "duration comparison",
            )?)),
            (RegisterType::Decimal(_), Some(operator)) => decimal_arithmetic::execute_binary(
                registers, left, right, operator, row_errors, self.span,
            ),
            (RegisterType::Generic, _) => Err(Report::new(RuntimeError::InvalidRegisterType {
                reg: left,
                expected: "scalar array",
            })),
        }
    }
}

/// Executes one form of the arithmetic a DURATION and a DATETIME take, recording a row error for
/// every lane whose result its type cannot hold.
fn execute_temporal_arithmetic(
    registers: &RegisterBank,
    left: RegisterRef,
    right: RegisterRef,
    arithmetic: TemporalArithmetic,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let output = match arithmetic {
        TemporalArithmetic::DurationSum => record_duration_failures(
            datetime::sums(
                registers.operand::<DurationNanosecondArray>(left)?,
                registers.operand::<DurationNanosecondArray>(right)?,
            ),
            DurationOperation::Addition,
            row_errors,
            span,
        ),
        TemporalArithmetic::DurationDifference => record_duration_failures(
            datetime::differences(
                registers.operand::<DurationNanosecondArray>(left)?,
                registers.operand::<DurationNanosecondArray>(right)?,
            ),
            DurationOperation::Subtraction,
            row_errors,
            span,
        ),
        TemporalArithmetic::InstantPlusDuration => record_datetime_failures(
            datetime::moved_instants(
                registers.operand::<TimestampNanosecondArray>(left)?,
                registers.operand::<DurationNanosecondArray>(right)?,
                datetime::Direction::Forward,
            ),
            DatetimeOperation::Addition,
            row_errors,
            span,
        ),
        // The sum is the same instant whichever side the duration is written on.
        TemporalArithmetic::DurationPlusInstant => record_datetime_failures(
            datetime::moved_instants(
                registers.operand::<TimestampNanosecondArray>(right)?,
                registers.operand::<DurationNanosecondArray>(left)?,
                datetime::Direction::Forward,
            ),
            DatetimeOperation::Addition,
            row_errors,
            span,
        ),
        TemporalArithmetic::InstantMinusDuration => record_datetime_failures(
            datetime::moved_instants(
                registers.operand::<TimestampNanosecondArray>(left)?,
                registers.operand::<DurationNanosecondArray>(right)?,
                datetime::Direction::Backward,
            ),
            DatetimeOperation::Subtraction,
            row_errors,
            span,
        ),
        TemporalArithmetic::Elapsed => record_duration_failures(
            datetime::elapsed(
                registers.operand::<TimestampNanosecondArray>(left)?,
                registers.operand::<TimestampNanosecondArray>(right)?,
            ),
            DurationOperation::Elapsed,
            row_errors,
            span,
        ),
    };
    Ok(output)
}

/// How a binary operator applies to numeric operands.
#[derive(Debug, Clone, Copy)]
enum NumericBinary {
    Arithmetic(Arithmetic),
    Comparison(Comparison),
}

impl NumericBinary {
    /// The numeric form of `op`, or `None` for a logical operator, which applies to booleans only.
    fn of(op: BinaryOp) -> Option<Self> {
        if let Some(arithmetic) = op.arithmetic() {
            return Some(Self::Arithmetic(arithmetic));
        }
        match op {
            BinaryOp::Lt => Some(Self::Comparison(Comparison::Lt)),
            BinaryOp::LtEq => Some(Self::Comparison(Comparison::LtEq)),
            BinaryOp::Gt => Some(Self::Comparison(Comparison::Gt)),
            BinaryOp::GtEq => Some(Self::Comparison(Comparison::GtEq)),
            _ => op
                .equality()
                .map(|equality| Self::Comparison(Comparison::for_equality(equality))),
        }
    }
}

fn execute_integer_binary<T>(
    left: Operand<'_, PrimitiveArray<T>>,
    right: Operand<'_, PrimitiveArray<T>>,
    operator: NumericBinary,
    row_errors: &mut RowErrors,
    span: Span,
) -> TypedArray
where
    T: ArrowPrimitiveType,
    T::Native: CheckedInteger,
    TypedArray: From<PrimitiveArray<T>>,
{
    match operator {
        NumericBinary::Arithmetic(arithmetic) => {
            let checked = arithmetic.evaluate_integers(left, right);
            row_errors.push_failures(checked.failed.lanes(), span, |row| {
                arithmetic.integer_failure(right.array().value(right.index(row)))
            });
            TypedArray::from(checked.column)
        }
        NumericBinary::Comparison(comparison) => {
            TypedArray::Boolean(comparison.evaluate(left, right))
        }
    }
}

fn execute_float_binary<T>(
    left: Operand<'_, PrimitiveArray<T>>,
    right: Operand<'_, PrimitiveArray<T>>,
    operator: NumericBinary,
    row_errors: &mut RowErrors,
    span: Span,
) -> TypedArray
where
    T: ArrowPrimitiveType,
    T::Native: CheckedFloat,
    TypedArray: From<PrimitiveArray<T>>,
{
    match operator {
        NumericBinary::Arithmetic(arithmetic) => {
            let checked = arithmetic.evaluate_floats(left, right);
            row_errors.push_failures(checked.failed.lanes(), span, |_| {
                SideErrorReason::NonFiniteResult(FloatOperation::Arithmetic)
            });
            TypedArray::from(checked.column)
        }
        NumericBinary::Comparison(comparison) => {
            TypedArray::Boolean(comparison.evaluate(left, right))
        }
    }
}

fn execute_integer_negation<T>(
    input: &PrimitiveArray<T>,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: SignedInteger,
{
    let checked = numeric::integer_negation(input);
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::IntegerOverflow(IntegerOperation::Negation)
    });
    checked.column
}

/// Computes a unary operator over every row of `input`, or `None` when the operator has no kernel
/// for the input's type. Negation is defined for signed integers, floats, decimals and durations,
/// and `NOT` for `BOOL`.
fn unary_kernel(
    op: UnaryOp,
    input: &TypedArray,
    row_errors: &mut RowErrors,
    span: Span,
) -> Option<TypedArray> {
    match (op, input) {
        (UnaryOp::Neg, TypedArray::Int8(values)) => Some(TypedArray::Int8(
            execute_integer_negation(values, row_errors, span),
        )),
        (UnaryOp::Neg, TypedArray::Int16(values)) => Some(TypedArray::Int16(
            execute_integer_negation(values, row_errors, span),
        )),
        (UnaryOp::Neg, TypedArray::Int32(values)) => Some(TypedArray::Int32(
            execute_integer_negation(values, row_errors, span),
        )),
        (UnaryOp::Neg, TypedArray::Int64(values)) => Some(TypedArray::Int64(
            execute_integer_negation(values, row_errors, span),
        )),
        (UnaryOp::Neg, TypedArray::Float32(values)) => {
            Some(TypedArray::Float32(numeric::float_negation(values)))
        }
        (UnaryOp::Neg, TypedArray::Float64(values)) => {
            Some(TypedArray::Float64(numeric::float_negation(values)))
        }
        (UnaryOp::Neg, TypedArray::Decimal128(values)) => {
            Some(TypedArray::Decimal128(decimal::negation(values)))
        }
        (UnaryOp::Neg, TypedArray::Decimal256(values)) => {
            Some(TypedArray::Decimal256(decimal::negation(values)))
        }
        (UnaryOp::Neg, TypedArray::Duration(values)) => Some(record_duration_failures(
            datetime::negations(values),
            DurationOperation::Negation,
            row_errors,
            span,
        )),
        (UnaryOp::Not, TypedArray::Boolean(values)) => {
            Some(TypedArray::Boolean(execute_not(values)))
        }
        _ => None,
    }
}

/// The operation span of a constant computed while a program is compiled. Such a constant belongs
/// to no route operation: a failure is reported as a statement error and never as a row error.
const CONSTANT_SPAN: Span = Span { start: 0, end: 0 };

/// Computes a unary operator over a one-row constant with the kernel execution applies to a row:
/// the value, or the reason that row fails. `None` when the operator has no kernel for the
/// constant's type.
pub(crate) fn unary_constant(
    op: UnaryOp,
    value: &TypedArray,
) -> Option<Result<TypedArray, SideErrorReason>> {
    let mut row_errors = RowErrors::new(value.len());
    let output = unary_kernel(op, value, &mut row_errors, CONSTANT_SPAN)?;
    match row_errors.first() {
        Some(failure) => Some(Err(failure.reason.clone())),
        None => Some(Ok(output)),
    }
}

/// Converts a one-row constant by the rules every conversion follows: the value, or the reason
/// it does not convert, which shows the constant.
pub(crate) fn cast_constant(
    value: TypedArray,
    target: RegisterType,
) -> Result<TypedArray, SideErrorReason> {
    conversion::convert_constant(&value, target).map_err(SideErrorReason::Conversion)
}

fn arrow_kernel_error(context: &str, error: ArrowError) -> Report<RuntimeError> {
    Report::new(RuntimeError::InvalidBatch {
        message: format!("{context}: {error}"),
    })
}

macro_rules! define_array_ref_to_typed_array {
    ($($Variant:ident => $field:ident, $setter:ident, $accessor:ident, $Array:ty, [$($data_type:tt)+];)+) => {
        fn array_ref_to_typed_array(array: ArrayRef) -> error_stack::Result<TypedArray, RuntimeError> {
            match array.data_type() {
                $($($data_type)+ => Ok(TypedArray::$Variant(
                    array
                        .as_any()
                        .downcast_ref::<$Array>()
                        .verified(
                            "the match arm above narrowed this array's data type, which fixes its \
                             concrete Arrow array type",
                        )
                        .clone(),
                )),)+
                DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some(tz))
                    if tz.as_ref() == "+00:00" || tz.as_ref() == "UTC" =>
                {
                    Ok(TypedArray::Datetime(
                        array
                            .as_any()
                            .downcast_ref::<TimestampNanosecondArray>()
                            .verified(
                                "the match arm above narrowed this array's data type, which fixes its \
                                 concrete Arrow array type",
                            )
                            .clone(),
                    ))
                }
                DataType::Decimal128(_, _) | DataType::Decimal256(_, _)
                    if nervix_models::DecimalType::of_arrow(array.data_type()).is_some() =>
                {
                    TypedArray::try_from_array_ref(array)
                }
                _ => Ok(TypedArray::Generic(array)),
            }
        }
    };
}

with_typed_registers!(define_array_ref_to_typed_array);

/// Answers the outputs of a JSON scan for the rows its arm selects, and the shape the answers
/// take.
///
/// Each selected document is parsed once, straight from the column, and a row the arm does not
/// select parses nothing and answers nulls. A document every row shares is parsed once for all of
/// them, and a failure to read it fails every selected row.
fn scan_json_documents(
    documents: Operand<'_, StringArray>,
    rows: &ArmRows,
    row_count: usize,
    outputs: &[JsonScanOutput],
    row_errors: &mut RowErrors,
) -> (StructArray, Shape) {
    match documents {
        Operand::Scalar(document) => {
            let any_selected = !matches!(rows, ArmRows::None);
            let mut shared_errors = RowErrors::new(1);
            let answers = json::scan(document, |_| any_selected, outputs, &mut shared_errors);
            for error in shared_errors.row(0) {
                match rows {
                    ArmRows::All => {
                        for row in 0..row_count {
                            row_errors.push(row, error.clone());
                        }
                    }
                    ArmRows::None => {}
                    ArmRows::Some(selected) => {
                        for row in selected.iter() {
                            row_errors.push(row, error.clone());
                        }
                    }
                }
            }
            (answers, Shape::Scalar)
        }
        Operand::Column(documents) => {
            let answers = match rows {
                ArmRows::All => json::scan(documents, |_| true, outputs, row_errors),
                ArmRows::None => json::scan(documents, |_| false, outputs, row_errors),
                ArmRows::Some(selected) => {
                    json::scan(documents, |row| selected.contains(row), outputs, row_errors)
                }
            };
            (answers, Shape::Column)
        }
    }
}

/// The column holding the answer to output `index` among a scan's `answers`, or `None` when the
/// register does not hold a scan's answers.
fn json_answer(answers: &ArrayRef, index: usize) -> Option<ArrayRef> {
    let answers = answers.as_any().downcast_ref::<StructArray>()?;
    answers.columns().get(index).cloned()
}

/// `coalesce` keeps the first non-null value of each row. The first argument is read as a column
/// and each later one as an operand, so a literal fallback is zipped in as one scalar.
fn execute_coalesce(
    registers: &RegisterBank,
    inputs: &[RegisterRef],
) -> error_stack::Result<TypedArray, RuntimeError> {
    let first = inputs
        .first()
        .verified("the compiler rejects a coalesce with fewer than one argument");
    let mut result = registers.read_array(*first)?.into_array_ref();
    for input in &inputs[1..] {
        let mask = is_null(result.as_ref())
            .map_err(|error| arrow_kernel_error("coalesce is_null kernel failed", error))?;
        let fallback = registers.any_operand(*input)?;
        result = zip(&mask, &fallback, &result)
            .map_err(|error| arrow_kernel_error("coalesce zip kernel failed", error))?;
    }
    array_ref_to_typed_array(result)
}

/// A conditional selects, for each row, the value of the first arm whose mask holds, and the
/// `otherwise` value when none does. The arms are applied last to first, so an earlier arm
/// overrides a later one on the rows both hold.
///
/// Masks are columns. An arm whose mask holds on every row answers every row with its value, and
/// an arm whose mask holds on no row changes nothing, so neither copies a row. Otherwise two
/// literal arms are zipped as scalars, which Arrow answers in one pass over the mask, and a
/// literal arm beside a column is read as the column repeating it, built once per register,
/// because Arrow copies a scalar row by row into every gap of the mask, and a mask that selects
/// few rows has more gaps than the arm's kernel has rows.
fn execute_select(
    registers: &RegisterBank,
    arms: &[SelectArm],
    otherwise: RegisterRef,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let mut selected: Option<ArrayRef> = None;
    for arm in arms.iter().rev() {
        let mask = registers.column::<BooleanArray>(arm.mask)?;
        let matching = mask.true_count();
        if matching == 0 {
            // The rows keep what the later arms, or `otherwise`, chose for them.
            continue;
        }
        if matching == mask.len() {
            // Every row takes this arm until an earlier arm overrides it.
            let value = registers.read_array(arm.value)?.into_array_ref();
            selected = Some(value);
            continue;
        }
        let zipped = match &selected {
            Some(fallback) => {
                let value = registers.read_array(arm.value)?.into_array_ref();
                zip(mask, &value, fallback)
            }
            None if registers.is_scalar(arm.value) && registers.is_scalar(otherwise) => {
                let value = registers.any_operand(arm.value)?;
                let fallback = registers.any_operand(otherwise)?;
                zip(mask, &value, &fallback)
            }
            None => {
                let value = registers.read_array(arm.value)?.into_array_ref();
                let fallback = registers.read_array(otherwise)?.into_array_ref();
                zip(mask, &value, &fallback)
            }
        };
        let output =
            zipped.map_err(|error| arrow_kernel_error("conditional selection failed", error))?;
        selected = Some(output);
    }
    match selected {
        Some(output) => array_ref_to_typed_array(output),
        None => registers.read_array(otherwise),
    }
}

pub(crate) fn scalar_to_typed_array(value: &ScalarValue) -> TypedArray {
    match value {
        ScalarValue::Int8(value) => TypedArray::Int8(Int8Array::from_value(*value, 1)),
        ScalarValue::Int16(value) => TypedArray::Int16(Int16Array::from_value(*value, 1)),
        ScalarValue::Int32(value) => TypedArray::Int32(Int32Array::from_value(*value, 1)),
        ScalarValue::Int64(value) => TypedArray::Int64(Int64Array::from_value(*value, 1)),
        ScalarValue::UInt8(value) => TypedArray::UInt8(UInt8Array::from_value(*value, 1)),
        ScalarValue::UInt16(value) => TypedArray::UInt16(UInt16Array::from_value(*value, 1)),
        ScalarValue::UInt32(value) => TypedArray::UInt32(UInt32Array::from_value(*value, 1)),
        ScalarValue::UInt64(value) => TypedArray::UInt64(UInt64Array::from_value(*value, 1)),
        ScalarValue::Float32(value) => TypedArray::Float32(Float32Array::from_value(*value, 1)),
        ScalarValue::Float64(value) => TypedArray::Float64(Float64Array::from_value(*value, 1)),
        ScalarValue::Boolean(value) => TypedArray::Boolean(BooleanArray::from(vec![*value])),
        ScalarValue::Utf8(value) => {
            TypedArray::Utf8(StringArray::from_iter_values([value.as_str()]))
        }
        ScalarValue::Duration(value) => {
            TypedArray::Duration(DurationNanosecondArray::from_value(*value, 1))
        }
        ScalarValue::Decimal(value) => conversion::decimal_literal(**value),
    }
}

/// A literal is one value every row shares, so it is written as a scalar and never expanded into a
/// column unless a kernel without a scalar form, or an output field, reads it.
fn write_literal(
    registers: &mut RegisterBank,
    dst: RegisterRef,
    value: &ScalarValue,
) -> error_stack::Result<(), RuntimeError> {
    registers.set(dst, scalar_to_typed_array(value), Shape::Scalar)
}

fn write_null_literal(
    registers: &mut RegisterBank,
    dst: RegisterRef,
    data_type: &DataType,
) -> error_stack::Result<(), RuntimeError> {
    let scalar = array_ref_to_typed_array(new_null_array(data_type, 1))?;
    registers.set(dst, scalar, Shape::Scalar)
}

fn execute_not(input: &BooleanArray) -> BooleanArray {
    not(input).assured(
        "arrow's not kernel is defined for BooleanArray, and this signature accepts nothing else",
    )
}

fn execute_binary_bool(
    registers: &RegisterBank,
    left: RegisterRef,
    right: RegisterRef,
    op: BinaryOp,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let output = match op {
        // The Kleene kernels take two columns, so a scalar operand is read as a column here.
        BinaryOp::And => and_kleene(
            registers.column::<BooleanArray>(left)?,
            registers.column::<BooleanArray>(right)?,
        )
        .map_err(|error| arrow_kernel_error("boolean and kernel failed", error))?,
        BinaryOp::Or => or_kleene(
            registers.column::<BooleanArray>(left)?,
            registers.column::<BooleanArray>(right)?,
        )
        .map_err(|error| arrow_kernel_error("boolean or kernel failed", error))?,
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => {
            compare_with_arrow_ord(
                &registers.operand::<BooleanArray>(left)?,
                &registers.operand::<BooleanArray>(right)?,
                op,
                "boolean comparison",
            )?
        }
        _ => {
            return Err(Report::new(RuntimeError::InvalidRegisterType {
                reg: RegisterRef::new(RegisterSpace::Temp, RegisterType::Boolean, 0),
                expected: "Boolean logical/comparison operator",
            }));
        }
    };
    Ok(TypedArray::Boolean(output))
}

fn compare_with_arrow_ord(
    left: &dyn Datum,
    right: &dyn Datum,
    op: BinaryOp,
    context: &str,
) -> error_stack::Result<BooleanArray, RuntimeError> {
    match op {
        BinaryOp::Gt => gt(left, right)
            .map_err(|error| arrow_kernel_error(&format!("{context} gt kernel failed"), error)),
        BinaryOp::Lt => lt(left, right)
            .map_err(|error| arrow_kernel_error(&format!("{context} lt kernel failed"), error)),
        BinaryOp::GtEq => gt_eq(left, right)
            .map_err(|error| arrow_kernel_error(&format!("{context} gte kernel failed"), error)),
        BinaryOp::LtEq => lt_eq(left, right)
            .map_err(|error| arrow_kernel_error(&format!("{context} lte kernel failed"), error)),
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Rem => {
            Err(Report::new(RuntimeError::InvalidBatch {
                message: format!("{context} comparison helper received arithmetic operator {op:?}"),
            }))
        }
        BinaryOp::And | BinaryOp::Or => Err(Report::new(RuntimeError::InvalidBatch {
            message: format!("{context} comparison helper received boolean operator {op:?}"),
        })),
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => {
            match op
                .equality()
                .verified("this arm matches the four equality operators")
            {
                Equality::Equal => not_distinct(left, right).map_err(|error| {
                    arrow_kernel_error(&format!("{context} eq kernel failed"), error)
                }),
                Equality::Unequal => distinct(left, right).map_err(|error| {
                    arrow_kernel_error(&format!("{context} neq kernel failed"), error)
                }),
            }
        }
    }
}

/// `nullif` returns null exactly where `=` holds, so it decides equality the way `=` does. Float
/// operands use the IEEE 754 comparison `=` evaluates, and every other type uses the arrow equality
/// kernel, which agrees with `=` for them. The second argument is an operand, so a literal is
/// compared as one scalar.
fn execute_nullif(
    left: &TypedArray,
    right: Operand<'_, dyn Array>,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let float_predicate = match left {
        TypedArray::Float32(values) => right
            .downcast::<Float32Array>()
            .map(|right| Comparison::Eq.evaluate(Operand::Column(values), right)),
        TypedArray::Float64(values) => right
            .downcast::<Float64Array>()
            .map(|right| Comparison::Eq.evaluate(Operand::Column(values), right)),
        _ => None,
    };
    let predicate = match float_predicate {
        Some(predicate) => predicate,
        None => {
            let left = left.as_array();
            compare_with_arrow_ord(&left, &right, BinaryOp::Eq, "nullif")?
        }
    };
    let output = nullif(left.as_array(), &predicate)
        .map_err(|error| arrow_kernel_error("nullif kernel failed", error))?;
    array_ref_to_typed_array(output)
}

mod decimal_arithmetic;
mod list_arithmetic;

fn execute_builtin(
    lowering: &BuiltinLowering,
    registers: &RegisterBank,
    inputs: &[RegisterRef],
    extent: Extent,
    row_errors: &mut RowErrors,
    span: Span,
    context: &ExecutionContext,
) -> error_stack::Result<TypedArray, RuntimeError> {
    // Each kernel reads its operands in the shape it can use. A kernel with a scalar form reads a
    // text operand or a count as it is, so a literal argument stays one value; a kernel that walks
    // the batch reads a column, which expands a scalar once per batch.
    let column = |index: usize| registers.read_array(inputs[index]);
    let columns = || {
        inputs
            .iter()
            .map(|input| registers.read_array(*input))
            .collect::<Result<Vec<_>, _>>()
    };
    let text = |index: usize| registers.operand::<StringArray>(inputs[index]);
    let count = |index: usize| {
        let operand = registers.any_operand(inputs[index])?;
        match CountOperand::of(operand) {
            Some(count) => Ok(count),
            None => Err(Report::new(RuntimeError::InvalidBatch {
                message: format!(
                    "builtin {lowering:?} requires an integer count, found {:?}",
                    operand.array().data_type()
                ),
            })),
        }
    };
    let row_count = extent.values();

    match lowering {
        BuiltinLowering::Now => Ok(TypedArray::Datetime(execute_now(row_count, context.now))),
        BuiltinLowering::UuidV4 => Ok(TypedArray::Utf8(execute_uuid_v4(row_count))),
        BuiltinLowering::UuidV7 => Ok(TypedArray::Utf8(execute_uuid_v7(
            row_count,
            context.now,
            row_errors,
            span,
        ))),
        BuiltinLowering::Lower => Ok(TypedArray::Utf8(
            CaseMapping::Lower.execute(as_utf8(&column(0)?)?),
        )),
        BuiltinLowering::Upper => Ok(TypedArray::Utf8(
            CaseMapping::Upper.execute(as_utf8(&column(0)?)?),
        )),
        BuiltinLowering::Trim | BuiltinLowering::Btrim => {
            Ok(TypedArray::Utf8(execute_trim(as_utf8(&column(0)?)?)))
        }
        BuiltinLowering::Ltrim => Ok(TypedArray::Utf8(execute_ltrim(as_utf8(&column(0)?)?))),
        BuiltinLowering::Rtrim => Ok(TypedArray::Utf8(execute_rtrim(as_utf8(&column(0)?)?))),
        BuiltinLowering::Length | BuiltinLowering::CharLength => {
            Ok(TypedArray::Int64(execute_length(as_utf8(&column(0)?)?)))
        }
        BuiltinLowering::BitLength => {
            Ok(TypedArray::Int64(execute_bit_length(as_utf8(&column(0)?)?)))
        }
        BuiltinLowering::OctetLength => Ok(TypedArray::Int64(execute_octet_length(as_utf8(
            &column(0)?,
        )?))),
        BuiltinLowering::Ascii => Ok(TypedArray::Int64(execute_ascii(as_utf8(&column(0)?)?))),
        BuiltinLowering::Coalesce => execute_coalesce(registers, inputs),
        BuiltinLowering::IsNull => Ok(TypedArray::Boolean(execute_is_null_typed(&column(0)?))),
        BuiltinLowering::NullIf => execute_nullif(&column(0)?, registers.any_operand(inputs[1])?),
        BuiltinLowering::Abs => execute_abs_typed(&column(0)?, row_errors, span),
        BuiltinLowering::Acos => execute_math(&column(0)?, MathFunction::Acos, row_errors, span),
        BuiltinLowering::Asin => execute_math(&column(0)?, MathFunction::Asin, row_errors, span),
        BuiltinLowering::Atan => execute_math(&column(0)?, MathFunction::Atan, row_errors, span),
        BuiltinLowering::Ceil => execute_rounding(&column(0)?, Rounding::Ceil, row_errors, span),
        BuiltinLowering::Concat => {
            if let TypedArray::Generic(_) = column(0)? {
                return execute_list_concat(&columns()?);
            }
            let mut parts = Vec::with_capacity(inputs.len());
            for index in 0..inputs.len() {
                parts.push(text(index)?);
            }
            Ok(TypedArray::Utf8(execute_concat(row_count, &parts)))
        }
        BuiltinLowering::ConcatWs => {
            let mut parts = Vec::with_capacity(inputs.len());
            for index in 0..inputs.len() {
                parts.push(text(index)?);
            }
            Ok(TypedArray::Utf8(text_search::concat_ws(
                &parts,
                row_count,
                extent.rows_per_value(),
                row_errors,
                span,
            )))
        }
        BuiltinLowering::Split => Ok(TypedArray::Generic(StdArc::new(text_search::split(
            as_utf8(&column(0)?)?,
            text(1)?,
            row_errors,
            span,
        )))),
        BuiltinLowering::Join => Ok(TypedArray::Utf8(text_search::join(
            &column(0)?,
            text(1)?,
            extent.rows_per_value(),
            row_errors,
            span,
        )?)),
        BuiltinLowering::Like => Ok(TypedArray::Boolean(text_search::wildcard_match(
            text(0)?,
            text(1)?,
            row_count,
            false,
            row_errors,
            span,
        )?)),
        BuiltinLowering::ILike => Ok(TypedArray::Boolean(text_search::wildcard_match(
            text(0)?,
            text(1)?,
            row_count,
            true,
            row_errors,
            span,
        )?)),
        BuiltinLowering::ContainsAny(call) => {
            let lists = if let text_search::ContainsAnyCall::Dynamic { .. } = call {
                Some(column(1)?)
            } else {
                None
            };
            Ok(TypedArray::Boolean(text_search::contains_any(
                call,
                as_utf8(&column(0)?)?,
                lists.as_ref(),
                row_errors,
                span,
            )?))
        }
        BuiltinLowering::NormalizeNfc => Ok(TypedArray::Utf8(text_search::normalize_nfc(
            as_utf8(&column(0)?)?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::ArrayConstruct => {
            Ok(ListConstruction::Fixed.construct(&columns()?, row_count)?)
        }
        BuiltinLowering::VecConstruct => {
            Ok(ListConstruction::Variable.construct(&columns()?, row_count)?)
        }
        BuiltinLowering::EmptyVec(data_type) => {
            Ok(ListConstruction::empty_vector(data_type, row_count)?)
        }
        BuiltinLowering::Overlap => Ok(TypedArray::Boolean(execute_list_overlap(
            &column(0)?,
            &column(1)?,
        )?)),
        BuiltinLowering::ListRange => Ok(execute_list_range(&column(0)?, count(1)?, count(2)?)?),
        BuiltinLowering::ListMin => Ok(execute_list_extremum(&column(0)?, ListExtremum::Min)?),
        BuiltinLowering::ListMax => Ok(execute_list_extremum(&column(0)?, ListExtremum::Max)?),
        BuiltinLowering::Mean(result) => execute_list_mean(&column(0)?, result, row_errors, span),
        BuiltinLowering::ListStatistic(statistic) => {
            list_statistics::execute_list_statistic(*statistic, &column(0)?, row_errors, span)
        }
        BuiltinLowering::ListArithmetic(operation) => match operation.arithmetic() {
            Some(arithmetic) if operation.has_scalar() => list_arithmetic::scalar(
                arithmetic,
                &column(0)?,
                registers.any_operand(inputs[1])?,
                row_errors,
                span,
            ),
            Some(arithmetic) => {
                list_arithmetic::pair(arithmetic, &column(0)?, &column(1)?, row_errors, span)
            }
            None => list_arithmetic::absolute(&column(0)?, row_errors, span),
        },
        BuiltinLowering::Dot => Ok(execute_list_dot(
            &column(0)?,
            &column(1)?,
            row_errors,
            span,
        )?),
        BuiltinLowering::Distance => Ok(execute_list_distance(
            &column(0)?,
            &column(1)?,
            row_errors,
            span,
        )?),
        BuiltinLowering::Sum(result) => execute_list_sum(&column(0)?, result, row_errors, span),
        BuiltinLowering::First => execute_list_item(&column(0)?, ListItem::First),
        BuiltinLowering::Last => execute_list_item(&column(0)?, ListItem::Last),
        BuiltinLowering::Count => Ok(TypedArray::Int64(execute_list_count(&column(0)?)?)),
        BuiltinLowering::Nth => execute_list_item(&column(0)?, ListItem::Nth(count(1)?)),
        BuiltinLowering::ListShape(function) => function.execute(&column(0)?),
        BuiltinLowering::Contains => {
            let input = column(0)?;
            if let TypedArray::Generic(_) = input {
                Ok(TypedArray::Boolean(execute_list_contains(
                    &input,
                    &column(1)?,
                )?))
            } else {
                Ok(TypedArray::Boolean(execute_contains(text(0)?, text(1)?)))
            }
        }
        BuiltinLowering::Cos => execute_math(&column(0)?, MathFunction::Cos, row_errors, span),
        BuiltinLowering::StartsWith => {
            Ok(TypedArray::Boolean(execute_starts_with(text(0)?, text(1)?)))
        }
        BuiltinLowering::EndsWith => Ok(TypedArray::Boolean(execute_ends_with(text(0)?, text(1)?))),
        BuiltinLowering::Exp => execute_math(&column(0)?, MathFunction::Exp, row_errors, span),
        BuiltinLowering::Floor => execute_rounding(&column(0)?, Rounding::Floor, row_errors, span),
        BuiltinLowering::Initcap => Ok(TypedArray::Utf8(execute_initcap(as_utf8(&column(0)?)?))),
        BuiltinLowering::Left => Ok(TypedArray::Utf8(execute_left(
            as_utf8(&column(0)?)?,
            count(1)?,
        ))),
        BuiltinLowering::Ln => execute_math(&column(0)?, MathFunction::Ln, row_errors, span),
        BuiltinLowering::Log => execute_log(&columns()?, row_errors, span),
        BuiltinLowering::Lpad => Ok(TypedArray::Utf8(PadSide::Left.execute(
            as_utf8(&column(0)?)?,
            count(1)?,
            text(2)?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::Md5 => Ok(TypedArray::Utf8(execute_md5(as_utf8(&column(0)?)?))),
        BuiltinLowering::BytesFromUtf8 => {
            Ok(TypedArray::Binary(bytes::from_utf8(as_utf8(&column(0)?)?)))
        }
        BuiltinLowering::BytesToUtf8 => Ok(TypedArray::Utf8(bytes::to_utf8(
            registers.column::<BinaryArray>(inputs[0])?,
            row_errors,
            span,
        ))),
        BuiltinLowering::Base64Encode => Ok(TypedArray::Utf8(bytes::encode_base64(
            registers.column::<BinaryArray>(inputs[0])?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::Base64Decode => Ok(TypedArray::Binary(bytes::decode_base64(
            as_utf8(&column(0)?)?,
            row_errors,
            span,
        ))),
        BuiltinLowering::HexEncode => Ok(TypedArray::Utf8(bytes::encode_hex(
            registers.column::<BinaryArray>(inputs[0])?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::HexDecode => Ok(TypedArray::Binary(bytes::decode_hex(
            as_utf8(&column(0)?)?,
            row_errors,
            span,
        ))),
        BuiltinLowering::Sha256 => Ok(TypedArray::Binary(bytes::sha256(
            registers.column::<BinaryArray>(inputs[0])?,
            row_errors,
            span,
        ))),
        BuiltinLowering::Xxh3_64 => Ok(TypedArray::UInt64(bytes::xxh3_64(
            registers.column::<BinaryArray>(inputs[0])?,
        ))),
        BuiltinLowering::IpFromString => Ok(TypedArray::Binary(ip_address::from_string(
            as_utf8(&column(0)?)?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::IsIpAddress => Ok(TypedArray::Boolean(ip_address::is_address(as_utf8(
            &column(0)?,
        )?))),
        BuiltinLowering::IpToString => Ok(TypedArray::Utf8(ip_address::to_string(
            registers.column::<BinaryArray>(inputs[0])?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::IpFamily => Ok(TypedArray::Int64(ip_address::family(
            registers.column::<BinaryArray>(inputs[0])?,
            row_errors,
            span,
        ))),
        BuiltinLowering::IpTrunc => Ok(TypedArray::Binary(ip_address::truncate(
            registers.column::<BinaryArray>(inputs[0])?,
            count(1)?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::IpInNetwork(NetworkSource::Constant(network)) => {
            Ok(TypedArray::Boolean(ip_address::in_constant_network(
                registers.column::<BinaryArray>(inputs[0])?,
                *network,
                row_errors,
                span,
            )))
        }
        BuiltinLowering::IpInNetwork(NetworkSource::Argument) => {
            Ok(TypedArray::Boolean(ip_address::in_argument_networks(
                registers.column::<BinaryArray>(inputs[0])?,
                text(1)?,
                row_errors,
                span,
            )))
        }
        BuiltinLowering::IpUnmap => Ok(TypedArray::Binary(ip_address::unmap(
            registers.column::<BinaryArray>(inputs[0])?,
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlScheme => Ok(TypedArray::Utf8(url_component::component(
            as_utf8(&column(0)?)?,
            UrlComponent::Scheme,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlHost => Ok(TypedArray::Utf8(url_component::component(
            as_utf8(&column(0)?)?,
            UrlComponent::Host,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlPath => Ok(TypedArray::Utf8(url_component::component(
            as_utf8(&column(0)?)?,
            UrlComponent::Path,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlQuery => Ok(TypedArray::Utf8(url_component::component(
            as_utf8(&column(0)?)?,
            UrlComponent::Query,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlFragment => Ok(TypedArray::Utf8(url_component::component(
            as_utf8(&column(0)?)?,
            UrlComponent::Fragment,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlPort => Ok(TypedArray::Int64(url_component::port(
            as_utf8(&column(0)?)?,
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlQueryValue => Ok(TypedArray::Utf8(url_component::query_value(
            text(0)?,
            text(1)?,
            row_count,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::UrlQueryValues => {
            let values = url_component::query_values(
                text(0)?,
                text(1)?,
                row_count,
                extent.rows_per_value(),
                row_errors,
                span,
            );
            Ok(TypedArray::Generic(StdArc::new(values)))
        }
        BuiltinLowering::UrlDecode => Ok(TypedArray::Utf8(url_component::decode(
            as_utf8(&column(0)?)?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::IsUrl => Ok(TypedArray::Boolean(url_component::is_url(as_utf8(
            &column(0)?,
        )?))),
        BuiltinLowering::Pow => execute_binary_math(
            &column(0)?,
            &column(1)?,
            BinaryMathFunction::Pow,
            row_errors,
            span,
        ),
        BuiltinLowering::Regexp(call) => execute_regexp(call, registers, inputs, row_errors, span),
        BuiltinLowering::Repeat => Ok(TypedArray::Utf8(execute_repeat(
            as_utf8(&column(0)?)?,
            count(1)?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::Replace => Ok(TypedArray::Utf8(execute_replace(
            as_utf8(&column(0)?)?,
            text(1)?,
            text(2)?,
        ))),
        BuiltinLowering::Reverse => Ok(TypedArray::Utf8(execute_reverse(as_utf8(&column(0)?)?))),
        BuiltinLowering::Right => Ok(TypedArray::Utf8(execute_right(
            as_utf8(&column(0)?)?,
            count(1)?,
        ))),
        BuiltinLowering::Round => {
            execute_round(registers, inputs, Halves::AwayFromZero, row_errors, span)
        }
        BuiltinLowering::RoundHalfEven => {
            execute_round(registers, inputs, Halves::ToEven, row_errors, span)
        }
        BuiltinLowering::Rpad => Ok(TypedArray::Utf8(PadSide::Right.execute(
            as_utf8(&column(0)?)?,
            count(1)?,
            text(2)?,
            extent.rows_per_value(),
            row_errors,
            span,
        ))),
        BuiltinLowering::SplitPart => Ok(TypedArray::Utf8(execute_split_part(
            as_utf8(&column(0)?)?,
            text(1)?,
            count(2)?,
        ))),
        BuiltinLowering::Sqrt => execute_math(&column(0)?, MathFunction::Sqrt, row_errors, span),
        BuiltinLowering::Strpos => Ok(TypedArray::Int64(execute_strpos(
            as_utf8(&column(0)?)?,
            text(1)?,
        ))),
        BuiltinLowering::Substr => {
            // Without a length argument the substring runs to the end of the text.
            let length = match inputs.get(2) {
                Some(_) => Some(count(2)?),
                None => None,
            };
            Ok(TypedArray::Utf8(execute_substr(
                as_utf8(&column(0)?)?,
                count(1)?,
                length,
            )))
        }
        BuiltinLowering::Tan => execute_math(&column(0)?, MathFunction::Tan, row_errors, span),
        BuiltinLowering::ToHex => Ok(TypedArray::Utf8(execute_to_hex(&column(0)?)?)),
        BuiltinLowering::Translate => Ok(TypedArray::Utf8(execute_translate(
            as_utf8(&column(0)?)?,
            text(1)?,
            text(2)?,
        ))),
        BuiltinLowering::Sin => execute_math(&column(0)?, MathFunction::Sin, row_errors, span),
        BuiltinLowering::Atan2 => execute_binary_math(
            &column(0)?,
            &column(1)?,
            BinaryMathFunction::Atan2,
            row_errors,
            span,
        ),
        BuiltinLowering::Log2 => execute_math(&column(0)?, MathFunction::Log2, row_errors, span),
        BuiltinLowering::Radians => {
            execute_math(&column(0)?, MathFunction::Radians, row_errors, span)
        }
        BuiltinLowering::Degrees => {
            execute_math(&column(0)?, MathFunction::Degrees, row_errors, span)
        }
        BuiltinLowering::Sign => {
            let values = columns()?;
            execute_sign(&values[0], row_errors, span)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::Trunc => execute_rounding(&column(0)?, Rounding::Trunc, row_errors, span),
        BuiltinLowering::IsNan => {
            let values = columns()?;
            execute_float_classification(&values[0], FloatClass::Nan)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::IsFinite => {
            let values = columns()?;
            execute_float_classification(&values[0], FloatClass::Finite)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::IsInfinite => {
            let values = columns()?;
            execute_float_classification(&values[0], FloatClass::Infinite)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::BitwiseAnd => {
            let values = columns()?;
            execute_bitwise(&values[0], &values[1], BitwiseOperation::And)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::BitwiseOr => {
            let values = columns()?;
            execute_bitwise(&values[0], &values[1], BitwiseOperation::Or)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::BitwiseXor => {
            let values = columns()?;
            execute_bitwise(&values[0], &values[1], BitwiseOperation::Xor)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::BitwiseNot => {
            let values = columns()?;
            execute_bitwise_not(&values[0])
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::BitCount => {
            let values = columns()?;
            execute_bit_count(&values[0])
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::ShiftLeft => {
            let values = columns()?;
            execute_shift(&values[0], &values[1], Shift::Left, row_errors, span)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::ShiftRight => {
            let values = columns()?;
            execute_shift(&values[0], &values[1], Shift::Right, row_errors, span)
                .ok_or_else(|| unsupported_builtin_inputs(lowering, &values))
        }
        BuiltinLowering::Extremum(extremum) => {
            let first = column(0)?;
            let mut rest = Vec::with_capacity(inputs.len());
            for input in &inputs[1..] {
                rest.push(registers.any_operand(*input)?);
            }
            let selected = extremum
                .select(&first, &rest)
                .map_err(|error| arrow_kernel_error("extremum selection failed", error))?;
            array_ref_to_typed_array(selected)
        }
        BuiltinLowering::Clamp => {
            let value = column(0)?;
            let clamped = extremum::clamp(
                &value,
                registers.any_operand(inputs[1])?,
                registers.any_operand(inputs[2])?,
            )
            .map_err(|error| arrow_kernel_error("clamp failed", error))?;
            row_errors.push_failures(clamped.nan_bound.set_indices(), span, |_| {
                SideErrorReason::InvalidClampBounds(ClampBoundsDefect::NanBound)
            });
            row_errors.push_failures(clamped.lower_above_upper.set_indices(), span, |_| {
                SideErrorReason::InvalidClampBounds(ClampBoundsDefect::LowerAboveUpper)
            });
            array_ref_to_typed_array(clamped.values)
        }
        BuiltinLowering::Membership(set) => {
            let operand = column(0)?;
            let Some(members) = set.evaluate(&operand) else {
                return Err(unsupported_builtin_inputs(lowering, &[operand]));
            };
            Ok(TypedArray::Boolean(members))
        }
        BuiltinLowering::Datetime(function) => {
            let values = columns()?;
            match execute_datetime(function, &values, row_errors, span) {
                DatetimeExecution::Computed(output) => Ok(output),
                DatetimeExecution::UnsupportedInputs => {
                    Err(unsupported_builtin_inputs(lowering, &values))
                }
                DatetimeExecution::FormattedTooLarge { longest } => {
                    Err(Report::new(RuntimeError::FormattedDatetimesTooLarge {
                        rows: row_count,
                        longest,
                    }))
                }
            }
        }
    }
}

/// The error for a builtin whose input columns have types its signature rejects. Compilation
/// checks every call against its signature, so this reports a program and a batch that disagree.
fn unsupported_builtin_inputs(
    lowering: &BuiltinLowering,
    inputs: &[TypedArray],
) -> Report<RuntimeError> {
    let input_types = inputs.iter().map(TypedArray::data_type).collect::<Vec<_>>();
    Report::new(RuntimeError::InvalidBatch {
        message: format!("builtin {lowering:?} does not accept inputs of types {input_types:?}"),
    })
}

/// What executing a datetime builtin over one batch produced.
enum DatetimeExecution {
    Computed(TypedArray),
    /// An operand has a type the builtin's signature rejects.
    UnsupportedInputs,
    /// The batch's formatted values, each up to `longest` bytes, could exceed the text one STRING
    /// column holds.
    FormattedTooLarge {
        longest: usize,
    },
}

/// Executes a datetime builtin over its row-valued operands, recording a row error for every lane
/// whose result its type cannot hold and for every text that names no instant.
fn execute_datetime(
    function: &DatetimeFunction,
    operands: &[TypedArray],
    row_errors: &mut RowErrors,
    span: Span,
) -> DatetimeExecution {
    let output = match (function, operands) {
        (DatetimeFunction::DatePart { part, zone }, [TypedArray::Datetime(values)]) => {
            TypedArray::Int64(datetime::date_part(values, *part, zone))
        }
        (DatetimeFunction::DateTrunc { unit, zone }, [TypedArray::Datetime(values)]) => {
            let truncated = datetime::truncate(values, *unit, zone);
            record_datetime_failures(truncated, DatetimeOperation::DateTrunc, row_errors, span)
        }
        (
            DatetimeFunction::DateBin(width),
            [TypedArray::Datetime(values), TypedArray::Datetime(origins)],
        ) => {
            let binned = datetime::bin(values, origins, *width);
            record_datetime_failures(binned, DatetimeOperation::DateBin, row_errors, span)
        }
        (DatetimeFunction::DateAdd { unit, zone }, [amounts, TypedArray::Datetime(values)]) => {
            let Some(amounts) = UnitCounts::from_typed(amounts) else {
                return DatetimeExecution::UnsupportedInputs;
            };
            let added = datetime::add(&amounts, values, *unit, zone);
            record_datetime_failures(added, DatetimeOperation::DateAdd, row_errors, span)
        }
        (
            DatetimeFunction::DateDiff { unit, zone },
            [TypedArray::Datetime(starts), TypedArray::Datetime(ends)],
        ) => {
            let counted = datetime::difference(starts, ends, *unit, zone);
            row_errors.push_failures(counted.failed.lanes(), span, |_| {
                SideErrorReason::DateDiffOverflow
            });
            TypedArray::Int64(counted.column)
        }
        (DatetimeFunction::ToUnix(unit), [TypedArray::Datetime(values)]) => {
            TypedArray::Int64(datetime::to_unix(values, *unit))
        }
        (DatetimeFunction::FromUnix(unit), [counts]) => {
            let Some(counts) = UnitCounts::from_typed(counts) else {
                return DatetimeExecution::UnsupportedInputs;
            };
            let converted = datetime::from_unix(&counts, *unit);
            record_datetime_failures(converted, DatetimeOperation::FromUnix, row_errors, span)
        }
        (DatetimeFunction::FormatDatetime { format, zone }, [TypedArray::Datetime(values)]) => {
            match datetime::format_datetimes(values, format, zone) {
                FormattedColumn::Formatted(column) => TypedArray::Utf8(column),
                FormattedColumn::TooLarge => {
                    return DatetimeExecution::FormattedTooLarge {
                        longest: format.longest_value(zone),
                    };
                }
            }
        }
        (DatetimeFunction::DurationUnits { unit, rounding }, [TypedArray::Duration(values)]) => {
            TypedArray::Int64(datetime::whole_units(values, *unit, *rounding))
        }
        (DatetimeFunction::ToDuration(unit), [counts]) => {
            let Some(counts) = UnitCounts::from_typed(counts) else {
                return DatetimeExecution::UnsupportedInputs;
            };
            let converted = datetime::durations(&counts, *unit);
            record_duration_failures(converted, DurationOperation::ToDuration, row_errors, span)
        }
        (DatetimeFunction::ParseDatetime(parser), [TypedArray::Utf8(texts)]) => {
            let parsed = datetime::parse_datetimes(texts, parser);
            for failed in parsed.failures {
                let error = SideError {
                    reason: failed.failure.into_reason(),
                    span,
                };
                row_errors.push(failed.lane, error);
            }
            TypedArray::Datetime(parsed.column)
        }
        _ => return DatetimeExecution::UnsupportedInputs,
    };
    DatetimeExecution::Computed(output)
}

impl TextFailure {
    /// The row error that reports this failure.
    fn into_reason(self) -> SideErrorReason {
        match self {
            Self::Unreadable(unreadable) => SideErrorReason::UnreadableDatetime(unreadable),
            Self::Unresolved {
                local_time: UnresolvedLocalTime::Skipped,
                zone,
            } => SideErrorReason::SkippedLocalTime { zone },
            Self::Unresolved {
                local_time: UnresolvedLocalTime::Repeated,
                zone,
            } => SideErrorReason::RepeatedLocalTime { zone },
            Self::OutOfRange => {
                SideErrorReason::DatetimeOutOfRange(DatetimeOperation::ParseDatetime)
            }
        }
    }
}

/// Records a row error for every lane of a duration result longer than a DURATION holds.
fn record_duration_failures(
    checked: Checked<DurationNanosecondType>,
    operation: DurationOperation,
    row_errors: &mut RowErrors,
    span: Span,
) -> TypedArray {
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::DurationOutOfRange(operation)
    });
    TypedArray::Duration(checked.column)
}

/// Records a row error for every lane of a datetime result that left the DATETIME range.
fn record_datetime_failures(
    checked: Checked<TimestampNanosecondType>,
    operation: DatetimeOperation,
    row_errors: &mut RowErrors,
    span: Span,
) -> TypedArray {
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::DatetimeOutOfRange(operation)
    });
    TypedArray::Datetime(checked.column)
}

/// The element a list item builtin selects from each row's list.
#[derive(Clone, Copy)]
enum ListItem<'a> {
    First,
    Last,
    /// The element at each row's index, counting from zero.
    Nth(CountOperand<'a>),
}

fn collection_backing_mismatch(data_type: &DataType) -> Report<RuntimeError> {
    Report::new(RuntimeError::CollectionBackingMismatch {
        data_type: data_type.clone(),
    })
}

fn collection_arrow_error(operation: &'static str, source: ArrowError) -> Report<RuntimeError> {
    Report::new(RuntimeError::CollectionArrow { operation, source })
}

fn collection_too_large(operation: &'static str, limit: CollectionLimit) -> Report<RuntimeError> {
    Report::new(RuntimeError::CollectionTooLarge { operation, limit })
}

#[derive(Clone, Copy)]
enum ListConstruction {
    Fixed,
    Variable,
}

impl ListConstruction {
    fn operation(self) -> &'static str {
        match self {
            Self::Fixed => "array",
            Self::Variable => "vec",
        }
    }

    fn empty_vector(
        data_type: &DataType,
        row_count: usize,
    ) -> error_stack::Result<TypedArray, RuntimeError> {
        let DataType::List(field) = data_type else {
            return Err(Report::new(RuntimeError::CollectionExpectedList {
                actual: data_type.clone(),
            }));
        };
        let values = new_empty_array(field.data_type());
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(0, row_count));
        let output = ListArray::try_new(field.clone(), offsets, values, None)
            .map_err(|error| collection_arrow_error("empty VEC construction", error))?;
        Ok(TypedArray::Generic(StdArc::new(output)))
    }

    /// Interleave whole Arrow columns into one child column. A row with any absent element has
    /// an absent container, so a declared non-nullable element never appears in a valid list.
    fn construct(
        self,
        columns: &[TypedArray],
        row_count: usize,
    ) -> error_stack::Result<TypedArray, RuntimeError> {
        let Some(first) = columns.first() else {
            return Err(Report::new(RuntimeError::CollectionMissingArguments {
                operation: self.operation(),
            }));
        };
        let child_type = first.data_type();
        let mut sources = Vec::with_capacity(columns.len());
        for column in columns {
            if column.data_type() != child_type {
                return Err(Report::new(RuntimeError::CollectionTypeMismatch {
                    operation: self.operation(),
                    expected: child_type.clone(),
                    actual: column.data_type(),
                }));
            }
            if column.len() != row_count {
                return Err(Report::new(RuntimeError::CollectionLengthMismatch {
                    operation: self.operation(),
                    expected: row_count,
                    actual: column.len(),
                }));
            }
            sources.push(column.as_array());
        }
        let item_count = row_count.checked_mul(columns.len()).ok_or_else(|| {
            collection_too_large(self.operation(), CollectionLimit::AddressableLength)
        })?;
        if matches!(self, Self::Variable) {
            i32::try_from(item_count).map_err(|_| {
                collection_too_large(self.operation(), CollectionLimit::VectorOffsets)
            })?;
        }
        let mut indices = Vec::with_capacity(item_count);
        let mut validity = Vec::with_capacity(row_count);
        for row in 0..row_count {
            let mut valid = true;
            for (column_index, column) in columns.iter().enumerate() {
                indices.push((column_index, row));
                valid &= !column.as_array().is_null(row);
            }
            validity.push(valid);
        }
        let child = if columns.len() == 1 {
            first.to_array_ref()
        } else {
            interleave(&sources, &indices)
                .map_err(|error| collection_arrow_error("list construction interleave", error))?
        };
        let nulls = validity
            .iter()
            .any(|valid| !valid)
            .then(|| NullBuffer::from(validity));
        let field = StdArc::new(Field::new("item", child_type.clone(), false));
        let output: ArrayRef = match self {
            Self::Fixed => {
                let width = i32::try_from(columns.len()).map_err(|_| {
                    collection_too_large(self.operation(), CollectionLimit::FixedWidth)
                })?;
                StdArc::new(
                    FixedSizeListArray::try_new(field, width, child, nulls)
                        .map_err(|error| collection_arrow_error("ARRAY construction", error))?,
                )
            }
            Self::Variable => {
                // ListArray requires a non-nullable child to have no physical nulls, even when
                // its parent row is null. Replace those hidden slots with a typed empty value.
                let child = without_null_elements(child).map_err(|error| {
                    collection_arrow_error("VEC null-element replacement", error)
                })?;
                let offsets =
                    OffsetBuffer::from_lengths(std::iter::repeat_n(columns.len(), row_count));
                StdArc::new(
                    ListArray::try_new(field, offsets, child, nulls)
                        .map_err(|error| collection_arrow_error("VEC construction", error))?,
                )
            }
        };
        Ok(TypedArray::Generic(output))
    }
}

#[derive(Clone, Copy)]
enum ListColumn<'a> {
    Variable(&'a ListArray),
    Fixed(&'a FixedSizeListArray),
}

impl<'a> ListColumn<'a> {
    fn from_typed(input: &'a TypedArray) -> error_stack::Result<Self, RuntimeError> {
        let TypedArray::Generic(array) = input else {
            return Err(Report::new(RuntimeError::CollectionExpectedList {
                actual: input.data_type(),
            }));
        };
        match array.data_type() {
            DataType::List(_) => match array.as_any().downcast_ref::<ListArray>() {
                Some(array) => Ok(Self::Variable(array)),
                None => Err(collection_backing_mismatch(array.data_type())),
            },
            DataType::FixedSizeList(_, _) => {
                match array.as_any().downcast_ref::<FixedSizeListArray>() {
                    Some(array) => Ok(Self::Fixed(array)),
                    None => Err(collection_backing_mismatch(array.data_type())),
                }
            }
            other => Err(Report::new(RuntimeError::CollectionExpectedList {
                actual: other.clone(),
            })),
        }
    }

    fn len(self) -> usize {
        match self {
            Self::Variable(array) => array.len(),
            Self::Fixed(array) => array.len(),
        }
    }

    fn is_null(self, row: usize) -> bool {
        match self {
            Self::Variable(array) => array.is_null(row),
            Self::Fixed(array) => array.is_null(row),
        }
    }

    fn nulls(self) -> Option<&'a NullBuffer> {
        match self {
            Self::Variable(array) => array.nulls(),
            Self::Fixed(array) => array.nulls(),
        }
    }

    fn values(self) -> &'a ArrayRef {
        match self {
            Self::Variable(array) => array.values(),
            Self::Fixed(array) => array.values(),
        }
    }

    fn element_data_type(self) -> &'a DataType {
        self.values().data_type()
    }

    fn require_element_column(
        self,
        column: &TypedArray,
        operation: &'static str,
    ) -> error_stack::Result<(), RuntimeError> {
        if column.data_type() != *self.element_data_type() {
            return Err(Report::new(RuntimeError::CollectionTypeMismatch {
                operation,
                expected: self.element_data_type().clone(),
                actual: column.data_type(),
            }));
        }
        if column.len() != self.len() {
            return Err(Report::new(RuntimeError::CollectionLengthMismatch {
                operation,
                expected: self.len(),
                actual: column.len(),
            }));
        }
        Ok(())
    }

    fn require_compatible(
        self,
        other: Self,
        operation: &'static str,
    ) -> error_stack::Result<(), RuntimeError> {
        if other.element_data_type() != self.element_data_type() {
            return Err(Report::new(RuntimeError::CollectionTypeMismatch {
                operation,
                expected: self.element_data_type().clone(),
                actual: other.element_data_type().clone(),
            }));
        }
        if other.len() != self.len() {
            return Err(Report::new(RuntimeError::CollectionLengthMismatch {
                operation,
                expected: self.len(),
                actual: other.len(),
            }));
        }
        Ok(())
    }

    fn value_range(self, row: usize) -> Range<usize> {
        match self {
            Self::Variable(array) => {
                let offsets = array.value_offsets();
                let start = usize::try_from(offsets[row])
                    .assured("arrow offset and width buffers are non-negative by construction");
                let next_row = row
                    .checked_add(1)
                    .assured("a row below an Arrow array's length has a following offset");
                let end = usize::try_from(offsets[next_row])
                    .assured("arrow offset and width buffers are non-negative by construction");
                start..end
            }
            Self::Fixed(array) => {
                let width = usize::try_from(array.value_length())
                    .assured("arrow offset and width buffers are non-negative by construction");
                let start = row
                    .checked_mul(width)
                    .assured("a fixed-list row and width fit within its validated child array");
                let end = start
                    .checked_add(width)
                    .assured("a fixed-list row ends within its validated child array");
                start..end
            }
        }
    }

    fn contains_in_range(
        self,
        mut range: Range<usize>,
        needle: ArrayRef,
    ) -> error_stack::Result<bool, RuntimeError> {
        if range.is_empty() || needle.is_null(0) {
            return Ok(false);
        }
        // Membership uses the same IEEE equality as `=` and `IN`: NaN matches nothing and
        // signed zeros compare equal. Arrow's generic float `eq` uses totalOrder instead.
        if let Some(values) = self.values().as_any().downcast_ref::<Float32Array>() {
            let needle = needle
                .as_any()
                .downcast_ref::<Float32Array>()
                .verified("list and needle element types matched at compilation");
            return Ok(
                range.any(|index| !values.is_null(index) && values.value(index) == needle.value(0))
            );
        }
        if let Some(values) = self.values().as_any().downcast_ref::<Float64Array>() {
            let needle = needle
                .as_any()
                .downcast_ref::<Float64Array>()
                .verified("list and needle element types matched at compilation");
            return Ok(
                range.any(|index| !values.is_null(index) && values.value(index) == needle.value(0))
            );
        }
        let segment = self.values().slice(range.start, range.len());
        let scalar = Scalar::new(needle);
        let equal = eq(&segment, &scalar)
            .map_err(|error| collection_arrow_error("list contains comparison", error))?;
        Ok(equal.iter().any(|value| value == Some(true)))
    }

    fn aligned_ranges(
        self,
        right: Self,
        row: usize,
        row_errors: &mut RowErrors,
        span: Span,
    ) -> Option<(Range<usize>, Range<usize>)> {
        if self.is_null(row) || right.is_null(row) {
            return None;
        }
        let left = self.value_range(row);
        let right = right.value_range(row);
        if left.len() != right.len() {
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::VectorLengthMismatch {
                        left: left.len(),
                        right: right.len(),
                    },
                    span,
                },
            );
            return None;
        }
        Some((left, right))
    }
}

fn execute_list_contains(
    input: &TypedArray,
    needle: &TypedArray,
) -> error_stack::Result<BooleanArray, RuntimeError> {
    let list = ListColumn::from_typed(input)?;
    list.require_element_column(needle, "contains")?;
    let mut output = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) || needle.as_array().is_null(row) {
            output.push(None);
            continue;
        }
        let item = needle.as_array().slice(row, 1);
        output.push(Some(list.contains_in_range(list.value_range(row), item)?));
    }
    Ok(BooleanArray::from(output))
}

fn execute_list_overlap(
    left: &TypedArray,
    right: &TypedArray,
) -> error_stack::Result<BooleanArray, RuntimeError> {
    let left = ListColumn::from_typed(left)?;
    let right = ListColumn::from_typed(right)?;
    left.require_compatible(right, "overlap")?;
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) {
            output.push(None);
            continue;
        }
        let left_range = left.value_range(row);
        let right_range = right.value_range(row);
        let mut found = false;
        for index in left_range {
            if left.values().is_null(index) {
                continue;
            }
            let item = left.values().slice(index, 1);
            if right.contains_in_range(right_range.clone(), item)? {
                found = true;
                break;
            }
        }
        output.push(Some(found));
    }
    Ok(BooleanArray::from(output))
}

fn execute_list_range(
    input: &TypedArray,
    start: CountOperand<'_>,
    length: CountOperand<'_>,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let list = ListColumn::from_typed(input)?;
    let mut selected = Vec::new();
    let offset_count = list
        .len()
        .checked_add(1)
        .assured("an Arrow array's length is below the allocator's isize limit");
    let mut offsets = Vec::with_capacity(offset_count);
    let mut validity = Vec::with_capacity(list.len());
    offsets.push(0_i32);
    let mut identity = true;
    for row in 0..list.len() {
        let range = list.value_range(row);
        let bounds = match (start.value(row), length.value(row)) {
            (Some(start), Some(length)) if !list.is_null(row) => {
                let start = match start {
                    SignedCount::NonNegative(value) => value.min(range.len()),
                    SignedCount::Negative(_) => 0,
                };
                let length = match length {
                    SignedCount::NonNegative(value) => value,
                    SignedCount::Negative(_) => 0,
                };
                let remaining = range.len() - start;
                let end = start
                    .checked_add(length.min(remaining))
                    .assured("the range end is bounded by the list row's length");
                Some((start, end))
            }
            _ => None,
        };
        let Some((begin, end)) = bounds else {
            validity.push(false);
            identity = false;
            offsets.push(*offsets.last().verified("range offsets start at zero"));
            continue;
        };
        validity.push(true);
        identity &= begin == 0 && end == range.len();
        let first = range
            .start
            .checked_add(begin)
            .assured("the range start is bounded by the child range");
        let last = range
            .start
            .checked_add(end)
            .assured("the range end is bounded by the child range");
        for index in first..last {
            selected.push(u64::try_from(index).assured("an Arrow child index fits a u64"));
        }
        let next = i32::try_from(selected.len())
            .map_err(|_| collection_too_large("list_range", CollectionLimit::VectorOffsets))?;
        offsets.push(next);
    }
    if identity && let ListColumn::Variable(_) = list {
        return Ok(input.clone());
    }
    let indices = UInt64Array::from_iter_values(selected);
    let child = take(list.values().as_ref(), &indices, None)
        .map_err(|error| collection_arrow_error("list range take", error))?;
    let field = StdArc::new(Field::new("item", list.element_data_type().clone(), false));
    let nulls = validity
        .iter()
        .any(|valid| !valid)
        .then(|| NullBuffer::from(validity));
    let result = ListArray::try_new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        child,
        nulls,
    )
    .map_err(|error| collection_arrow_error("list range construction", error))?;
    Ok(TypedArray::Generic(StdArc::new(result)))
}

fn execute_list_concat(inputs: &[TypedArray]) -> error_stack::Result<TypedArray, RuntimeError> {
    if let [input] = inputs {
        return Ok(input.clone());
    }
    let mut lists = Vec::with_capacity(inputs.len());
    for input in inputs {
        lists.push(ListColumn::from_typed(input)?);
    }
    let first = *lists.first().ok_or_else(|| {
        Report::new(RuntimeError::CollectionMissingArguments {
            operation: "concat",
        })
    })?;
    let mut fixed_width = Some(0_i32);
    for list in &lists {
        first.require_compatible(*list, "concat")?;
        fixed_width = match (fixed_width, list) {
            (Some(total), ListColumn::Fixed(array)) => Some(
                total
                    .checked_add(array.value_length())
                    .ok_or_else(|| collection_too_large("concat", CollectionLimit::FixedWidth))?,
            ),
            _ => None,
        };
    }
    let children = lists
        .iter()
        .map(|list| list.values().as_ref())
        .collect::<Vec<_>>();
    let mut selected = Vec::new();
    let offset_count = first
        .len()
        .checked_add(1)
        .assured("an Arrow array's length is below the allocator's isize limit");
    let mut offsets = Vec::with_capacity(offset_count);
    let mut validity = Vec::with_capacity(first.len());
    offsets.push(0_i32);
    for row in 0..first.len() {
        let valid = lists.iter().all(|list| !list.is_null(row));
        validity.push(valid);
        for (child_index, list) in lists.iter().enumerate() {
            for index in list.value_range(row) {
                selected.push((child_index, index));
            }
        }
        offsets.push(
            i32::try_from(selected.len())
                .map_err(|_| collection_too_large("concat", CollectionLimit::VectorOffsets))?,
        );
    }
    let child = interleave(&children, &selected)
        .map_err(|error| collection_arrow_error("list concat interleave", error))?;
    let field = StdArc::new(Field::new("item", first.element_data_type().clone(), false));
    let nulls = validity
        .iter()
        .any(|valid| !valid)
        .then(|| NullBuffer::from(validity));
    let output: ArrayRef = match fixed_width {
        Some(width) => StdArc::new(
            FixedSizeListArray::try_new(field, width, child, nulls)
                .map_err(|error| collection_arrow_error("ARRAY concat", error))?,
        ),
        None => StdArc::new(
            ListArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                child,
                nulls,
            )
            .map_err(|error| collection_arrow_error("VEC concat", error))?,
        ),
    };
    Ok(TypedArray::Generic(output))
}

#[derive(Clone, Copy)]
enum ListExtremum {
    Min,
    Max,
}

impl ListExtremum {
    fn compare(
        self,
        candidate: &dyn Datum,
        previous: &dyn Datum,
    ) -> Result<BooleanArray, ArrowError> {
        match self {
            Self::Min => lt(candidate, previous),
            Self::Max => gt(candidate, previous),
        }
    }

    /// Fold a fixed-width child column lane by lane, comparing whole Arrow columns at once.
    /// Nullable child items retain the segmented path below so the null-skipping rule is exact.
    fn execute_fixed(
        self,
        list: &FixedSizeListArray,
    ) -> error_stack::Result<TypedArray, RuntimeError> {
        let width = usize::try_from(list.value_length())
            .assured("Arrow fixed-list widths are non-negative by construction");
        let values = list.values();
        let mut best_indices = UInt64Array::from_iter_values((0..list.len()).map(|row| {
            let index = row
                .checked_mul(width)
                .assured("each fixed-list row begins inside its validated child array");
            u64::try_from(index).assured("an Arrow child index fits u64")
        }));
        for lane in 1..width {
            let candidate_indices = UInt64Array::from_iter_values((0..list.len()).map(|row| {
                let start = row
                    .checked_mul(width)
                    .assured("each fixed-list row begins inside its validated child array");
                let index = start
                    .checked_add(lane)
                    .assured("a lane below the fixed width lies inside its child row");
                u64::try_from(index).assured("an Arrow child index fits u64")
            }));
            let candidate = take(values.as_ref(), &candidate_indices, None)
                .map_err(|error| collection_arrow_error("fixed extremum lane take", error))?;
            let previous = take(values.as_ref(), &best_indices, None)
                .map_err(|error| collection_arrow_error("fixed extremum best take", error))?;
            let comparison = self
                .compare(&candidate, &previous)
                .map_err(|error| collection_arrow_error("fixed extremum comparison", error))?;
            let selected = zip(&comparison, &candidate_indices, &best_indices)
                .map_err(|error| collection_arrow_error("fixed extremum selection", error))?;
            best_indices = selected
                .as_any()
                .downcast_ref::<UInt64Array>()
                .verified("zipping two U64 index arrays produces a U64 index array")
                .clone();
        }
        let best_indices = UInt64Array::new(best_indices.values().clone(), list.nulls().cloned());
        let output = take(values.as_ref(), &best_indices, None)
            .map_err(|error| collection_arrow_error("fixed extremum output take", error))?;
        array_ref_to_typed_array(output)
    }
}

fn execute_list_extremum(
    input: &TypedArray,
    operation: ListExtremum,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let list = ListColumn::from_typed(input)?;
    if let ListColumn::Fixed(array) = list
        && array.value_length() > 0
        && array.values().null_count() == 0
    {
        return operation.execute_fixed(array);
    }
    let mut indices = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            indices.push(None);
            continue;
        }
        let mut best = None;
        for index in list.value_range(row) {
            if list.values().is_null(index) {
                continue;
            }
            if let Some(current) = best {
                let candidate = list.values().slice(index, 1);
                let previous = list.values().slice(current, 1);
                let comparison = operation
                    .compare(&candidate, &previous)
                    .map_err(|error| collection_arrow_error("list extremum comparison", error))?;
                if comparison.value(0) {
                    best = Some(index);
                }
            } else {
                best = Some(index);
            }
        }
        indices
            .push(best.map(|index| u64::try_from(index).assured("an Arrow child index fits u64")));
    }
    let indices = UInt64Array::from(indices);
    let output = take(
        list.values().as_ref(),
        &indices,
        Some(TakeOptions { check_bounds: true }),
    )
    .map_err(|error| collection_arrow_error("list extremum take", error))?;
    array_ref_to_typed_array(output)
}

fn execute_list_mean_numeric<T>(
    list: ListColumn<'_>,
    to_f64: impl Fn(T::Native) -> f64,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<Float64Array, RuntimeError>
where
    T: ArrowNumericType,
{
    let values = list
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(list.element_data_type()))?;
    let mut output = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            output.push(None);
            continue;
        }
        let mut total = 0.0_f64;
        let mut count = 0_usize;
        for index in list.value_range(row) {
            if values.is_null(index) {
                continue;
            }
            total += to_f64(values.value(index));
            count = count
                .checked_add(1)
                .assured("the count cannot exceed the in-memory Arrow child length");
        }
        if count == 0 {
            output.push(None);
            continue;
        }
        let mean = total / count.approx_into::<f64>();
        if mean.is_finite() {
            output.push(Some(mean));
        } else {
            output.push(None);
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::NonFiniteResult(FloatOperation::Mean),
                    span,
                },
            );
        }
    }
    Ok(Float64Array::from(output))
}

/// `mean` of each list in `result`, the `DECIMAL`, `F32` or `F64` its call chose: exact total
/// divided by count with digits past the target scale cut toward zero for a `DECIMAL` result, or
/// the closest `F64`/`F32` for a floating-point result. An overflow or non-finite result fails its
/// row.
fn execute_list_mean(
    input: &TypedArray,
    result: &DataType,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    if let Some(target) = DecimalType::of_arrow(result) {
        let list = ListColumn::from_typed(input)?;
        return match list.element_data_type() {
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
                list_decimal::decimal_list_mean_into_decimal(list, target, row_errors, span)
            }
            DataType::UInt8 => list_decimal::integer_list_mean_into_decimal::<UInt8Type>(
                list, target, row_errors, span,
            ),
            DataType::Int8 => list_decimal::integer_list_mean_into_decimal::<Int8Type>(
                list, target, row_errors, span,
            ),
            DataType::UInt16 => list_decimal::integer_list_mean_into_decimal::<UInt16Type>(
                list, target, row_errors, span,
            ),
            DataType::Int16 => list_decimal::integer_list_mean_into_decimal::<Int16Type>(
                list, target, row_errors, span,
            ),
            DataType::UInt32 => list_decimal::integer_list_mean_into_decimal::<UInt32Type>(
                list, target, row_errors, span,
            ),
            DataType::Int32 => list_decimal::integer_list_mean_into_decimal::<Int32Type>(
                list, target, row_errors, span,
            ),
            DataType::UInt64 => list_decimal::integer_list_mean_into_decimal::<UInt64Type>(
                list, target, row_errors, span,
            ),
            DataType::Int64 => list_decimal::integer_list_mean_into_decimal::<Int64Type>(
                list, target, row_errors, span,
            ),
            other => Err(Report::new(RuntimeError::CollectionResultType {
                operation: "mean",
                element: other.clone(),
                result: result.clone(),
            })),
        };
    }
    let means = execute_list_mean_f64(input, row_errors, span)?;
    match result {
        DataType::Float64 => Ok(TypedArray::Float64(means)),
        DataType::Float32 => {
            let mut narrowed = PrimitiveBuilder::<Float32Type>::with_capacity(means.len());
            for row in 0..means.len() {
                if means.is_null(row) {
                    narrowed.append_null();
                    continue;
                }
                let mean: f32 = means.value(row).approx_into();
                if mean.is_finite() {
                    narrowed.append_value(mean);
                } else {
                    narrowed.append_null();
                    row_errors.push(
                        row,
                        SideError {
                            reason: SideErrorReason::NonFiniteResult(FloatOperation::Mean),
                            span,
                        },
                    );
                }
            }
            Ok(TypedArray::Float32(narrowed.finish()))
        }
        other => Err(Report::new(RuntimeError::CollectionResultType {
            operation: "mean",
            element: ListColumn::from_typed(input)?.element_data_type().clone(),
            result: other.clone(),
        })),
    }
}

/// The `F64` mean of each list: its elements summed in `F64` and divided by their count.
fn execute_list_mean_f64(
    input: &TypedArray,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<Float64Array, RuntimeError> {
    let list = ListColumn::from_typed(input)?;
    let output = match list.element_data_type() {
        DataType::UInt8 => {
            execute_list_mean_numeric::<UInt8Type>(list, f64::from, row_errors, span)
        }
        DataType::Int8 => execute_list_mean_numeric::<Int8Type>(list, f64::from, row_errors, span),
        DataType::UInt16 => {
            execute_list_mean_numeric::<UInt16Type>(list, f64::from, row_errors, span)
        }
        DataType::Int16 => {
            execute_list_mean_numeric::<Int16Type>(list, f64::from, row_errors, span)
        }
        DataType::UInt32 => {
            execute_list_mean_numeric::<UInt32Type>(list, f64::from, row_errors, span)
        }
        DataType::Int32 => {
            execute_list_mean_numeric::<Int32Type>(list, f64::from, row_errors, span)
        }
        DataType::UInt64 => execute_list_mean_numeric::<UInt64Type>(
            list,
            |value| value.approx_into(),
            row_errors,
            span,
        ),
        DataType::Int64 => execute_list_mean_numeric::<Int64Type>(
            list,
            |value| value.approx_into(),
            row_errors,
            span,
        ),
        DataType::Float32 => {
            execute_list_mean_numeric::<Float32Type>(list, f64::from, row_errors, span)
        }
        DataType::Float64 => {
            execute_list_mean_numeric::<Float64Type>(list, |value| value, row_errors, span)
        }
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            list_decimal::decimal_list_mean_f64(list, row_errors, span)
        }
        other => Err(Report::new(RuntimeError::CollectionNonNumericElement {
            operation: "mean",
            actual: other.clone(),
        })),
    }?;
    Ok(output)
}

fn execute_list_dot_integer<T>(
    left: ListColumn<'_>,
    right: ListColumn<'_>,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<PrimitiveArray<T>, RuntimeError>
where
    T: ArrowNumericType,
    T::Native: CheckedInteger,
{
    let left_values = left
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(left.element_data_type()))?;
    let right_values = right
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(right.element_data_type()))?;
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        let Some((left_range, right_range)) = left.aligned_ranges(right, row, row_errors, span)
        else {
            output.push(None);
            continue;
        };
        let mut total = T::Native::default();
        let mut invalid = false;
        for (left_index, right_index) in left_range.zip(right_range) {
            if left_values.is_null(left_index) || right_values.is_null(right_index) {
                invalid = true;
                break;
            }
            let (product, product_failed) = left_values
                .value(left_index)
                .lane_product(right_values.value(right_index));
            let (next, sum_failed) = total.lane_sum(product);
            if product_failed || sum_failed {
                row_errors.push(
                    row,
                    SideError {
                        reason: SideErrorReason::IntegerOverflow(IntegerOperation::Dot),
                        span,
                    },
                );
                invalid = true;
                break;
            }
            total = next;
        }
        output.push((!invalid).then_some(total));
    }
    Ok(PrimitiveArray::<T>::from_iter(output))
}

fn execute_list_dot_float<T>(
    left: ListColumn<'_>,
    right: ListColumn<'_>,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<PrimitiveArray<T>, RuntimeError>
where
    T: ArrowNumericType,
    T::Native: CheckedFloat,
{
    if let (ListColumn::Fixed(left_array), ListColumn::Fixed(right_array)) = (left, right)
        && left_array.value_length() == right_array.value_length()
    {
        return execute_fixed_dot_float::<T>(left_array, right_array, row_errors, span);
    }
    let left_values = left
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(left.element_data_type()))?;
    let right_values = right
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(right.element_data_type()))?;
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        let Some((left_range, right_range)) = left.aligned_ranges(right, row, row_errors, span)
        else {
            output.push(None);
            continue;
        };
        let mut total = T::Native::default();
        let mut invalid = false;
        for (left_index, right_index) in left_range.zip(right_range) {
            if left_values.is_null(left_index) || right_values.is_null(right_index) {
                invalid = true;
                break;
            }
            total = total + left_values.value(left_index) * right_values.value(right_index);
            if total.finite_lane().1 {
                row_errors.push(
                    row,
                    SideError {
                        reason: SideErrorReason::NonFiniteResult(FloatOperation::Dot),
                        span,
                    },
                );
                invalid = true;
                break;
            }
        }
        output.push((!invalid).then_some(total));
    }
    Ok(PrimitiveArray::<T>::from_iter(output))
}

/// Arrow multiplies every fixed-width child lane in one kernel. The row fold keeps the VM's
/// ordered accumulation and non-finite side-error contract, which a whole-column sum would lose.
fn execute_fixed_dot_float<T>(
    left: &FixedSizeListArray,
    right: &FixedSizeListArray,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<PrimitiveArray<T>, RuntimeError>
where
    T: ArrowNumericType,
    T::Native: CheckedFloat,
{
    let products = arrow_mul(left.values(), right.values())
        .map_err(|error| collection_arrow_error("fixed dot child multiplication", error))?;
    let products = products
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .verified("multiplying matching numeric Arrow children keeps their element type");
    let width = usize::try_from(left.value_length())
        .assured("Arrow fixed-list widths are non-negative by construction");
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) {
            output.push(None);
            continue;
        }
        let first = row
            .checked_mul(width)
            .assured("a fixed-list row begins inside its validated child array");
        let end = first
            .checked_add(width)
            .assured("a fixed-list row ends inside its validated child array");
        let mut total = T::Native::default();
        let mut invalid = false;
        for index in first..end {
            if products.is_null(index) {
                invalid = true;
                break;
            }
            total = total + products.value(index);
            if total.finite_lane().1 {
                row_errors.push(
                    row,
                    SideError {
                        reason: SideErrorReason::NonFiniteResult(FloatOperation::Dot),
                        span,
                    },
                );
                invalid = true;
                break;
            }
        }
        output.push((!invalid).then_some(total));
    }
    Ok(PrimitiveArray::<T>::from_iter(output))
}

fn execute_list_dot(
    left: &TypedArray,
    right: &TypedArray,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let left = ListColumn::from_typed(left)?;
    let right = ListColumn::from_typed(right)?;
    if list_decimal::is_decimal(left.element_data_type())
        && list_decimal::is_decimal(right.element_data_type())
    {
        return list_decimal::list_dot(left, right, row_errors, span);
    }
    left.require_compatible(right, "dot")?;
    match left.element_data_type() {
        DataType::UInt8 => execute_list_dot_integer::<UInt8Type>(left, right, row_errors, span)
            .map(TypedArray::UInt8),
        DataType::Int8 => execute_list_dot_integer::<Int8Type>(left, right, row_errors, span)
            .map(TypedArray::Int8),
        DataType::UInt16 => execute_list_dot_integer::<UInt16Type>(left, right, row_errors, span)
            .map(TypedArray::UInt16),
        DataType::Int16 => execute_list_dot_integer::<Int16Type>(left, right, row_errors, span)
            .map(TypedArray::Int16),
        DataType::UInt32 => execute_list_dot_integer::<UInt32Type>(left, right, row_errors, span)
            .map(TypedArray::UInt32),
        DataType::Int32 => execute_list_dot_integer::<Int32Type>(left, right, row_errors, span)
            .map(TypedArray::Int32),
        DataType::UInt64 => execute_list_dot_integer::<UInt64Type>(left, right, row_errors, span)
            .map(TypedArray::UInt64),
        DataType::Int64 => execute_list_dot_integer::<Int64Type>(left, right, row_errors, span)
            .map(TypedArray::Int64),
        DataType::Float32 => execute_list_dot_float::<Float32Type>(left, right, row_errors, span)
            .map(TypedArray::Float32),
        DataType::Float64 => execute_list_dot_float::<Float64Type>(left, right, row_errors, span)
            .map(TypedArray::Float64),
        other => Err(Report::new(RuntimeError::CollectionNonNumericElement {
            operation: "dot",
            actual: other.clone(),
        })),
    }
}

fn execute_list_distance_numeric<T>(
    left: ListColumn<'_>,
    right: ListColumn<'_>,
    to_f64: impl Fn(T::Native) -> f64,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<Float64Array, RuntimeError>
where
    T: ArrowNumericType,
{
    let left_values = left
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(left.element_data_type()))?;
    let right_values = right
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(right.element_data_type()))?;
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        let Some((left_range, right_range)) = left.aligned_ranges(right, row, row_errors, span)
        else {
            output.push(None);
            continue;
        };
        let mut squared = 0.0_f64;
        let mut invalid = false;
        for (left_index, right_index) in left_range.zip(right_range) {
            if left_values.is_null(left_index) || right_values.is_null(right_index) {
                invalid = true;
                break;
            }
            let difference =
                to_f64(left_values.value(left_index)) - to_f64(right_values.value(right_index));
            squared += difference * difference;
            if !squared.is_finite() {
                row_errors.push(
                    row,
                    SideError {
                        reason: SideErrorReason::NonFiniteResult(FloatOperation::Distance),
                        span,
                    },
                );
                invalid = true;
                break;
            }
        }
        output.push((!invalid).then_some(squared.sqrt()));
    }
    Ok(Float64Array::from(output))
}

fn execute_list_distance(
    left: &TypedArray,
    right: &TypedArray,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let left = ListColumn::from_typed(left)?;
    let right = ListColumn::from_typed(right)?;
    if list_decimal::is_decimal(left.element_data_type())
        && list_decimal::is_decimal(right.element_data_type())
    {
        return list_decimal::list_distance(left, right, row_errors, span);
    }
    left.require_compatible(right, "distance")?;
    let output = match left.element_data_type() {
        DataType::UInt8 => {
            execute_list_distance_numeric::<UInt8Type>(left, right, f64::from, row_errors, span)
        }
        DataType::Int8 => {
            execute_list_distance_numeric::<Int8Type>(left, right, f64::from, row_errors, span)
        }
        DataType::UInt16 => {
            execute_list_distance_numeric::<UInt16Type>(left, right, f64::from, row_errors, span)
        }
        DataType::Int16 => {
            execute_list_distance_numeric::<Int16Type>(left, right, f64::from, row_errors, span)
        }
        DataType::UInt32 => {
            execute_list_distance_numeric::<UInt32Type>(left, right, f64::from, row_errors, span)
        }
        DataType::Int32 => {
            execute_list_distance_numeric::<Int32Type>(left, right, f64::from, row_errors, span)
        }
        DataType::UInt64 => execute_list_distance_numeric::<UInt64Type>(
            left,
            right,
            |value| value.approx_into(),
            row_errors,
            span,
        ),
        DataType::Int64 => execute_list_distance_numeric::<Int64Type>(
            left,
            right,
            |value| value.approx_into(),
            row_errors,
            span,
        ),
        DataType::Float32 => {
            execute_list_distance_numeric::<Float32Type>(left, right, f64::from, row_errors, span)
        }
        DataType::Float64 => execute_list_distance_numeric::<Float64Type>(
            left,
            right,
            |value| value,
            row_errors,
            span,
        ),
        other => Err(Report::new(RuntimeError::CollectionNonNumericElement {
            operation: "distance",
            actual: other.clone(),
        })),
    }?;
    Ok(TypedArray::Float64(output))
}

fn execute_list_count(input: &TypedArray) -> error_stack::Result<Int64Array, RuntimeError> {
    let list = ListColumn::from_typed(input)?;
    let lengths = (0..list.len())
        .map(|row| {
            i64::try_from(list.value_range(row).len())
                .assured("an Arrow list range cannot exceed the allocator's isize limit")
        })
        .collect::<Vec<_>>();
    Ok(Int64Array::new(lengths.into(), list.nulls().cloned()))
}

/// Sums each row's list with the checks `+` applies to the same operands. An integer sum that
/// overflows reports an overflow and a float sum that is not finite reports an invalid argument,
/// and either failure nulls that row's sum. Null elements are skipped, and an empty list or one
/// whose elements are all null has no sum.
fn execute_list_sum_for_primitive<T>(
    list: ListColumn<'_>,
    is_finite: fn(T::Native) -> bool,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<PrimitiveArray<T>, RuntimeError>
where
    T: ArrowNumericType,
{
    let values = list
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            Report::new(RuntimeError::InvalidBatch {
                message: format!("list values are not backed by {:?}", T::DATA_TYPE),
            })
        })?;
    let mut builder = PrimitiveBuilder::<T>::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            builder.append_null();
            continue;
        }
        let range = list.value_range(row);
        let elements = values.slice(range.start, range.len());
        match arrow_sum_checked(&elements) {
            Ok(Some(total)) => {
                if is_finite(total) {
                    builder.append_value(total);
                } else {
                    builder.append_null();
                    row_errors.push(
                        row,
                        SideError {
                            reason: SideErrorReason::NonFiniteResult(FloatOperation::Sum),
                            span,
                        },
                    );
                }
            }
            Ok(None) => builder.append_null(),
            Err(ArrowError::ArithmeticOverflow(_)) => {
                builder.append_null();
                row_errors.push(
                    row,
                    SideError {
                        reason: SideErrorReason::IntegerOverflow(IntegerOperation::Sum),
                        span,
                    },
                );
            }
            Err(error) => return Err(arrow_kernel_error("list sum kernel failed", error)),
        }
    }
    Ok(builder.finish())
}

/// `sum` of each list in `result`, the type its call chose. Integers are added up exactly and the
/// total is checked against `result`, so only a total that does not fit fails its row. A
/// floating-point sum in its own type adds in that type, and one in the other floating-point type
/// adds in `F64` and is rounded to the closest `result`; a sum not finite in `result` fails its row.
fn execute_list_sum(
    input: &TypedArray,
    result: &DataType,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let list = ListColumn::from_typed(input)?;
    match (list.element_data_type(), result) {
        (DataType::UInt8, _) => {
            execute_integer_list_sum::<UInt8Type>(list, result, row_errors, span)
        }
        (DataType::Int8, _) => execute_integer_list_sum::<Int8Type>(list, result, row_errors, span),
        (DataType::UInt16, _) => {
            execute_integer_list_sum::<UInt16Type>(list, result, row_errors, span)
        }
        (DataType::Int16, _) => {
            execute_integer_list_sum::<Int16Type>(list, result, row_errors, span)
        }
        (DataType::UInt32, _) => {
            execute_integer_list_sum::<UInt32Type>(list, result, row_errors, span)
        }
        (DataType::Int32, _) => {
            execute_integer_list_sum::<Int32Type>(list, result, row_errors, span)
        }
        (DataType::UInt64, _) => {
            execute_integer_list_sum::<UInt64Type>(list, result, row_errors, span)
        }
        (DataType::Int64, _) => {
            execute_integer_list_sum::<Int64Type>(list, result, row_errors, span)
        }
        (DataType::Float32, DataType::Float32) => {
            execute_list_sum_for_primitive::<Float32Type>(list, f32::is_finite, row_errors, span)
                .map(TypedArray::Float32)
        }
        (DataType::Float64, DataType::Float64) => {
            execute_list_sum_for_primitive::<Float64Type>(list, f64::is_finite, row_errors, span)
                .map(TypedArray::Float64)
        }
        (DataType::Float32, DataType::Float64) => {
            let sums = list_float_sums::<Float32Type>(list, f64::from)?;
            Ok(TypedArray::Float64(float_sums_in_f64(
                &sums, row_errors, span,
            )))
        }
        (DataType::Float64, DataType::Float32) => {
            let sums = list_float_sums::<Float64Type>(list, |value| value)?;
            Ok(TypedArray::Float32(float_sums_in_f32(
                &sums, row_errors, span,
            )))
        }
        (DataType::Float32 | DataType::Float64, other) => {
            Err(Report::new(RuntimeError::CollectionResultType {
                operation: "sum",
                element: list.element_data_type().clone(),
                result: other.clone(),
            }))
        }
        (DataType::Decimal128(_, _) | DataType::Decimal256(_, _), _) => {
            list_decimal::list_sum(list, result, row_errors, span)
        }
        (other, _) => Err(Report::new(RuntimeError::InvalidBatch {
            message: format!("sum requires numeric ARRAY or VEC elements, found {other:?}"),
        })),
    }
}

/// The exact sum of each list's integer elements in `result`, the integer type the call chose.
fn execute_integer_list_sum<T>(
    list: ListColumn<'_>,
    result: &DataType,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i128>,
{
    let values = list
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(list.element_data_type()))?;
    let sums = IntegerListSums { list, values, span };
    let output = match result {
        DataType::UInt8 => TypedArray::UInt8(sums.in_type(row_errors)),
        DataType::Int8 => TypedArray::Int8(sums.in_type(row_errors)),
        DataType::UInt16 => TypedArray::UInt16(sums.in_type(row_errors)),
        DataType::Int16 => TypedArray::Int16(sums.in_type(row_errors)),
        DataType::UInt32 => TypedArray::UInt32(sums.in_type(row_errors)),
        DataType::Int32 => TypedArray::Int32(sums.in_type(row_errors)),
        DataType::UInt64 => TypedArray::UInt64(sums.in_type(row_errors)),
        DataType::Int64 => TypedArray::Int64(sums.in_type(row_errors)),
        other => {
            return Err(Report::new(RuntimeError::CollectionResultType {
                operation: "sum",
                element: list.element_data_type().clone(),
                result: other.clone(),
            }));
        }
    };
    Ok(output)
}

/// The lists of one integer column, whose exact sums are written in the type a call chose.
struct IntegerListSums<'a, T: ArrowPrimitiveType> {
    list: ListColumn<'a>,
    values: &'a PrimitiveArray<T>,
    span: Span,
}

impl<T> IntegerListSums<'_, T>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i128>,
{
    /// Each list's exact sum in the integer type `R`: null for a null list or one without a
    /// present element, and null with an integer sum overflow on its row for a sum that does not
    /// fit `R`.
    fn in_type<R>(&self, row_errors: &mut RowErrors) -> PrimitiveArray<R>
    where
        R: ArrowPrimitiveType,
        R::Native: TryFrom<i128>,
    {
        let mut builder = PrimitiveBuilder::<R>::with_capacity(self.list.len());
        for row in 0..self.list.len() {
            if self.list.is_null(row) {
                builder.append_null();
                continue;
            }
            let Some(sum) = self.exact_sum(self.list.value_range(row)) else {
                builder.append_null();
                continue;
            };
            match R::Native::try_from(sum) {
                Ok(total) => builder.append_value(total),
                Err(_) => {
                    builder.append_null();
                    row_errors.push(
                        row,
                        SideError {
                            reason: SideErrorReason::IntegerOverflow(IntegerOperation::Sum),
                            span: self.span,
                        },
                    );
                }
            }
        }
        builder.finish()
    }

    /// The exact sum of the present values at `elements`, or `None` when none is present.
    fn exact_sum(&self, elements: Range<usize>) -> Option<i128> {
        const BOUND: &str = "a list holds fewer than 2^63 elements, so a sum of 64-bit integers \
                             stays within an i128";
        let mut total = 0_i128;
        let mut present = false;
        match self.values.nulls() {
            None => {
                for value in &self.values.values()[elements] {
                    total = total.checked_add((*value).into()).assured(BOUND);
                    present = true;
                }
            }
            Some(nulls) => {
                for index in elements {
                    if nulls.is_null(index) {
                        continue;
                    }
                    let value: i128 = self.values.value(index).into();
                    total = total.checked_add(value).assured(BOUND);
                    present = true;
                }
            }
        }
        present.then_some(total)
    }
}

/// The `F64` sum of each list's present floating-point elements, each read exactly as an `F64`:
/// `None` for a null list or one without a present element.
fn list_float_sums<T>(
    list: ListColumn<'_>,
    widen: impl Fn(T::Native) -> f64,
) -> error_stack::Result<Vec<Option<f64>>, RuntimeError>
where
    T: ArrowPrimitiveType,
{
    let values = list
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(list.element_data_type()))?;
    let mut sums = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            sums.push(None);
            continue;
        }
        let mut total = 0.0_f64;
        let mut present = false;
        for index in list.value_range(row) {
            if values.is_null(index) {
                continue;
            }
            total += widen(values.value(index));
            present = true;
        }
        sums.push(present.then_some(total));
    }
    Ok(sums)
}

/// Each `F64` sum as an `F64` result; one that is not finite fails its row and yields null.
fn float_sums_in_f64(sums: &[Option<f64>], row_errors: &mut RowErrors, span: Span) -> Float64Array {
    let mut builder = PrimitiveBuilder::<Float64Type>::with_capacity(sums.len());
    for (row, sum) in sums.iter().enumerate() {
        match sum {
            Some(total) if total.is_finite() => builder.append_value(*total),
            Some(_) => {
                builder.append_null();
                row_errors.push(row, non_finite_sum(span));
            }
            None => builder.append_null(),
        }
    }
    builder.finish()
}

/// Each `F64` sum rounded to the closest `F32` result; one that is not finite in `F32` fails its
/// row and yields null.
fn float_sums_in_f32(sums: &[Option<f64>], row_errors: &mut RowErrors, span: Span) -> Float32Array {
    let mut builder = PrimitiveBuilder::<Float32Type>::with_capacity(sums.len());
    for (row, sum) in sums.iter().enumerate() {
        let Some(sum) = *sum else {
            builder.append_null();
            continue;
        };
        let total: f32 = sum.approx_into();
        if sum.is_finite() && total.is_finite() {
            builder.append_value(total);
        } else {
            builder.append_null();
            row_errors.push(row, non_finite_sum(span));
        }
    }
    builder.finish()
}

/// The error of a row whose floating-point sum is not finite in its result type.
const fn non_finite_sum(span: Span) -> SideError {
    SideError {
        reason: SideErrorReason::NonFiniteResult(FloatOperation::Sum),
        span,
    }
}

fn execute_list_item(
    input: &TypedArray,
    item: ListItem<'_>,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let list = ListColumn::from_typed(input)?;
    match list.element_data_type() {
        DataType::UInt8
        | DataType::Int8
        | DataType::UInt16
        | DataType::Int16
        | DataType::UInt32
        | DataType::Int32
        | DataType::UInt64
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Boolean
        | DataType::Utf8
        | DataType::Duration(arrow_schema::TimeUnit::Nanosecond)
        | DataType::List(_)
        | DataType::FixedSizeList(_, _) => {}
        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some(tz))
            if tz.as_ref() == "+00:00" || tz.as_ref() == "UTC" => {}
        element @ (DataType::Decimal128(_, _) | DataType::Decimal256(_, _))
            if nervix_models::DecimalType::of_arrow(element).is_some() => {}
        other => {
            return Err(Report::new(RuntimeError::InvalidBatch {
                message: format!("list item function does not support element type {other:?}"),
            }));
        }
    }

    let indices = UInt64Array::from_iter((0..list.len()).map(|row| {
        if list.is_null(row) {
            return None;
        }
        let range = list.value_range(row);
        let relative = match item {
            ListItem::First => (!range.is_empty()).then_some(0),
            ListItem::Last => range.len().checked_sub(1),
            ListItem::Nth(index) => match index.value(row) {
                Some(SignedCount::NonNegative(index)) => (index < range.len()).then_some(index),
                // A null index selects nothing, and a negative one lies before the first element.
                Some(SignedCount::Negative(_)) | None => None,
            },
        }?;
        Some((range.start + relative).arch_into())
    }));
    let output = take(
        list.values().as_ref(),
        &indices,
        Some(TakeOptions { check_bounds: true }),
    )
    .map_err(|error| arrow_kernel_error("list item take kernel failed", error))?;
    array_ref_to_typed_array(output)
}

/// A string builder sized for an output shaped like `input`, so appending rows does not
/// repeatedly grow and copy the offset and value buffers.
fn string_builder_like(input: &StringArray) -> StringBuilder {
    let offsets = input.value_offsets();
    let value_bytes = usize::try_from(offsets[input.len()] - offsets[0]).assured(
        "arrow offset buffers are non-decreasing, so the span between two of them is non-negative",
    );
    StringBuilder::with_capacity(input.len(), value_bytes)
}

/// Columnar execution of the case mapping `CaseMapping::apply` defines for one value.
impl CaseMapping {
    fn execute(self, input: &StringArray) -> StringArray {
        let offsets = input.value_offsets();
        let start = usize::try_from(offsets[0])
            .assured("arrow offset and width buffers are non-negative by construction");
        let end = usize::try_from(offsets[input.len()])
            .assured("arrow offset and width buffers are non-negative by construction");
        let visible = &input.values().as_slice()[start..end];
        if visible.is_ascii() {
            self.execute_ascii(input)
        } else {
            self.execute_unicode(input)
        }
    }

    /// Over ASCII text the Unicode mapping is the per-byte ASCII mapping, which never changes a
    /// value's byte length. Offsets and validity therefore carry over unchanged and only the value
    /// bytes are rewritten, which keeps the whole operation one pass over the buffer instead of an
    /// allocation per row. A sliced column shares its buffer with bytes outside the slice, and the
    /// ASCII mapping leaves any non-ASCII byte among them untouched.
    fn execute_ascii(self, input: &StringArray) -> StringArray {
        let bytes = input.values().as_slice();
        let values = match self {
            Self::Lower => bytes.to_ascii_lowercase(),
            Self::Upper => bytes.to_ascii_uppercase(),
        };
        StringArray::try_new(
            input.offsets().clone(),
            values.into(),
            input.nulls().cloned(),
        )
        .verified(
            "the output reuses the input's offsets and null buffer and maps bytes one to one, so \
             try_new's invariants still hold",
        )
    }

    /// Outside ASCII a mapping can change a value's length, as `ß` uppercases to `SS`, so every
    /// value is rebuilt through the whole-value mapping.
    fn execute_unicode(self, input: &StringArray) -> StringArray {
        let mut builder = string_builder_like(input);
        for value in input.iter() {
            let Some(value) = value else {
                builder.append_null();
                continue;
            };
            builder.append_value(self.apply(value));
        }
        builder.finish()
    }
}

/// Rebuilds one UTF-8 column from borrowed slices of its input while carrying the input validity
/// bitmap over unchanged. Trim operations only select substrings, so the visible input byte span
/// is an exact upper bound for the output buffer and no per-row `String` allocation is needed.
fn execute_string_slice_transform(
    input: &StringArray,
    transform: impl for<'a> Fn(&'a str) -> &'a str,
) -> StringArray {
    let input_offsets = input.value_offsets();
    let start = usize::try_from(input_offsets[0])
        .assured("arrow offset and width buffers are non-negative by construction");
    let end = usize::try_from(input_offsets[input.len()])
        .assured("arrow offset and width buffers are non-negative by construction");
    let mut values = Vec::with_capacity(end - start);
    // The output holds one offset for each of the input's.
    let mut offsets = Vec::with_capacity(input_offsets.len());
    offsets.push(0_i32);
    for value in input.iter() {
        if let Some(value) = value {
            values.extend_from_slice(transform(value).as_bytes());
        }
        offsets.push(i32::try_from(values.len()).verified(
            "the transform returns slices of the input, so the output stays inside the input's \
             own i32 offset range",
        ));
    }
    StringArray::new(
        OffsetBuffer::new(offsets.into()),
        values.into(),
        input.nulls().cloned(),
    )
}

fn execute_trim(input: &StringArray) -> StringArray {
    execute_string_slice_transform(input, str::trim)
}

fn execute_length(input: &StringArray) -> Int64Array {
    let bytes = input.values().as_slice();
    let lengths = input
        .value_offsets()
        .windows(2)
        .map(|offsets| {
            let start = usize::try_from(offsets[0])
                .assured("arrow offset and width buffers are non-negative by construction");
            let end = usize::try_from(offsets[1])
                .assured("arrow offset and width buffers are non-negative by construction");
            bytes[start..end]
                .iter()
                .filter(|byte| **byte & 0b1100_0000 != 0b1000_0000)
                .count()
                .try_into()
                .verified(
                    "the count is bounded by the input's byte span, which already fits an i32 \
                     offset",
                )
        })
        .collect::<Vec<_>>();
    Int64Array::new(lengths.into(), input.nulls().cloned())
}

fn execute_contains(
    string: Operand<'_, StringArray>,
    substring: Operand<'_, StringArray>,
) -> BooleanArray {
    string_contains(&string, &substring)
        .assured("this kernel is defined for Utf8 arrays, and this signature accepts nothing else")
}

fn execute_starts_with(
    string: Operand<'_, StringArray>,
    prefix: Operand<'_, StringArray>,
) -> BooleanArray {
    string_starts_with(&string, &prefix)
        .assured("this kernel is defined for Utf8 arrays, and this signature accepts nothing else")
}

fn execute_ends_with(
    string: Operand<'_, StringArray>,
    suffix: Operand<'_, StringArray>,
) -> BooleanArray {
    string_ends_with(&string, &suffix)
        .assured("this kernel is defined for Utf8 arrays, and this signature accepts nothing else")
}

fn execute_now(row_count: usize, now: Timestamp) -> TimestampNanosecondArray {
    TimestampNanosecondArray::from(vec![Some(now.unix_nanos()); row_count]).with_timezone_utc()
}

fn execute_uuid_v4(row_count: usize) -> StringArray {
    StringArray::from_iter_values((0..row_count).map(|_| Uuid::new_v4().to_string()))
}

/// The bits a version 7 UUID holds its time in, as milliseconds since the Unix epoch.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 9562 gives a version 7 UUID a 48-bit unix_ts_ms field of milliseconds since \
                  the Unix epoch"
    )
)]
const UUID_V7_TIME_BITS: u32 = 48;

// The latest DATETIME's milliseconds fit the field, so the only execution time a version 7 UUID
// cannot encode is one before the epoch.
const _: () =
    assert!(i64::MAX / FixedTimeUnit::Millisecond.nanoseconds() < 1_i64 << UUID_V7_TIME_BITS);

/// A new version 7 UUID for every row, whose time is the execution time. An execution time before
/// the Unix epoch has no encoding, so every row reports an error instead of another instant's UUID.
fn execute_uuid_v7(
    row_count: usize,
    now: Timestamp,
    row_errors: &mut RowErrors,
    span: Span,
) -> StringArray {
    let Some(since_epoch) = now.duration_since(Timestamp::from_unix_nanos(0)) else {
        row_errors.push_failures(0..row_count, span, |_| SideErrorReason::UuidTimeBeforeEpoch);
        return StringArray::new_null(row_count);
    };
    let timestamp =
        UuidTimestamp::from_unix(NoContext, since_epoch.as_secs(), since_epoch.subsec_nanos());
    StringArray::from_iter_values((0..row_count).map(|_| Uuid::new_v7(timestamp).to_string()))
}

fn as_utf8(value: &TypedArray) -> error_stack::Result<&StringArray, RuntimeError> {
    value.as_utf8().ok_or_else(|| {
        Report::new(RuntimeError::InvalidBatch {
            message: format!("builtin expected Utf8 input, found {:?}", value.data_type()),
        })
    })
}

fn execute_bit_length(input: &StringArray) -> Int64Array {
    let lengths = input
        .value_offsets()
        .windows(2)
        .map(|offsets| i64::from(offsets[1] - offsets[0]) * 8)
        .collect::<Vec<_>>();
    Int64Array::new(lengths.into(), input.nulls().cloned())
}

fn execute_octet_length(input: &StringArray) -> Int64Array {
    let lengths = input
        .value_offsets()
        .windows(2)
        .map(|offsets| i64::from(offsets[1] - offsets[0]))
        .collect::<Vec<_>>();
    Int64Array::new(lengths.into(), input.nulls().cloned())
}

fn execute_ascii(input: &StringArray) -> Int64Array {
    let mut builder = Int64Builder::new();
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
        } else {
            let value = match input.value(row).chars().next() {
                Some(character) => i64::from(u32::from(character)),
                None => 0,
            };
            builder.append_value(value);
        }
    }
    builder.finish()
}

fn execute_ltrim(input: &StringArray) -> StringArray {
    execute_string_slice_transform(input, str::trim_start)
}

fn execute_rtrim(input: &StringArray) -> StringArray {
    execute_string_slice_transform(input, str::trim_end)
}

fn execute_initcap(input: &StringArray) -> StringArray {
    let mut builder = string_builder_like(input);
    let mut result = String::new();
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
            continue;
        }
        result.clear();
        let mut start_word = true;
        for ch in input.value(row).chars() {
            if ch.is_alphanumeric() {
                if start_word {
                    for upper in ch.to_uppercase() {
                        result.push(upper);
                    }
                } else {
                    for lower in ch.to_lowercase() {
                        result.push(lower);
                    }
                }
                start_word = false;
            } else {
                result.push(ch);
                start_word = true;
            }
        }
        builder.append_value(&result);
    }
    builder.finish()
}

fn execute_is_null_typed(input: &TypedArray) -> BooleanArray {
    match input {
        TypedArray::Uninitialized { len, .. } => BooleanArray::from(vec![true; *len]),
        _ => is_null(input.as_array())
            .assured("arrow's is_null kernel is defined for every array type"),
    }
}

fn execute_abs_typed(
    input: &TypedArray,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    match input {
        // An unsigned integer is its own absolute value.
        TypedArray::UInt8(_)
        | TypedArray::UInt16(_)
        | TypedArray::UInt32(_)
        | TypedArray::UInt64(_) => Ok(input.clone()),
        TypedArray::Int8(array) => Ok(TypedArray::Int8(execute_integer_absolute_value(
            array, row_errors, span,
        ))),
        TypedArray::Int16(array) => Ok(TypedArray::Int16(execute_integer_absolute_value(
            array, row_errors, span,
        ))),
        TypedArray::Int32(array) => Ok(TypedArray::Int32(execute_integer_absolute_value(
            array, row_errors, span,
        ))),
        TypedArray::Int64(array) => Ok(TypedArray::Int64(execute_integer_absolute_value(
            array, row_errors, span,
        ))),
        TypedArray::Float32(array) => Ok(TypedArray::Float32(execute_float_absolute_value(
            array, row_errors, span,
        ))),
        TypedArray::Float64(array) => Ok(TypedArray::Float64(execute_float_absolute_value(
            array, row_errors, span,
        ))),
        TypedArray::Decimal128(array) => Ok(TypedArray::Decimal128(decimal::absolute_value(array))),
        TypedArray::Decimal256(array) => Ok(TypedArray::Decimal256(decimal::absolute_value(array))),
        TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => Err(Report::new(RuntimeError::InvalidBatch {
            message: format!("abs requires numeric input, found {:?}", input.data_type()),
        })),
    }
}

fn execute_integer_absolute_value<T>(
    input: &PrimitiveArray<T>,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: SignedInteger,
{
    let checked = numeric::integer_absolute_value(input);
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::IntegerOverflow(IntegerOperation::AbsoluteValue)
    });
    checked.column
}

fn execute_float_absolute_value<T>(
    input: &PrimitiveArray<T>,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: CheckedFloat,
{
    let checked = numeric::float_absolute_value(input);
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::NonFiniteResult(FloatOperation::AbsoluteValue)
    });
    checked.column
}

/// One argument of a function computed in floating point, or `None` when it is not numeric.
fn floating_point_operand(
    input: &TypedArray,
) -> error_stack::Result<Option<F64Operand>, RuntimeError> {
    if let Some(operand) = decimal_arithmetic::floating_point_operand(input)? {
        return Ok(Some(operand));
    }
    Ok(F64Operand::from_typed(input))
}

fn execute_math(
    input: &TypedArray,
    function: MathFunction,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let Some(operand) = floating_point_operand(input)? else {
        return Err(Report::new(RuntimeError::InvalidBatch {
            message: format!(
                "numeric builtin requires numeric input, found {:?}",
                input.data_type()
            ),
        }));
    };
    let checked = function.evaluate(&operand);
    row_errors.push_failures(checked.failed.lanes(), span, |_| function.failure());
    Ok(TypedArray::Float64(checked.column))
}

fn execute_binary_math(
    left: &TypedArray,
    right: &TypedArray,
    function: BinaryMathFunction,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let (Some(left_operand), Some(right_operand)) = (
        floating_point_operand(left)?,
        floating_point_operand(right)?,
    ) else {
        return Err(Report::new(RuntimeError::InvalidBatch {
            message: format!(
                "numeric builtin requires numeric inputs, found {:?} and {:?}",
                left.data_type(),
                right.data_type()
            ),
        }));
    };
    let checked = function.evaluate(&left_operand, &right_operand);
    row_errors.push_failures(checked.failed.lanes(), span, |_| function.failure());
    Ok(TypedArray::Float64(checked.column))
}

/// `round` or `round_half_even`, to a whole number or, with a second argument, to a number of
/// digits. A count of digits every row shares stays one value.
fn execute_round(
    registers: &RegisterBank,
    inputs: &[RegisterRef],
    halves: Halves,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let value = registers.read_array(inputs[0])?;
    let Some(digits) = inputs.get(1) else {
        return execute_rounding(&value, Rounding::Nearest(halves), row_errors, span);
    };
    let digits = registers.any_operand(*digits)?;
    let Some(rounded) = execute_round_to_digits(&value, digits, halves, row_errors, span) else {
        return Err(Report::new(RuntimeError::InvalidBatch {
            message: format!(
                "rounding builtin requires numeric input and an integer count of digits, found \
                 {:?} and {:?}",
                value.data_type(),
                digits.array().data_type()
            ),
        }));
    };
    Ok(rounded)
}

fn execute_rounding(
    input: &TypedArray,
    rounding: Rounding,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    match input {
        // An integer is already integral, so every rounding returns it unchanged.
        TypedArray::UInt8(_)
        | TypedArray::Int8(_)
        | TypedArray::UInt16(_)
        | TypedArray::Int16(_)
        | TypedArray::UInt32(_)
        | TypedArray::Int32(_)
        | TypedArray::UInt64(_)
        | TypedArray::Int64(_) => Ok(input.clone()),
        TypedArray::Float32(array) => Ok(TypedArray::Float32(execute_float_rounding(
            array, rounding, row_errors, span,
        ))),
        TypedArray::Float64(array) => Ok(TypedArray::Float64(execute_float_rounding(
            array, rounding, row_errors, span,
        ))),
        TypedArray::Decimal128(array) => Ok(TypedArray::Decimal128(
            decimal_arithmetic::execute_rounding(array, rounding, row_errors, span),
        )),
        TypedArray::Decimal256(array) => Ok(TypedArray::Decimal256(
            decimal_arithmetic::execute_rounding(array, rounding, row_errors, span),
        )),
        TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => Err(Report::new(RuntimeError::InvalidBatch {
            message: format!(
                "rounding builtin requires numeric input, found {:?}",
                input.data_type()
            ),
        })),
    }
}

fn execute_float_rounding<T>(
    input: &PrimitiveArray<T>,
    rounding: Rounding,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: CheckedFloat,
{
    let checked = rounding.evaluate_floats(input);
    row_errors.push_failures(checked.failed.lanes(), span, |_| rounding.float_failure());
    checked.column
}

/// A value rounded to a number of digits, or `None` when the value is not numeric or the digits not
/// integral.
fn execute_round_to_digits(
    value: &TypedArray,
    digits: Operand<'_, dyn Array>,
    halves: Halves,
    row_errors: &mut RowErrors,
    span: Span,
) -> Option<TypedArray> {
    let digits = RoundingDigits::of(digits)?;
    let rounded = match value {
        TypedArray::UInt8(array) => TypedArray::UInt8(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::Int8(array) => TypedArray::Int8(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::UInt16(array) => TypedArray::UInt16(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::Int16(array) => TypedArray::Int16(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::UInt32(array) => TypedArray::UInt32(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::Int32(array) => TypedArray::Int32(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::UInt64(array) => TypedArray::UInt64(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::Int64(array) => TypedArray::Int64(execute_integer_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::Float32(array) => TypedArray::Float32(execute_float_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::Float64(array) => TypedArray::Float64(execute_float_round_to_digits(
            array, &digits, halves, row_errors, span,
        )),
        TypedArray::Decimal128(array) => TypedArray::Decimal128(
            decimal_arithmetic::execute_round_to_digits(array, &digits, halves, row_errors, span),
        ),
        TypedArray::Decimal256(array) => TypedArray::Decimal256(
            decimal_arithmetic::execute_round_to_digits(array, &digits, halves, row_errors, span),
        ),
        TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => return None,
    };
    Some(rounded)
}

fn execute_integer_round_to_digits<T>(
    values: &PrimitiveArray<T>,
    digits: &RoundingDigits,
    halves: Halves,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: IntegerRounding,
{
    let checked = digits.round_integers(values, halves);
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::IntegerOverflow(IntegerOperation::Rounding)
    });
    checked.column
}

fn execute_float_round_to_digits<T>(
    values: &PrimitiveArray<T>,
    digits: &RoundingDigits,
    halves: Halves,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: DecimalRounding,
{
    let checked = digits.round_floats(values, halves);
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        Rounding::Nearest(halves).float_failure()
    });
    checked.column
}

/// `sign(value)`, or `None` when the value is not numeric.
fn execute_sign(input: &TypedArray, row_errors: &mut RowErrors, span: Span) -> Option<TypedArray> {
    let signs = match input {
        TypedArray::UInt8(array) => TypedArray::UInt8(numeric::integer_sign(array)),
        TypedArray::Int8(array) => TypedArray::Int8(numeric::integer_sign(array)),
        TypedArray::UInt16(array) => TypedArray::UInt16(numeric::integer_sign(array)),
        TypedArray::Int16(array) => TypedArray::Int16(numeric::integer_sign(array)),
        TypedArray::UInt32(array) => TypedArray::UInt32(numeric::integer_sign(array)),
        TypedArray::Int32(array) => TypedArray::Int32(numeric::integer_sign(array)),
        TypedArray::UInt64(array) => TypedArray::UInt64(numeric::integer_sign(array)),
        TypedArray::Int64(array) => TypedArray::Int64(numeric::integer_sign(array)),
        TypedArray::Float32(array) => {
            TypedArray::Float32(execute_float_sign(array, row_errors, span))
        }
        TypedArray::Float64(array) => {
            TypedArray::Float64(execute_float_sign(array, row_errors, span))
        }
        TypedArray::Decimal128(array) => {
            TypedArray::Decimal128(decimal_arithmetic::execute_sign(array, row_errors, span))
        }
        TypedArray::Decimal256(array) => {
            TypedArray::Decimal256(decimal_arithmetic::execute_sign(array, row_errors, span))
        }
        TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => return None,
    };
    Some(signs)
}

fn execute_float_sign<T>(
    input: &PrimitiveArray<T>,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: CheckedFloat,
{
    let checked = numeric::float_sign(input);
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::NonFiniteResult(FloatOperation::Sign)
    });
    checked.column
}

/// `is_nan`, `is_finite` or `is_infinite`, or `None` when the value is not a float.
fn execute_float_classification(input: &TypedArray, class: FloatClass) -> Option<TypedArray> {
    let classified = match input {
        TypedArray::Float32(array) => class.evaluate(array),
        TypedArray::Float64(array) => class.evaluate(array),
        TypedArray::UInt8(_)
        | TypedArray::Int8(_)
        | TypedArray::UInt16(_)
        | TypedArray::Int16(_)
        | TypedArray::UInt32(_)
        | TypedArray::Int32(_)
        | TypedArray::UInt64(_)
        | TypedArray::Int64(_)
        | TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Decimal128(_)
        | TypedArray::Decimal256(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => return None,
    };
    Some(TypedArray::Boolean(classified))
}

/// `bitwise_and`, `bitwise_or` or `bitwise_xor`, or `None` unless both operands are integers of
/// one type.
fn execute_bitwise(
    left: &TypedArray,
    right: &TypedArray,
    operation: BitwiseOperation,
) -> Option<TypedArray> {
    let combined = match (left, right) {
        (TypedArray::UInt8(left), TypedArray::UInt8(right)) => {
            TypedArray::UInt8(operation.evaluate(left, right))
        }
        (TypedArray::Int8(left), TypedArray::Int8(right)) => {
            TypedArray::Int8(operation.evaluate(left, right))
        }
        (TypedArray::UInt16(left), TypedArray::UInt16(right)) => {
            TypedArray::UInt16(operation.evaluate(left, right))
        }
        (TypedArray::Int16(left), TypedArray::Int16(right)) => {
            TypedArray::Int16(operation.evaluate(left, right))
        }
        (TypedArray::UInt32(left), TypedArray::UInt32(right)) => {
            TypedArray::UInt32(operation.evaluate(left, right))
        }
        (TypedArray::Int32(left), TypedArray::Int32(right)) => {
            TypedArray::Int32(operation.evaluate(left, right))
        }
        (TypedArray::UInt64(left), TypedArray::UInt64(right)) => {
            TypedArray::UInt64(operation.evaluate(left, right))
        }
        (TypedArray::Int64(left), TypedArray::Int64(right)) => {
            TypedArray::Int64(operation.evaluate(left, right))
        }
        _ => return None,
    };
    Some(combined)
}

/// `bitwise_not`, or `None` when the value is not an integer.
fn execute_bitwise_not(input: &TypedArray) -> Option<TypedArray> {
    let complement = match input {
        TypedArray::UInt8(array) => TypedArray::UInt8(numeric::bitwise_complement(array)),
        TypedArray::Int8(array) => TypedArray::Int8(numeric::bitwise_complement(array)),
        TypedArray::UInt16(array) => TypedArray::UInt16(numeric::bitwise_complement(array)),
        TypedArray::Int16(array) => TypedArray::Int16(numeric::bitwise_complement(array)),
        TypedArray::UInt32(array) => TypedArray::UInt32(numeric::bitwise_complement(array)),
        TypedArray::Int32(array) => TypedArray::Int32(numeric::bitwise_complement(array)),
        TypedArray::UInt64(array) => TypedArray::UInt64(numeric::bitwise_complement(array)),
        TypedArray::Int64(array) => TypedArray::Int64(numeric::bitwise_complement(array)),
        TypedArray::Float32(_)
        | TypedArray::Float64(_)
        | TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Decimal128(_)
        | TypedArray::Decimal256(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => return None,
    };
    Some(complement)
}

/// `bit_count`, or `None` when the value is not an integer.
fn execute_bit_count(input: &TypedArray) -> Option<TypedArray> {
    let counts = match input {
        TypedArray::UInt8(array) => numeric::bit_count(array),
        TypedArray::Int8(array) => numeric::bit_count(array),
        TypedArray::UInt16(array) => numeric::bit_count(array),
        TypedArray::Int16(array) => numeric::bit_count(array),
        TypedArray::UInt32(array) => numeric::bit_count(array),
        TypedArray::Int32(array) => numeric::bit_count(array),
        TypedArray::UInt64(array) => numeric::bit_count(array),
        TypedArray::Int64(array) => numeric::bit_count(array),
        TypedArray::Float32(_)
        | TypedArray::Float64(_)
        | TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Decimal128(_)
        | TypedArray::Decimal256(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => return None,
    };
    Some(TypedArray::Int64(counts))
}

/// `shift_left` or `shift_right`, or `None` when the value or the count is not an integer.
fn execute_shift(
    values: &TypedArray,
    counts: &TypedArray,
    shift: Shift,
    row_errors: &mut RowErrors,
    span: Span,
) -> Option<TypedArray> {
    let counts = ShiftCounts::from_typed(counts)?;
    let shifted = match values {
        TypedArray::UInt8(array) => TypedArray::UInt8(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::Int8(array) => TypedArray::Int8(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::UInt16(array) => TypedArray::UInt16(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::Int16(array) => TypedArray::Int16(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::UInt32(array) => TypedArray::UInt32(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::Int32(array) => TypedArray::Int32(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::UInt64(array) => TypedArray::UInt64(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::Int64(array) => TypedArray::Int64(execute_integer_shift(
            array, &counts, shift, row_errors, span,
        )),
        TypedArray::Float32(_)
        | TypedArray::Float64(_)
        | TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Decimal128(_)
        | TypedArray::Decimal256(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => return None,
    };
    Some(shifted)
}

fn execute_integer_shift<T>(
    values: &PrimitiveArray<T>,
    counts: &ShiftCounts,
    shift: Shift,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: ShiftedInteger,
{
    let checked = shift.evaluate(values, counts);
    row_errors.push_failures(checked.failed.lanes(), span, |row| {
        shift.failure(counts, row)
    });
    checked.column
}

fn execute_concat(row_count: usize, parts: &[Operand<'_, StringArray>]) -> StringArray {
    // The reservation is only a hint: a part whose bytes cannot be counted in `usize` leaves the
    // buffer to grow as rows are written.
    let mut value_capacity = 0_usize;
    for part in parts {
        let part_bytes = match part {
            Operand::Column(array) => Some(array.values().len()),
            Operand::Scalar(array) => array.values().len().checked_mul(row_count),
        };
        if let Some(part_bytes) = part_bytes
            && let Some(reserved) = value_capacity.checked_add(part_bytes)
        {
            value_capacity = reserved;
        }
    }
    let mut builder = StringBuilder::with_capacity(row_count, value_capacity);
    let mut result = String::new();
    for row in 0..row_count {
        result.clear();
        for part in parts {
            if !part.is_null(row) {
                result.push_str(part.array().value(part.index(row)));
            }
        }
        builder.append_value(&result);
    }
    builder.finish()
}

fn execute_left(input: &StringArray, count: CountOperand<'_>) -> StringArray {
    let mut builder = string_builder_like(input);
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(count) = count.value(row) else {
            builder.append_null();
            continue;
        };
        builder.append_value(string_left(input.value(row), count));
    }
    builder.finish()
}

fn execute_right(input: &StringArray, count: CountOperand<'_>) -> StringArray {
    let mut builder = string_builder_like(input);
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(count) = count.value(row) else {
            builder.append_null();
            continue;
        };
        builder.append_value(string_right(input.value(row), count));
    }
    builder.finish()
}

/// Repeats each row's text its count of times. A result its STRING column cannot hold is refused
/// before anything is allocated for it: that row reports an error and is null.
fn execute_repeat(
    input: &StringArray,
    count: CountOperand<'_>,
    rows_per_value: NonZeroUsize,
    row_errors: &mut RowErrors,
    span: Span,
) -> StringArray {
    let mut column = TextColumnBuilder::new(StringBuilder::new(), rows_per_value);
    for row in 0..input.len() {
        if input.is_null(row) {
            column.append_null();
            continue;
        }
        let Some(count) = count.value(row) else {
            column.append_null();
            continue;
        };
        let times = match count {
            SignedCount::NonNegative(times) => times,
            // A negative count repeats the text no times, as zero does.
            SignedCount::Negative(_) => 0,
        };
        let text = input.value(row);
        // A length that does not fit `usize` fits no column.
        let appended = match text.len().checked_mul(times) {
            Some(bytes) if column.fits(bytes) => column.append_value(text.repeat(times)),
            Some(_) | None => false,
        };
        if !appended {
            column.append_null();
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::TextTooLong(TextOperation::Repeat),
                    span,
                },
            );
        }
    }
    column.finish()
}

/// The side of a value `lpad` and `rpad` extend.
#[derive(Clone, Copy)]
enum PadSide {
    Left,
    Right,
}

impl PadSide {
    /// The operation this side's builtin reports a refused result as.
    fn operation(self) -> TextOperation {
        match self {
            Self::Left => TextOperation::Lpad,
            Self::Right => TextOperation::Rpad,
        }
    }

    /// Pads each row's text on this side with its fill to its length. A result its STRING column
    /// cannot hold is refused before anything is allocated for it: that row reports an error and
    /// is null.
    fn execute(
        self,
        input: &StringArray,
        length: CountOperand<'_>,
        fill: Operand<'_, StringArray>,
        rows_per_value: NonZeroUsize,
        row_errors: &mut RowErrors,
        span: Span,
    ) -> StringArray {
        let mut column = TextColumnBuilder::new(string_builder_like(input), rows_per_value);
        let mut padded = String::new();
        for row in 0..input.len() {
            if input.is_null(row) || fill.is_null(row) {
                column.append_null();
                continue;
            }
            let Some(length) = length.value(row) else {
                column.append_null();
                continue;
            };
            let target_len = match length {
                SignedCount::NonNegative(target_len) => target_len,
                // A negative length pads to an empty string, as zero does.
                SignedCount::Negative(_) => 0,
            };
            let source = input.value(row);
            let fill = fill.array().value(fill.index(row));
            if !self.append_padded(&mut column, source, fill, target_len, &mut padded) {
                column.append_null();
                row_errors.push(
                    row,
                    SideError {
                        reason: SideErrorReason::TextTooLong(self.operation()),
                        span,
                    },
                );
            }
        }
        column.finish()
    }

    /// Appends `source` padded on this side with `fill` to `target_len` characters, or answers
    /// false without appending anything when the result does not fit in `column`. `padded` is a
    /// buffer the rows of one batch reuse.
    fn append_padded(
        self,
        column: &mut TextColumnBuilder,
        source: &str,
        fill: &str,
        target_len: usize,
        padded: &mut String,
    ) -> bool {
        // Text longer than the target is cut to its first `target_len` characters.
        let Some(missing) = target_len.checked_sub(source.chars().count()) else {
            return column.append_value(string_prefix(source, target_len));
        };
        // An empty fill cannot lengthen the text, which stays as it is.
        let Some(fill_chars) = NonZeroUsize::new(fill.chars().count()) else {
            return column.append_value(source);
        };
        // A length that does not fit `usize` fits no column.
        let Some(fill_bytes) = cycled_bytes(fill, fill_chars, missing) else {
            return false;
        };
        let Some(bytes) = source.len().checked_add(fill_bytes) else {
            return false;
        };
        if !column.fits(bytes) {
            return false;
        }
        padded.clear();
        padded.reserve(bytes);
        match self {
            Self::Left => {
                padded.extend(fill.chars().cycle().take(missing));
                padded.push_str(source);
            }
            Self::Right => {
                padded.push_str(source);
                padded.extend(fill.chars().cycle().take(missing));
            }
        }
        column.append_value(padded)
    }
}

/// The bytes of the first `count` characters of `fill` repeated without end, whose characters
/// number `fill_chars`, or `None` when they exceed `usize`.
fn cycled_bytes(fill: &str, fill_chars: NonZeroUsize, count: usize) -> Option<usize> {
    let whole_fills = count / fill_chars;
    let (partial_bytes, _) = fill.char_indices().nth(count % fill_chars).verified(
        "a remainder of dividing by the fill's character count indexes one of its characters",
    );
    whole_fills
        .checked_mul(fill.len())?
        .checked_add(partial_bytes)
}

fn execute_md5(input: &StringArray) -> StringArray {
    /// The text of one digest: the 32 hexadecimal digits md5 returns.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "RFC 1321 makes an MD5 digest 16 bytes, which md5 writes as the 32 \
                      hexadecimal digits the Expression Functions chapter states"
        )
    )]
    const DIGEST_HEX_DIGITS: usize = 32;
    let mut builder = StringBuilder::with_capacity(
        input.len(),
        input
            .len()
            .checked_mul(DIGEST_HEX_DIGITS)
            .assured("a fixed width per row of a batch this node already holds in memory"),
    );
    let mut digest_text = [0_u8; DIGEST_HEX_DIGITS];
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
        } else {
            // Non-security checksum exposed by md5(); collision-resistant hashing uses sha256().
            let digest = md5::compute(input.value(row));
            let text = faster_hex::hex_encode(&digest.0, &mut digest_text)
                .assured("the text buffer holds the 32 digits of a 16-byte digest");
            builder.append_value(text);
        }
    }
    builder.finish()
}

fn execute_log(
    values: &[TypedArray],
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    match values {
        [value] => execute_math(value, MathFunction::Log10, row_errors, span),
        [base, value] => {
            execute_binary_math(base, value, BinaryMathFunction::Log, row_errors, span)
        }
        _ => Err(Report::new(RuntimeError::InvalidBatch {
            message: format!("log requires one or two arguments, found {}", values.len()),
        })),
    }
}

/// Executes a regular-expression builtin over one batch.
///
/// A constant pattern was compiled with the program and is shared by every row. A pattern read
/// from the pattern argument is resolved once per distinct text in the batch through the call's
/// bounded cache. Each distinct pattern then borrows one search cache for the whole batch, so no
/// row compiles a pattern or takes a lock. An invalid pattern reports its error on every row that
/// evaluates it with a value.
fn execute_regexp(
    call: &RegexpCall,
    registers: &RegisterBank,
    inputs: &[RegisterRef],
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let text = registers.column::<StringArray>(inputs[0])?;
    let patterns = match &call.pattern {
        PatternSource::Constant(constant) => {
            BatchPatterns::shared(StdArc::clone(constant.outcome()))
        }
        PatternSource::Argument(cache) => {
            let pattern = registers.operand::<StringArray>(inputs[1])?;
            cache.resolve_rows((0..text.len()).map(|row| {
                if pattern.is_null(row) {
                    None
                } else {
                    Some(pattern.array().value(pattern.index(row)))
                }
            }))
        }
    };
    let mut active = patterns
        .outcomes()
        .iter()
        .map(|outcome| outcome.activate())
        .collect::<Vec<_>>();
    let output = match call.function {
        RegexpFunction::Like => TypedArray::Boolean(execute_regexp_like(
            text,
            &patterns,
            &mut active,
            row_errors,
            span,
        )),
        RegexpFunction::Substr => TypedArray::Utf8(execute_regexp_substr(
            text,
            &patterns,
            &mut active,
            row_errors,
            span,
        )),
        RegexpFunction::Extract => {
            let group_input = match &call.pattern {
                PatternSource::Constant(_) => 1,
                PatternSource::Argument(_) => 2,
            };
            let group = registers.any_operand(inputs[group_input])?;
            let group = CountOperand::of(group).ok_or_else(|| {
                Report::new(RuntimeError::InvalidBatch {
                    message: "regexp_extract requires an integer group index".to_string(),
                })
            })?;
            TypedArray::Utf8(execute_regexp_extract(
                text,
                group,
                &patterns,
                &mut active,
                row_errors,
                span,
            ))
        }
        RegexpFunction::Replace => {
            // The replacement follows the text and, when the pattern is read from an argument,
            // the pattern.
            let replacement_input = match &call.pattern {
                PatternSource::Constant(_) => 1,
                PatternSource::Argument(_) => 2,
            };
            let replacement = registers.operand::<StringArray>(inputs[replacement_input])?;
            TypedArray::Utf8(execute_regexp_replace(
                text,
                replacement,
                &patterns,
                &mut active,
                row_errors,
                span,
            ))
        }
    };
    Ok(output)
}

fn invalid_pattern_error(row: usize, error: &regex::Error, row_errors: &mut RowErrors, span: Span) {
    row_errors.push(
        row,
        SideError {
            reason: SideErrorReason::InvalidRegularExpression(error.clone()),
            span,
        },
    );
}

fn execute_regexp_like(
    text: &StringArray,
    patterns: &BatchPatterns,
    active: &mut [ActivePattern<'_>],
    row_errors: &mut RowErrors,
    span: Span,
) -> BooleanArray {
    let mut builder = BooleanBuilder::with_capacity(text.len());
    for row in 0..text.len() {
        if text.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(slot) = patterns.slot(row) else {
            builder.append_null();
            continue;
        };
        match &mut active[slot] {
            ActivePattern::Regex(regex) => builder.append_value(regex.is_match(text.value(row))),
            ActivePattern::Invalid(error) => {
                builder.append_null();
                invalid_pattern_error(row, error, row_errors, span);
            }
        }
    }
    builder.finish()
}

fn execute_regexp_replace(
    text: &StringArray,
    replacement: Operand<'_, StringArray>,
    patterns: &BatchPatterns,
    active: &mut [ActivePattern<'_>],
    row_errors: &mut RowErrors,
    span: Span,
) -> StringArray {
    let mut builder = string_builder_like(text);
    let mut replaced = String::new();
    for row in 0..text.len() {
        if text.is_null(row) || replacement.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(slot) = patterns.slot(row) else {
            builder.append_null();
            continue;
        };
        match &mut active[slot] {
            ActivePattern::Regex(regex) => {
                replaced.clear();
                regex.replace_all_into(
                    text.value(row),
                    replacement.array().value(replacement.index(row)),
                    &mut replaced,
                );
                builder.append_value(&replaced);
            }
            ActivePattern::Invalid(error) => {
                builder.append_null();
                invalid_pattern_error(row, error, row_errors, span);
            }
        }
    }
    builder.finish()
}

fn execute_regexp_substr(
    text: &StringArray,
    patterns: &BatchPatterns,
    active: &mut [ActivePattern<'_>],
    row_errors: &mut RowErrors,
    span: Span,
) -> StringArray {
    let mut builder = string_builder_like(text);
    for row in 0..text.len() {
        if text.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(slot) = patterns.slot(row) else {
            builder.append_null();
            continue;
        };
        match &mut active[slot] {
            ActivePattern::Regex(regex) => match regex.find(text.value(row)) {
                Some(matched) => builder.append_value(matched),
                None => builder.append_null(),
            },
            ActivePattern::Invalid(error) => {
                builder.append_null();
                invalid_pattern_error(row, error, row_errors, span);
            }
        }
    }
    builder.finish()
}

fn execute_regexp_extract(
    text: &StringArray,
    group: CountOperand<'_>,
    patterns: &BatchPatterns,
    active: &mut [ActivePattern<'_>],
    row_errors: &mut RowErrors,
    span: Span,
) -> StringArray {
    let mut builder = string_builder_like(text);
    for row in 0..text.len() {
        if text.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(group) = group.value(row) else {
            builder.append_null();
            continue;
        };
        let SignedCount::NonNegative(group) = group else {
            builder.append_null();
            continue;
        };
        let Some(slot) = patterns.slot(row) else {
            builder.append_null();
            continue;
        };
        match &mut active[slot] {
            ActivePattern::Regex(regex) => match regex.extract(text.value(row), group) {
                Some(capture) => builder.append_value(capture),
                None => builder.append_null(),
            },
            ActivePattern::Invalid(error) => {
                builder.append_null();
                invalid_pattern_error(row, error, row_errors, span);
            }
        }
    }
    builder.finish()
}

fn execute_replace(
    input: &StringArray,
    from: Operand<'_, StringArray>,
    to: Operand<'_, StringArray>,
) -> StringArray {
    let mut builder = string_builder_like(input);
    for row in 0..input.len() {
        if input.is_null(row) || from.is_null(row) || to.is_null(row) {
            builder.append_null();
            continue;
        }
        let value = input.value(row);
        let from = from.array().value(from.index(row));
        let to = to.array().value(to.index(row));

        let mut copied_until = 0;
        for (start, matched) in value.match_indices(from) {
            builder
                .write_str(&value[copied_until..start])
                .assured("fmt::Write over an in-memory string buffer has no failure mode");
            builder
                .write_str(to)
                .assured("fmt::Write over an in-memory string buffer has no failure mode");
            copied_until = start + matched.len();
        }
        builder
            .write_str(&value[copied_until..])
            .assured("fmt::Write over an in-memory string buffer has no failure mode");
        builder.append_value("");
    }
    builder.finish()
}

fn execute_reverse(input: &StringArray) -> StringArray {
    let mut builder = string_builder_like(input);
    let mut reversed = String::new();
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
        } else {
            reversed.clear();
            reversed.extend(input.value(row).chars().rev());
            builder.append_value(&reversed);
        }
    }
    builder.finish()
}

fn execute_split_part(
    input: &StringArray,
    delimiter: Operand<'_, StringArray>,
    index: CountOperand<'_>,
) -> StringArray {
    let mut builder = string_builder_like(input);
    for row in 0..input.len() {
        if input.is_null(row) || delimiter.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(index) = index.value(row) else {
            builder.append_null();
            continue;
        };
        // Parts count from one, so an index at or below zero names no part.
        let part = match index {
            SignedCount::NonNegative(index) => index.checked_sub(1),
            SignedCount::Negative(_) => None,
        };
        let Some(part) = part else {
            builder.append_value("");
            continue;
        };
        let string = input.value(row);
        let delimiter = delimiter.array().value(delimiter.index(row));
        if delimiter.is_empty() {
            builder.append_value(if part == 0 { string } else { "" });
            continue;
        }
        builder.append_value(string.split(delimiter).nth(part).unwrap_or(""));
    }
    builder.finish()
}

fn execute_strpos(input: &StringArray, needle: Operand<'_, StringArray>) -> Int64Array {
    let mut builder = Int64Builder::with_capacity(input.len());
    for row in 0..input.len() {
        if input.is_null(row) || needle.is_null(row) {
            builder.append_null();
            continue;
        }
        let needle = needle.array().value(needle.index(row));
        let value = if let Some(byte_idx) = input.value(row).find(needle) {
            i64::try_from(input.value(row)[..byte_idx].chars().count())
                .assured("a string's character count cannot exceed its isize-bounded byte length")
                + 1
        } else {
            0
        };
        builder.append_value(value);
    }
    builder.finish()
}

fn execute_substr(
    input: &StringArray,
    start: CountOperand<'_>,
    length: Option<CountOperand<'_>>,
) -> StringArray {
    let mut builder = string_builder_like(input);
    for row in 0..input.len() {
        if input.is_null(row) {
            builder.append_null();
            continue;
        }
        let Some(start) = start.value(row) else {
            builder.append_null();
            continue;
        };
        // Without a length the substring runs to the end of the text.
        let mut limit = None;
        if let Some(length) = length {
            let Some(length) = length.value(row) else {
                builder.append_null();
                continue;
            };
            // A negative length takes no characters, as zero does.
            let characters = match length {
                SignedCount::NonNegative(characters) => characters,
                SignedCount::Negative(_) => 0,
            };
            limit = Some(characters);
        }
        // SQL positions count from one, so a start at or before the first position begins at
        // the start of the string.
        let mut begin = 0;
        if let SignedCount::NonNegative(position) = start
            && let Some(offset) = position.checked_sub(1)
        {
            begin = offset;
        }
        builder.append_value(string_substr(input.value(row), begin, limit));
    }
    builder.finish()
}

fn execute_to_hex(input: &TypedArray) -> error_stack::Result<StringArray, RuntimeError> {
    let output = match input {
        TypedArray::UInt8(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| u64::from(array.value(row)))
        }),
        TypedArray::Int8(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| u64::from(array.value(row).cast_unsigned()))
        }),
        TypedArray::UInt16(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| u64::from(array.value(row)))
        }),
        TypedArray::Int16(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| u64::from(array.value(row).cast_unsigned()))
        }),
        TypedArray::UInt32(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| u64::from(array.value(row)))
        }),
        TypedArray::Int32(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| u64::from(array.value(row).cast_unsigned()))
        }),
        TypedArray::UInt64(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| array.value(row))
        }),
        TypedArray::Int64(array) => execute_to_hex_values(array.len(), |row| {
            (!array.is_null(row)).then(|| array.value(row).cast_unsigned())
        }),
        TypedArray::Float32(_)
        | TypedArray::Float64(_)
        | TypedArray::Boolean(_)
        | TypedArray::Utf8(_)
        | TypedArray::Binary(_)
        | TypedArray::Datetime(_)
        | TypedArray::Duration(_)
        | TypedArray::Decimal128(_)
        | TypedArray::Decimal256(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => {
            return Err(Report::new(RuntimeError::InvalidBatch {
                message: format!(
                    "to_hex requires integer input, found {:?}",
                    input.data_type()
                ),
            }));
        }
    };
    Ok(output)
}

fn execute_to_hex_values(
    row_count: usize,
    mut value_at: impl FnMut(usize) -> Option<u64>,
) -> StringArray {
    /// The longest text of one value: two hexadecimal digits for each byte of a `u64`.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "to_hex writes integers of at most 64 bits, which hexadecimal spells in at \
                      most 16 digits, two for each byte"
        )
    )]
    const LONGEST_HEX_DIGITS: usize = 2 * size_of::<u64>();
    let mut builder = StringBuilder::with_capacity(
        row_count,
        row_count
            .checked_mul(LONGEST_HEX_DIGITS)
            .assured("a fixed width per row of a batch this node already holds in memory"),
    );
    let mut formatted = String::with_capacity(LONGEST_HEX_DIGITS);
    for row in 0..row_count {
        let Some(value) = value_at(row) else {
            builder.append_null();
            continue;
        };
        formatted.clear();
        fmt::write(&mut formatted, format_args!("{value:x}"))
            .assured("fmt::Write over an in-memory string buffer has no failure mode");
        builder.append_value(&formatted);
    }
    builder.finish()
}

fn execute_translate(
    input: &StringArray,
    from: Operand<'_, StringArray>,
    to: Operand<'_, StringArray>,
) -> StringArray {
    let mut builder = string_builder_like(input);
    let mut table = TranslateTable::default();
    let mut translated = String::new();
    for row in 0..input.len() {
        if input.is_null(row) || from.is_null(row) || to.is_null(row) {
            builder.append_null();
            continue;
        }
        let source = input.value(row);
        let replacements = table.replacements(
            from.array().value(from.index(row)),
            to.array().value(to.index(row)),
        );
        translated.clear();
        for ch in source.chars() {
            if let Some(replacement) = replacements.get(&ch) {
                if let Some(replacement) = replacement {
                    translated.push(*replacement);
                }
            } else {
                translated.push(ch);
            }
        }
        builder.append_value(&translated);
    }
    builder.finish()
}

#[derive(Default)]
struct TranslateTable {
    from: String,
    to: String,
    replacements: HashMap<char, Option<char>>,
}

impl TranslateTable {
    fn replacements(&mut self, from: &str, to: &str) -> &HashMap<char, Option<char>> {
        if self.from != from || self.to != to {
            self.from.clear();
            self.from.push_str(from);
            self.to.clear();
            self.to.push_str(to);
            self.replacements.clear();
            let mut to_chars = to.chars();
            for from_char in from.chars() {
                let replacement = to_chars.next();
                self.replacements.entry(from_char).or_insert(replacement);
            }
        }
        &self.replacements
    }
}

fn string_prefix(value: &str, count: usize) -> &str {
    let end = match value.char_indices().nth(count) {
        Some((index, _)) => index,
        None => value.len(),
    };
    &value[..end]
}

fn string_substr(value: &str, start: usize, length: Option<usize>) -> &str {
    let start = match value.char_indices().nth(start) {
        Some((index, _)) => index,
        None => value.len(),
    };
    let remaining = &value[start..];
    match length {
        Some(length) => string_prefix(remaining, length),
        None => remaining,
    }
}

fn string_left(value: &str, count: SignedCount) -> &str {
    match count {
        SignedCount::NonNegative(keep) => string_prefix(value, keep),
        SignedCount::Negative(remove) => {
            // The last `remove` characters begin where the kept prefix ends, and text with no
            // more characters than that keeps none.
            let end = match value.char_indices().rev().take(remove.get()).last() {
                Some((index, _)) => index,
                None => 0,
            };
            &value[..end]
        }
    }
}

fn string_right(value: &str, count: SignedCount) -> &str {
    match count {
        SignedCount::NonNegative(keep) => {
            // The last `keep` characters begin at the `keep`th character from the end, and
            // shorter text is kept whole.
            let start = match value.char_indices().rev().take(keep).last() {
                Some((index, _)) => index,
                None => value.len(),
            };
            &value[start..]
        }
        SignedCount::Negative(skip) => {
            let start = match value.char_indices().nth(skip.get()) {
                Some((index, _)) => index,
                None => value.len(),
            };
            &value[start..]
        }
    }
}

/// Converts `input` to `target` by the rules of the conversion its type takes, and, when the cast
/// reports its failures, records each row whose value does not convert, inside `span`, with the
/// value where `disclosure` shows it.
fn cast_typed_array(
    input: TypedArray,
    target: RegisterType,
    on_failure: CastFailure,
    disclosure: Disclosure,
    rows_per_value: NonZeroUsize,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let converted = conversion::convert(&input, target, rows_per_value)?;
    if on_failure.reports_error()
        && let Some(failed) = converted.failed()
    {
        row_errors.push_failures(failed.set_indices(), span, |row| {
            let failure = conversion::failure(&input, target, row, disclosure).verified(
                "the kernel reported this row failed, and only a type whose values can fail \
                 reports a row",
            );
            SideErrorReason::Conversion(failure)
        });
    }
    Ok(converted.column)
}

fn filter_columns(
    columns: &[TypedArray],
    predicate: &BooleanArray,
    selected_count: usize,
) -> error_stack::Result<Vec<TypedArray>, RuntimeError> {
    let filter = FilterBuilder::new(predicate).optimize().build();
    columns
        .iter()
        .map(|column| {
            if let TypedArray::Uninitialized { data_type, .. } = column {
                return Ok(TypedArray::uninitialized(data_type.clone(), selected_count));
            }
            let filtered = filter
                .filter(column.as_array())
                .map_err(|error| arrow_kernel_error("column filter kernel failed", error))?;
            array_ref_to_typed_array(filtered)
        })
        .collect()
}

/// The rows a program's `WHERE` keeps, as a bitmap over the batch: every row its predicate holds
/// for, where a null holds for no row, and every row that carries an error, so the caller sees
/// each failure. It is at most two bitmap operations, whatever the rows hold.
fn kept_rows(predicate: &BooleanArray, row_errors: &RowErrors) -> BooleanBuffer {
    let holds = predicate_true_rows(predicate);
    match row_errors.failed_rows() {
        Some(failed) => &holds | &failed,
        None => holds,
    }
}

fn predicate_true_rows(predicate: &BooleanArray) -> BooleanBuffer {
    match predicate.nulls() {
        Some(nulls) => predicate.values() & nulls.inner(),
        None => predicate.values().clone(),
    }
}

fn row_selected(predicate: &BooleanArray, row: usize) -> bool {
    !predicate.is_null(row) && predicate.value(row)
}

#[cfg(test)]
#[path = "runtime_list_tests.rs"]
mod list_tests;

mod list_shape;

#[cfg(test)]
#[path = "runtime_list_cast_tests.rs"]
mod list_cast_tests;

#[cfg(test)]
#[path = "runtime_list_range_tests.rs"]
mod list_range_tests;

#[cfg(test)]
#[path = "runtime_admission_tests.rs"]
mod admission_tests;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow_array::{
        BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
        types::Int64Type,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use nervix_models::Timestamp;
    use nervix_primitives::sync::blocking::{Mutex, mpsc};
    use uuid::{Uuid, Version};

    use super::*;
    use crate::{
        CompileBinding, CompileOptions, ErrorCode, OutputBinding, compile_program_for_bindings,
        compile_program_with_options_for_bindings,
        program::{Program, SpannedNode},
        test_support::parse_program,
    };

    #[derive(Debug)]
    struct TestHeaderInjector;

    impl FunctionInjector for TestHeaderInjector {
        fn inject_with_context(
            &self,
            function: &FunctionName,
            arguments: &[TypedArray],
            rows: &RowSelection,
            _span: Span,
            _now: Timestamp,
            _prior_error_rows: RowErrorMask<'_>,
        ) -> error_stack::Result<InjectedResult, RuntimeError> {
            assert_eq!(*function, FunctionName::ReadHeader);
            let [TypedArray::Utf8(names)] = arguments else {
                panic!("read_header must receive one Utf8 array");
            };
            assert_eq!(names.len(), rows.len());
            Ok(InjectedResult::success(TypedArray::Utf8(
                StringArray::from_iter(names.iter().map(|name| match name {
                    Some("route") => Some("primary"),
                    Some(_) | None => None,
                })),
            )))
        }
    }

    #[derive(Debug)]
    struct UnboundedPolicyInjector {
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl FunctionInjector for UnboundedPolicyInjector {
        fn execution_policy(&self, function: &FunctionName) -> FunctionExecutionPolicy {
            assert_eq!(*function, FunctionName::ReadHeader);
            FunctionExecutionPolicy::Unbounded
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
            self.release
                .lock()
                .recv_timeout(Duration::from_secs(1))
                .map_err(|error| {
                    Report::new(RuntimeError::InjectedFunctionFailed {
                        function: function.as_str().to_string(),
                        message: format!("unbounded injector was not released: {error}"),
                    })
                })?;
            TestHeaderInjector.inject_with_context(
                function,
                arguments,
                rows,
                span,
                now,
                prior_error_rows,
            )
        }
    }

    fn instruction_span(
        compiled: &CompiledProgram,
        predicate: impl Fn(&InstructionKind) -> bool,
    ) -> Span {
        compiled
            .instructions
            .iter()
            .find(|instruction| predicate(&instruction.kind))
            .map(|instruction| instruction.span)
            .expect("matching instruction must exist")
    }

    fn output_column<'a>(batch: &'a TypedBatch, name: &str) -> &'a TypedArray {
        let index = batch
            .schema()
            .fields()
            .iter()
            .position(|field| field.name() == name)
            .expect("output column must exist");
        batch.column(index)
    }

    fn schema(fields: Vec<Field>) -> StdArc<Schema> {
        StdArc::new(Schema::new(fields))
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

    fn compile_program_with_output_fields(
        program: &SpannedNode<Program>,
        input_schema: StdArc<Schema>,
        fields: Vec<Field>,
    ) -> CompiledProgram {
        let output_schema = with_output_fields(&input_schema, fields);
        compile_program_for_bindings(
            program,
            output_schema,
            [CompileBinding::writable("input", input_schema)],
        )
        .expect("program must compile")
    }

    #[derive(Debug)]
    struct FixedInjector(InjectedResult);

    impl FunctionInjector for FixedInjector {
        fn inject_with_context(
            &self,
            _function: &FunctionName,
            _arguments: &[TypedArray],
            _rows: &RowSelection,
            _span: Span,
            _now: Timestamp,
            _prior_error_rows: RowErrorMask<'_>,
        ) -> error_stack::Result<InjectedResult, RuntimeError> {
            Ok(self.0.clone())
        }
    }

    #[derive(Debug)]
    struct MissingInjector;

    impl FunctionInjector for MissingInjector {
        fn inject_with_context(
            &self,
            function: &FunctionName,
            _arguments: &[TypedArray],
            _rows: &RowSelection,
            _span: Span,
            _now: Timestamp,
            _prior_error_rows: RowErrorMask<'_>,
        ) -> error_stack::Result<InjectedResult, RuntimeError> {
            Err(Report::new(RuntimeError::MissingFunctionInjector {
                function: function.as_str().to_string(),
            }))
        }
    }

    #[test]
    fn injected_function_reports_contract_failures_and_falls_back_to_program_injector() {
        let instruction = Instruction {
            kind: InstructionKind::Inject {
                dst: RegisterRef::new(RegisterSpace::Output, RegisterType::Utf8, 0),
                function: FunctionName::ReadHeader,
                inputs: vec![],
                output_type: DataType::Utf8,
            },
            span: (3..7).into(),
            selection: None,
        };
        let function = FunctionName::ReadHeader;
        let selection = RowSelection::All(2);
        let now = Timestamp::from_unix_nanos(123);
        let context = ExecutionContext::new(now);
        let invoke =
            |context: &ExecutionContext,
             program: Option<&nervix_primitives::sync::Arc<Box<dyn FunctionInjector>>>| {
                instruction.call_injected_function(
                    &function,
                    &[],
                    &selection,
                    RowErrorMask::none(2),
                    &DataType::Utf8,
                    Injectors { context, program },
                )
            };
        let missing = invoke(&context, None).expect_err("no injector can answer the call");
        assert!(matches!(
            missing.current_context(),
            RuntimeError::MissingFunctionInjector { function } if function == "read_header"
        ));

        let short: nervix_primitives::sync::Arc<Box<dyn FunctionInjector>> =
            nervix_primitives::sync::Arc::new(Box::new(FixedInjector(InjectedResult::success(
                TypedArray::Utf8(StringArray::from(vec!["one"])),
            ))));
        let invalid_output = invoke(&context, Some(&short))
            .expect_err("the injected output must cover both selected rows");
        assert!(matches!(
            invalid_output.current_context(),
            RuntimeError::InvalidInjectedResult { function, expected_rows: 2, actual_rows: 1, .. }
                if function == "read_header"
        ));

        let bad_side_error: nervix_primitives::sync::Arc<Box<dyn FunctionInjector>> =
            nervix_primitives::sync::Arc::new(Box::new(FixedInjector(InjectedResult {
                output: TypedArray::Utf8(StringArray::from(vec!["one", "two"])),
                side_errors: vec![(
                    2,
                    SideError {
                        reason: SideErrorReason::Injected {
                            code: ErrorCode::InvalidArgument,
                            message: "invalid header".to_string(),
                        },
                        span: instruction.span,
                    },
                )],
            })));
        let invalid_error = invoke(&context, Some(&bad_side_error))
            .expect_err("a side error must refer to a selected row");
        assert!(matches!(
            invalid_error.current_context(),
            RuntimeError::InvalidInjectedSideError { function, row: 2, row_count: 2 }
                if function == "read_header"
        ));

        let context = ExecutionContext {
            now,
            injector: Some(nervix_primitives::sync::Arc::new(Box::new(MissingInjector))),
        };
        let program: nervix_primitives::sync::Arc<Box<dyn FunctionInjector>> =
            nervix_primitives::sync::Arc::new(Box::new(FixedInjector(InjectedResult::success(
                TypedArray::Utf8(StringArray::from(vec!["one", "two"])),
            ))));
        let answer = invoke(&context, Some(&program))
            .assured("the program injector answers a function absent from the context injector");
        assert_eq!(answer.output.len(), 2);
    }

    #[test]
    fn collection_contract_errors_keep_the_operation_and_type() {
        let span = (0..1).into();
        let arrow = collection_arrow_error(
            "VEC concat",
            ArrowError::ComputeError("child arrays cannot interleave".to_string()),
        );
        assert!(matches!(
            arrow.current_context(),
            RuntimeError::CollectionArrow { operation: "VEC concat", source }
                if source.to_string().contains("child arrays cannot interleave")
        ));
        assert_eq!(
            format!("{arrow:#}"),
            "VEC concat Arrow kernel failed: Compute error: child arrays cannot interleave"
        );
        let text = Report::new(RuntimeError::TextKernel {
            operation: "like",
            source: ArrowError::ComputeError("pattern is too long".to_string()),
        });
        assert_eq!(
            format!("{text:#}"),
            "like Arrow string kernel failed: Compute error: pattern is too long"
        );
        let capacity = collection_too_large("concat", CollectionLimit::VectorOffsets);
        assert!(matches!(
            capacity.current_context(),
            RuntimeError::CollectionTooLarge {
                operation: "concat",
                limit: CollectionLimit::VectorOffsets
            }
        ));
        let backing = collection_backing_mismatch(&DataType::Utf8);
        assert!(matches!(
            backing.current_context(),
            RuntimeError::CollectionBackingMismatch {
                data_type: DataType::Utf8
            }
        ));
        let empty = ListConstruction::empty_vector(&DataType::Utf8, 2)
            .expect_err("an empty vector still requires a vector type");
        assert!(matches!(
            empty.current_context(),
            RuntimeError::CollectionExpectedList {
                actual: DataType::Utf8
            }
        ));
        let missing = ListConstruction::Variable
            .construct(&[], 2)
            .expect_err("a vector constructor needs an element type");
        assert!(matches!(
            missing.current_context(),
            RuntimeError::CollectionMissingArguments { operation: "vec" }
        ));
        let string = TypedArray::Utf8(StringArray::from(vec!["a", "b"]));
        let number = TypedArray::Int64(Int64Array::from(vec![1, 2]));
        let wrong_type = ListConstruction::Variable
            .construct(&[string.clone(), number.clone()], 2)
            .expect_err("one vector cannot mix element types");
        assert!(matches!(
            wrong_type.current_context(),
            RuntimeError::CollectionTypeMismatch {
                operation: "vec",
                ..
            }
        ));
        let wrong_length = ListConstruction::Variable
            .construct(
                &[
                    string.clone(),
                    TypedArray::Utf8(StringArray::from(vec!["c"])),
                ],
                2,
            )
            .expect_err("every source column must cover the batch");
        assert!(matches!(
            wrong_length.current_context(),
            RuntimeError::CollectionLengthMismatch {
                operation: "vec",
                ..
            }
        ));
        let not_list = ListColumn::from_typed(&string)
            .err()
            .assured("a scalar STRING column is not a list");
        assert!(matches!(
            not_list.current_context(),
            RuntimeError::CollectionExpectedList {
                actual: DataType::Utf8
            }
        ));
        let no_concat = execute_list_concat(&[]).expect_err("concat needs a list argument");
        assert!(matches!(
            no_concat.current_context(),
            RuntimeError::CollectionMissingArguments {
                operation: "concat"
            }
        ));

        let strings = ListConstruction::Variable
            .construct(std::slice::from_ref(&string), 2)
            .assured("the two-row STRING vector has valid Arrow offsets");
        let integers = ListConstruction::Variable
            .construct(&[number], 2)
            .assured("the two-row I64 vector has valid Arrow offsets");
        let string_list = ListColumn::from_typed(&strings)
            .assured("the vector constructor returns a list-backed column");
        let integer_list = ListColumn::from_typed(&integers)
            .assured("the vector constructor returns a list-backed column");
        assert!(matches!(
            string_list.require_element_column(&TypedArray::Int64(Int64Array::from(vec![1, 2])), "contains"),
            Err(report) if matches!(report.current_context(), RuntimeError::CollectionTypeMismatch { operation: "contains", .. })
        ));
        assert!(matches!(
            string_list.require_element_column(&TypedArray::Utf8(StringArray::from(vec!["a"])), "contains"),
            Err(report) if matches!(report.current_context(), RuntimeError::CollectionLengthMismatch { operation: "contains", .. })
        ));
        assert!(matches!(
            string_list.require_compatible(integer_list, "dot"),
            Err(report) if matches!(report.current_context(), RuntimeError::CollectionTypeMismatch { operation: "dot", .. })
        ));

        let mut row_errors = RowErrors::new(2);
        for report in [
            execute_list_mean(&strings, &DataType::Float64, &mut row_errors, span)
                .expect_err("mean requires numeric elements"),
            execute_list_dot(&strings, &strings, &mut row_errors, span)
                .expect_err("dot requires numeric elements"),
            execute_list_distance(&strings, &strings, &mut row_errors, span)
                .expect_err("distance requires numeric elements"),
        ] {
            assert!(matches!(
                report.current_context(),
                RuntimeError::CollectionNonNumericElement {
                    actual: DataType::Utf8,
                    ..
                }
            ));
        }
    }

    #[test]
    fn executes_program_and_populates_error_side_channel() {
        let parsed =
            parse_program("SET div = input.left / input.right, parsed = PARSE::<I64>(input.raw)")
                .expect("must parse");
        let schema = schema(vec![
            Field::new("left", DataType::Int64, true),
            Field::new("right", DataType::Int64, true),
            Field::new("raw", DataType::Utf8, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("div", DataType::Int64, true),
                Field::new("parsed", DataType::Int64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Int64(Int64Array::from(vec![Some(8), Some(9)])),
                TypedArray::Int64(Int64Array::from(vec![Some(2), Some(0)])),
                TypedArray::Utf8(StringArray::from(vec![Some("12"), Some("bad")])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(div) = output_column(&output, "div") else {
            panic!("div must be Int64");
        };
        let TypedArray::Int64(parsed) = output_column(&output, "parsed") else {
            panic!("parsed must be Int64");
        };
        let div_span = instruction_span(&compiled, |kind| {
            matches!(
                kind,
                InstructionKind::Binary {
                    op: BinaryOp::Div,
                    ..
                }
            )
        });
        let cast_span = instruction_span(&compiled, |kind| {
            matches!(
                kind,
                InstructionKind::Cast {
                    target: CastTarget::Scalar(RegisterType::Int64),
                    ..
                }
            )
        });

        assert_eq!(div.value(0), 4);
        assert!(div.is_null(1));
        assert_eq!(parsed.value(0), 12);
        assert!(parsed.is_null(1));
        assert!(output.errors().row(0).is_empty());
        assert_eq!(output.errors().row(1).len(), 2);
        assert_eq!(output.errors().row(1)[0].span, div_span);
        assert_eq!(output.errors().row(1)[1].span, cast_span);
    }

    #[test]
    fn conditional_results_observe_only_selected_row_errors() {
        let parsed =
            parse_program("SET result = CASE WHEN input.run THEN 10 / input.divisor ELSE 0 END")
                .expect("conditional expression must parse");
        let schema = schema(vec![
            Field::new("run", DataType::Boolean, true),
            Field::new("divisor", DataType::Int64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("result", DataType::Int64, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Boolean(BooleanArray::from(vec![
                    Some(false),
                    Some(true),
                    Some(true),
                    None,
                ])),
                TypedArray::Int64(Int64Array::from(vec![Some(0), Some(0), Some(2), Some(0)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(result) = output_column(&output, "result") else {
            panic!("result must be Int64");
        };

        assert_eq!(result.value(0), 0);
        assert!(result.is_null(1));
        assert_eq!(result.value(2), 5);
        assert_eq!(result.value(3), 0);
        assert!(output.errors().row(0).is_empty());
        assert_eq!(output.errors().row(1).len(), 1);
        assert_eq!(output.errors().row(1)[0].code(), ErrorCode::DivisionByZero);
        assert!(output.errors().row(2).is_empty());
        assert!(output.errors().row(3).is_empty());
    }

    #[test]
    fn case_falls_back_to_the_first_statically_true_branch() {
        let parsed = parse_program(
            "SET result = CASE WHEN input.number = 0 THEN 1 WHEN TRUE THEN 2 ELSE 3 END",
        )
        .expect("conditional expression must parse");
        let schema = schema(vec![Field::new("number", DataType::Int64, true)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("result", DataType::Int64, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Int64(Int64Array::from(vec![Some(0), Some(7)]))],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(result) = output_column(&output, "result") else {
            panic!("result must be Int64");
        };

        assert_eq!(result.value(0), 1);
        assert_eq!(result.value(1), 2);
    }

    #[test]
    fn executes_null_assignment_to_declared_optional_field() {
        let parsed = parse_program("SET maybe = NULL").expect("must parse");
        let schema = schema(vec![Field::new("value", DataType::Utf8, true)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("maybe", DataType::Utf8, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Utf8(StringArray::from(vec![
                Some("a"),
                Some("b"),
            ]))],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Utf8(maybe) = output_column(&output, "maybe") else {
            panic!("maybe must be Utf8");
        };

        assert_eq!(maybe.len(), 2);
        assert!(maybe.is_null(0));
        assert!(maybe.is_null(1));
    }

    #[test]
    fn reading_uninitialized_input_uses_typed_null_semantics() {
        let parsed = parse_program("SET value = coalesce(input.value, 1)").expect("must parse");
        let input_schema = schema(vec![Field::new("value", DataType::Int64, true)]);
        let output_schema = schema(vec![Field::new("value", DataType::Int64, false)]);
        let compiled = compile_program_for_bindings(
            &parsed,
            output_schema,
            [CompileBinding::writable("input", input_schema.clone())],
        )
        .expect("coalesce must initialize the destination");
        let batch = TypedBatch::try_new(
            input_schema,
            vec![TypedArray::uninitialized(DataType::Int64, 2)],
        )
        .expect("uninitialized input must enter VM execution");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(values) = output_column(&output, "value") else {
            panic!("value must be Int64");
        };

        assert_eq!(values.values(), &[1, 1]);
        assert_eq!(values.null_count(), 0);
    }

    #[test]
    fn directly_reading_uninitialized_input_initializes_nulls() {
        let parsed = parse_program("SET value = input.value").expect("must parse");
        let schema = schema(vec![Field::new("value", DataType::Int64, true)]);
        let compiled = compile_program_for_bindings(
            &parsed,
            schema.clone(),
            [CompileBinding::writable("input", schema.clone())],
        )
        .expect("direct assignment must compile");
        let batch =
            TypedBatch::try_new(schema, vec![TypedArray::uninitialized(DataType::Int64, 2)])
                .expect("uninitialized input must enter VM execution");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(values) = output_column(&output, "value") else {
            panic!("value must be initialized as Int64 NULLs");
        };

        assert_eq!(values.null_count(), 2);
    }

    #[test]
    fn filters_rows_after_projection() {
        let parsed = parse_program("SET total = input.left + input.right WHERE input.keep")
            .expect("must parse");
        let schema = schema(vec![
            Field::new("keep", DataType::Boolean, true),
            Field::new("left", DataType::Int64, true),
            Field::new("right", DataType::Int64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("total", DataType::Int64, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Boolean(BooleanArray::from(vec![Some(true), Some(false), None])),
                TypedArray::Int64(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
                TypedArray::Int64(Int64Array::from(vec![Some(4), Some(5), Some(6)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(total) = output_column(&output, "total") else {
            panic!("total must be Int64");
        };

        assert_eq!(output.row_count(), 1);
        assert_eq!(total.value(0), 5);
    }

    #[test]
    fn executes_filter_against_projected_output_rows() {
        let parsed =
            parse_program("SET lowered = lower(input.level) WHERE lower(input.level) = \"error\"")
                .expect("must parse");
        let schema = schema(vec![
            Field::new("active", DataType::Boolean, true),
            Field::new("level", DataType::Utf8, true),
            Field::new("urgent", DataType::Boolean, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("lowered", DataType::Utf8, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Boolean(BooleanArray::from(vec![
                    Some(true),
                    Some(true),
                    Some(false),
                    Some(true),
                ])),
                TypedArray::Utf8(StringArray::from(vec![
                    Some("ERROR"),
                    Some("warn"),
                    Some("error"),
                    Some("info"),
                ])),
                TypedArray::Boolean(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(true),
                ])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_with_selection_sync(&compiled, &batch).expect("must execute");
        let TypedArray::Utf8(lowered) = output_column(&output.batch, "lowered") else {
            panic!("lowered must be Utf8");
        };

        assert_eq!(output.batch.row_count(), 2);
        assert_eq!(output.selected_rows, RowSelection::Selected(vec![0, 2]));
        assert_eq!(lowered.value(0), "error");
        assert_eq!(lowered.value(1), "error");
    }

    #[test]
    fn filter_preserves_evaluation_error_rows_for_caller_handling() {
        let parsed = parse_program("WHERE input.left / input.right > 0").expect("must parse");
        let schema = schema(vec![
            Field::new("left", DataType::Int64, false),
            Field::new("right", DataType::Int64, false),
        ]);
        let compiled = compile_program_with_output_fields(&parsed, schema.clone(), Vec::new());
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Int64(Int64Array::from(vec![8, 9, -1])),
                TypedArray::Int64(Int64Array::from(vec![2, 0, 1])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_with_selection_sync(&compiled, &batch).expect("must execute");

        assert_eq!(output.selected_rows, RowSelection::Selected(vec![0, 1]));
        assert!(output.batch.errors().row(0).is_empty());
        assert_eq!(
            output.batch.errors().row(1)[0].code(),
            ErrorCode::DivisionByZero
        );
    }

    /// A program whose output schema is empty constructs nothing, so only its rows and their errors
    /// say which rows its filter kept.
    #[test]
    fn a_program_that_only_filters_keeps_its_rows_without_output_columns() {
        let parsed = parse_program("WHERE input.left / input.right > 0").expect("must parse");
        let input = schema(vec![
            Field::new("left", DataType::Int64, false),
            Field::new("right", DataType::Int64, false),
        ]);
        let compiled = crate::compile_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            StdArc::new(Schema::empty()),
            crate::SchemaSensitivity::default(),
            [
                CompileBinding::writable("output", StdArc::new(Schema::empty())),
                CompileBinding::readonly("input", input),
            ],
            crate::CompileOptions {
                output_mode: crate::OutputMode::ExplicitOnly,
                ..crate::CompileOptions::default()
            },
        )
        .expect("a program that only filters must compile");
        let evaluate = |left: i64, right: i64| {
            let batch = TypedBatch::try_new(
                compiled.input_schema.clone(),
                vec![
                    TypedArray::Int64(Int64Array::from(vec![left])),
                    TypedArray::Int64(Int64Array::from(vec![right])),
                ],
            )
            .expect("batch must build");
            execute_program_with_selection_sync(&compiled, &batch).expect("must execute")
        };

        let held = evaluate(8, 2);
        assert!(held.batch.columns().is_empty());
        assert_eq!(held.batch.row_count(), 1);
        assert!(held.batch.errors().row(0).is_empty());
        assert!(held.selected_rows.is_single(0));

        let rejected = evaluate(-8, 2);
        assert_eq!(rejected.batch.row_count(), 0);
        assert!(!rejected.selected_rows.is_single(0));

        let failed = evaluate(8, 0);
        assert_eq!(failed.batch.row_count(), 1);
        assert_eq!(
            failed.batch.errors().row(0)[0].code(),
            ErrorCode::DivisionByZero
        );
    }

    #[test]
    fn filter_keeps_holding_rows_and_every_error_row_across_bitmap_words() {
        let parsed = parse_program("WHERE input.left / input.right > 0").expect("must parse");
        let schema = schema(vec![
            Field::new("left", DataType::Int64, true),
            Field::new("right", DataType::Int64, false),
        ]);
        let compiled = compile_program_with_output_fields(&parsed, schema.clone(), Vec::new());
        let rows = 3 * 64 + 5;
        let left = (0..rows)
            .map(|row| (row % 7 != 3).then(|| i64::try_from(row % 5).expect("below 5") - 2))
            .collect::<Vec<_>>();

        for zero_divisor_every in [None, Some(11), Some(2)] {
            let right = (0..rows)
                .map(|row| match zero_divisor_every {
                    Some(every) if row % every == 1 => 0,
                    _ => 1,
                })
                .collect::<Vec<i64>>();
            let batch = TypedBatch::try_new(
                schema.clone(),
                vec![
                    TypedArray::Int64(Int64Array::from(left.clone())),
                    TypedArray::Int64(Int64Array::from(right.clone())),
                ],
            )
            .expect("batch must build");

            let output =
                execute_program_with_selection_sync(&compiled, &batch).expect("must execute");

            // A null dividend makes the predicate null, which keeps no row; a zero divisor fails
            // the row, which is kept for the caller.
            let mut kept = Vec::new();
            let mut failed = Vec::new();
            for row in 0..rows {
                let Some(dividend) = left[row] else {
                    continue;
                };
                if right[row] == 0 {
                    failed.push(kept.len());
                    kept.push(row);
                } else if dividend / right[row] > 0 {
                    kept.push(row);
                }
            }
            let context = format!("zero divisor every {zero_divisor_every:?}");
            assert_eq!(
                output.selected_rows,
                RowSelection::Selected(kept.clone()),
                "{context}"
            );
            assert_eq!(output.batch.row_count(), kept.len(), "{context}");
            let error_rows = (0..kept.len())
                .filter(|row| !output.batch.errors().row(*row).is_empty())
                .collect::<Vec<_>>();
            assert_eq!(error_rows, failed, "{context}");
        }
    }

    #[test]
    fn unfiltered_execution_uses_identity_row_selection() {
        let parsed = parse_program("SET copy = input.value").expect("must parse");
        let input_schema = schema(vec![Field::new("value", DataType::Int64, false)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            input_schema.clone(),
            vec![Field::new("copy", DataType::Int64, false)],
        );
        let batch = TypedBatch::try_new(
            input_schema,
            vec![TypedArray::Int64(Int64Array::from(vec![10, 20, 30]))],
        )
        .expect("batch must build");

        let output = execute_program_with_selection_sync(&compiled, &batch).expect("must execute");

        assert_eq!(output.selected_rows, RowSelection::All(3));
        assert_eq!(output.selected_rows.iter().collect::<Vec<_>>(), [0, 1, 2]);
    }

    #[test]
    fn optimized_string_slices_and_translation_preserve_unicode_semantics() {
        let value = "aé🙂z";

        assert_eq!(string_left(value, SignedCount::NonNegative(2)), "aé");
        assert_eq!(
            string_left(value, SignedCount::Negative(NonZeroUsize::MIN)),
            "aé🙂"
        );
        assert_eq!(string_right(value, SignedCount::NonNegative(0)), "");
        assert_eq!(string_right(value, SignedCount::NonNegative(2)), "🙂z");
        assert_eq!(
            string_right(value, SignedCount::Negative(NonZeroUsize::MIN)),
            "é🙂z"
        );
        assert_eq!(string_substr(value, 1, Some(2)), "é🙂");

        let from = StringArray::from(vec!["é🙂", "aab", "xy"]);
        let to = StringArray::from(vec!["EO", "XYZ", "Q"]);
        let translated = execute_translate(
            &StringArray::from(vec!["aé🙂z", "aba", "xyz"]),
            Operand::Column(&from),
            Operand::Column(&to),
        );
        assert_eq!(translated.value(0), "aEOz");
        assert_eq!(translated.value(1), "XZX");
        assert_eq!(translated.value(2), "Qz");
    }

    #[test]
    fn executes_dedicated_builtin_instruction() {
        let parsed = parse_program("SET lowered = lower(input.name)").expect("must parse");
        let schema = schema(vec![Field::new("name", DataType::Utf8, true)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("lowered", DataType::Utf8, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Utf8(StringArray::from(vec![
                Some("HeLLo"),
                None,
            ]))],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Utf8(lowered) = output_column(&output, "lowered") else {
            panic!("lowered must be Utf8");
        };

        assert_eq!(lowered.value(0), "hello");
        assert!(lowered.is_null(1));
    }

    #[test]
    fn case_discards_float_function_errors_from_unselected_arms() {
        let parsed = parse_program(
            "SET grown = CASE WHEN input.exponent < 700.0 THEN exp(input.exponent) ELSE 0.0 END, \
             rounded = CASE WHEN input.value < 1000.0 THEN round(input.value) ELSE 0.0 END",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("exponent", DataType::Float64, true),
            Field::new("value", DataType::Float64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("grown", DataType::Float64, true),
                Field::new("rounded", DataType::Float64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Float64(Float64Array::from(vec![Some(0.0), Some(1000.0)])),
                TypedArray::Float64(Float64Array::from(vec![Some(2.5), Some(f64::INFINITY)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Float64(grown) = output_column(&output, "grown") else {
            panic!("grown must be Float64");
        };
        let TypedArray::Float64(rounded) = output_column(&output, "rounded") else {
            panic!("rounded must be Float64");
        };

        assert_eq!(grown.value(0), 1.0);
        assert_eq!(rounded.value(0), 3.0);
        // The second row selects both ELSE arms. `exp(1000.0)` and `round(inf)` are not finite and
        // would each report an error, but only a selected arm may report one.
        assert_eq!(grown.value(1), 0.0);
        assert_eq!(rounded.value(1), 0.0);
        assert!(output.errors().is_error_free());
    }

    #[test]
    fn list_sum_reports_the_errors_the_addition_operator_reports() {
        let integers: ArrayRef = StdArc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1), Some(2), Some(3)]),
            Some(vec![Some(i64::MAX), Some(1)]),
            Some(vec![]),
            None,
        ]));
        let floats: ArrayRef = StdArc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
            Some(vec![Some(1.5), Some(2.5)]),
            Some(vec![Some(f64::MAX), Some(f64::MAX)]),
            Some(vec![]),
            None,
        ]));
        let parsed = parse_program(
            "SET total = sum::<I64>(input.integers), float_total = sum::<F64>(input.floats)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("integers", integers.data_type().clone(), true),
            Field::new("floats", floats.data_type().clone(), true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("total", DataType::Int64, true),
                Field::new("float_total", DataType::Float64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Generic(integers), TypedArray::Generic(floats)],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Int64(total) = output_column(&output, "total") else {
            panic!("total must be Int64");
        };
        let TypedArray::Float64(float_total) = output_column(&output, "float_total") else {
            panic!("float_total must be Float64");
        };

        assert_eq!(total.value(0), 6);
        assert_eq!(float_total.value(0), 4.0);
        assert!(output.errors().row(0).is_empty());
        // `i64::MAX + 1` overflows and `f64::MAX + f64::MAX` is not finite, so the row reports what
        // `+` reports for the same operands instead of wrapping or emitting a non-finite value.
        assert!(total.is_null(1));
        assert!(float_total.is_null(1));
        let row_codes = output
            .errors()
            .row(1)
            .iter()
            .map(|error| error.code())
            .collect::<Vec<_>>();
        assert_eq!(
            row_codes,
            vec![ErrorCode::Overflow, ErrorCode::InvalidArgument]
        );
        // An empty list has no sum and a null list stays null. Neither is an error.
        assert!(total.is_null(2));
        assert!(float_total.is_null(2));
        assert!(output.errors().row(2).is_empty());
        assert!(total.is_null(3));
        assert!(float_total.is_null(3));
        assert!(output.errors().row(3).is_empty());
    }

    #[test]
    fn executes_array_builtins() {
        let values: ArrayRef = StdArc::new(
            ListArray::from_iter_primitive::<Int64Type, _, _>([
                Some(vec![Some(99)]),
                Some(vec![Some(1), None, Some(3)]),
                Some(vec![]),
                None,
                Some(vec![Some(100)]),
            ])
            .slice(1, 3),
        );
        let fixed: ArrayRef = StdArc::new(
            FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
                [
                    Some(vec![Some(98), Some(99)]),
                    Some(vec![Some(10), Some(20)]),
                    Some(vec![Some(30), Some(40)]),
                    Some(vec![Some(50), Some(60)]),
                    Some(vec![Some(70), Some(80)]),
                ],
                2,
            )
            .slice(1, 3),
        );
        let parsed = parse_program(
            "SET total = sum::<I64>(input.values), first_value = first(input.values), last_value \
             = last(input.values), second_value = nth(input.values, 1), value_count = \
             count(input.values), fixed_last = last(input.fixed)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("values", values.data_type().clone(), true),
            Field::new("fixed", fixed.data_type().clone(), true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("total", DataType::Int64, true),
                Field::new("first_value", DataType::Int64, true),
                Field::new("last_value", DataType::Int64, true),
                Field::new("second_value", DataType::Int64, true),
                Field::new("value_count", DataType::Int64, true),
                Field::new("fixed_last", DataType::Int64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Generic(values), TypedArray::Generic(fixed)],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(total) = output_column(&output, "total") else {
            panic!("total must be Int64");
        };
        let TypedArray::Int64(first_value) = output_column(&output, "first_value") else {
            panic!("first_value must be Int64");
        };
        let TypedArray::Int64(last_value) = output_column(&output, "last_value") else {
            panic!("last_value must be Int64");
        };
        let TypedArray::Int64(second_value) = output_column(&output, "second_value") else {
            panic!("second_value must be Int64");
        };
        let TypedArray::Int64(value_count) = output_column(&output, "value_count") else {
            panic!("value_count must be Int64");
        };
        let TypedArray::Int64(fixed_last) = output_column(&output, "fixed_last") else {
            panic!("fixed_last must be Int64");
        };

        assert_eq!(total.value(0), 4);
        assert!(total.is_null(1));
        assert!(total.is_null(2));
        assert_eq!(first_value.value(0), 1);
        assert!(first_value.is_null(1));
        assert!(first_value.is_null(2));
        assert_eq!(last_value.value(0), 3);
        assert!(last_value.is_null(1));
        assert!(last_value.is_null(2));
        assert!(second_value.is_null(0));
        assert!(second_value.is_null(1));
        assert!(second_value.is_null(2));
        assert_eq!(value_count.value(0), 3);
        assert_eq!(value_count.value(1), 0);
        assert!(value_count.is_null(2));
        assert_eq!(fixed_last.value(0), 20);
        assert_eq!(fixed_last.value(1), 40);
        assert_eq!(fixed_last.value(2), 60);
    }

    #[test]
    fn executes_int64_negation_and_comparison_paths() {
        let parsed = parse_program("SET neg = -input.value, lt = input.left < input.right")
            .expect("must parse");
        let schema = schema(vec![
            Field::new("value", DataType::Int64, true),
            Field::new("left", DataType::Int64, true),
            Field::new("right", DataType::Int64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("neg", DataType::Int64, true),
                Field::new("lt", DataType::Boolean, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Int64(Int64Array::from(vec![Some(5), Some(i64::MIN)])),
                TypedArray::Int64(Int64Array::from(vec![Some(1), Some(3)])),
                TypedArray::Int64(Int64Array::from(vec![Some(2), Some(2)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(neg) = output_column(&output, "neg") else {
            panic!("neg must be Int64");
        };
        let TypedArray::Boolean(lt) = output_column(&output, "lt") else {
            panic!("lt must be Boolean");
        };

        assert_eq!(neg.value(0), -5);
        assert!(neg.is_null(1));
        assert!(lt.value(0));
        assert!(!lt.value(1));
        assert_eq!(output.errors().row(1).len(), 1);
        assert_eq!(output.errors().row(1)[0].code(), ErrorCode::Overflow);
    }

    #[test]
    fn executes_literals_not_sub_mul_and_null_propagation() {
        let parsed = parse_program(
            "SET lit = 41, notted = NOT input.flag, diff = input.left - input.right, product = \
             input.left * input.right",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("flag", DataType::Boolean, true),
            Field::new("left", DataType::Int64, true),
            Field::new("right", DataType::Int64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("lit", DataType::Int64, true),
                Field::new("notted", DataType::Boolean, true),
                Field::new("diff", DataType::Int64, true),
                Field::new("product", DataType::Int64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Boolean(BooleanArray::from(vec![Some(true), None])),
                TypedArray::Int64(Int64Array::from(vec![Some(7), None])),
                TypedArray::Int64(Int64Array::from(vec![Some(3), Some(5)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(lit) = output_column(&output, "lit") else {
            panic!("lit must be Int64");
        };
        let TypedArray::Boolean(notted) = output_column(&output, "notted") else {
            panic!("notted must be Boolean");
        };
        let TypedArray::Int64(diff) = output_column(&output, "diff") else {
            panic!("diff must be Int64");
        };
        let TypedArray::Int64(product) = output_column(&output, "product") else {
            panic!("product must be Int64");
        };

        assert_eq!(lit.value(0), 41);
        assert_eq!(lit.value(1), 41);
        assert!(!notted.value(0));
        assert!(notted.is_null(1));
        assert_eq!(diff.value(0), 4);
        assert!(diff.is_null(1));
        assert_eq!(product.value(0), 21);
        assert!(product.is_null(1));
    }

    #[test]
    fn executes_float_boolean_and_utf8_projection_paths() {
        let parsed = parse_program(
            "SET neg = -input.amount, total = input.left + input.right, cmp = input.left < \
             input.right, both = input.on AND input.off, uppered = upper(input.name), trimmed = \
             trim(input.name), len = length(input.name), lexical = input.name > input.other",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("amount", DataType::Float64, true),
            Field::new("left", DataType::Float64, true),
            Field::new("right", DataType::Float64, true),
            Field::new("on", DataType::Boolean, true),
            Field::new("off", DataType::Boolean, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("other", DataType::Utf8, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("neg", DataType::Float64, true),
                Field::new("total", DataType::Float64, true),
                Field::new("cmp", DataType::Boolean, true),
                Field::new("both", DataType::Boolean, true),
                Field::new("uppered", DataType::Utf8, true),
                Field::new("trimmed", DataType::Utf8, true),
                Field::new("len", DataType::Int64, true),
                Field::new("lexical", DataType::Boolean, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Float64(Float64Array::from(vec![Some(2.5), None])),
                TypedArray::Float64(Float64Array::from(vec![Some(1.5), Some(4.0)])),
                TypedArray::Float64(Float64Array::from(vec![Some(2.0), Some(1.0)])),
                TypedArray::Boolean(BooleanArray::from(vec![Some(true), Some(true)])),
                TypedArray::Boolean(BooleanArray::from(vec![Some(false), Some(true)])),
                TypedArray::Utf8(StringArray::from(vec![Some("  AbC "), None])),
                TypedArray::Utf8(StringArray::from(vec![Some("aaa"), Some("zzz")])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Float64(neg) = output_column(&output, "neg") else {
            panic!("neg must be Float64");
        };
        let TypedArray::Float64(total) = output_column(&output, "total") else {
            panic!("total must be Float64");
        };
        let TypedArray::Boolean(cmp) = output_column(&output, "cmp") else {
            panic!("cmp must be Boolean");
        };
        let TypedArray::Boolean(both) = output_column(&output, "both") else {
            panic!("both must be Boolean");
        };
        let TypedArray::Utf8(uppered) = output_column(&output, "uppered") else {
            panic!("uppered must be Utf8");
        };
        let TypedArray::Utf8(trimmed) = output_column(&output, "trimmed") else {
            panic!("trimmed must be Utf8");
        };
        let TypedArray::Int64(len) = output_column(&output, "len") else {
            panic!("len must be Int64");
        };
        let TypedArray::Boolean(lexical) = output_column(&output, "lexical") else {
            panic!("lexical must be Boolean");
        };

        assert_eq!(neg.value(0), -2.5);
        assert!(neg.is_null(1));
        assert_eq!(total.value(0), 3.5);
        assert!(cmp.value(0));
        assert!(!both.value(0));
        assert!(both.value(1));
        assert_eq!(uppered.value(0), "  ABC ");
        assert_eq!(trimmed.value(0), "AbC");
        assert_eq!(len.value(0), 6);
        assert!(!lexical.value(0));
        assert!(uppered.is_null(1));
    }

    #[test]
    fn reports_non_finite_float_arithmetic_per_row() {
        let parsed = parse_program(
            "SET f64_result = input.f64_left / input.f64_right, f32_result = input.f32_left * \
             input.f32_right",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("f64_left", DataType::Float64, true),
            Field::new("f64_right", DataType::Float64, true),
            Field::new("f32_left", DataType::Float32, true),
            Field::new("f32_right", DataType::Float32, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("f64_result", DataType::Float64, true),
                Field::new("f32_result", DataType::Float32, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Float64(
                    Float64Array::from(vec![Some(-99.0), Some(6.0), Some(1.0), None, Some(-99.0)])
                        .slice(1, 3),
                ),
                TypedArray::Float64(
                    Float64Array::from(vec![
                        Some(-99.0),
                        Some(3.0),
                        Some(0.0),
                        Some(0.0),
                        Some(-99.0),
                    ])
                    .slice(1, 3),
                ),
                TypedArray::Float32(
                    Float32Array::from(vec![
                        Some(-99.0),
                        Some(2.0),
                        Some(f32::MAX),
                        Some(3.0),
                        Some(-99.0),
                    ])
                    .slice(1, 3),
                ),
                TypedArray::Float32(
                    Float32Array::from(vec![
                        Some(-99.0),
                        Some(4.0),
                        Some(2.0),
                        Some(f32::NAN),
                        Some(-99.0),
                    ])
                    .slice(1, 3),
                ),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Float64(f64_result) = output_column(&output, "f64_result") else {
            panic!("f64_result must be Float64");
        };
        let TypedArray::Float32(f32_result) = output_column(&output, "f32_result") else {
            panic!("f32_result must be Float32");
        };

        assert_eq!(f64_result.value(0), 2.0);
        assert_eq!(f32_result.value(0), 8.0);
        assert!(f64_result.is_null(1));
        assert!(f32_result.is_null(1));
        assert!(f64_result.is_null(2));
        assert!(f32_result.is_null(2));
        assert!(output.errors().row(0).is_empty());
        assert_eq!(output.errors().row(1).len(), 2);
        assert_eq!(output.errors().row(2).len(), 1);
        assert!(
            output
                .errors()
                .row(1)
                .iter()
                .chain(output.errors().row(2))
                .all(|error| error.code() == ErrorCode::InvalidArgument)
        );
    }

    #[test]
    fn executes_cast_matrix_and_reports_failures() {
        let parsed = parse_program(
            "SET i_from_f = CAST::<I64>(input.flt), i_from_b = CAST::<I64>(input.flag), f_from_b \
             = CAST::<F64>(input.flag), s_from_i = CAST::<STRING>(input.num), s_from_f = \
             CAST::<STRING>(input.flt), s_from_b = CAST::<STRING>(input.flag), b_from_i = \
             CAST::<BOOL>(input.num), b_from_f = CAST::<BOOL>(input.flt), b_from_s = \
             PARSE::<BOOL>(input.txt), f_from_s = PARSE::<F64>(input.txt)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("flt", DataType::Float64, true),
            Field::new("flag", DataType::Boolean, true),
            Field::new("num", DataType::Int64, true),
            Field::new("txt", DataType::Utf8, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("i_from_f", DataType::Int64, true),
                Field::new("i_from_b", DataType::Int64, true),
                Field::new("f_from_b", DataType::Float64, true),
                Field::new("s_from_i", DataType::Utf8, true),
                Field::new("s_from_f", DataType::Utf8, true),
                Field::new("s_from_b", DataType::Utf8, true),
                Field::new("b_from_i", DataType::Boolean, true),
                Field::new("b_from_f", DataType::Boolean, true),
                Field::new("b_from_s", DataType::Boolean, true),
                Field::new("f_from_s", DataType::Float64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Float64(Float64Array::from(vec![Some(1.0), Some(2.5)])),
                TypedArray::Boolean(BooleanArray::from(vec![Some(true), Some(false)])),
                TypedArray::Int64(Int64Array::from(vec![Some(1), Some(2)])),
                TypedArray::Utf8(StringArray::from(vec![Some("true"), Some("nan")])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Int64(i_from_f) = output_column(&output, "i_from_f") else {
            panic!("i_from_f must be Int64");
        };
        let TypedArray::Int64(i_from_b) = output_column(&output, "i_from_b") else {
            panic!("i_from_b must be Int64");
        };
        let TypedArray::Float64(f_from_b) = output_column(&output, "f_from_b") else {
            panic!("f_from_b must be Float64");
        };
        let TypedArray::Utf8(s_from_i) = output_column(&output, "s_from_i") else {
            panic!("s_from_i must be Utf8");
        };
        let TypedArray::Utf8(s_from_f) = output_column(&output, "s_from_f") else {
            panic!("s_from_f must be Utf8");
        };
        let TypedArray::Utf8(s_from_b) = output_column(&output, "s_from_b") else {
            panic!("s_from_b must be Utf8");
        };
        let TypedArray::Boolean(b_from_i) = output_column(&output, "b_from_i") else {
            panic!("b_from_i must be Boolean");
        };
        let TypedArray::Boolean(b_from_f) = output_column(&output, "b_from_f") else {
            panic!("b_from_f must be Boolean");
        };
        let TypedArray::Boolean(b_from_s) = output_column(&output, "b_from_s") else {
            panic!("b_from_s must be Boolean");
        };
        let TypedArray::Float64(f_from_s) = output_column(&output, "f_from_s") else {
            panic!("f_from_s must be Float64");
        };

        // 2.5 is not a whole number, and 2 and 2.5 are neither 0 nor 1, so the second row fails each
        // of those conversions; "nan" is not true or false, and "true" is not a number.
        assert_eq!(i_from_f.value(0), 1);
        assert!(i_from_f.is_null(1));
        assert_eq!(i_from_b.value(0), 1);
        assert_eq!(i_from_b.value(1), 0);
        assert_eq!(f_from_b.value(0), 1.0);
        assert_eq!(f_from_b.value(1), 0.0);
        assert_eq!(s_from_i.value(0), "1");
        assert_eq!(s_from_i.value(1), "2");
        assert_eq!(s_from_f.value(0), "1");
        assert_eq!(s_from_f.value(1), "2.5");
        assert_eq!(s_from_b.value(0), "true");
        assert_eq!(s_from_b.value(1), "false");
        assert!(b_from_i.value(0));
        assert!(b_from_i.is_null(1));
        assert!(b_from_f.value(0));
        assert!(b_from_f.is_null(1));
        assert!(b_from_s.value(0));
        assert!(b_from_s.is_null(1));
        assert!(f_from_s.is_null(0));
        assert!(f_from_s.value(1).is_nan());
        assert_eq!(output.errors().row(0).len(), 1);
        assert_eq!(output.errors().row(1).len(), 4);
    }

    #[test]
    fn kernel_casts_only_report_new_nulls() {
        let parsed = parse_program(
            "SET parsed = PARSE::<I64>(input.text), narrowed = CAST::<I8>(input.wide)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("wide", DataType::Int64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("parsed", DataType::Int64, true),
                Field::new("narrowed", DataType::Int8, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec![
                    Some("7"),
                    None,
                    Some("bad"),
                    Some("-2"),
                ])),
                TypedArray::Int64(Int64Array::from(vec![Some(1), None, Some(128), Some(-2)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Int64(parsed) = output_column(&output, "parsed") else {
            panic!("parsed must be Int64");
        };
        let TypedArray::Int8(narrowed) = output_column(&output, "narrowed") else {
            panic!("narrowed must be Int8");
        };

        assert_eq!(parsed.value(0), 7);
        assert_eq!(narrowed.value(0), 1);
        assert!(parsed.is_null(1));
        assert!(narrowed.is_null(1));
        assert!(parsed.is_null(2));
        assert!(narrowed.is_null(2));
        assert_eq!(parsed.value(3), -2);
        assert_eq!(narrowed.value(3), -2);
        assert!(output.errors().row(0).is_empty());
        assert!(output.errors().row(1).is_empty());
        assert_eq!(output.errors().row(2).len(), 2);
        assert!(
            output
                .errors()
                .row(2)
                .iter()
                .all(|error| error.code() == ErrorCode::CastFailed)
        );
        assert!(output.errors().row(3).is_empty());
    }

    #[test]
    fn executes_extended_builtin_instructions() {
        let parsed = parse_program(
            "SET chosen = coalesce(input.primary, input.fallback), was_null = \
             is_null(input.primary), maybe = nullif(input.primary, input.fallback), has = \
             contains(input.text, input.needle), starts = starts_with(input.text, input.prefix), \
             ends = ends_with(input.text, input.suffix)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("primary", DataType::Utf8, true),
            Field::new("fallback", DataType::Utf8, true),
            Field::new("text", DataType::Utf8, true),
            Field::new("needle", DataType::Utf8, true),
            Field::new("prefix", DataType::Utf8, true),
            Field::new("suffix", DataType::Utf8, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("chosen", DataType::Utf8, true),
                Field::new("was_null", DataType::Boolean, true),
                Field::new("maybe", DataType::Utf8, true),
                Field::new("has", DataType::Boolean, true),
                Field::new("starts", DataType::Boolean, true),
                Field::new("ends", DataType::Boolean, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec![None, Some("same"), Some("keep")])),
                TypedArray::Utf8(StringArray::from(vec![
                    Some("backup"),
                    Some("same"),
                    Some("other"),
                ])),
                TypedArray::Utf8(StringArray::from(vec![
                    Some("hello.rs"),
                    Some("banana"),
                    None,
                ])),
                TypedArray::Utf8(StringArray::from(vec![Some(".rs"), Some("nan"), Some("x")])),
                TypedArray::Utf8(StringArray::from(vec![Some("he"), Some("ba"), Some("z")])),
                TypedArray::Utf8(StringArray::from(vec![Some(".rs"), Some("na"), Some("y")])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Utf8(chosen) = output_column(&output, "chosen") else {
            panic!("chosen must be Utf8");
        };
        let TypedArray::Boolean(was_null) = output_column(&output, "was_null") else {
            panic!("was_null must be Boolean");
        };
        let TypedArray::Utf8(maybe) = output_column(&output, "maybe") else {
            panic!("maybe must be Utf8");
        };
        let TypedArray::Boolean(has) = output_column(&output, "has") else {
            panic!("has must be Boolean");
        };
        let TypedArray::Boolean(starts) = output_column(&output, "starts") else {
            panic!("starts must be Boolean");
        };
        let TypedArray::Boolean(ends) = output_column(&output, "ends") else {
            panic!("ends must be Boolean");
        };

        assert_eq!(chosen.value(0), "backup");
        assert_eq!(chosen.value(1), "same");
        assert_eq!(chosen.value(2), "keep");
        assert!(was_null.value(0));
        assert!(!was_null.value(1));
        assert!(!was_null.value(2));
        assert!(maybe.is_null(0));
        assert!(maybe.is_null(1));
        assert_eq!(maybe.value(2), "keep");
        assert!(has.value(0));
        assert!(has.value(1));
        assert!(has.is_null(2));
        assert!(starts.value(0));
        assert!(starts.value(1));
        assert!(starts.is_null(2));
        assert!(ends.value(0));
        assert!(ends.value(1));
        assert!(ends.is_null(2));
        assert!(output.errors().is_error_free());
    }

    #[test]
    fn executes_abs_and_reports_overflow() {
        let parsed = parse_program("SET int_abs = abs(input.ints), float_abs = abs(input.floats)")
            .expect("must parse");
        let schema = schema(vec![
            Field::new("ints", DataType::Int64, true),
            Field::new("floats", DataType::Float64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("int_abs", DataType::Int64, true),
                Field::new("float_abs", DataType::Float64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Int64(Int64Array::from(vec![Some(-7), Some(i64::MIN), None])),
                TypedArray::Float64(Float64Array::from(vec![Some(-1.5), Some(2.25), None])),
            ],
        )
        .expect("batch must build");
        let int_abs_span = instruction_span(&compiled, |kind| {
            matches!(
                kind,
                InstructionKind::Builtin {
                    lowering: BuiltinLowering::Abs,
                    inputs,
                    ..
                } if inputs.first().is_some_and(|input| input.ty == RegisterType::Int64)
            )
        });

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Int64(int_abs) = output_column(&output, "int_abs") else {
            panic!("int_abs must be Int64");
        };
        let TypedArray::Float64(float_abs) = output_column(&output, "float_abs") else {
            panic!("float_abs must be Float64");
        };

        assert_eq!(int_abs.value(0), 7);
        assert!(int_abs.is_null(1));
        assert!(int_abs.is_null(2));
        assert_eq!(float_abs.value(0), 1.5);
        assert_eq!(float_abs.value(1), 2.25);
        assert!(float_abs.is_null(2));
        assert_eq!(output.errors().row(0).len(), 0);
        assert_eq!(output.errors().row(1).len(), 1);
        assert_eq!(output.errors().row(1)[0].code(), ErrorCode::Overflow);
        assert_eq!(output.errors().row(1)[0].span, int_abs_span);
    }

    #[test]
    fn executes_narrow_numeric_and_float32_paths() {
        let parsed = parse_program(
            "SET u8_sum = input.u8 + (CAST::<U8>(1)), i8_abs = abs(input.i8), u16_keep = \
             coalesce(input.u16, CAST::<U16>(0)), u32_same = nullif(input.u32, CAST::<U32>(999)), \
             u64_sum = input.u64 + (CAST::<U64>(2)), f32_sum = input.f32 + (CAST::<F32>(1.5)), \
             f32_text = CAST::<STRING>(input.f32)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("u8", DataType::UInt8, true),
            Field::new("i8", DataType::Int8, true),
            Field::new("u16", DataType::UInt16, true),
            Field::new("u32", DataType::UInt32, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("f32", DataType::Float32, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("u8_sum", DataType::UInt8, true),
                Field::new("i8_abs", DataType::Int8, true),
                Field::new("u16_keep", DataType::UInt16, true),
                Field::new("u32_same", DataType::UInt32, true),
                Field::new("u64_sum", DataType::UInt64, true),
                Field::new("f32_sum", DataType::Float32, true),
                Field::new("f32_text", DataType::Utf8, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::UInt8(UInt8Array::from(vec![Some(5u8)])),
                TypedArray::Int8(Int8Array::from(vec![Some(-7i8)])),
                TypedArray::UInt16(UInt16Array::from(vec![Some(9u16)])),
                TypedArray::UInt32(UInt32Array::from(vec![Some(42u32)])),
                TypedArray::UInt64(UInt64Array::from(vec![Some(100u64)])),
                TypedArray::Float32(Float32Array::from(vec![Some(2.5f32)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::UInt8(u8_sum) = output_column(&output, "u8_sum") else {
            panic!("u8_sum must be UInt8");
        };
        let TypedArray::Int8(i8_abs) = output_column(&output, "i8_abs") else {
            panic!("i8_abs must be Int8");
        };
        let TypedArray::UInt16(u16_keep) = output_column(&output, "u16_keep") else {
            panic!("u16_keep must be UInt16");
        };
        let TypedArray::UInt32(u32_same) = output_column(&output, "u32_same") else {
            panic!("u32_same must be UInt32");
        };
        let TypedArray::UInt64(u64_sum) = output_column(&output, "u64_sum") else {
            panic!("u64_sum must be UInt64");
        };
        let TypedArray::Float32(f32_sum) = output_column(&output, "f32_sum") else {
            panic!("f32_sum must be Float32");
        };
        let TypedArray::Utf8(f32_text) = output_column(&output, "f32_text") else {
            panic!("f32_text must be Utf8");
        };

        assert_eq!(u8_sum.value(0), 6);
        assert_eq!(i8_abs.value(0), 7);
        assert_eq!(u16_keep.value(0), 9);
        assert_eq!(u32_same.value(0), 42);
        assert_eq!(u64_sum.value(0), 102);
        assert_eq!(f32_sum.value(0), 4.0);
        assert_eq!(f32_text.value(0), "2.5");
        assert!(output.errors().row(0).is_empty());
    }

    #[test]
    fn executes_numeric_binary_dispatch_for_all_scalar_widths() {
        let parsed = parse_program(
            "SET u8_eq = input.u8 = (CAST::<U8>(5)), u16_sum = input.u16 + (CAST::<U16>(2)), \
             i16_rem = input.i16 % (CAST::<I16>(4)), i32_gte = input.i32 >= (CAST::<I32>(9)), \
             u32_product = input.u32 * (CAST::<U32>(3)), u64_lt = input.u64 < (CAST::<U64>(20)), \
             f32_lte = input.f32 <= (CAST::<F32>(1.5))",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("u8", DataType::UInt8, true),
            Field::new("u16", DataType::UInt16, true),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("u32", DataType::UInt32, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("f32", DataType::Float32, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("u8_eq", DataType::Boolean, true),
                Field::new("u16_sum", DataType::UInt16, true),
                Field::new("i16_rem", DataType::Int16, true),
                Field::new("i32_gte", DataType::Boolean, true),
                Field::new("u32_product", DataType::UInt32, true),
                Field::new("u64_lt", DataType::Boolean, true),
                Field::new("f32_lte", DataType::Boolean, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::UInt8(UInt8Array::from(vec![Some(5u8), Some(4u8)])),
                TypedArray::UInt16(UInt16Array::from(vec![Some(8u16), Some(9u16)])),
                TypedArray::Int16(Int16Array::from(vec![Some(10i16), Some(-9i16)])),
                TypedArray::Int32(Int32Array::from(vec![Some(9i32), Some(8i32)])),
                TypedArray::UInt32(UInt32Array::from(vec![Some(7u32), Some(11u32)])),
                TypedArray::UInt64(UInt64Array::from(vec![Some(19u64), Some(20u64)])),
                TypedArray::Float32(Float32Array::from(vec![Some(1.5f32), Some(2.0f32)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Boolean(u8_eq) = output_column(&output, "u8_eq") else {
            panic!("u8_eq must be Boolean");
        };
        let TypedArray::UInt16(u16_sum) = output_column(&output, "u16_sum") else {
            panic!("u16_sum must be UInt16");
        };
        let TypedArray::Int16(i16_rem) = output_column(&output, "i16_rem") else {
            panic!("i16_rem must be Int16");
        };
        let TypedArray::Boolean(i32_gte) = output_column(&output, "i32_gte") else {
            panic!("i32_gte must be Boolean");
        };
        let TypedArray::UInt32(u32_product) = output_column(&output, "u32_product") else {
            panic!("u32_product must be UInt32");
        };
        let TypedArray::Boolean(u64_lt) = output_column(&output, "u64_lt") else {
            panic!("u64_lt must be Boolean");
        };
        let TypedArray::Boolean(f32_lte) = output_column(&output, "f32_lte") else {
            panic!("f32_lte must be Boolean");
        };

        assert!(u8_eq.value(0));
        assert!(!u8_eq.value(1));
        assert_eq!(u16_sum.value(0), 10);
        assert_eq!(u16_sum.value(1), 11);
        assert_eq!(i16_rem.value(0), 2);
        assert_eq!(i16_rem.value(1), -1);
        assert!(i32_gte.value(0));
        assert!(!i32_gte.value(1));
        assert_eq!(u32_product.value(0), 21);
        assert_eq!(u32_product.value(1), 33);
        assert!(u64_lt.value(0));
        assert!(!u64_lt.value(1));
        assert!(f32_lte.value(0));
        assert!(!f32_lte.value(1));
        assert!(output.errors().is_error_free());
    }

    #[test]
    fn converts_case_with_unicode_mappings_over_sliced_and_multibyte_values() {
        let input = StringArray::from(vec![
            Some("skipped-ü"),
            Some("MiXeD"),
            None,
            Some("grüßen-ok"),
            Some(""),
            Some("\u{39f}\u{394}\u{39f}\u{3a3}"),
        ]);
        // A sliced column still points at the full value buffer, so offsets and validity have
        // to stay aligned with the untouched bytes around the slice. This slice holds only ASCII
        // text between non-ASCII neighbours.
        let ascii = input.slice(1, 2);
        assert_eq!(
            CaseMapping::Upper.execute(&ascii),
            StringArray::from(vec![Some("MIXED"), None])
        );
        assert_eq!(
            CaseMapping::Lower.execute(&ascii),
            StringArray::from(vec![Some("mixed"), None])
        );

        let sliced = input.slice(1, 5);

        let upper = CaseMapping::Upper.execute(&sliced);
        let lower = CaseMapping::Lower.execute(&sliced);

        assert_eq!(upper.len(), 5);
        assert_eq!(upper.value(0), "MIXED");
        assert!(upper.is_null(1));
        // Case conversion uses Unicode's full mappings, so `ß` uppercases to `SS` and the output
        // value is longer than the input it was built from.
        assert_eq!(upper.value(2), "GRÜSSEN-OK");
        assert_eq!(upper.value(3), "");
        assert_eq!(upper.value(4), "\u{39f}\u{394}\u{39f}\u{3a3}");
        assert_eq!(lower.value(0), "mixed");
        assert!(lower.is_null(1));
        assert_eq!(lower.value(2), "grüßen-ok");
        assert_eq!(lower.value(3), "");
        // A trailing sigma lowercases to its final form. The condition is contextual but not
        // locale-dependent, so it belongs to the one mapping both folding and execution apply.
        assert_eq!(lower.value(4), "\u{3bf}\u{3b4}\u{3bf}\u{3c2}");
    }

    #[test]
    fn folded_and_executed_case_calls_produce_the_same_value() {
        let texts = [
            "",
            "plain ascii",
            "Grüßen",
            // A capital sigma lowercases to its final form only at the end of a word.
            "\u{39f}\u{394}\u{39f}\u{3a3} \u{3a3}\u{39f}\u{3a3}",
            // A dotted capital I lowercases to two scalar values.
            "\u{130}stanbul",
            // A titlecase digraph has distinct lowercase and uppercase forms.
            "\u{1c5}emal",
        ];
        for function in ["lower", "upper"] {
            for text in texts {
                let source =
                    format!("SET folded = {function}('{text}'), executed = {function}(input.raw)");
                let parsed = parse_program(&source).expect("must parse");
                let schema = schema(vec![Field::new("raw", DataType::Utf8, true)]);
                let compiled = compile_program_with_output_fields(
                    &parsed,
                    schema.clone(),
                    vec![
                        Field::new("folded", DataType::Utf8, true),
                        Field::new("executed", DataType::Utf8, true),
                    ],
                );
                // The literal call folds away, leaving the column call as the only case builtin.
                let case_builtins = compiled
                    .instructions
                    .iter()
                    .filter(|instruction| {
                        matches!(
                            instruction.kind,
                            InstructionKind::Builtin {
                                lowering: BuiltinLowering::Lower | BuiltinLowering::Upper,
                                ..
                            }
                        )
                    })
                    .count();
                assert_eq!(case_builtins, 1, "{source}");
                let batch = TypedBatch::try_new(
                    schema,
                    vec![TypedArray::Utf8(StringArray::from(vec![Some(text)]))],
                )
                .expect("batch must build");

                let output =
                    execute_program_sync(&compiled, &batch).expect("execution must succeed");

                let TypedArray::Utf8(folded) = output_column(&output, "folded") else {
                    panic!("folded must be Utf8");
                };
                let TypedArray::Utf8(executed) = output_column(&output, "executed") else {
                    panic!("executed must be Utf8");
                };
                assert_eq!(folded.value(0), executed.value(0), "{source}");
            }
        }
    }

    #[test]
    fn function_aliases_evaluate_like_their_canonical_names() {
        let parsed = parse_program(
            "SET ceil_value = ceil(input.amount), ceiling_value = ceiling(input.amount), \
             pow_value = pow(input.amount, 2.0), power_value = power(input.amount, 2.0), \
             substr_value = substr(input.text, 2, 3), substring_value = substring(input.text, 2, \
             3), trim_value = trim(input.text), btrim_value = btrim(input.text), length_value = \
             length(input.text), char_length_value = char_length(input.text)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("amount", DataType::Float64, true),
            Field::new("text", DataType::Utf8, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("ceil_value", DataType::Float64, true),
                Field::new("ceiling_value", DataType::Float64, true),
                Field::new("pow_value", DataType::Float64, true),
                Field::new("power_value", DataType::Float64, true),
                Field::new("substr_value", DataType::Utf8, true),
                Field::new("substring_value", DataType::Utf8, true),
                Field::new("trim_value", DataType::Utf8, true),
                Field::new("btrim_value", DataType::Utf8, true),
                Field::new("length_value", DataType::Int64, true),
                Field::new("char_length_value", DataType::Int64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Float64(Float64Array::from(vec![Some(1.25), Some(-2.5), None])),
                TypedArray::Utf8(StringArray::from(vec![Some(" grüßen "), Some(""), None])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        for (canonical, alias) in [
            ("ceil_value", "ceiling_value"),
            ("pow_value", "power_value"),
            ("substr_value", "substring_value"),
            ("trim_value", "btrim_value"),
            ("length_value", "char_length_value"),
        ] {
            assert_eq!(
                output_column(&output, canonical).as_array(),
                output_column(&output, alias).as_array(),
                "{alias} must evaluate like {canonical}"
            );
        }
        assert!(output.errors().is_error_free());
    }

    #[test]
    fn nullif_uses_the_same_equality_as_the_comparison_operator() {
        let parsed = parse_program(
            "SET equal = input.left = input.right, nullified = is_null(nullif(input.left, \
             input.right))",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("left", DataType::Float64, true),
            Field::new("right", DataType::Float64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("equal", DataType::Boolean, false),
                Field::new("nullified", DataType::Boolean, false),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Float64(Float64Array::from(vec![
                    Some(f64::NAN),
                    Some(0.0),
                    Some(1.5),
                    None,
                    None,
                    Some(1.5),
                ])),
                TypedArray::Float64(Float64Array::from(vec![
                    Some(f64::NAN),
                    Some(-0.0),
                    Some(1.5),
                    Some(1.5),
                    None,
                    None,
                ])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Boolean(equal) = output_column(&output, "equal") else {
            panic!("equal must be Boolean");
        };
        let TypedArray::Boolean(nullified) = output_column(&output, "nullified") else {
            panic!("nullified must be Boolean");
        };

        assert_eq!(
            equal,
            &BooleanArray::from(vec![false, true, true, false, true, false])
        );
        assert_eq!(
            nullified,
            &BooleanArray::from(vec![false, true, true, true, true, false])
        );
    }

    #[test]
    fn text_buffer_builtins_preserve_unicode_nulls_and_slices() {
        let input = StringArray::from(vec![
            Some("skipped"),
            Some("\u{2003}é界\u{2009}"),
            None,
            Some(" plain "),
            Some(""),
            Some("ignored"),
        ])
        .slice(1, 4);

        assert_eq!(
            execute_trim(&input),
            StringArray::from(vec![Some("é界"), None, Some("plain"), Some("")])
        );
        assert_eq!(
            execute_ltrim(&input),
            StringArray::from(vec![Some("é界\u{2009}"), None, Some("plain "), Some("")])
        );
        assert_eq!(
            execute_rtrim(&input),
            StringArray::from(vec![Some("\u{2003}é界"), None, Some(" plain"), Some("")])
        );
        assert_eq!(
            execute_length(&input),
            Int64Array::from(vec![Some(4), None, Some(7), Some(0)])
        );
        assert_eq!(
            execute_bit_length(&input),
            Int64Array::from(vec![Some(88), None, Some(56), Some(0)])
        );

        let replace_input = StringArray::from(vec![
            Some("skipped"),
            Some("é界é"),
            None,
            Some("banana"),
            Some(""),
            Some("ignored"),
        ])
        .slice(1, 4);
        let from = StringArray::from(vec![
            Some("skip"),
            Some("é"),
            Some("x"),
            Some("na"),
            Some(""),
            Some("ignore"),
        ])
        .slice(1, 4);
        let to = StringArray::from(vec![
            Some("skip"),
            Some("X"),
            Some("y"),
            Some("_"),
            Some("-"),
            Some("ignore"),
        ])
        .slice(1, 4);
        assert_eq!(
            execute_replace(&replace_input, Operand::Column(&from), Operand::Column(&to)),
            StringArray::from(vec![Some("X界X"), None, Some("ba__"), Some("-")])
        );
    }

    /// Executes `program` over a batch whose every row holds `text`, one of the counts in `count`,
    /// and a two-element list.
    fn execute_counted_text(
        program: &str,
        text: &str,
        count: TypedArray,
        outputs: Vec<Field>,
    ) -> TypedBatch {
        let rows = count.len();
        let values: ArrayRef = StdArc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            std::iter::repeat_n(Some(vec![Some(10), Some(20)]), rows),
        ));
        let parsed = parse_program(program).expect("must parse");
        let schema = schema(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new("count", count.data_type(), true),
            Field::new("values", values.data_type().clone(), false),
        ]);
        let compiled = compile_program_with_output_fields(&parsed, schema.clone(), outputs);
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from_iter_values(std::iter::repeat_n(
                    text, rows,
                ))),
                count,
                TypedArray::Generic(values),
            ],
        )
        .expect("batch must build");
        execute_program_sync(&compiled, &batch).expect("execution must succeed")
    }

    fn text_output<'a>(batch: &'a TypedBatch, name: &str) -> &'a StringArray {
        let TypedArray::Utf8(values) = output_column(batch, name) else {
            panic!("{name} must be Utf8");
        };
        values
    }

    #[test]
    fn count_and_position_builtins_read_integer_arguments_at_their_full_range() {
        const PROGRAM: &str = "SET lefted = left(input.text, input.count), righted = \
                               right(input.text, input.count), tail = substr(input.text, \
                               input.count), piece = substr(input.text, 2, input.count), part = \
                               split_part(input.text, '.', input.count), item = nth(input.values, \
                               input.count)";
        let outputs = || {
            vec![
                Field::new("lefted", DataType::Utf8, true),
                Field::new("righted", DataType::Utf8, true),
                Field::new("tail", DataType::Utf8, true),
                Field::new("piece", DataType::Utf8, true),
                Field::new("part", DataType::Utf8, true),
                Field::new("item", DataType::Int64, true),
            ]
        };

        // Unsigned counts above the signed range keep their value: they reach past the end of any
        // text or list, exactly as the largest signed count does.
        let unsigned = TypedArray::UInt64(UInt64Array::from(vec![
            Some(u64::MAX),
            Some(1 << 63),
            Some(1),
            None,
        ]));
        let output = execute_counted_text(PROGRAM, "hé.llo", unsigned, outputs());
        let lefted = text_output(&output, "lefted");
        let righted = text_output(&output, "righted");
        let tail = text_output(&output, "tail");
        let piece = text_output(&output, "piece");
        let part = text_output(&output, "part");
        let TypedArray::Int64(item) = output_column(&output, "item") else {
            panic!("item must be Int64");
        };
        for row in 0..2 {
            assert_eq!(lefted.value(row), "hé.llo");
            assert_eq!(righted.value(row), "hé.llo");
            assert_eq!(tail.value(row), "");
            assert_eq!(piece.value(row), "é.llo");
            assert_eq!(part.value(row), "");
            assert!(item.is_null(row));
        }
        assert_eq!(lefted.value(2), "h");
        assert_eq!(righted.value(2), "o");
        assert_eq!(tail.value(2), "hé.llo");
        assert_eq!(piece.value(2), "é");
        assert_eq!(part.value(2), "hé");
        assert_eq!(item.value(2), 20);
        for column in [lefted, righted, tail, piece, part] {
            assert!(column.is_null(3));
        }
        assert!(item.is_null(3));
        assert!(output.errors().is_error_free());

        // The most negative count keeps its distance below zero.
        let signed = TypedArray::Int64(Int64Array::from(vec![
            Some(i64::MIN),
            Some(i64::MAX),
            Some(-1),
            None,
        ]));
        let output = execute_counted_text(PROGRAM, "hé.llo", signed, outputs());
        let lefted = text_output(&output, "lefted");
        let righted = text_output(&output, "righted");
        let tail = text_output(&output, "tail");
        let piece = text_output(&output, "piece");
        let part = text_output(&output, "part");
        let TypedArray::Int64(item) = output_column(&output, "item") else {
            panic!("item must be Int64");
        };
        assert_eq!(lefted.value(0), "");
        assert_eq!(righted.value(0), "");
        assert_eq!(tail.value(0), "hé.llo");
        assert_eq!(piece.value(0), "");
        assert_eq!(part.value(0), "");
        assert!(item.is_null(0));
        assert_eq!(lefted.value(1), "hé.llo");
        assert_eq!(righted.value(1), "hé.llo");
        assert_eq!(tail.value(1), "");
        assert_eq!(piece.value(1), "é.llo");
        assert_eq!(part.value(1), "");
        assert!(item.is_null(1));
        assert_eq!(lefted.value(2), "hé.ll");
        assert_eq!(righted.value(2), "é.llo");
        assert_eq!(tail.value(2), "hé.llo");
        assert_eq!(piece.value(2), "");
        assert_eq!(part.value(2), "");
        assert!(item.is_null(2));
        for column in [lefted, righted, tail, piece, part] {
            assert!(column.is_null(3));
        }
        assert!(item.is_null(3));
        assert!(output.errors().is_error_free());
    }

    /// The code and message of every error `row` reported.
    fn reported_errors(batch: &TypedBatch, row: usize) -> Vec<(ErrorCode, String)> {
        batch
            .errors()
            .row(row)
            .iter()
            .map(|error| (error.code(), error.reason.to_string()))
            .collect()
    }

    #[test]
    fn count_sized_text_reports_results_a_string_column_cannot_hold() {
        const PROGRAM: &str = "SET repeated = repeat(input.text, input.count), left_padded = \
                               lpad(input.text, input.count, '*'), right_padded = \
                               rpad(input.text, input.count, '*')";
        let outputs = || {
            vec![
                Field::new("repeated", DataType::Utf8, true),
                Field::new("left_padded", DataType::Utf8, true),
                Field::new("right_padded", DataType::Utf8, true),
            ]
        };
        let refused = [
            "repeat result exceeds the text one STRING column holds",
            "lpad result exceeds the text one STRING column holds",
            "rpad result exceeds the text one STRING column holds",
        ]
        .map(|message| (ErrorCode::Overflow, message.to_string()));

        // Successes, refusals, typed nulls and empty results share one batch, and each refused
        // row fails alone without anything being allocated for it.
        let unsigned = TypedArray::UInt64(UInt64Array::from(vec![
            Some(3),
            Some(u64::MAX),
            None,
            Some(0),
        ]));
        let output = execute_counted_text(PROGRAM, "ab", unsigned, outputs());
        let repeated = text_output(&output, "repeated");
        let left_padded = text_output(&output, "left_padded");
        let right_padded = text_output(&output, "right_padded");
        assert_eq!(repeated.value(0), "ababab");
        assert_eq!(left_padded.value(0), "*ab");
        assert_eq!(right_padded.value(0), "ab*");
        for column in [repeated, left_padded, right_padded] {
            assert!(column.is_null(1));
            assert!(column.is_null(2));
            assert_eq!(column.value(3), "");
        }
        assert!(output.errors().row(0).is_empty());
        assert_eq!(reported_errors(&output, 1), refused);
        assert!(output.errors().row(2).is_empty());
        assert!(output.errors().row(3).is_empty());

        // A negative count repeats and pads to nothing, as zero does.
        let signed = TypedArray::Int64(Int64Array::from(vec![
            Some(i64::MAX),
            Some(i64::MIN),
            Some(2),
            None,
        ]));
        let output = execute_counted_text(PROGRAM, "ab", signed, outputs());
        let repeated = text_output(&output, "repeated");
        let left_padded = text_output(&output, "left_padded");
        let right_padded = text_output(&output, "right_padded");
        for column in [repeated, left_padded, right_padded] {
            assert!(column.is_null(0));
            assert_eq!(column.value(1), "");
            assert!(column.is_null(3));
        }
        assert_eq!(repeated.value(2), "abab");
        assert_eq!(left_padded.value(2), "ab");
        assert_eq!(right_padded.value(2), "ab");
        assert_eq!(reported_errors(&output, 0), refused);
        for row in 1..4 {
            assert!(output.errors().row(row).is_empty());
        }
    }

    #[test]
    fn count_sized_text_in_an_unselected_arm_neither_allocates_nor_fails() {
        let parsed = parse_program(
            "SET guarded = CASE WHEN input.count < (CAST::<U64>(10)) THEN repeat(input.text, \
             input.count) ELSE 'skipped' END",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new("count", DataType::UInt64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("guarded", DataType::Utf8, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec!["ab", "ab", "ab"])),
                TypedArray::UInt64(UInt64Array::from(vec![Some(2), Some(u64::MAX), None])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Utf8(guarded) = output_column(&output, "guarded") else {
            panic!("guarded must be Utf8");
        };

        assert_eq!(guarded.value(0), "abab");
        assert_eq!(guarded.value(1), "skipped");
        assert_eq!(guarded.value(2), "skipped");
        assert!(output.errors().is_error_free());
    }

    #[test]
    fn shared_count_sized_text_is_charged_for_every_row_it_stands_for() {
        // Two bytes repeated 600,000,000 times fit one STRING column once, but a value every
        // message shares fills the column once per message, and two of them exceed it.
        let parsed = parse_program("SET repeated = repeat('ab', 600000000)").expect("must parse");
        let schema = schema(vec![Field::new("sequence", DataType::Int64, false)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("repeated", DataType::Utf8, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Int64(Int64Array::from(vec![1, 2]))],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
        let TypedArray::Utf8(repeated) = output_column(&output, "repeated") else {
            panic!("repeated must be Utf8");
        };

        for row in 0..2 {
            assert!(repeated.is_null(row));
            let [error] = output.errors().row(row) else {
                panic!("row {row} must report one error");
            };
            assert_eq!(error.code(), ErrorCode::Overflow);
            assert_eq!(
                error.reason.to_string(),
                "repeat result exceeds the text one STRING column holds"
            );
        }
    }

    #[test]
    fn compares_nan_floats_with_ieee_semantics() {
        let parsed = parse_program(
            "SET eq = input.left = input.right, neq = input.left != input.right, gt = input.left \
             > input.right, lt = input.left < input.right",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("left", DataType::Float64, true),
            Field::new("right", DataType::Float64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("eq", DataType::Boolean, true),
                Field::new("neq", DataType::Boolean, true),
                Field::new("gt", DataType::Boolean, true),
                Field::new("lt", DataType::Boolean, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Float64(Float64Array::from(vec![
                    Some(f64::NAN),
                    Some(f64::NAN),
                    Some(1.0),
                ])),
                TypedArray::Float64(Float64Array::from(vec![
                    Some(f64::NAN),
                    Some(1.0),
                    Some(1.0),
                ])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Boolean(eq) = output_column(&output, "eq") else {
            panic!("eq must be Boolean");
        };
        let TypedArray::Boolean(neq) = output_column(&output, "neq") else {
            panic!("neq must be Boolean");
        };
        let TypedArray::Boolean(gt) = output_column(&output, "gt") else {
            panic!("gt must be Boolean");
        };
        let TypedArray::Boolean(lt) = output_column(&output, "lt") else {
            panic!("lt must be Boolean");
        };

        // NaN is unordered against every value including itself, so only `!=` holds.
        assert!(!eq.value(0));
        assert!(neq.value(0));
        assert!(!gt.value(0));
        assert!(!lt.value(0));
        assert!(!eq.value(1));
        assert!(neq.value(1));
        assert!(!gt.value(1));
        assert!(!lt.value(1));
        assert!(eq.value(2));
        assert!(!neq.value(2));
        assert!(output.errors().is_error_free());
    }

    #[test]
    fn executes_datetime_comparisons_and_casts() {
        let parsed = parse_program(
            "SET occurred_text = CAST::<STRING>(input.occurred_at), occurred_roundtrip = \
             PARSE::<DATETIME>(CAST::<STRING>(input.occurred_at)), occurred_nanos = \
             CAST::<I64>(input.occurred_at) WHERE input.occurred_at > \
             (PARSE::<DATETIME>('2026-04-07T00:00:00Z'))",
        )
        .expect("must parse");
        let schema = schema(vec![Field::new(
            "occurred_at",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            true,
        )]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("occurred_text", DataType::Utf8, true),
                Field::new(
                    "occurred_roundtrip",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                    true,
                ),
                Field::new("occurred_nanos", DataType::Int64, true),
            ],
        );
        let expected_occured_nanos =
            chrono::DateTime::parse_from_rfc3339("2026-04-07T12:34:56.123456789Z")
                .expect("valid timestamp")
                .timestamp_nanos_opt()
                .expect("timestamp must fit in nanoseconds");
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Datetime(
                TimestampNanosecondArray::from(vec![
                    Some(expected_occured_nanos),
                    Some(
                        chrono::DateTime::parse_from_rfc3339("2026-04-06T23:59:59Z")
                            .expect("valid timestamp")
                            .timestamp_nanos_opt()
                            .expect("timestamp must fit in nanoseconds"),
                    ),
                ])
                .with_timezone_utc(),
            )],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Utf8(occurred_text) = output_column(&output, "occurred_text") else {
            panic!("occurred_text must be Utf8");
        };
        let TypedArray::Datetime(occurred_roundtrip) = output_column(&output, "occurred_roundtrip")
        else {
            panic!("occurred_roundtrip must be Datetime");
        };
        let TypedArray::Int64(occurred_nanos) = output_column(&output, "occurred_nanos") else {
            panic!("occurred_nanos must be Int64");
        };

        assert_eq!(output.row_count(), 1);
        assert_eq!(
            occurred_text.value(0),
            "2026-04-07T12:34:56.123456789+00:00"
        );
        assert_eq!(occurred_roundtrip.value(0), expected_occured_nanos);
        assert_eq!(occurred_nanos.value(0), expected_occured_nanos);
        assert!(output.errors().row(0).is_empty());
    }

    #[test]
    fn executes_extended_text_regex_and_contextual_builtins() {
        let parsed = parse_program(
            "SET now_value = now(), uuid4 = uuid_v4(), uuid7 = uuid_v7(), bits = \
             bit_length(input.plain), ascii_value = ascii(input.plain), trimmed = \
             btrim(input.spaced), chars = char_length(input.spaced), joined = \
             concat(input.prefix, input.fill, input.prefix), titled = initcap(input.spaced), \
             lefted = left(input.plain, input.count), lowered = lower(input.plain), lpaded = \
             lpad(input.prefix, input.width, input.fill), ltrimmed = ltrim(input.spaced), digest \
             = md5(input.prefix), repeated = repeat(input.prefix, input.count), replaced = \
             replace(input.plain, input.prefix, input.replacement), reversed = \
             reverse(input.prefix), righted = right(input.plain, input.count), rpaded = \
             rpad(input.prefix, input.width, input.fill), rtrimmed = rtrim(input.spaced), part = \
             split_part(input.dotted, input.delim, input.count), starts = \
             starts_with(input.plain, input.prefix), pos = strpos(input.plain, input.prefix), \
             piece = substr(input.plain, input.start, input.length), hexed = \
             to_hex(input.hex_value), translated = translate(input.prefix, input.from_chars, \
             input.to_chars), trimmed2 = trim(input.spaced), uppered = upper(input.prefix), \
             regex_ok = regexp_like(input.plain, input.pattern), regex_replaced = \
             regexp_replace(input.plain, input.pattern, input.replacement), regex_piece = \
             regexp_substr(input.spaced, input.pattern)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("spaced", DataType::Utf8, true),
            Field::new("plain", DataType::Utf8, true),
            Field::new("dotted", DataType::Utf8, true),
            Field::new("prefix", DataType::Utf8, true),
            Field::new("fill", DataType::Utf8, true),
            Field::new("replacement", DataType::Utf8, true),
            Field::new("pattern", DataType::Utf8, true),
            Field::new("from_chars", DataType::Utf8, true),
            Field::new("to_chars", DataType::Utf8, true),
            Field::new("delim", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
            Field::new("width", DataType::Int64, true),
            Field::new("start", DataType::Int64, true),
            Field::new("length", DataType::Int64, true),
            Field::new("hex_value", DataType::Int64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new(
                    "now_value",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                    true,
                ),
                Field::new("uuid4", DataType::Utf8, true),
                Field::new("uuid7", DataType::Utf8, true),
                Field::new("bits", DataType::Int64, true),
                Field::new("ascii_value", DataType::Int64, true),
                Field::new("trimmed", DataType::Utf8, true),
                Field::new("chars", DataType::Int64, true),
                Field::new("joined", DataType::Utf8, true),
                Field::new("titled", DataType::Utf8, true),
                Field::new("lefted", DataType::Utf8, true),
                Field::new("lowered", DataType::Utf8, true),
                Field::new("lpaded", DataType::Utf8, true),
                Field::new("ltrimmed", DataType::Utf8, true),
                Field::new("digest", DataType::Utf8, true),
                Field::new("repeated", DataType::Utf8, true),
                Field::new("replaced", DataType::Utf8, true),
                Field::new("reversed", DataType::Utf8, true),
                Field::new("righted", DataType::Utf8, true),
                Field::new("rpaded", DataType::Utf8, true),
                Field::new("rtrimmed", DataType::Utf8, true),
                Field::new("part", DataType::Utf8, true),
                Field::new("starts", DataType::Boolean, true),
                Field::new("pos", DataType::Int64, true),
                Field::new("piece", DataType::Utf8, true),
                Field::new("hexed", DataType::Utf8, true),
                Field::new("translated", DataType::Utf8, true),
                Field::new("trimmed2", DataType::Utf8, true),
                Field::new("uppered", DataType::Utf8, true),
                Field::new("regex_ok", DataType::Boolean, true),
                Field::new("regex_replaced", DataType::Utf8, true),
                Field::new("regex_piece", DataType::Utf8, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec![Some("  hello.world  ")])),
                TypedArray::Utf8(StringArray::from(vec![Some("hello")])),
                TypedArray::Utf8(StringArray::from(vec![Some("alpha.beta.gamma")])),
                TypedArray::Utf8(StringArray::from(vec![Some("he")])),
                TypedArray::Utf8(StringArray::from(vec![Some("xy")])),
                TypedArray::Utf8(StringArray::from(vec![Some("XX")])),
                TypedArray::Utf8(StringArray::from(vec![Some("h[a-z]+")])),
                TypedArray::Utf8(StringArray::from(vec![Some("he")])),
                TypedArray::Utf8(StringArray::from(vec![Some("HE")])),
                TypedArray::Utf8(StringArray::from(vec![Some(".")])),
                TypedArray::Int64(Int64Array::from(vec![Some(2)])),
                TypedArray::Int64(Int64Array::from(vec![Some(7)])),
                TypedArray::Int64(Int64Array::from(vec![Some(2)])),
                TypedArray::Int64(Int64Array::from(vec![Some(3)])),
                TypedArray::Int64(Int64Array::from(vec![Some(255)])),
            ],
        )
        .expect("batch must build");
        let context_now = Timestamp::from_unix_nanos(1_776_777_888_999_000_111);

        let output = execute_program_in_context_sync(
            &compiled,
            &batch,
            &ExecutionContext {
                now: context_now,
                injector: None,
            },
        )
        .expect("execution must succeed")
        .batch;

        let TypedArray::Datetime(now_value) = output_column(&output, "now_value") else {
            panic!("now_value must be Datetime");
        };
        let TypedArray::Utf8(uuid4) = output_column(&output, "uuid4") else {
            panic!("uuid4 must be Utf8");
        };
        let TypedArray::Utf8(uuid7) = output_column(&output, "uuid7") else {
            panic!("uuid7 must be Utf8");
        };
        let TypedArray::Int64(bits) = output_column(&output, "bits") else {
            panic!("bits must be Int64");
        };
        let TypedArray::Int64(ascii_value) = output_column(&output, "ascii_value") else {
            panic!("ascii_value must be Int64");
        };
        let TypedArray::Utf8(trimmed) = output_column(&output, "trimmed") else {
            panic!("trimmed must be Utf8");
        };
        let TypedArray::Int64(chars) = output_column(&output, "chars") else {
            panic!("chars must be Int64");
        };
        let TypedArray::Utf8(joined) = output_column(&output, "joined") else {
            panic!("joined must be Utf8");
        };
        let TypedArray::Utf8(titled) = output_column(&output, "titled") else {
            panic!("titled must be Utf8");
        };
        let TypedArray::Utf8(lefted) = output_column(&output, "lefted") else {
            panic!("lefted must be Utf8");
        };
        let TypedArray::Utf8(lowered) = output_column(&output, "lowered") else {
            panic!("lowered must be Utf8");
        };
        let TypedArray::Utf8(lpaded) = output_column(&output, "lpaded") else {
            panic!("lpaded must be Utf8");
        };
        let TypedArray::Utf8(ltrimmed) = output_column(&output, "ltrimmed") else {
            panic!("ltrimmed must be Utf8");
        };
        let TypedArray::Utf8(digest) = output_column(&output, "digest") else {
            panic!("digest must be Utf8");
        };
        let TypedArray::Utf8(repeated) = output_column(&output, "repeated") else {
            panic!("repeated must be Utf8");
        };
        let TypedArray::Utf8(replaced) = output_column(&output, "replaced") else {
            panic!("replaced must be Utf8");
        };
        let TypedArray::Utf8(reversed) = output_column(&output, "reversed") else {
            panic!("reversed must be Utf8");
        };
        let TypedArray::Utf8(righted) = output_column(&output, "righted") else {
            panic!("righted must be Utf8");
        };
        let TypedArray::Utf8(rpaded) = output_column(&output, "rpaded") else {
            panic!("rpaded must be Utf8");
        };
        let TypedArray::Utf8(rtrimmed) = output_column(&output, "rtrimmed") else {
            panic!("rtrimmed must be Utf8");
        };
        let TypedArray::Utf8(part) = output_column(&output, "part") else {
            panic!("part must be Utf8");
        };
        let TypedArray::Boolean(starts) = output_column(&output, "starts") else {
            panic!("starts must be Boolean");
        };
        let TypedArray::Int64(pos) = output_column(&output, "pos") else {
            panic!("pos must be Int64");
        };
        let TypedArray::Utf8(piece) = output_column(&output, "piece") else {
            panic!("piece must be Utf8");
        };
        let TypedArray::Utf8(hexed) = output_column(&output, "hexed") else {
            panic!("hexed must be Utf8");
        };
        let TypedArray::Utf8(translated) = output_column(&output, "translated") else {
            panic!("translated must be Utf8");
        };
        let TypedArray::Utf8(trimmed2) = output_column(&output, "trimmed2") else {
            panic!("trimmed2 must be Utf8");
        };
        let TypedArray::Utf8(uppered) = output_column(&output, "uppered") else {
            panic!("uppered must be Utf8");
        };
        let TypedArray::Boolean(regex_ok) = output_column(&output, "regex_ok") else {
            panic!("regex_ok must be Boolean");
        };
        let TypedArray::Utf8(regex_replaced) = output_column(&output, "regex_replaced") else {
            panic!("regex_replaced must be Utf8");
        };
        let TypedArray::Utf8(regex_piece) = output_column(&output, "regex_piece") else {
            panic!("regex_piece must be Utf8");
        };

        assert_eq!(now_value.value(0), context_now.unix_nanos());
        assert_eq!(
            Uuid::parse_str(uuid4.value(0))
                .expect("uuid4 must parse")
                .get_version(),
            Some(Version::Random)
        );
        assert_eq!(
            Uuid::parse_str(uuid7.value(0))
                .expect("uuid7 must parse")
                .get_version(),
            Some(Version::SortRand)
        );
        assert_eq!(bits.value(0), 40);
        assert_eq!(ascii_value.value(0), 104);
        assert_eq!(trimmed.value(0), "hello.world");
        assert_eq!(chars.value(0), 15);
        assert_eq!(joined.value(0), "hexyhe");
        assert_eq!(titled.value(0), "  Hello.World  ");
        assert_eq!(lefted.value(0), "he");
        assert_eq!(lowered.value(0), "hello");
        assert_eq!(lpaded.value(0), "xyxyxhe");
        assert_eq!(ltrimmed.value(0), "hello.world  ");
        assert_eq!(digest.value(0), "6f96cfdfe5ccc627cadf24b41725caa4");
        assert_eq!(repeated.value(0), "hehe");
        assert_eq!(replaced.value(0), "XXllo");
        assert_eq!(reversed.value(0), "eh");
        assert_eq!(righted.value(0), "lo");
        assert_eq!(rpaded.value(0), "hexyxyx");
        assert_eq!(rtrimmed.value(0), "  hello.world");
        assert_eq!(part.value(0), "beta");
        assert!(starts.value(0));
        assert_eq!(pos.value(0), 1);
        assert_eq!(piece.value(0), "ell");
        assert_eq!(hexed.value(0), "ff");
        assert_eq!(translated.value(0), "HE");
        assert_eq!(trimmed2.value(0), "hello.world");
        assert_eq!(uppered.value(0), "HE");
        assert!(regex_ok.value(0));
        assert_eq!(regex_replaced.value(0), "XX");
        assert_eq!(regex_piece.value(0), "hello");
        assert!(output.errors().row(0).is_empty());
    }

    /// Executes `program`, which reads a Boolean `stamp` field, over three rows at `unix_nanos`.
    fn execute_stamped_at(program: &str, unix_nanos: i64) -> TypedBatch {
        let parsed = parse_program(program).expect("must parse");
        let schema = schema(vec![Field::new("stamp", DataType::Boolean, true)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![Field::new("id", DataType::Utf8, true)],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Boolean(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
            ]))],
        )
        .expect("batch must build");
        execute_program_in_context_sync(
            &compiled,
            &batch,
            &ExecutionContext {
                now: Timestamp::from_unix_nanos(unix_nanos),
                injector: None,
            },
        )
        .expect("execution must succeed")
        .batch
    }

    /// The Unix seconds and subsecond nanoseconds a version 7 UUID's timestamp field encodes.
    fn uuid_v7_time(text: &str) -> (u64, u32) {
        let uuid = Uuid::parse_str(text).expect("uuid_v7 must produce a UUID");
        assert_eq!(uuid.get_version(), Some(Version::SortRand));
        uuid.get_timestamp()
            .expect("a version 7 UUID carries a timestamp")
            .to_unix()
    }

    #[test]
    fn uuid_v7_encodes_execution_times_from_the_unix_epoch() {
        const PROGRAM: &str = "SET id = uuid_v7()";

        // The epoch is the first instant the 48-bit millisecond field encodes.
        let at_epoch = execute_stamped_at(PROGRAM, 0);
        let ids = text_output(&at_epoch, "id");
        for row in 0..3 {
            assert_eq!(uuid_v7_time(ids.value(row)), (0, 0));
        }
        assert!(at_epoch.errors().is_error_free());

        // The latest DATETIME lies well inside the field, truncated to its millisecond.
        let at_latest = execute_stamped_at(PROGRAM, i64::MAX);
        let ids = text_output(&at_latest, "id");
        for row in 0..3 {
            assert_eq!(uuid_v7_time(ids.value(row)), (9_223_372_036, 854_000_000));
        }
        assert!(at_latest.errors().is_error_free());

        // A nanosecond before the epoch has no encoding, so every row reports a range error
        // instead of receiving a UUID for another instant.
        let before_epoch = execute_stamped_at(PROGRAM, -1);
        let ids = text_output(&before_epoch, "id");
        for row in 0..3 {
            assert!(ids.is_null(row));
            assert_eq!(
                reported_errors(&before_epoch, row),
                [(
                    ErrorCode::Overflow,
                    "uuid_v7 execution time is before the Unix epoch".to_string()
                )]
            );
        }
    }

    #[test]
    fn uuid_v7_before_the_epoch_fails_only_rows_that_select_it() {
        let output = execute_stamped_at(
            "SET id = CASE WHEN input.stamp THEN uuid_v7() ELSE 'unstamped' END",
            -1_000_000_000,
        );
        let ids = text_output(&output, "id");

        assert!(ids.is_null(0));
        assert_eq!(
            reported_errors(&output, 0),
            [(
                ErrorCode::Overflow,
                "uuid_v7 execution time is before the Unix epoch".to_string()
            )]
        );
        assert_eq!(ids.value(1), "unstamped");
        assert_eq!(ids.value(2), "unstamped");
        assert!(output.errors().row(1).is_empty());
        assert!(output.errors().row(2).is_empty());
    }

    #[test]
    fn executes_extended_math_builtins() {
        let parsed = parse_program(
            "SET absolute = abs(input.int_value), acos_value = acos(input.half), asin_value = \
             asin(input.half), atan_value = atan(input.two), ceil_value = ceil(input.neg_float), \
             cos_value = cos(input.half), exp_value = exp(input.one), floor_value = \
             floor(input.neg_float), ln_value = ln(input.two), log_value = log(input.hundred), \
             log_base_value = log(input.two, input.hundred), pow_value = pow(input.two, \
             input.three), round_value = round(input.round_me), sqrt_value = sqrt(input.nine), \
             tan_value = tan(input.half)",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("int_value", DataType::Int64, true),
            Field::new("half", DataType::Float64, true),
            Field::new("two", DataType::Float64, true),
            Field::new("neg_float", DataType::Float64, true),
            Field::new("one", DataType::Float64, true),
            Field::new("hundred", DataType::Float64, true),
            Field::new("three", DataType::Float64, true),
            Field::new("round_me", DataType::Float64, true),
            Field::new("nine", DataType::Float64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("absolute", DataType::Int64, true),
                Field::new("acos_value", DataType::Float64, true),
                Field::new("asin_value", DataType::Float64, true),
                Field::new("atan_value", DataType::Float64, true),
                Field::new("ceil_value", DataType::Float64, true),
                Field::new("cos_value", DataType::Float64, true),
                Field::new("exp_value", DataType::Float64, true),
                Field::new("floor_value", DataType::Float64, true),
                Field::new("ln_value", DataType::Float64, true),
                Field::new("log_value", DataType::Float64, true),
                Field::new("log_base_value", DataType::Float64, true),
                Field::new("pow_value", DataType::Float64, true),
                Field::new("round_value", DataType::Float64, true),
                Field::new("sqrt_value", DataType::Float64, true),
                Field::new("tan_value", DataType::Float64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Int64(Int64Array::from(vec![Some(-7)])),
                TypedArray::Float64(Float64Array::from(vec![Some(0.5)])),
                TypedArray::Float64(Float64Array::from(vec![Some(2.0)])),
                TypedArray::Float64(Float64Array::from(vec![Some(-1.75)])),
                TypedArray::Float64(Float64Array::from(vec![Some(1.0)])),
                TypedArray::Float64(Float64Array::from(vec![Some(100.0)])),
                TypedArray::Float64(Float64Array::from(vec![Some(3.0)])),
                TypedArray::Float64(Float64Array::from(vec![Some(1.6)])),
                TypedArray::Float64(Float64Array::from(vec![Some(9.0)])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        let TypedArray::Int64(absolute) = output_column(&output, "absolute") else {
            panic!("absolute must be Int64");
        };
        let TypedArray::Float64(acos_value) = output_column(&output, "acos_value") else {
            panic!("acos_value must be Float64");
        };
        let TypedArray::Float64(asin_value) = output_column(&output, "asin_value") else {
            panic!("asin_value must be Float64");
        };
        let TypedArray::Float64(atan_value) = output_column(&output, "atan_value") else {
            panic!("atan_value must be Float64");
        };
        let TypedArray::Float64(ceil_value) = output_column(&output, "ceil_value") else {
            panic!("ceil_value must be Float64");
        };
        let TypedArray::Float64(cos_value) = output_column(&output, "cos_value") else {
            panic!("cos_value must be Float64");
        };
        let TypedArray::Float64(exp_value) = output_column(&output, "exp_value") else {
            panic!("exp_value must be Float64");
        };
        let TypedArray::Float64(floor_value) = output_column(&output, "floor_value") else {
            panic!("floor_value must be Float64");
        };
        let TypedArray::Float64(ln_value) = output_column(&output, "ln_value") else {
            panic!("ln_value must be Float64");
        };
        let TypedArray::Float64(log_value) = output_column(&output, "log_value") else {
            panic!("log_value must be Float64");
        };
        let TypedArray::Float64(log_base_value) = output_column(&output, "log_base_value") else {
            panic!("log_base_value must be Float64");
        };
        let TypedArray::Float64(pow_value) = output_column(&output, "pow_value") else {
            panic!("pow_value must be Float64");
        };
        let TypedArray::Float64(round_value) = output_column(&output, "round_value") else {
            panic!("round_value must be Float64");
        };
        let TypedArray::Float64(sqrt_value) = output_column(&output, "sqrt_value") else {
            panic!("sqrt_value must be Float64");
        };
        let TypedArray::Float64(tan_value) = output_column(&output, "tan_value") else {
            panic!("tan_value must be Float64");
        };

        assert_eq!(absolute.value(0), 7);
        assert!((acos_value.value(0) - 0.5f64.acos()).abs() < 1e-12);
        assert!((asin_value.value(0) - 0.5f64.asin()).abs() < 1e-12);
        assert!((atan_value.value(0) - 2.0f64.atan()).abs() < 1e-12);
        assert_eq!(ceil_value.value(0), -1.0);
        assert!((cos_value.value(0) - 0.5f64.cos()).abs() < 1e-12);
        assert!((exp_value.value(0) - 1.0f64.exp()).abs() < 1e-12);
        assert_eq!(floor_value.value(0), -2.0);
        assert!((ln_value.value(0) - 2.0f64.ln()).abs() < 1e-12);
        assert!((log_value.value(0) - 100.0f64.log10()).abs() < 1e-12);
        assert!((log_base_value.value(0) - 100.0f64.log(2.0)).abs() < 1e-12);
        assert_eq!(pow_value.value(0), 8.0);
        assert_eq!(round_value.value(0), 2.0);
        assert_eq!(sqrt_value.value(0), 3.0);
        assert!((tan_value.value(0) - 0.5f64.tan()).abs() < 1e-12);
        assert!(output.errors().row(0).is_empty());
    }

    #[test]
    fn executes_injected_header_reads_and_returns_selected_invocations_in_order() {
        let parsed = parse_program(
            "SET header_name = lower(input.header_name), route = read_header(input.header_name) \
             WHERE input.keep INVOKE write_header(\"route\", input.header_name), \
             write_header(\"route\", \"second\")",
        )
        .expect("program must parse");
        let input_schema = schema(vec![
            Field::new("header_name", DataType::Utf8, false),
            Field::new("route", DataType::Utf8, true),
            Field::new("keep", DataType::Boolean, false),
        ]);
        let compiled = compile_program_with_options_for_bindings(
            &parsed,
            input_schema.clone(),
            [CompileBinding::writable("input", input_schema.clone())],
            CompileOptions {
                allow_header_reads: true,
                header_writes: Some(nervix_models::HeaderValues::Text),
                ..CompileOptions::default()
            },
        )
        .expect("header program must compile");
        let batch = TypedBatch::try_new(
            input_schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec!["ROUTE", "DROP"])),
                TypedArray::Utf8(StringArray::from(vec![None::<&str>, None])),
                TypedArray::Boolean(BooleanArray::from(vec![true, false])),
            ],
        )
        .expect("batch must build");

        let result = execute_program_in_context_sync(
            &compiled,
            &batch,
            &ExecutionContext {
                now: Timestamp::from_unix_nanos(1),
                injector: Some(nervix_primitives::sync::Arc::new(Box::new(
                    TestHeaderInjector,
                ))),
            },
        )
        .expect("program must execute");

        assert_eq!(result.selected_rows, RowSelection::Selected(vec![0]));
        let TypedArray::Utf8(route) = output_column(&result.batch, "route") else {
            panic!("route must be Utf8");
        };
        assert_eq!(route.value(0), "primary");
        assert_eq!(result.invocations.len(), 2);
        let [TypedArray::Utf8(first_name), TypedArray::Utf8(first_value)] =
            result.invocations[0].arguments.as_slice()
        else {
            panic!("write_header arguments must be Utf8");
        };
        assert_eq!(first_name.value(0), "route");
        assert_eq!(first_value.value(0), "route");
        let [_, TypedArray::Utf8(second_value)] = result.invocations[1].arguments.as_slice() else {
            panic!("write_header arguments must be Utf8");
        };
        assert_eq!(second_value.value(0), "second");
    }

    /// Values typed the way SQS types its message attributes: a string, an integer and bytes.
    const TYPED_HEADER_VALUES: &[nervix_models::HeaderValueType] = &[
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

    #[test]
    fn typed_header_writes_return_each_value_in_its_own_exact_type() {
        let parsed = parse_program(
            "INVOKE write_header('tenant', input.tenant), write_header('count', input.count), \
             write_header('digest', hex_decode('00ff10'))",
        )
        .expect("program must parse");
        let input_schema = schema(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("count", DataType::Int64, false),
        ]);
        let compiled = compile_program_with_options_for_bindings(
            &parsed,
            input_schema.clone(),
            [CompileBinding::writable("input", input_schema.clone())],
            CompileOptions {
                header_writes: Some(nervix_models::HeaderValues::Typed(TYPED_HEADER_VALUES)),
                ..CompileOptions::default()
            },
        )
        .expect("typed header writes compile for an emitter that declares their types");
        let batch = TypedBatch::try_new(
            input_schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec!["acme"])),
                TypedArray::Int64(Int64Array::from(vec![42])),
            ],
        )
        .expect("batch must build");

        let result = execute_program_in_context_sync(
            &compiled,
            &batch,
            &ExecutionContext {
                now: Timestamp::from_unix_nanos(1),
                injector: None,
            },
        )
        .expect("program must execute");

        assert_eq!(result.invocations.len(), 3);
        let [_, TypedArray::Utf8(tenant)] = result.invocations[0].arguments.as_slice() else {
            panic!("a STRING value stays text");
        };
        assert_eq!(tenant.value(0), "acme");
        let [_, TypedArray::Int64(count)] = result.invocations[1].arguments.as_slice() else {
            panic!("an I64 value keeps its integer type");
        };
        assert_eq!(count.value(0), 42);
        let [_, TypedArray::Binary(digest)] = result.invocations[2].arguments.as_slice() else {
            panic!("a BYTES value keeps its bytes");
        };
        assert_eq!(digest.value(0), [0x00, 0xff, 0x10]);
    }

    #[nervix_primitives::test(flavor = "current_thread")]
    async fn unbounded_injector_policy_offloads_small_batches() {
        let parsed = parse_program("SET route = read_header(input.header_name)")
            .expect("program must parse");
        let input_schema = schema(vec![
            Field::new("header_name", DataType::Utf8, false),
            Field::new("route", DataType::Utf8, true),
        ]);
        let compiled = compile_program_with_options_for_bindings(
            &parsed,
            input_schema.clone(),
            [CompileBinding::writable("input", input_schema.clone())],
            CompileOptions {
                allow_header_reads: true,
                ..CompileOptions::default()
            },
        )
        .expect("header program must compile");
        let batch = TypedBatch::try_new(
            input_schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec!["route"])),
                TypedArray::Utf8(StringArray::from(vec![None::<&str>])),
            ],
        )
        .expect("batch must build");
        let compiled = nervix_primitives::sync::Arc::new(compiled);
        let (release_tx, release_rx) = mpsc::channel();
        let executor = Executor::default();
        let context = ExecutionContext {
            now: Timestamp::from_unix_nanos(1),
            injector: Some(nervix_primitives::sync::Arc::new(Box::new(
                UnboundedPolicyInjector {
                    release: Mutex::new(release_rx),
                },
            ))),
        };

        let (result, ()) = tokio::join!(
            execute_program_with_selection_in_context(&executor, &compiled, &batch, &context),
            async move {
                nervix_primitives::task::yield_now().await;
                release_tx
                    .send(())
                    .expect("unbounded injector must still be waiting");
            }
        );
        let result = result.expect("unbounded injector execution must succeed");
        let TypedArray::Utf8(route) = output_column(&result.batch, "route") else {
            panic!("route must be Utf8");
        };
        assert_eq!(route.value(0), "primary");
    }

    #[test]
    fn rejects_mismatched_runtime_register_type() {
        let schema = StdArc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Float64,
            true,
        )]));
        let float_input = RegisterRef::new(RegisterSpace::Input, RegisterType::Float64, 0);
        let utf8_output = RegisterRef::new(RegisterSpace::Output, RegisterType::Utf8, 0);
        let program = CompiledProgram {
            settings: crate::VmSettings::default(),
            input_schema: schema.clone(),
            output_schema: StdArc::new(Schema::new(vec![Field::new(
                "lowered",
                DataType::Utf8,
                true,
            )])),
            inputs: vec![InputBinding {
                column_index: 0,
                reg: float_input,
            }],
            instructions: vec![Instruction {
                kind: InstructionKind::Builtin {
                    dst: utf8_output,
                    lowering: BuiltinLowering::Lower,
                    inputs: vec![float_input],
                },
                span: (0..1).into(),
                selection: None,
            }],
            filter: None,
            invocations: Vec::new(),
            outputs: vec![OutputBinding {
                output_index: 0,
                name: "lowered".to_string(),
                reg: utf8_output,
            }],
            layouts: RegisterLayouts {
                inputs: RegisterLayout {
                    float64: 1,
                    ..RegisterLayout::default()
                },
                temps: RegisterLayout::default(),
                condition: RegisterLayout::default(),
                outputs: RegisterLayout {
                    utf8: 1,
                    ..RegisterLayout::default()
                },
            },
            injector: None,
        };
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Float64(Float64Array::from(vec![Some(1.0)]))],
        )
        .expect("batch must build");

        let error = execute_program_sync(&program, &batch).expect_err("execution must fail");

        match error.current_context() {
            RuntimeError::InvalidBatch { message } => {
                assert!(message.contains("Utf8 input"));
                assert!(message.contains("Float64"));
            }
            other => panic!("expected invalid register type, got {other:?}"),
        }
    }

    #[test]
    fn rejects_binary_instruction_written_to_wrong_destination_type() {
        let schema = StdArc::new(Schema::new(vec![
            Field::new("left", DataType::Int64, true),
            Field::new("right", DataType::Int64, true),
        ]));
        let left = RegisterRef::new(RegisterSpace::Input, RegisterType::Int64, 0);
        let right = RegisterRef::new(RegisterSpace::Input, RegisterType::Int64, 1);
        let utf8_output = RegisterRef::new(RegisterSpace::Output, RegisterType::Utf8, 0);
        let program = CompiledProgram {
            settings: crate::VmSettings::default(),
            input_schema: schema.clone(),
            output_schema: StdArc::new(Schema::new(vec![Field::new("bad", DataType::Utf8, true)])),
            inputs: vec![
                InputBinding {
                    column_index: 0,
                    reg: left,
                },
                InputBinding {
                    column_index: 1,
                    reg: right,
                },
            ],
            instructions: vec![Instruction {
                kind: InstructionKind::Binary {
                    dst: utf8_output,
                    left,
                    right,
                    op: BinaryOp::Add,
                },
                span: (0..1).into(),
                selection: None,
            }],
            filter: None,
            invocations: Vec::new(),
            outputs: vec![OutputBinding {
                output_index: 0,
                name: "bad".to_string(),
                reg: utf8_output,
            }],
            layouts: RegisterLayouts {
                inputs: RegisterLayout {
                    int64: 2,
                    ..RegisterLayout::default()
                },
                temps: RegisterLayout::default(),
                condition: RegisterLayout::default(),
                outputs: RegisterLayout {
                    utf8: 1,
                    ..RegisterLayout::default()
                },
            },
            injector: None,
        };
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Int64(Int64Array::from(vec![Some(1)])),
                TypedArray::Int64(Int64Array::from(vec![Some(2)])),
            ],
        )
        .expect("batch must build");

        let error = execute_program_sync(&program, &batch).expect_err("execution must fail");

        match error.current_context() {
            RuntimeError::InvalidRegisterType { reg, expected } => {
                assert_eq!(*reg, utf8_output);
                assert_eq!(*expected, "Int64Array");
            }
            other => panic!("expected invalid register type, got {other:?}"),
        }
    }

    #[test]
    fn literals_are_scalars_that_expand_only_when_read_as_a_column() {
        let mut layouts = RegisterLayouts::default();
        let literal = layouts.alloc(RegisterSpace::Temp, RegisterType::Utf8);
        let copy = layouts.alloc(RegisterSpace::Temp, RegisterType::Utf8);
        let mut registers = RegisterBank::new(&layouts, 4);

        write_literal(
            &mut registers,
            literal,
            &ScalarValue::Utf8("shared".to_string()),
        )
        .expect("literal must write");

        assert!(registers.is_scalar(literal));
        let operand = registers
            .operand::<StringArray>(literal)
            .expect("register must read");
        assert!(matches!(operand, Operand::Scalar(array) if array.len() == 1));
        let register = registers
            .register::<StringArray>(literal)
            .expect("register must read");
        assert!(
            matches!(register, Register::Scalar { column, .. } if column.get().is_none()),
            "no column is built until one is read"
        );

        registers.copy(copy, literal).expect("copy must write");
        assert!(registers.is_scalar(copy), "a copy keeps the scalar");

        let column = registers
            .column::<StringArray>(literal)
            .expect("register must read");
        assert_eq!(column.len(), 4);
        assert!(column.iter().all(|value| value == Some("shared")));
        let register = registers
            .register::<StringArray>(literal)
            .expect("register must read");
        assert!(
            matches!(register, Register::Scalar { column, .. } if column.get().is_some()),
            "the column is kept once built"
        );
        let output = registers.output_array(copy).expect("output must read");
        assert_eq!(output.len(), 4);
    }

    fn utc_instants(seconds: &[Option<i64>]) -> TimestampNanosecondArray {
        TimestampNanosecondArray::from_iter(
            seconds
                .iter()
                .map(|value| value.map(|seconds| seconds * 1_000_000_000)),
        )
        .with_timezone_utc()
    }

    /// The outputs the scalar-operand and column-operand programs below both write.
    fn operand_agreement_outputs() -> Vec<Field> {
        vec![
            Field::new("i64_sum", DataType::Int64, true),
            Field::new("i64_greater", DataType::Boolean, true),
            Field::new("i32_sum", DataType::Int32, true),
            Field::new("i32_less", DataType::Boolean, true),
            Field::new("f64_product", DataType::Float64, true),
            Field::new("f64_equal", DataType::Boolean, true),
            Field::new("f32_sum", DataType::Float32, true),
            Field::new("text_equal", DataType::Boolean, true),
            Field::new("flag_equal", DataType::Boolean, true),
            Field::new("at_later", DataType::Boolean, true),
            Field::new("null_sum", DataType::Int64, true),
            Field::new("padded", DataType::Utf8, true),
            Field::new("tagged", DataType::Utf8, true),
            Field::new("has_b", DataType::Boolean, true),
            Field::new("fallback", DataType::Utf8, true),
            Field::new("split", DataType::Utf8, true),
            Field::new("replaced", DataType::Utf8, true),
            Field::new("position", DataType::Int64, true),
            Field::new("translated", DataType::Utf8, true),
            Field::new("chosen", DataType::Utf8, true),
            Field::new("nulled", DataType::Int64, true),
        ]
    }

    #[test]
    fn scalar_operands_agree_with_column_operands_across_types_and_nulls() {
        // The literal program pairs every operand with a literal, a null constant, a cast
        // literal or a constant call; the column program carries the same value in a column.
        let literal_program = parse_program(
            "SET i64_sum = input.i64 + 3, i64_greater = input.i64 > 3, i32_sum = input.i32 + \
             (CAST::<I32>(3)), i32_less = input.i32 < (CAST::<I32>(3)), f64_product = input.f64 * \
             1.5, f64_equal = input.f64 = 1.5, f32_sum = input.f32 + (CAST::<F32>(1.5)), \
             text_equal = input.text = 'b', flag_equal = input.flag = true, at_later = input.at > \
             from_unix('second', 100), null_sum = input.i64 + nullif(3, 3), padded = \
             lpad(input.text, 3, '*'), tagged = concat(input.text, '-', 'x'), has_b = \
             contains(input.text, 'b'), fallback = coalesce(input.text, 'none'), split = \
             split_part(input.text, 'b', 1), replaced = replace(input.text, 'b', 'c'), position = \
             strpos(input.text, 'b'), translated = translate(input.text, 'ab', 'xy'), chosen = \
             CASE WHEN input.flag THEN 'yes' ELSE 'no' END, nulled = nullif(input.i64, 3)",
        )
        .expect("must parse");
        let column_program = parse_program(
            "SET i64_sum = input.i64 + input.three, i64_greater = input.i64 > input.three, \
             i32_sum = input.i32 + input.three_i32, i32_less = input.i32 < input.three_i32, \
             f64_product = input.f64 * input.one_and_half, f64_equal = input.f64 = \
             input.one_and_half, f32_sum = input.f32 + input.one_and_half_f32, text_equal = \
             input.text = input.b, flag_equal = input.flag = input.yes_flag, at_later = input.at \
             > input.hundred_at, null_sum = input.i64 + input.null_i64, padded = lpad(input.text, \
             input.three, input.star), tagged = concat(input.text, input.dash, input.x), has_b = \
             contains(input.text, input.b), fallback = coalesce(input.text, input.none), split = \
             split_part(input.text, input.b, input.one), replaced = replace(input.text, input.b, \
             input.c), position = strpos(input.text, input.b), translated = translate(input.text, \
             input.ab, input.xy), chosen = CASE WHEN input.flag THEN input.yes ELSE input.no END, \
             nulled = nullif(input.i64, input.three)",
        )
        .expect("must parse");
        let base_fields = vec![
            Field::new("i64", DataType::Int64, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("text", DataType::Utf8, true),
            Field::new("flag", DataType::Boolean, true),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                true,
            ),
        ];
        let base_columns = vec![
            TypedArray::Int64(Int64Array::from(vec![Some(1), None, Some(3)])),
            TypedArray::Int32(Int32Array::from(vec![Some(1), None, Some(3)])),
            TypedArray::Float64(Float64Array::from(vec![Some(2.0), None, Some(1.5)])),
            TypedArray::Float32(Float32Array::from(vec![Some(2.0), None, Some(1.5)])),
            TypedArray::Utf8(StringArray::from(vec![Some("abc"), None, Some("b")])),
            TypedArray::Boolean(BooleanArray::from(vec![Some(true), None, Some(false)])),
            TypedArray::Datetime(utc_instants(&[Some(50), None, Some(150)])),
        ];
        let literal_schema = schema(base_fields.clone());
        let literal_compiled = compile_program_with_output_fields(
            &literal_program,
            literal_schema.clone(),
            operand_agreement_outputs(),
        );
        let literal_batch =
            TypedBatch::try_new(literal_schema, base_columns.clone()).expect("batch must build");

        let mut column_fields = base_fields;
        let mut column_columns = base_columns;
        let constant_text = |value: &str| {
            TypedArray::Utf8(StringArray::from(vec![
                Some(value),
                Some(value),
                Some(value),
            ]))
        };
        for (name, column) in [
            ("three", TypedArray::Int64(Int64Array::from_value(3, 3))),
            ("three_i32", TypedArray::Int32(Int32Array::from_value(3, 3))),
            ("one", TypedArray::Int64(Int64Array::from_value(1, 3))),
            (
                "one_and_half",
                TypedArray::Float64(Float64Array::from_value(1.5, 3)),
            ),
            (
                "one_and_half_f32",
                TypedArray::Float32(Float32Array::from_value(1.5, 3)),
            ),
            (
                "yes_flag",
                TypedArray::Boolean(BooleanArray::from(vec![true, true, true])),
            ),
            (
                "hundred_at",
                TypedArray::Datetime(utc_instants(&[Some(100), Some(100), Some(100)])),
            ),
            ("null_i64", TypedArray::Int64(Int64Array::new_null(3))),
            ("b", constant_text("b")),
            ("star", constant_text("*")),
            ("dash", constant_text("-")),
            ("x", constant_text("x")),
            ("none", constant_text("none")),
            ("c", constant_text("c")),
            ("ab", constant_text("ab")),
            ("xy", constant_text("xy")),
            ("yes", constant_text("yes")),
            ("no", constant_text("no")),
        ] {
            column_fields.push(Field::new(name, column.data_type(), true));
            column_columns.push(column);
        }
        let column_schema = schema(column_fields);
        let column_compiled = compile_program_with_output_fields(
            &column_program,
            column_schema.clone(),
            operand_agreement_outputs(),
        );
        let column_batch =
            TypedBatch::try_new(column_schema, column_columns).expect("batch must build");

        let literal_output = execute_program_sync(&literal_compiled, &literal_batch)
            .expect("literal program must execute");
        let column_output = execute_program_sync(&column_compiled, &column_batch)
            .expect("column program must execute");

        assert!(literal_output.errors().is_error_free());
        assert!(column_output.errors().is_error_free());
        for field in operand_agreement_outputs() {
            assert_eq!(
                output_column(&literal_output, field.name()),
                output_column(&column_output, field.name()),
                "output '{}' must not depend on whether its operand is a literal",
                field.name()
            );
        }
        assert_eq!(
            output_column(&literal_output, "i64_sum"),
            &TypedArray::Int64(Int64Array::from(vec![Some(4), None, Some(6)]))
        );
        assert_eq!(
            output_column(&literal_output, "null_sum"),
            &TypedArray::Int64(Int64Array::new_null(3))
        );
        assert_eq!(
            output_column(&literal_output, "at_later"),
            &TypedArray::Boolean(BooleanArray::from(vec![Some(false), None, Some(true)]))
        );
        assert_eq!(
            output_column(&literal_output, "tagged"),
            &TypedArray::Utf8(StringArray::from(vec![
                Some("abc-x"),
                Some("-x"),
                Some("b-x")
            ]))
        );
        assert_eq!(
            output_column(&literal_output, "fallback"),
            &TypedArray::Utf8(StringArray::from(vec![
                Some("abc"),
                Some("none"),
                Some("b")
            ]))
        );
        assert_eq!(
            output_column(&literal_output, "chosen"),
            &TypedArray::Utf8(StringArray::from(vec![Some("yes"), Some("no"), Some("no")]))
        );
        assert_eq!(
            output_column(&literal_output, "nulled"),
            &TypedArray::Int64(Int64Array::from(vec![Some(1), None, None]))
        );
    }

    #[test]
    fn now_is_one_value_per_execution_and_uuids_are_one_per_row() {
        let parsed =
            parse_program("SET at = now(), id4 = uuid_v4(), id7 = uuid_v7()").expect("must parse");
        let schema = schema(vec![Field::new("row", DataType::Int64, true)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new(
                    "at",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                    true,
                ),
                Field::new("id4", DataType::Utf8, true),
                Field::new("id7", DataType::Utf8, true),
            ],
        );
        let rows = 6;
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Int64(Int64Array::from_iter_values(0..rows))],
        )
        .expect("batch must build");
        let instant = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let context = ExecutionContext::new(instant);

        let output = execute_program_in_context_sync(&compiled, &batch, &context)
            .expect("execution must succeed")
            .batch;

        let TypedArray::Datetime(at) = output_column(&output, "at") else {
            panic!("at must be Datetime");
        };
        assert_eq!(at.len(), 6);
        assert!(
            at.values()
                .iter()
                .all(|value| *value == instant.unix_nanos())
        );
        for (name, version) in [("id4", Version::Random), ("id7", Version::SortRand)] {
            let TypedArray::Utf8(ids) = output_column(&output, name) else {
                panic!("{name} must be Utf8");
            };
            let mut distinct = std::collections::BTreeSet::new();
            for id in ids.iter() {
                let id = id.expect("every row receives an identifier");
                let parsed = Uuid::parse_str(id).expect("identifier must be a UUID");
                assert_eq!(parsed.get_version(), Some(version));
                distinct.insert(id.to_string());
            }
            assert_eq!(distinct.len(), 6, "{name} must differ on every row");
        }
    }

    #[test]
    fn a_shared_value_that_fails_reports_the_failure_on_every_row_its_arm_selects() {
        let parsed =
            parse_program("SET ratio = CASE WHEN input.flag THEN 1 / 0 ELSE 1 END, always = 1 / 0")
                .expect("must parse");
        let schema = schema(vec![Field::new("flag", DataType::Boolean, true)]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("ratio", DataType::Int64, true),
                Field::new("always", DataType::Int64, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![TypedArray::Boolean(BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
                None,
            ]))],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        assert_eq!(
            output_column(&output, "ratio"),
            &TypedArray::Int64(Int64Array::from(vec![None, Some(1), None, Some(1)]))
        );
        assert_eq!(
            output_column(&output, "always"),
            &TypedArray::Int64(Int64Array::new_null(4))
        );
        let error_counts = output
            .errors()
            .iter()
            .map(<[SideError]>::len)
            .collect::<Vec<_>>();
        assert_eq!(error_counts, [2, 1, 2, 1]);
        for error in output.errors().iter().flatten() {
            assert_eq!(error.code(), ErrorCode::DivisionByZero);
        }
    }

    fn dynamic_pattern_caches(compiled: &CompiledProgram) -> Vec<&crate::regexp::DynamicPatterns> {
        let mut caches = Vec::new();
        for instruction in &compiled.instructions {
            if let InstructionKind::Builtin {
                lowering:
                    BuiltinLowering::Regexp(RegexpCall {
                        pattern: PatternSource::Argument(cache),
                        ..
                    }),
                ..
            } = &instruction.kind
            {
                caches.push(cache);
            }
        }
        caches
    }

    #[test]
    fn constant_patterns_are_shared_across_batches_and_argument_patterns_are_cached() {
        let parsed = parse_program(
            "SET matched = regexp_like(input.text, 'a+'), piece = regexp_substr(input.text, \
             input.pattern), rewritten = regexp_replace(input.text, input.pattern, '<$0>')",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("pattern", DataType::Utf8, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("matched", DataType::Boolean, true),
                Field::new("piece", DataType::Utf8, true),
                Field::new("rewritten", DataType::Utf8, true),
            ],
        );
        let caches = dynamic_pattern_caches(&compiled);
        assert_eq!(caches.len(), 2, "two calls read their pattern argument");

        let first = TypedBatch::try_new(
            schema.clone(),
            vec![
                TypedArray::Utf8(StringArray::from(vec![Some("aa"), Some("b"), None])),
                TypedArray::Utf8(StringArray::from(vec![Some("a+"), Some("b"), Some("a+")])),
            ],
        )
        .expect("batch must build");
        let second = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec![Some("bb"), Some("a")])),
                TypedArray::Utf8(StringArray::from(vec![Some("b"), Some("a+")])),
            ],
        )
        .expect("batch must build");

        let first_output = execute_program_sync(&compiled, &first).expect("execution must succeed");
        let second_output =
            execute_program_sync(&compiled, &second).expect("execution must succeed");

        assert_eq!(
            output_column(&first_output, "matched"),
            &TypedArray::Boolean(BooleanArray::from(vec![Some(true), Some(false), None]))
        );
        assert_eq!(
            output_column(&first_output, "piece"),
            &TypedArray::Utf8(StringArray::from(vec![Some("aa"), Some("b"), None]))
        );
        assert_eq!(
            output_column(&first_output, "rewritten"),
            &TypedArray::Utf8(StringArray::from(vec![Some("<aa>"), Some("<b>"), None]))
        );
        assert_eq!(
            output_column(&second_output, "matched"),
            &TypedArray::Boolean(BooleanArray::from(vec![Some(false), Some(true)]))
        );
        assert_eq!(
            output_column(&second_output, "piece"),
            &TypedArray::Utf8(StringArray::from(vec![Some("b"), Some("a")]))
        );
        assert_eq!(
            output_column(&second_output, "rewritten"),
            &TypedArray::Utf8(StringArray::from(vec![Some("<b><b>"), Some("<a>")]))
        );
        for cache in caches {
            let statistics = cache.statistics();
            assert_eq!(
                statistics.compiled, 2,
                "each distinct pattern is compiled once for every batch that uses it"
            );
            assert_eq!(statistics.cached, 2);
            assert_eq!(statistics.evicted, 0);
        }
    }

    #[test]
    fn invalid_constant_patterns_report_per_row_only_where_the_arm_is_selected() {
        let parsed = parse_program(
            "SET guarded = CASE WHEN input.flag THEN regexp_like(input.text, '(') ELSE false END, \
             always = regexp_like(input.text, '(')",
        )
        .expect("must parse");
        let schema = schema(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("flag", DataType::Boolean, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("guarded", DataType::Boolean, true),
                Field::new("always", DataType::Boolean, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec![Some("a"), None, Some("b")])),
                TypedArray::Boolean(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(true),
                ])),
            ],
        )
        .expect("batch must build");

        let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");

        assert_eq!(
            output_column(&output, "guarded"),
            &TypedArray::Boolean(BooleanArray::from(vec![None, Some(false), None]))
        );
        assert_eq!(
            output_column(&output, "always"),
            &TypedArray::Boolean(BooleanArray::new_null(3))
        );
        let error_counts = output
            .errors()
            .iter()
            .map(<[SideError]>::len)
            .collect::<Vec<_>>();
        assert_eq!(error_counts, [2, 0, 2], "a null text reports nothing");
        for error in output.errors().iter().flatten() {
            assert_eq!(error.code(), ErrorCode::InvalidArgument);
            assert!(
                error
                    .reason
                    .to_string()
                    .starts_with("invalid regular expression:"),
                "{}",
                error.reason
            );
        }
    }

    #[test]
    fn regex_extract_reads_numbered_optional_and_empty_captures_per_row() {
        let parsed = parse_program(
            "SET bytes = octet_length(input.text), capture = regexp_extract(input.text, \
             input.pattern, input.group)",
        )
        .verified("the string calls have valid Plexus syntax");
        let schema = schema(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("pattern", DataType::Utf8, true),
            Field::new("group", DataType::Int64, true),
        ]);
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("bytes", DataType::Int64, true),
                Field::new("capture", DataType::Utf8, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec![
                    Some("ab"),
                    Some("b"),
                    Some("é"),
                    Some("abc"),
                    None,
                ])),
                TypedArray::Utf8(StringArray::from(vec![
                    Some("(a)(b)"),
                    Some("(a)?(b)"),
                    Some(""),
                    Some("("),
                    Some("("),
                ])),
                TypedArray::Int64(Int64Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(0),
                    Some(0),
                    Some(0),
                ])),
            ],
        )
        .verified("the input columns match the declared schema");
        let output = execute_program_sync(&compiled, &batch)
            .verified("invalid regex patterns use row errors");
        assert_eq!(
            output_column(&output, "bytes"),
            &TypedArray::Int64(Int64Array::from(vec![
                Some(2),
                Some(1),
                Some(2),
                Some(3),
                None
            ]))
        );
        assert_eq!(
            output_column(&output, "capture"),
            &TypedArray::Utf8(StringArray::from(vec![
                Some("a"),
                None,
                Some(""),
                None,
                None,
            ]))
        );
        assert!(output.errors().row(0).is_empty());
        assert!(output.errors().row(1).is_empty());
        assert!(output.errors().row(2).is_empty());
        assert_eq!(output.errors().row(3)[0].code(), ErrorCode::InvalidArgument);
        assert!(output.errors().row(4).is_empty());
    }

    #[test]
    fn executes_string_search_and_normalization_on_arrow_columns() {
        let parsed = parse_program(
            "SET parts = split(input.text, input.delimiter), joined = join(split(input.text, \
             input.delimiter), '|'), combined = concat_ws('-', input.text, input.optional), \
             matched = like(input.text, input.pattern), folded = ilike(input.text, \
             input.pattern), any_match = contains_any(input.text, vec(input.needle, 'missing')), \
             normalized = normalize_nfc(input.decomposed)",
        )
        .verified("the string calls have valid Plexus syntax");
        let fields = vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("delimiter", DataType::Utf8, true),
            Field::new("optional", DataType::Utf8, true),
            Field::new("pattern", DataType::Utf8, true),
            Field::new("needle", DataType::Utf8, true),
            Field::new("decomposed", DataType::Utf8, true),
        ];
        let schema = schema(fields);
        let list_type = DataType::List(Field::new("item", DataType::Utf8, false).into());
        let compiled = compile_program_with_output_fields(
            &parsed,
            schema.clone(),
            vec![
                Field::new("parts", list_type, true),
                Field::new("joined", DataType::Utf8, true),
                Field::new("combined", DataType::Utf8, true),
                Field::new("matched", DataType::Boolean, true),
                Field::new("folded", DataType::Boolean, true),
                Field::new("any_match", DataType::Boolean, true),
                Field::new("normalized", DataType::Utf8, true),
            ],
        );
        let batch = TypedBatch::try_new(
            schema,
            vec![
                TypedArray::Utf8(StringArray::from(vec!["a,b", "É"])),
                TypedArray::Utf8(StringArray::from(vec![",", ""])),
                TypedArray::Utf8(StringArray::from(vec![Some("x"), None])),
                TypedArray::Utf8(StringArray::from(vec!["a%", "é"])),
                TypedArray::Utf8(StringArray::from(vec!["a", "É"])),
                TypedArray::Utf8(StringArray::from(vec!["cafe\u{301}", "É"])),
            ],
        )
        .verified("the input columns match the declared schema");
        let output = execute_program_sync(&compiled, &batch)
            .verified("valid string calls execute on Arrow columns");
        assert_eq!(
            output_column(&output, "joined"),
            &TypedArray::Utf8(StringArray::from(vec!["a|b", "É"]))
        );
        assert_eq!(
            output_column(&output, "combined"),
            &TypedArray::Utf8(StringArray::from(vec!["a,b-x", "É"]))
        );
        assert_eq!(
            output_column(&output, "matched"),
            &TypedArray::Boolean(BooleanArray::from(vec![true, false]))
        );
        assert_eq!(
            output_column(&output, "folded"),
            &TypedArray::Boolean(BooleanArray::from(vec![true, true]))
        );
        assert_eq!(
            output_column(&output, "any_match"),
            &TypedArray::Boolean(BooleanArray::from(vec![true, true]))
        );
        assert_eq!(
            output_column(&output, "normalized"),
            &TypedArray::Utf8(StringArray::from(vec!["café", "É"]))
        );
        assert!(output.errors().iter().all(<[SideError]>::is_empty));
    }

    #[test]
    fn md5_writes_each_digest_as_its_32_lowercase_hexadecimal_digits() {
        // The test suite of RFC 1321, appendix A.5, with a null row among its values.
        let input = StringArray::from(vec![
            Some(""),
            Some("a"),
            None,
            Some("abc"),
            Some("message digest"),
            Some("abcdefghijklmnopqrstuvwxyz"),
        ]);
        let digests = execute_md5(&input);
        assert_eq!(
            digests,
            StringArray::from(vec![
                Some("d41d8cd98f00b204e9800998ecf8427e"),
                Some("0cc175b9c0f1b6a831c399e269772661"),
                None,
                Some("900150983cd24fb0d6963f7d28e17f72"),
                Some("f96b697d7cb7938d525a2f31aaf161d0"),
                Some("c3fcd3d76192e4007dfb496cca67e13b"),
            ])
        );
    }
}

#[cfg(test)]
#[path = "runtime_comparison_tests.rs"]
mod comparison_tests;
#[cfg(test)]
#[path = "runtime_conversion_tests.rs"]
mod conversion_tests;
#[cfg(test)]
#[path = "runtime_datetime_tests.rs"]
mod datetime_tests;
#[cfg(test)]
#[path = "runtime_decimal_tests.rs"]
mod decimal_tests;
#[cfg(test)]
#[path = "runtime_duration_tests.rs"]
mod duration_tests;
#[cfg(test)]
#[path = "runtime_json_tests.rs"]
mod json_tests;
#[cfg(test)]
#[path = "runtime_network_tests.rs"]
mod network_tests;
#[cfg(test)]
#[path = "runtime_numeric_tests.rs"]
mod numeric_tests;
#[cfg(test)]
#[path = "runtime_selection_tests.rs"]
mod selection_tests;
