use std::fmt;

use arrow_schema::{DataType, Schema, TimeUnit};
use nervix_models::{DecimalType, DecimalValue, DecimalWidth};
use nervix_primitives::sync::StdArc;

use crate::{
    cast::CastTarget,
    conversion::Disclosure,
    json::JsonScanOutput,
    program::{BinaryOp, CastFailure, FunctionName, Span, UnaryOp},
    semantics::BuiltinLowering,
};

macro_rules! declare_register_types {
    ($($Variant:ident => $field:ident, $setter:ident, $accessor:ident, $Array:ty, [$($data_type:tt)+];)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display)]
        pub enum RegisterType {
            $($Variant,)+
            Datetime,
            /// A `DECIMAL` of these digits, held in the bank of the width they are stored in.
            Decimal(DecimalType),
            Generic,
        }

        impl RegisterType {
            pub fn from_data_type(data_type: &DataType) -> Option<Self> {
                match data_type {
                    $($($data_type)+ => Some(Self::$Variant),)+
                    DataType::Timestamp(TimeUnit::Nanosecond, Some(timezone))
                        if timezone.as_ref() == "+00:00" || timezone.as_ref() == "UTC" =>
                    {
                        Some(Self::Datetime)
                    }
                    DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
                        DecimalType::of_arrow(data_type).map(Self::Decimal)
                    }
                    DataType::List(_) | DataType::FixedSizeList(_, _) => Some(Self::Generic),
                    _ => None,
                }
            }

            pub fn data_type(self) -> DataType {
                match self {
                    $(Self::$Variant => $($data_type)+,)+
                    Self::Datetime => {
                        DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into()))
                    }
                    Self::Decimal(decimal) => decimal.arrow_data_type(),
                    Self::Generic => DataType::Null,
                }
            }
        }
    };
}

with_typed_registers!(declare_register_types);

impl RegisterType {
    /// The type's name as Plexus writes it. A decimal's full type also includes its digits.
    pub const fn plexus_name(self) -> &'static str {
        match self {
            Self::UInt8 => "U8",
            Self::Int8 => "I8",
            Self::UInt16 => "U16",
            Self::Int16 => "I16",
            Self::UInt32 => "U32",
            Self::Int32 => "I32",
            Self::UInt64 => "U64",
            Self::Int64 => "I64",
            Self::Float32 => "F32",
            Self::Float64 => "F64",
            Self::Boolean => "BOOL",
            Self::Utf8 => "STRING",
            Self::Binary => "BYTES",
            Self::Duration => "DURATION",
            Self::Datetime => "DATETIME",
            Self::Decimal(_) => "DECIMAL",
            Self::Generic => "ARRAY or VEC",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display)]
#[strum(serialize_all = "lowercase")]
pub enum RegisterSpace {
    Input,
    Temp,
    Condition,
    Output,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RegisterRef {
    pub space: RegisterSpace,
    pub ty: RegisterType,
    pub index: usize,
}

impl RegisterRef {
    pub const fn new(space: RegisterSpace, ty: RegisterType, index: usize) -> Self {
        Self { space, ty, index }
    }
}

impl fmt::Display for RegisterRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}[{}]", self.space, self.ty, self.index)
    }
}

macro_rules! declare_register_layout {
    ($($Variant:ident => $field:ident, $setter:ident, $accessor:ident, $Array:ty, [$($data_type:tt)+];)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
        pub struct RegisterLayout {
            $(pub $field: usize,)+
            pub datetime: usize,
            pub decimal128: usize,
            pub decimal256: usize,
            pub generic: usize,
        }

        impl RegisterLayout {
            pub fn alloc(&mut self, ty: RegisterType) -> usize {
                let slot = match ty {
                    $(RegisterType::$Variant => &mut self.$field,)+
                    RegisterType::Datetime => &mut self.datetime,
                    RegisterType::Decimal(decimal) => match decimal.width() {
                        DecimalWidth::Bits128 => &mut self.decimal128,
                        DecimalWidth::Bits256 => &mut self.decimal256,
                    },
                    RegisterType::Generic => &mut self.generic,
                };
                let index = *slot;
                *slot += 1;
                index
            }
        }
    };
}

with_typed_registers!(declare_register_layout);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RegisterLayouts {
    pub inputs: RegisterLayout,
    pub temps: RegisterLayout,
    pub condition: RegisterLayout,
    pub outputs: RegisterLayout,
}

impl RegisterLayouts {
    pub fn alloc(&mut self, space: RegisterSpace, ty: RegisterType) -> RegisterRef {
        let index = match space {
            RegisterSpace::Input => self.inputs.alloc(ty),
            RegisterSpace::Temp => self.temps.alloc(ty),
            RegisterSpace::Condition => self.condition.alloc(ty),
            RegisterSpace::Output => self.outputs.alloc(ty),
        };
        RegisterRef::new(space, ty, index)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Boolean(bool),
    Utf8(String),
    /// A `DURATION`, as its signed count of nanoseconds.
    Duration(i64),
    /// A decimal prepared from constant text. The box keeps the other literals' size unchanged.
    Decimal(Box<DecimalValue>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum AssignmentFallback {
    Uninitialized(DataType),
    Register(RegisterRef),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectArm {
    pub mask: RegisterRef,
    pub value: RegisterRef,
}

#[derive(Debug, Clone, PartialEq)]
pub enum InstructionKind {
    Move {
        dst: RegisterRef,
        input: RegisterRef,
    },
    Assign {
        dst: RegisterRef,
        input: RegisterRef,
        fallback: AssignmentFallback,
    },
    Literal {
        dst: RegisterRef,
        value: ScalarValue,
    },
    NullLiteral {
        dst: RegisterRef,
        data_type: DataType,
    },
    Uninitialized {
        dst: RegisterRef,
        data_type: DataType,
    },
    Unary {
        dst: RegisterRef,
        input: RegisterRef,
        op: UnaryOp,
    },
    Binary {
        dst: RegisterRef,
        left: RegisterRef,
        right: RegisterRef,
        op: BinaryOp,
    },
    Cast {
        dst: RegisterRef,
        input: RegisterRef,
        target: CastTarget,
        on_failure: CastFailure,
        /// What an error shows of a value that does not convert, decided from every field the
        /// operand reads.
        disclosure: Disclosure,
    },
    Builtin {
        dst: RegisterRef,
        lowering: BuiltinLowering,
        inputs: Vec<RegisterRef>,
    },
    Inject {
        dst: RegisterRef,
        function: FunctionName,
        inputs: Vec<RegisterRef>,
        output_type: DataType,
    },
    Select {
        dst: RegisterRef,
        arms: Vec<SelectArm>,
        otherwise: RegisterRef,
    },
    /// Parses each JSON document `input` holds once and answers every one of `outputs` from that
    /// parse. `dst` holds the answers side by side, one column per output in order, and is read
    /// only by the `JsonField` instructions that take each answer out.
    JsonScan {
        dst: RegisterRef,
        input: RegisterRef,
        outputs: Vec<JsonScanOutput>,
    },
    /// The answer to output `index` of the scan whose result `input` holds.
    JsonField {
        dst: RegisterRef,
        input: RegisterRef,
        index: usize,
    },
}

impl InstructionKind {
    /// The registers this instruction reads, in operand order.
    pub fn operands(&self) -> Vec<RegisterRef> {
        match self {
            Self::Move { input, .. }
            | Self::Unary { input, .. }
            | Self::Cast { input, .. }
            | Self::JsonScan { input, .. }
            | Self::JsonField { input, .. } => {
                vec![*input]
            }
            Self::Assign {
                input, fallback, ..
            } => {
                let mut operands = vec![*input];
                if let AssignmentFallback::Register(previous) = fallback {
                    operands.push(*previous);
                }
                operands
            }
            Self::Literal { .. } | Self::NullLiteral { .. } | Self::Uninitialized { .. } => {
                Vec::new()
            }
            Self::Binary { left, right, .. } => vec![*left, *right],
            Self::Builtin { inputs, .. } | Self::Inject { inputs, .. } => inputs.clone(),
            Self::Select {
                arms, otherwise, ..
            } => {
                #[cfg_attr(
                    nervix_lint,
                    nervix::constant(
                        fixed,
                        reason = "a select arm reads exactly two registers, its mask and its value"
                    )
                )]
                const ARM_OPERANDS: usize = 2;
                #[cfg_attr(
                    nervix_lint,
                    nervix::constant(
                        fixed,
                        reason = "a select reads exactly one register besides its arms, its \
                                  otherwise"
                    )
                )]
                const OTHERWISE_OPERANDS: usize = 1;
                let mut operands =
                    Vec::with_capacity(arms.len() * ARM_OPERANDS + OTHERWISE_OPERANDS);
                for arm in arms {
                    operands.push(arm.mask);
                    operands.push(arm.value);
                }
                operands.push(*otherwise);
                operands
            }
        }
    }

    /// The outputs of a JSON scan, which the compiler extends as it meets each extraction the
    /// scan answers. `None` for every other instruction.
    pub(crate) fn json_scan_outputs_mut(&mut self) -> Option<&mut Vec<JsonScanOutput>> {
        match self {
            Self::JsonScan { outputs, .. } => Some(outputs),
            _ => None,
        }
    }

    /// The register this instruction writes.
    pub fn output(&self) -> RegisterRef {
        match self {
            Self::Move { dst, .. }
            | Self::Assign { dst, .. }
            | Self::Literal { dst, .. }
            | Self::NullLiteral { dst, .. }
            | Self::Uninitialized { dst, .. }
            | Self::Unary { dst, .. }
            | Self::Binary { dst, .. }
            | Self::Cast { dst, .. }
            | Self::Builtin { dst, .. }
            | Self::Inject { dst, .. }
            | Self::Select { dst, .. }
            | Self::JsonScan { dst, .. }
            | Self::JsonField { dst, .. } => *dst,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Instruction {
    pub kind: InstructionKind,
    pub span: Span,
    /// The register holding the rows a conditional arm selects for this instruction, or `None`
    /// when it computes every row of the batch.
    ///
    /// The runtime confines the instruction to the selected rows: an injected function and a
    /// kernel whose cost per row dwarfs narrowing run over the selected rows only, a vectorized
    /// kernel runs over the batch and keeps only the selected rows' errors, and an arm no row
    /// selects skips the instruction altogether. Only an instruction that can report a per-row
    /// error, calls out of the VM, parses or formats text in a cast that yields null for a
    /// failure, or parses JSON documents carries a selection; any other instruction's result on an
    /// unselected row is never observed.
    pub selection: Option<RegisterRef>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InputBinding {
    pub column_index: usize,
    pub reg: RegisterRef,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OutputBinding {
    pub output_index: usize,
    pub name: String,
    pub reg: RegisterRef,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InvocationBinding {
    pub function: FunctionName,
    pub inputs: Vec<RegisterRef>,
    pub span: Span,
}

#[derive(Debug, Clone)]
pub struct CompiledProgram {
    pub settings: crate::VmSettings,
    pub input_schema: StdArc<Schema>,
    pub output_schema: StdArc<Schema>,
    pub inputs: Vec<InputBinding>,
    pub instructions: Vec<Instruction>,
    pub filter: Option<RegisterRef>,
    pub outputs: Vec<OutputBinding>,
    pub invocations: Vec<InvocationBinding>,
    pub layouts: RegisterLayouts,
    pub injector: Option<nervix_primitives::sync::Arc<Box<dyn crate::runtime::FunctionInjector>>>,
}

/// An executable expression that can only select input rows.
///
/// The contained program is deliberately private. Callers can obtain this handle only from the
/// predicate compiler and can execute it only through the predicate runtime entry point, so a
/// construction-capable [`CompiledProgram`] cannot be substituted at either boundary.
///
/// The predicate handle exposes its input schema while retaining the program:
///
/// ```
/// use nervix_vm::CompiledPredicate;
///
/// fn inspect(predicate: &CompiledPredicate) {
///     let _ = predicate.input_schema();
///     let retained: CompiledPredicate = predicate.clone();
/// }
/// ```
///
/// A general compiled program cannot be converted into this capability:
///
/// ```compile_fail
/// use nervix_vm::{CompiledPredicate, CompiledProgram};
///
/// fn elevate(program: CompiledProgram) -> CompiledPredicate {
///     program.into()
/// }
/// ```
///
/// The general program behind the capability is not exposed:
///
/// ```compile_fail
/// use nervix_vm::CompiledPredicate;
///
/// fn unwrap(predicate: CompiledPredicate) {
///     let _ = predicate.program;
/// }
/// ```
#[derive(Debug, Clone)]
pub struct CompiledPredicate {
    program: nervix_primitives::sync::Arc<CompiledProgram>,
}

/// A read-only predicate that needs no clock, entropy or external function.
#[derive(Debug, Clone)]
pub struct DeterministicPredicate(CompiledPredicate);

impl DeterministicPredicate {
    pub(crate) fn new(predicate: CompiledPredicate) -> Self {
        Self(predicate)
    }

    pub fn input_schema(&self) -> &StdArc<Schema> {
        self.0.input_schema()
    }

    pub(crate) fn program(&self) -> &CompiledProgram {
        self.0.program()
    }
}

impl CompiledPredicate {
    pub(crate) fn new(program: nervix_primitives::sync::Arc<CompiledProgram>) -> Self {
        Self { program }
    }

    pub fn input_schema(&self) -> &StdArc<Schema> {
        &self.program.input_schema
    }

    pub(crate) fn program(&self) -> &nervix_primitives::sync::Arc<CompiledProgram> {
        &self.program
    }
}

#[cfg(test)]
mod tests {
    use super::{RegisterLayouts, RegisterSpace, RegisterType};

    #[test]
    fn register_layouts_allocate_per_space_and_type() {
        let mut layouts = RegisterLayouts::default();

        assert_eq!(
            layouts.alloc(RegisterSpace::Input, RegisterType::Int64),
            super::RegisterRef::new(RegisterSpace::Input, RegisterType::Int64, 0)
        );
        assert_eq!(
            layouts.alloc(RegisterSpace::Condition, RegisterType::Boolean),
            super::RegisterRef::new(RegisterSpace::Condition, RegisterType::Boolean, 0)
        );
        assert_eq!(
            layouts.alloc(RegisterSpace::Temp, RegisterType::Int64),
            super::RegisterRef::new(RegisterSpace::Temp, RegisterType::Int64, 0)
        );
        assert_eq!(
            layouts.alloc(RegisterSpace::Output, RegisterType::Utf8),
            super::RegisterRef::new(RegisterSpace::Output, RegisterType::Utf8, 0)
        );
        assert_eq!(layouts.inputs.float64, 0);
    }

    #[test]
    fn register_type_maps_to_and_from_arrow_types() {
        for register_type in [
            RegisterType::Int64,
            RegisterType::Float64,
            RegisterType::Boolean,
            RegisterType::Utf8,
        ] {
            let data_type = register_type.data_type();
            assert_eq!(
                RegisterType::from_data_type(&data_type),
                Some(register_type)
            );
        }
    }
}
