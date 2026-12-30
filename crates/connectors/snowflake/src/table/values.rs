//! The mapped values of a write beside the table columns they are written to.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which mapped type is written to which column type, whether one value fits its column
//!   exactly, and the walk through the elements of a list.
//! - **Depends on.** Arrow, the types of a table's columns, and bound values.
//! - **Must not know.** SQL, how rows are divided into writes, or how a refused row is reported.
//!
//! A column's values are paired with its type once, and every value read through the pair has been
//! checked. Nothing is rounded, cut or converted: a value that its column would store as another
//! one is refused here, and never sent.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the values of a Snowflake write")
)]

use std::{
    fmt::{self, Display},
    mem::size_of,
    ops::Range,
};

use arch_into::ArchInto as _;
use arrow_array::{
    Array, ArrowNativeTypeOp as _, BinaryArray, BooleanArray, Decimal128Array, Decimal256Array,
    FixedSizeListArray, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray,
    PrimitiveArray, StringArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array, cast::AsArray as _, types::DecimalType,
};
use arrow_buffer::{ArrowNativeType as _, NullBuffer};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{SqlDecimalDigits, SqlDecimalRefusal};
use thiserror::Error;

use crate::{held_bytes::HeldBytes, sql_api::Binding, statement::ColumnType};

/// The digits after the second that a mapped instant has.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the vocabulary's DATETIME counts nanoseconds")
)]
const INSTANT_DIGITS: u8 = 9;

/// Why a value is not written to its column. It never says what the value is.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the caller refuses only the row that holds the value"
    )
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(super) enum ValueRefusal {
    #[error("the column needs a value")]
    Missing,
    #[error("the list has no value here")]
    MissingElement,
    #[error("the column takes integers of at most {precision} digits")]
    Integer { precision: u8 },
    #[error(transparent)]
    Decimal(#[from] SqlDecimalRefusal),
    #[error("the column takes at most {characters} characters")]
    Text { characters: u64 },
    #[error("the column takes at most {bytes} bytes")]
    Bytes { bytes: u64 },
    #[error("the column keeps at most {digits} digits after the second")]
    Instant { digits: u8 },
}

/// A refused value of a column and where in the column's list it stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RefusedValue {
    /// The positions that lead to the value, from the outermost list inward. There are none for a
    /// value that is no element of a list.
    pub(super) positions: Vec<usize>,
    pub(super) refusal: ValueRefusal,
}

impl From<ValueRefusal> for RefusedValue {
    fn from(refusal: ValueRefusal) -> Self {
        Self {
            positions: Vec::new(),
            refusal,
        }
    }
}

impl Display for RefusedValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.positions.is_empty() {
            formatter.write_str("element ")?;
            for position in &self.positions {
                write!(formatter, "[{position}]")?;
            }
            formatter.write_str(": ")?;
        }
        Display::fmt(&self.refusal, formatter)
    }
}

/// The mapped values of one column.
pub(super) enum ColumnValues<'a> {
    Scalar(ScalarValues<'a>),
    List(ListValues<'a>),
}

impl<'a> ColumnValues<'a> {
    /// The values of `array` for a column of the type `column_type`, or nothing where the two do
    /// not belong together.
    pub(super) fn pair(array: &'a dyn Array, column_type: &ColumnType) -> Option<Self> {
        let mut array = array;
        let mut column_type = column_type;
        let mut levels = Vec::with_capacity(column_type.innermost().1);
        while let ColumnType::Array { element, .. } = column_type {
            let level = ListLevel::of(array)?;
            array = level.elements();
            column_type = element;
            levels.push(level);
        }
        let leaves = ScalarValues::pair(array, column_type)?;
        Some(match levels.is_empty() {
            true => Self::Scalar(leaves),
            false => Self::List(ListValues { levels, leaves }),
        })
    }

    /// The bytes the values of one array take beside a column of the type `column_type`, without
    /// those the array holds.
    pub(super) fn pair_bytes(column_type: &ColumnType) -> u64 {
        let mut pair = HeldBytes::default();
        pair.add(1, size_of::<Self>());
        pair.add(column_type.innermost().1, size_of::<ListLevel<'_>>());
        pair.total()
    }
}

/// The values of a column that is no list, or of the innermost elements of one that is.
pub(super) struct ScalarValues<'a> {
    /// Which rows have no value, where one of them has none.
    nulls: Option<&'a NullBuffer>,
    typed: TypedValues<'a>,
}

/// The values in their own type, beside what the column takes of it.
enum TypedValues<'a> {
    Boolean(&'a BooleanArray),
    Integer {
        values: Integers<'a>,
        precision: u8,
    },
    Decimal {
        values: Decimals<'a>,
        digits: SqlDecimalDigits,
    },
    Double(&'a Float64Array),
    Text {
        values: &'a StringArray,
        characters: u64,
    },
    Bytes {
        values: &'a BinaryArray,
        bytes: u64,
    },
    Instant {
        values: &'a TimestampNanosecondArray,
        digits: u8,
    },
}

impl<'a> ScalarValues<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the column's type selects the one mapped type it takes")
    )]
    fn pair(array: &'a dyn Array, column_type: &ColumnType) -> Option<Self> {
        let typed = match column_type {
            ColumnType::Boolean => TypedValues::Boolean(array.as_boolean_opt()?),
            ColumnType::Double => TypedValues::Double(array.as_primitive_opt()?),
            ColumnType::Text { characters } => TypedValues::Text {
                values: array.as_string_opt()?,
                characters: *characters,
            },
            ColumnType::Binary { bytes } => TypedValues::Bytes {
                values: array.as_binary_opt()?,
                bytes: *bytes,
            },
            ColumnType::Instant { digits } => TypedValues::Instant {
                values: array.as_primitive_opt()?,
                digits: *digits,
            },
            ColumnType::Number { precision, scale } => {
                TypedValues::number(array, *precision, *scale)?
            }
            ColumnType::Array { .. } => return None,
        };
        Some(Self {
            nulls: array.nulls(),
            typed,
        })
    }

    /// The value in `row`, ready to be bound, or nothing where the row has none.
    pub(super) fn value(&self, row: usize) -> Result<Option<Binding<'a>>, ValueRefusal> {
        if let Some(nulls) = self.nulls
            && nulls.is_null(row)
        {
            return Ok(None);
        }
        Ok(Some(match &self.typed {
            TypedValues::Boolean(values) => Binding::Boolean(values.value(row)),
            TypedValues::Integer { values, precision } => {
                let value = values.value(row);
                // More digits than an `i128` has hold every integer there is here.
                if let Some(limit) = 10_u128.checked_pow(u32::from(*precision))
                    && value.unsigned_abs() >= limit
                {
                    return Err(ValueRefusal::Integer {
                        precision: *precision,
                    });
                }
                Binding::Integer(value)
            }
            TypedValues::Decimal { values, digits } => {
                let text = values.text(row);
                digits.check(&text)?;
                Binding::Decimal(match values.text_at_scale(row, digits.scale) {
                    Some(shorter) => shorter,
                    None => text,
                })
            }
            TypedValues::Double(values) => Binding::Double(values.value(row)),
            TypedValues::Text { values, characters } => {
                let value = values.value(row);
                // No text has more characters than bytes, so most are never counted.
                let bytes: u64 = value.len().arch_into();
                if bytes > *characters {
                    let counted: u64 = value.chars().count().arch_into();
                    if counted > *characters {
                        return Err(ValueRefusal::Text {
                            characters: *characters,
                        });
                    }
                }
                Binding::Text(value)
            }
            TypedValues::Bytes { values, bytes } => {
                let value = values.value(row);
                let length: u64 = value.len().arch_into();
                if length > *bytes {
                    return Err(ValueRefusal::Bytes { bytes: *bytes });
                }
                Binding::Bytes(value)
            }
            TypedValues::Instant { values, digits } => {
                let value = values.value(row);
                // A column that keeps all nine digits, or more, keeps every instant.
                let dropped = match INSTANT_DIGITS.checked_sub(*digits) {
                    Some(dropped) => u32::from(dropped),
                    None => 0,
                };
                let unit = 10_i64
                    .checked_pow(dropped)
                    .assured("the ninth power of ten fits 64 bits");
                if value % unit != 0 {
                    return Err(ValueRefusal::Instant { digits: *digits });
                }
                Binding::Instant(value)
            }
        }))
    }
}

impl<'a> TypedValues<'a> {
    /// The values of `array` for a `NUMBER` of `precision` digits, `scale` of them after the point.
    /// Integers are written to whole numbers only.
    fn number(array: &'a dyn Array, precision: u8, scale: u8) -> Option<Self> {
        if scale == 0
            && let Some(values) = Integers::of(array)
        {
            return Some(Self::Integer { values, precision });
        }
        Some(Self::Decimal {
            values: Decimals::of(array)?,
            digits: SqlDecimalDigits {
                precision: u16::from(precision),
                scale: i16::from(scale),
            },
        })
    }
}

/// The integers a column of whole numbers takes, in their own widths.
enum Integers<'a> {
    I8(&'a Int8Array),
    I16(&'a Int16Array),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    U8(&'a UInt8Array),
    U16(&'a UInt16Array),
    U32(&'a UInt32Array),
    U64(&'a UInt64Array),
}

impl<'a> Integers<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the width of a mapped integer is known only at run time")
    )]
    fn of(array: &'a dyn Array) -> Option<Self> {
        use arrow_schema::DataType;

        Some(match array.data_type() {
            DataType::Int8 => Self::I8(array.as_primitive()),
            DataType::Int16 => Self::I16(array.as_primitive()),
            DataType::Int32 => Self::I32(array.as_primitive()),
            DataType::Int64 => Self::I64(array.as_primitive()),
            DataType::UInt8 => Self::U8(array.as_primitive()),
            DataType::UInt16 => Self::U16(array.as_primitive()),
            DataType::UInt32 => Self::U32(array.as_primitive()),
            DataType::UInt64 => Self::U64(array.as_primitive()),
            _ => return None,
        })
    }

    fn value(&self, row: usize) -> i128 {
        match self {
            Self::I8(values) => values.value(row).into(),
            Self::I16(values) => values.value(row).into(),
            Self::I32(values) => values.value(row).into(),
            Self::I64(values) => values.value(row).into(),
            Self::U8(values) => values.value(row).into(),
            Self::U16(values) => values.value(row).into(),
            Self::U32(values) => values.value(row).into(),
            Self::U64(values) => values.value(row).into(),
        }
    }
}

/// Exact decimals, in the two widths Nervix has.
enum Decimals<'a> {
    Of128(&'a Decimal128Array),
    Of256(&'a Decimal256Array),
}

impl<'a> Decimals<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the width of a mapped decimal is known only at run time")
    )]
    fn of(array: &'a dyn Array) -> Option<Self> {
        use arrow_schema::DataType;

        Some(match array.data_type() {
            DataType::Decimal128(_, _) => Self::Of128(array.as_primitive()),
            DataType::Decimal256(_, _) => Self::Of256(array.as_primitive()),
            _ => return None,
        })
    }

    /// The decimal in `row` with every digit it has.
    fn text(&self, row: usize) -> String {
        match self {
            Self::Of128(values) => values.value_as_string(row),
            Self::Of256(values) => values.value_as_string(row),
        }
    }

    /// The decimal in `row` with `scale` digits after its point, or nothing where it has no more
    /// than those. The digits it has beyond them are known to be zeros. Snowflake reads numbers of
    /// at most 38 digits, and with its needless zeros a decimal that fits its column can have more.
    fn text_at_scale(&self, row: usize, scale: i16) -> Option<String> {
        match self {
            Self::Of128(values) => Self::at_scale(values, row, scale),
            Self::Of256(values) => Self::at_scale(values, row, scale),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow computes with a decimal in the width its array has")
    )]
    fn at_scale<T: DecimalType>(
        values: &PrimitiveArray<T>,
        row: usize,
        scale: i16,
    ) -> Option<String> {
        let needless = i16::from(values.scale()).checked_sub(scale)?;
        let needless = match u32::try_from(needless) {
            Ok(needless) if needless > 0 => needless,
            _ => return None,
        };
        let unit = T::Native::usize_as(10)
            .pow_checked(needless)
            .assured("a decimal type has no more digits after its point than its width holds");
        let unscaled = values
            .value(row)
            .div_checked(unit)
            .assured("a power of ten is neither zero nor negative");
        let scale = i8::try_from(scale)
            .verified("the scale is below that of the mapped type, as found above");
        Some(T::format_decimal(unscaled, values.precision(), scale))
    }
}

/// The lists of a column, level by level, down to their innermost elements.
pub(super) struct ListValues<'a> {
    /// The outermost lists first. There is at least one level.
    levels: Vec<ListLevel<'a>>,
    leaves: ScalarValues<'a>,
}

/// One level of lists, whose elements follow one another in the level below.
enum ListLevel<'a> {
    Variable(&'a ListArray),
    Fixed(&'a FixedSizeListArray),
}

impl<'a> ListLevel<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a mapped list is a vector or an array of a fixed length")
    )]
    fn of(array: &'a dyn Array) -> Option<Self> {
        if let Some(lists) = array.as_list_opt() {
            return Some(Self::Variable(lists));
        }
        array.as_fixed_size_list_opt().map(Self::Fixed)
    }

    /// The values of the level below, those of every list one after the other.
    fn elements(&self) -> &'a dyn Array {
        match self {
            Self::Variable(lists) => lists.values().as_ref(),
            Self::Fixed(lists) => lists.values().as_ref(),
        }
    }

    fn is_missing(&self, list: usize) -> bool {
        match self {
            Self::Variable(lists) => lists.is_null(list),
            Self::Fixed(lists) => lists.is_null(list),
        }
    }

    /// Where the elements of `list` are in the level below.
    fn elements_of(&self, list: usize) -> Range<usize> {
        let place =
            |offset: i32| usize::try_from(offset).assured("Arrow list offsets are nonnegative");
        match self {
            Self::Variable(lists) => {
                let start = place(lists.value_offsets()[list]);
                let length = place(lists.value_length(list));
                start..Self::end(start, length)
            }
            Self::Fixed(lists) => {
                let length = place(lists.value_length());
                // Arrow's own offset of a fixed list is an i32, which counts fewer elements than one
                // batch can hold.
                let start = list
                    .checked_mul(length)
                    .assured("the elements of a list lie within an array that is held in memory");
                start..Self::end(start, length)
            }
        }
    }

    fn end(start: usize, length: usize) -> usize {
        start
            .checked_add(length)
            .assured("the elements of a list lie within an array that is held in memory")
    }
}

impl<'a> ListValues<'a> {
    /// How many levels of lists lie above the innermost elements.
    pub(super) fn depth(&self) -> usize {
        self.levels.len()
    }

    /// Whether `row` has no list at all, which is not the same as an empty one.
    pub(super) fn is_missing(&self, row: usize) -> bool {
        self.levels[0].is_missing(row)
    }

    /// Hands `take` every element of the list in `row`, in order, each with the positions that lead
    /// to it from the outermost list inward. A list without any element is handed over as its own
    /// positions and no value.
    ///
    /// Only the whole list can be missing. A list inside it that is missing, like a missing
    /// element, is refused.
    pub(super) fn walk(
        &self,
        row: usize,
        take: &mut impl FnMut(&[usize], Option<Binding<'a>>),
    ) -> Result<(), RefusedValue> {
        let mut positions = Vec::with_capacity(self.depth());
        self.walk_level(&self.levels, row, &mut positions, take)
    }

    /// Walks through `item`, a list of the first of `levels`, or an innermost element where none is
    /// left. A mapped list has at most as many levels as the entity declares, so this goes no
    /// deeper than that.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller's closure takes each element of a mapped list")
    )]
    fn walk_level(
        &self,
        levels: &[ListLevel<'a>],
        item: usize,
        positions: &mut Vec<usize>,
        take: &mut impl FnMut(&[usize], Option<Binding<'a>>),
    ) -> Result<(), RefusedValue> {
        let Some((level, below)) = levels.split_first() else {
            return match self.leaves.value(item) {
                Ok(Some(element)) => {
                    take(positions, Some(element));
                    Ok(())
                }
                Ok(None) => Err(Self::refused(positions, ValueRefusal::MissingElement)),
                Err(refusal) => Err(Self::refused(positions, refusal)),
            };
        };
        if level.is_missing(item) {
            return Err(Self::refused(positions, ValueRefusal::MissingElement));
        }
        let elements = level.elements_of(item);
        if elements.is_empty() {
            take(positions, None);
            return Ok(());
        }
        for (position, element) in elements.enumerate() {
            positions.push(position);
            self.walk_level(below, element, positions, take)?;
            positions.pop();
        }
        Ok(())
    }

    fn refused(positions: &[usize], refusal: ValueRefusal) -> RefusedValue {
        RefusedValue {
            positions: positions.to_vec(),
            refusal,
        }
    }
}

#[cfg(test)]
#[path = "values_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
