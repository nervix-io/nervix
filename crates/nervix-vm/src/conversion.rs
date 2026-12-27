//! The rules every `CAST` and `PARSE` follows: which values of a type convert to another type,
//! which text each type reads, and why a value does not convert.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The two conversion tables of the Expression Functions chapter's Conversions
//!   section: the values each type converts to every other type, the text each type reads, the
//!   range each type holds, the kernels that convert a column by those rules, and the reason a
//!   value does not convert, for scalars, list elements and constants alike. A float literal that
//!   takes `F32` from its place gets the same closest value. The product owner approved these
//!   Nervix-owned rules for exactly those two tables (decision 8 of the explicit conversions epic,
//!   `https://app.clickup.com/t/1k5v1m782xa`).
//! - **Depends on.** Arrow arrays and buffers, the checked lanes of the numeric kernels, the
//!   bounded column builder, the standard library's integer reader, `lexical-core`'s float reader,
//!   which turns digits into the closest value, `itoa`'s integer writer, and chrono's RFC 3339
//!   reader and writer.
//! - **Must not know.** Programs, instructions, registers, spans, or what a caller does with a
//!   value that does not convert.
//!
//! A conversion is exact except where a number becomes a float or a float is rounded to a decimal.
//! A conversion into a float takes the closest value the type holds and checks its range.
//! Every kernel checks a value before
//! its column is built: a row whose value does not convert is null, holds the default value of
//! its type beneath the null, and is returned among the rows that failed. No reason is built while
//! a column converts. [`failure`] builds one only for a row the kernel reported, by reading that
//! row's value again, and shows the value only when the operand's [`Disclosure`] allows it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{borrow::Cow, convert::identity, fmt, num::NonZeroUsize};

use arrow_array::{ArrowPrimitiveType, PrimitiveArray};
use arrow_buffer::BooleanBuffer;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DecimalTextRefusal, DecimalType, i256};

pub(crate) use self::decimal::literal as decimal_literal;
use self::numbers::SourceFloat;
pub use self::{
    decimal::ClosestFloat,
    text::{read_datetime, read_decimal},
};
use crate::{
    batch::TypedArray, cast::ConversionKind, error::RuntimeError, ir::RegisterType,
    numeric::Checked,
};

mod decimal;
mod numbers;
mod text;

/// The most characters of a text a conversion error shows. A longer text is cut to its first this
/// many characters and marked as cut.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Expression Functions chapter's Conversions section shows at most the first \
                  64 characters of a text a conversion error names"
    )
)]
const SHOWN_TEXT_CHARACTERS: usize = 64;

/// What a conversion error shows of the value that did not convert.
///
/// It is decided when the program compiles, from every field the operand reads, so a program
/// whose operand reads a sensitive field never holds that field's value in an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Disclosure {
    /// The operand reads only literals and fields whose sensitivity is declared and not
    /// sensitive, or leaks its value explicitly, so an error shows the value.
    Shown,
    /// The operand reads a sensitive field or a field whose sensitivity was never declared, so an
    /// error names the failure without the value.
    Withheld,
}

impl Disclosure {
    /// The disclosure of a value computed from two operands: shown only when both are.
    pub(crate) const fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Shown, Self::Shown) => Self::Shown,
            (Self::Shown | Self::Withheld, Self::Withheld) | (Self::Withheld, Self::Shown) => {
                Self::Withheld
            }
        }
    }

    /// `value`, when an error may show it.
    fn show<T>(self, value: impl FnOnce() -> T) -> Option<T> {
        match self {
            Self::Shown => Some(value()),
            Self::Withheld => None,
        }
    }
}

/// Why one value did not convert, and what of the value an error shows.
///
/// The text names the operation, what went wrong and the target type in its Plexus spelling, such
/// as `PARSE text '4x2' is not an integer` or `PARSE number 300 does not fit U8`.
#[derive(Debug, Clone, PartialEq)]
pub struct ConversionFailure {
    operation: ConversionKind,
    place: ConversionPlace,
    defect: ConversionDefect,
    target: RegisterType,
}

/// Where the value that did not convert sits in its operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConversionPlace {
    /// The operand itself, a scalar.
    Value,
    /// One element of a list, whose failure fails its whole list.
    ListElement,
}

/// What went wrong with a value, together with the value an error may show.
#[derive(Debug, Clone, PartialEq)]
enum ConversionDefect {
    /// Text that does not read as a value of the target's kind.
    UnreadableText {
        reader: TextReader,
        text: Option<ShownText>,
    },
    /// A number the target cannot hold: one outside its range, NaN or an infinity where those do
    /// not fit, or any number but 0 and 1 for `BOOL`.
    NumberDoesNotFit { number: Option<ShownNumber> },
    /// A finite number with a fraction, where the target holds whole numbers only.
    NotWholeNumber { number: Option<ShownNumber> },
    /// A nonzero digit after the target decimal's last fractional place.
    FractionalDigitWouldBeLost { number: Option<ShownNumber> },
    /// An instant the target cannot hold.
    InstantDoesNotFit { instant: Option<ShownInstant> },
}

/// The kind of text a reader accepts, which an unreadable text is named against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextReader {
    Integer,
    Float,
    Decimal,
    Boolean,
    Instant,
}

impl TextReader {
    /// What a text that this reader reads is, as an error names it.
    const fn noun(self) -> &'static str {
        match self {
            Self::Integer => "an integer",
            Self::Float => "a number",
            Self::Decimal => "a decimal number",
            Self::Boolean => "true or false",
            Self::Instant => "an RFC 3339 date and time",
        }
    }
}

/// A number a conversion error shows.
#[derive(Debug, Clone)]
enum ShownNumber {
    /// An integer operand, in decimal, kept as its sign and magnitude: every integer type a
    /// conversion reads is at most 64 bits wide, and the pair keeps a row error as small as it was.
    Integer {
        negative: bool,
        magnitude: u64,
    },
    /// A float operand, with the fewest digits that read back as the same value.
    Float32(f32),
    Float64(f64),
    /// A number read from text or a decimal operand in its canonical form.
    Written(ShownText),
}

/// Floats compare by their bits, so a reason showing NaN equals itself.
impl PartialEq for ShownNumber {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Integer {
                    negative: left_negative,
                    magnitude: left,
                },
                Self::Integer {
                    negative: right_negative,
                    magnitude: right,
                },
            ) => left_negative == right_negative && left == right,
            (Self::Float32(left), Self::Float32(right)) => left.to_bits() == right.to_bits(),
            (Self::Float64(left), Self::Float64(right)) => left.to_bits() == right.to_bits(),
            (Self::Written(left), Self::Written(right)) => left == right,
            (
                Self::Integer { .. } | Self::Float32(_) | Self::Float64(_) | Self::Written(_),
                Self::Integer { .. } | Self::Float32(_) | Self::Float64(_) | Self::Written(_),
            ) => false,
        }
    }
}

impl ShownNumber {
    /// An integer operand's value.
    fn integer(value: i128) -> Self {
        let magnitude = u64::try_from(value.unsigned_abs())
            .assured("every integer type a conversion reads is at most 64 bits wide");
        Self::Integer {
            negative: value < 0,
            magnitude,
        }
    }
}

impl fmt::Display for ShownNumber {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Integer {
                negative,
                magnitude,
            } => {
                if *negative {
                    formatter.write_str("-")?;
                }
                write!(formatter, "{magnitude}")
            }
            // The debug form is the shortest text that reads back as the same float, and keeps an
            // exponent for a very large or very small value, so a float never fills the message.
            Self::Float32(value) => write!(formatter, "{value:?}"),
            Self::Float64(value) => write!(formatter, "{value:?}"),
            Self::Written(text) => text.fmt_written(formatter),
        }
    }
}

/// An instant a conversion error shows.
#[derive(Debug, Clone, PartialEq)]
enum ShownInstant {
    /// A `DATETIME` operand, written as `CAST` writes one as `STRING`.
    Nanoseconds(i64),
    /// An instant read from text, shown as the text writes it.
    Written(ShownText),
}

impl fmt::Display for ShownInstant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Nanoseconds(nanoseconds) => text::write_instant(*nanoseconds, formatter),
            Self::Written(text) => text.fmt_written(formatter),
        }
    }
}

/// A text a conversion error shows: at most its first [`SHOWN_TEXT_CHARACTERS`] characters, and
/// whether it was cut there.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ShownText {
    /// The text, held in an allocation of its exact size, which keeps a row error as small as it
    /// was.
    text: Box<str>,
    cut: bool,
}

impl ShownText {
    fn of(text: &str) -> Self {
        match text.char_indices().nth(SHOWN_TEXT_CHARACTERS) {
            Some((end, _)) => Self {
                text: text[..end].into(),
                cut: true,
            },
            None => Self {
                text: text.into(),
                cut: false,
            },
        }
    }

    /// The text in single quotes, every character escaped as Rust's debug form escapes it, so a
    /// quote, a control character or a line break in the text cannot end or split the message.
    fn fmt_quoted(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("'")?;
        for character in self.text.chars() {
            write!(formatter, "{}", character.escape_debug())?;
        }
        if self.cut {
            formatter.write_str("…")?;
        }
        formatter.write_str("'")
    }

    /// The text as written, which a reader already accepted as a number or an instant, so it holds
    /// no character that needs escaping.
    fn fmt_written(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)?;
        if self.cut {
            formatter.write_str("…")?;
        }
        Ok(())
    }
}

impl ConversionFailure {
    pub(crate) fn decimal_text(
        value: &str,
        target: DecimalType,
        refusal: DecimalTextRefusal,
        disclosure: Disclosure,
    ) -> Self {
        Self {
            operation: ConversionKind::Parse,
            place: ConversionPlace::Value,
            defect: text::decimal_defect(value, refusal, disclosure),
            target: RegisterType::Decimal(target),
        }
    }

    /// The same failure, of one element of a list whose conversion it fails.
    pub(crate) fn in_list(self) -> Self {
        Self {
            place: ConversionPlace::ListElement,
            ..self
        }
    }
}

impl fmt::Display for ConversionFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.operation.plexus_name())?;
        match self.place {
            ConversionPlace::Value => {}
            ConversionPlace::ListElement => formatter.write_str(" list element:")?,
        }
        let target = match self.target {
            RegisterType::Decimal(decimal) => Cow::Owned(decimal.to_string()),
            other => Cow::Borrowed(other.plexus_name()),
        };
        match &self.defect {
            ConversionDefect::UnreadableText { reader, text } => {
                formatter.write_str(" text")?;
                if let Some(text) = text {
                    formatter.write_str(" ")?;
                    text.fmt_quoted(formatter)?;
                }
                write!(formatter, " is not {}", reader.noun())
            }
            ConversionDefect::NumberDoesNotFit { number } => {
                formatter.write_str(" number")?;
                if let Some(number) = number {
                    write!(formatter, " {number}")?;
                }
                write!(formatter, " does not fit {target}")
            }
            ConversionDefect::NotWholeNumber { number } => {
                formatter.write_str(" number")?;
                if let Some(number) = number {
                    write!(formatter, " {number}")?;
                }
                write!(formatter, " is not a whole number for {target}")
            }
            ConversionDefect::FractionalDigitWouldBeLost { number } => {
                formatter.write_str(" number")?;
                if let Some(number) = number {
                    write!(formatter, " {number}")?;
                }
                write!(formatter, " would lose a fractional digit for {target}")
            }
            ConversionDefect::InstantDoesNotFit { instant } => {
                formatter.write_str(" instant")?;
                if let Some(instant) = instant {
                    write!(formatter, " {instant}")?;
                }
                write!(formatter, " does not fit {target}")
            }
        }
    }
}

/// A converted column, and the rows whose value did not convert.
#[derive(Debug, Clone)]
pub(crate) struct Converted {
    pub(crate) column: TypedArray,
    /// The rows that held a value it could not convert, which the column holds as nulls. `None`
    /// when every value converted, which costs no bitmap.
    failed: Option<BooleanBuffer>,
}

impl Converted {
    fn unfailed(column: impl Into<TypedArray>) -> Self {
        Self {
            column: column.into(),
            failed: None,
        }
    }

    fn checked<T>(checked: Checked<T>) -> Self
    where
        T: ArrowPrimitiveType,
        TypedArray: From<PrimitiveArray<T>>,
    {
        Self {
            column: checked.column.into(),
            failed: checked.failed.into_bitmap(),
        }
    }

    /// The rows whose value did not convert, which are null in the column. `None` when every value
    /// converted.
    pub(crate) fn failed(&self) -> Option<&BooleanBuffer> {
        self.failed.as_ref()
    }
}

/// Converts every value of `input` to `target`, by the rules of the conversion `input`'s type
/// takes to `target`: `PARSE` for text and `CAST` for every other type. Each value of a column
/// that stands for several rows, as a shared scalar does, is charged `rows_per_value` times
/// against the text a `STRING` result holds.
pub(crate) fn convert(
    input: &TypedArray,
    target: RegisterType,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<Converted, RuntimeError> {
    if input.data_type() == target.data_type() {
        return Ok(Converted::unfailed(input.clone()));
    }
    match input {
        TypedArray::UInt8(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::Int8(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::UInt16(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::Int16(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::UInt32(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::Int32(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::UInt64(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::Int64(values) => numbers::from_integer(values, target, rows_per_value),
        TypedArray::Float32(values) => numbers::from_float(values, target, rows_per_value),
        TypedArray::Float64(values) => numbers::from_float(values, target, rows_per_value),
        TypedArray::Boolean(values) => numbers::from_boolean(values, target, rows_per_value),
        TypedArray::Datetime(values) => numbers::from_instant(values, target, rows_per_value),
        TypedArray::Utf8(values) => text::read(values, target),
        TypedArray::Decimal128(values) => {
            decimal::cast_from(values, i256::from_i128, target, rows_per_value)
        }
        TypedArray::Decimal256(values) => {
            decimal::cast_from(values, identity, target, rows_per_value)
        }
        TypedArray::Binary(_)
        | TypedArray::Duration(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => Err(unsupported(input.data_type(), target)),
    }
}

/// Why the value on `row` of `input` does not convert to `target`, for a row [`convert`] reported
/// failed. The value is part of the reason only where `disclosure` shows it. `None` for a value
/// of a type whose conversion never fails, which [`convert`] never reports.
pub(crate) fn failure(
    input: &TypedArray,
    target: RegisterType,
    row: usize,
    disclosure: Disclosure,
) -> Option<ConversionFailure> {
    let defect = match input {
        TypedArray::UInt8(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::Int8(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::UInt16(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::Int16(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::UInt32(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::Int32(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::UInt64(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::Int64(values) => numbers::integer_defect(values.value(row), disclosure),
        TypedArray::Float32(values) => numbers::float_defect(values.value(row), target, disclosure),
        TypedArray::Float64(values) => numbers::float_defect(values.value(row), target, disclosure),
        TypedArray::Datetime(values) => numbers::instant_defect(values.value(row), disclosure),
        TypedArray::Utf8(values) => text::defect(values.value(row), target, disclosure)?,
        TypedArray::Decimal128(values) => {
            decimal::defect(values, i256::from_i128, target, row, disclosure)
        }
        TypedArray::Decimal256(values) => {
            decimal::defect(values, identity, target, row, disclosure)
        }
        TypedArray::Boolean(_)
        | TypedArray::Binary(_)
        | TypedArray::Duration(_)
        | TypedArray::Generic(_)
        | TypedArray::Uninitialized { .. } => return None,
    };
    let operation = match input {
        TypedArray::Utf8(_) => ConversionKind::Parse,
        _ => ConversionKind::Cast,
    };
    Some(ConversionFailure {
        operation,
        place: ConversionPlace::Value,
        defect,
        target,
    })
}

/// The closest `F32` to `value`, by the rule a conversion into `F32` follows, or `None` where that
/// conversion fails. A float literal that takes `F32` from its place asks here, and so does whoever
/// takes a constant's value from an expression it does not evaluate.
pub fn closest_f32(value: f64) -> Option<f32> {
    let (narrowed, failed) = SourceFloat::narrowed(value);
    if failed { None } else { Some(narrowed) }
}

/// One constant, a one-row column, converted to `target`: the value, or why it does not convert.
/// A constant reads no field, so the reason shows its value.
pub(crate) fn convert_constant(
    value: &TypedArray,
    target: RegisterType,
) -> Result<TypedArray, ConversionFailure> {
    let converted = convert(value, target, NonZeroUsize::MIN).verified(
        "a constant's pair of types passed CastTarget::between, so it has a kernel, and one \
         value's text is far below the text one STRING column holds",
    );
    let Some(failed) = converted.failed() else {
        return Ok(converted.column);
    };
    let row = failed
        .set_indices()
        .next()
        .verified("the kernel returns a failure bitmap only when at least one row failed");
    let reason = failure(value, target, row, Disclosure::Shown).verified(
        "the kernel reported this row failed, and only a type whose values can fail reports a row",
    );
    Err(reason)
}

fn unsupported(value: arrow_schema::DataType, target: RegisterType) -> Report<RuntimeError> {
    Report::new(RuntimeError::UnsupportedConversion {
        value,
        target: target.data_type(),
    })
}

#[cfg(test)]
#[path = "conversion_tests.rs"]
mod tests;
