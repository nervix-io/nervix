//! The text `PARSE` reads and the text `CAST` writes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which text reads as an integer, a float, a `BOOL` and a `DATETIME`, the range check
//!   of each value read, and the text a number, a `BOOL` and a `DATETIME` are written as. Surrounding
//!   spaces are never read as part of a value.
//! - **Depends on.** The standard library's integer and float readers, which turn checked digits
//!   into a value and report a number outside the type's range, `itoa` for integer text, chrono for
//!   RFC 3339 instants, Arrow string arrays and the bounded column builder.
//! - **Must not know.** Programs, registers, spans, or how a failed row is reported.
//!
//! An integer is an optional `+` or `-` followed by decimal digits, and `-0` is zero for an
//! unsigned type too. A float is a decimal number with an optional sign, fraction and exponent, as
//! the closest value of its type, or `NaN`, `inf` or `infinity` in any letter case with an optional
//! sign; a number too large for the type, or a nonzero number that reads as zero, does not fit. A
//! `BOOL` is `true` or `false` in any letter case. A `DATETIME` is an RFC 3339 date and time with a
//! UTC offset, with `T` or a space between them, inside the `DATETIME` range.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    fmt::{self, Write as _},
    num::NonZeroUsize,
    str::FromStr,
};

use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, PrimitiveArray, StringArray, TimestampNanosecondArray,
    builder::StringBuilder,
    types::{
        Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, NullBuffer};
use chrono::{
    DateTime,
    format::{Item, StrftimeItems},
};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};

use super::{
    ConversionDefect, Converted, Disclosure, ShownInstant, ShownNumber, ShownText, TextReader,
    numbers::{SourceFloat, SourceInteger, utc_instants},
    unsupported,
};
use crate::{
    batch::TypedArray,
    error::RuntimeError,
    ir::RegisterType,
    numeric::{Checked, Lanes},
    text_column::TextColumnBuilder,
};

/// Why a text did not read as a value of its target type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TextDefect {
    /// The text is not written as a value of the target's kind.
    Unreadable,
    /// The text writes a value the target type cannot hold.
    DoesNotFit,
}

/// Whether `text` is written as an integer: an optional `+` or `-` and one or more decimal digits,
/// and nothing else. The standard reader reports a number too large for its type as soon as its
/// digits overflow, before it reaches a character that is no digit, so the written form is checked
/// first and a refusal of a text written as an integer means only that the number does not fit.
fn writes_an_integer(text: &str) -> bool {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// A type `PARSE` reads from text.
pub(crate) trait ReadText: Sized {
    /// The kind of text the reader accepts, which an unreadable text is named against.
    const READER: TextReader;

    /// The value `text` writes, or why it writes none of this type.
    fn read_text(text: &str) -> Result<Self, TextDefect>;
}

macro_rules! signed_integer_text {
    ($($integer:ty),+ $(,)?) => {
        $(
            impl ReadText for $integer {
                const READER: TextReader = TextReader::Integer;

                fn read_text(text: &str) -> Result<Self, TextDefect> {
                    if !writes_an_integer(text) {
                        return Err(TextDefect::Unreadable);
                    }
                    text.parse::<Self>().map_err(|_| TextDefect::DoesNotFit)
                }
            }
        )+
    };
}

signed_integer_text!(i8, i16, i32, i64);

macro_rules! unsigned_integer_text {
    ($($integer:ty),+ $(,)?) => {
        $(
            impl ReadText for $integer {
                const READER: TextReader = TextReader::Integer;

                fn read_text(text: &str) -> Result<Self, TextDefect> {
                    if !writes_an_integer(text) {
                        return Err(TextDefect::Unreadable);
                    }
                    // The standard reader refuses a minus sign for an unsigned type. A negative
                    // number is still an integer, which an unsigned type cannot hold unless it is
                    // zero.
                    let Some(digits) = text.strip_prefix('-') else {
                        return text.parse::<Self>().map_err(|_| TextDefect::DoesNotFit);
                    };
                    if digits.bytes().all(|byte| byte == b'0') {
                        return Ok(0);
                    }
                    Err(TextDefect::DoesNotFit)
                }
            }
        )+
    };
}

unsigned_integer_text!(u8, u16, u32, u64);

/// A float type `PARSE` reads from text.
trait FloatText: FromStr + Copy {
    fn is_infinite(self) -> bool;
    fn is_zero(self) -> bool;
}

impl FloatText for f32 {
    fn is_infinite(self) -> bool {
        f32::is_infinite(self)
    }

    fn is_zero(self) -> bool {
        self == 0.0
    }
}

impl FloatText for f64 {
    fn is_infinite(self) -> bool {
        f64::is_infinite(self)
    }

    fn is_zero(self) -> bool {
        self == 0.0
    }
}

/// The closest float of type `F` that `text` writes. The standard reader rounds the checked
/// digits to the closest value and returns an infinity or zero beyond the type's range, which
/// this reader refuses unless the text writes an infinity or a zero itself.
fn read_float<F: FloatText>(text: &str) -> Result<F, TextDefect> {
    let Ok(value) = text.parse::<F>() else {
        return Err(TextDefect::Unreadable);
    };
    if value.is_infinite() && !writes_an_infinity(text) {
        return Err(TextDefect::DoesNotFit);
    }
    if value.is_zero() && writes_a_nonzero_digit(text) {
        return Err(TextDefect::DoesNotFit);
    }
    Ok(value)
}

/// Whether `text`, which the float reader read, writes an infinity rather than a finite number
/// too large for its type.
fn writes_an_infinity(text: &str) -> bool {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity")
}

/// Whether `text`, which the float reader read as a zero, writes a nonzero digit before its
/// exponent, so the number it writes is nonzero and only too small for its type.
fn writes_a_nonzero_digit(text: &str) -> bool {
    for byte in text.bytes() {
        match byte {
            b'e' | b'E' => return false,
            b'1'..=b'9' => return true,
            _ => {}
        }
    }
    false
}

impl ReadText for f32 {
    const READER: TextReader = TextReader::Float;

    fn read_text(text: &str) -> Result<Self, TextDefect> {
        read_float(text)
    }
}

impl ReadText for f64 {
    const READER: TextReader = TextReader::Float;

    fn read_text(text: &str) -> Result<Self, TextDefect> {
        read_float(text)
    }
}

impl ReadText for bool {
    const READER: TextReader = TextReader::Boolean;

    fn read_text(text: &str) -> Result<Self, TextDefect> {
        if text.eq_ignore_ascii_case("true") {
            return Ok(true);
        }
        if text.eq_ignore_ascii_case("false") {
            return Ok(false);
        }
        Err(TextDefect::Unreadable)
    }
}

/// The count of nanoseconds since `1970-01-01T00:00:00Z` of an instant read from text, which
/// chrono reads as RFC 3339.
pub(crate) struct Instant(pub(crate) i64);

impl ReadText for Instant {
    const READER: TextReader = TextReader::Instant;

    fn read_text(text: &str) -> Result<Self, TextDefect> {
        let Ok(instant) = DateTime::parse_from_rfc3339(text) else {
            return Err(TextDefect::Unreadable);
        };
        match instant.timestamp_nanos_opt() {
            Some(nanoseconds) => Ok(Self(nanoseconds)),
            None => Err(TextDefect::DoesNotFit),
        }
    }
}

/// Reads every text of `values` as `target`.
pub(super) fn read(
    values: &StringArray,
    target: RegisterType,
) -> error_stack::Result<Converted, RuntimeError> {
    let converted = match target {
        RegisterType::UInt8 => read_numbers::<UInt8Type>(values),
        RegisterType::Int8 => read_numbers::<Int8Type>(values),
        RegisterType::UInt16 => read_numbers::<UInt16Type>(values),
        RegisterType::Int16 => read_numbers::<Int16Type>(values),
        RegisterType::UInt32 => read_numbers::<UInt32Type>(values),
        RegisterType::Int32 => read_numbers::<Int32Type>(values),
        RegisterType::UInt64 => read_numbers::<UInt64Type>(values),
        RegisterType::Int64 => read_numbers::<Int64Type>(values),
        RegisterType::Float32 => read_numbers::<Float32Type>(values),
        RegisterType::Float64 => read_numbers::<Float64Type>(values),
        RegisterType::Boolean => read_booleans(values),
        RegisterType::Datetime => read_instants(values),
        RegisterType::Utf8
        | RegisterType::Binary
        | RegisterType::Duration
        | RegisterType::Generic => {
            return Err(unsupported(values.data_type().clone(), target));
        }
    };
    Ok(converted)
}

/// Why `text` does not read as `target`, for a text [`read`] reported failed, with the text where
/// `disclosure` shows it. `None` for a text that reads, which [`read`] never reports.
pub(super) fn defect(
    text: &str,
    target: RegisterType,
    disclosure: Disclosure,
) -> Option<ConversionDefect> {
    match target {
        RegisterType::UInt8 => number_defect::<u8>(text, disclosure),
        RegisterType::Int8 => number_defect::<i8>(text, disclosure),
        RegisterType::UInt16 => number_defect::<u16>(text, disclosure),
        RegisterType::Int16 => number_defect::<i16>(text, disclosure),
        RegisterType::UInt32 => number_defect::<u32>(text, disclosure),
        RegisterType::Int32 => number_defect::<i32>(text, disclosure),
        RegisterType::UInt64 => number_defect::<u64>(text, disclosure),
        RegisterType::Int64 => number_defect::<i64>(text, disclosure),
        RegisterType::Float32 => number_defect::<f32>(text, disclosure),
        RegisterType::Float64 => number_defect::<f64>(text, disclosure),
        RegisterType::Boolean => match bool::read_text(text) {
            Ok(_) => None,
            Err(_) => Some(unreadable(bool::READER, text, disclosure)),
        },
        RegisterType::Datetime => match Instant::read_text(text) {
            Ok(_) => None,
            Err(TextDefect::Unreadable) => Some(unreadable(Instant::READER, text, disclosure)),
            Err(TextDefect::DoesNotFit) => Some(ConversionDefect::InstantDoesNotFit {
                instant: disclosure.show(|| ShownInstant::Written(ShownText::of(text))),
            }),
        },
        RegisterType::Utf8
        | RegisterType::Binary
        | RegisterType::Duration
        | RegisterType::Generic => None,
    }
}

fn number_defect<N: ReadText>(text: &str, disclosure: Disclosure) -> Option<ConversionDefect> {
    match N::read_text(text) {
        Ok(_) => None,
        Err(TextDefect::Unreadable) => Some(unreadable(N::READER, text, disclosure)),
        Err(TextDefect::DoesNotFit) => Some(ConversionDefect::NumberDoesNotFit {
            number: disclosure.show(|| ShownNumber::Written(ShownText::of(text))),
        }),
    }
}

fn unreadable(reader: TextReader, text: &str, disclosure: Disclosure) -> ConversionDefect {
    ConversionDefect::UnreadableText {
        reader,
        text: disclosure.show(|| ShownText::of(text)),
    }
}

/// The values every text of `values` reads as, a default value and a failure for each text that
/// does not read, and the input's validity.
struct ReadValues<N> {
    values: Vec<N>,
    failed: BooleanBuffer,
}

impl<N: Default> ReadValues<N> {
    fn of(values: &StringArray, read: impl Fn(&str) -> Result<N, TextDefect>) -> Self {
        let mut converted = Vec::with_capacity(values.len());
        let mut failed = BooleanBufferBuilder::new(values.len());
        for text in values {
            let Some(text) = text else {
                converted.push(N::default());
                failed.append(false);
                continue;
            };
            match read(text) {
                Ok(value) => {
                    converted.push(value);
                    failed.append(false);
                }
                Err(_) => {
                    converted.push(N::default());
                    failed.append(true);
                }
            }
        }
        Self {
            values: converted,
            failed: failed.finish(),
        }
    }
}

fn read_numbers<T>(values: &StringArray) -> Converted
where
    T: ArrowPrimitiveType,
    T::Native: ReadText,
    TypedArray: From<PrimitiveArray<T>>,
{
    let read = ReadValues::of(values, T::Native::read_text);
    Converted::of_values::<T>(read.values, read.failed, values.nulls())
}

fn read_booleans(values: &StringArray) -> Converted {
    let read = ReadValues::of(values, bool::read_text);
    // A failed text holds `false`, the default of `BOOL`, beneath its null.
    let trues = BooleanBuffer::from(read.values);
    if read.failed.count_set_bits() == 0 {
        return Converted::unfailed(BooleanArray::new(trues, values.nulls().cloned()));
    }
    let converted = !&read.failed;
    let valid = match values.nulls() {
        Some(nulls) => nulls.inner() & &converted,
        None => converted,
    };
    Converted {
        column: TypedArray::Boolean(BooleanArray::new(trues, Some(NullBuffer::new(valid)))),
        failed: Some(read.failed),
    }
}

fn read_instants(values: &StringArray) -> Converted {
    let read = ReadValues::of(values, |text| {
        Instant::read_text(text).map(|instant| instant.0)
    });
    let lanes = Lanes::from_values(read.values, read.failed);
    utc_instants(Checked::<TimestampNanosecondType>::from_lanes(
        lanes,
        values.nulls().cloned(),
    ))
}

/// An initial estimate of the bytes one written value takes, which the column builder grows past
/// whenever a value needs more, so it bounds nothing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an initial value-byte estimate per written row; the string builder grows past \
                  it, so it bounds nothing"
    )
)]
const WRITTEN_VALUE_BYTES_ESTIMATE: usize = 8;

/// A column of the text `write` writes for each value of a column of `rows` rows, with a null
/// for each null value. Each value stands for `rows_per_value` rows of the batch.
fn write_column<V>(
    rows: usize,
    values: impl Iterator<Item = Option<V>>,
    rows_per_value: NonZeroUsize,
    mut write: impl FnMut(V, &mut String),
) -> error_stack::Result<StringArray, RuntimeError> {
    let estimate = rows
        .checked_mul(WRITTEN_VALUE_BYTES_ESTIMATE)
        .verified("a fixed estimate per row of a batch this node already holds in memory");
    let mut column =
        TextColumnBuilder::new(StringBuilder::with_capacity(rows, estimate), rows_per_value);
    let mut text = String::new();
    for value in values {
        let Some(value) = value else {
            column.append_null();
            continue;
        };
        text.clear();
        write(value, &mut text);
        if !column.append_value(&text) {
            return Err(Report::new(RuntimeError::ConvertedTextTooLarge { rows }));
        }
    }
    Ok(column.finish())
}

/// Each integer of `values` in decimal digits, with a minus sign when it is negative.
pub(super) fn write_integers<S>(
    values: &PrimitiveArray<S>,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<StringArray, RuntimeError>
where
    S: ArrowPrimitiveType,
    S::Native: SourceInteger,
{
    let mut digits = itoa::Buffer::new();
    write_column(
        values.len(),
        values.iter(),
        rows_per_value,
        |value, text| {
            text.push_str(digits.format(value));
        },
    )
}

/// Each float of `values` in decimal without an exponent, with the fewest digits that read back
/// as the same value: `1.0` is written `1`, NaN `NaN` and the infinities `inf` and `-inf`.
pub(super) fn write_floats<S>(
    values: &PrimitiveArray<S>,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<StringArray, RuntimeError>
where
    S: ArrowPrimitiveType,
    S::Native: SourceFloat,
{
    write_column(
        values.len(),
        values.iter(),
        rows_per_value,
        |value, text| {
            write!(text, "{value}").assured("fmt::Write over a String has no failure mode");
        },
    )
}

/// Each `BOOL` of `values` as `true` or `false`.
pub(super) fn write_booleans(
    values: &BooleanArray,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<StringArray, RuntimeError> {
    write_column(
        values.len(),
        values.iter(),
        rows_per_value,
        |value, text| {
            text.push_str(if value { "true" } else { "false" });
        },
    )
}

/// Each instant of `values` as RFC 3339 with a `+00:00` offset, its fraction of a second in three,
/// six or nine digits when it has one.
pub(super) fn write_instants(
    values: &TimestampNanosecondArray,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<StringArray, RuntimeError> {
    let format = instant_format();
    write_column(
        values.len(),
        values.iter(),
        rows_per_value,
        |nanoseconds, text| {
            let instant = DateTime::from_timestamp_nanos(nanoseconds);
            write!(text, "{}", instant.format_with_items(format.iter()))
                .assured("fmt::Write over a String has no failure mode");
        },
    )
}

/// Writes the instant `nanoseconds` after `1970-01-01T00:00:00Z` as [`write_instants`] does.
pub(super) fn write_instant(nanoseconds: i64, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let instant = DateTime::from_timestamp_nanos(nanoseconds);
    write!(
        formatter,
        "{}",
        instant.format_with_items(instant_format().iter())
    )
}

/// chrono's RFC 3339 format, `%+`: the date, `T`, the time with a fraction of a second in three, six
/// or nine digits when it has one, and the offset written `+00:00`.
fn instant_format() -> Vec<Item<'static>> {
    StrftimeItems::new("%+").collect()
}
