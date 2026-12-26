//! The text `PARSE` reads and the text `CAST` writes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which text reads as an integer, a float, a `BOOL` and a `DATETIME`, the range check
//!   of each value read, and the text a number, a `BOOL` and a `DATETIME` are written as. Surrounding
//!   spaces are never read as part of a value.
//! - **Depends on.** The standard library's integer reader, which refuses a number outside the
//!   type's range, `lexical-core`'s float reader, which returns an infinity or a zero for one,
//!   `itoa` for integer text, chrono for RFC 3339 instants, Arrow string arrays and the bounded
//!   column builder.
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
};

use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, PrimitiveArray, StringArray, TimestampNanosecondArray,
    builder::StringBuilder,
    types::{
        Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
        Int64Type, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, BooleanBufferBuilder, NullBuffer, ScalarBuffer,
};
use chrono::{
    DateTime, Utc,
    format::{Item, StrftimeItems},
};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DecimalDigits, DecimalTextRefusal, DecimalType, DecimalValue, DecimalWidth};
use thiserror::Error;

use super::{
    ConversionDefect, Converted, Disclosure, ShownInstant, ShownNumber, ShownText, TextReader,
    decimal,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a text that does not read is a row outcome its conversion reports with a reason \
                  of its own, and a reader's failure says no more than which of these it is"
    )
)]
pub(crate) enum TextDefect {
    /// The text is not written as a value of the target's kind.
    #[error("is not written as a value of the target's kind")]
    Unreadable,
    /// The text writes a value the target type cannot hold.
    #[error("writes a value the target type cannot hold")]
    DoesNotFit,
}

/// Whether `text` is written as an integer: an optional `+` or `-` and one or more decimal digits,
/// and nothing else.
fn writes_an_integer(text: &str) -> bool {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    has_digits(digits)
}

fn has_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// The number `PARSE` reads from `text` as a `DECIMAL` of `digits`. Whoever takes a constant's value
/// from an expression it does not evaluate reads it here too.
pub fn read_decimal(text: &str, digits: DecimalDigits) -> Result<DecimalValue, DecimalTextRefusal> {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let valid = match unsigned.split_once('.') {
        Some((whole, fraction)) => has_digits(whole) && has_digits(fraction),
        None => has_digits(unsigned),
    };
    if !valid {
        return Err(DecimalTextRefusal::Unreadable);
    }
    DecimalValue::read(text, digits)
}

/// Why the standard reader refused `text` as an integer. It reads exactly an optional sign and
/// decimal digits, so a text it reads needs no check of its form, and a refused text written that
/// way holds a number outside the type's range. The form is checked only after a refusal, because
/// the reader reports an overflow as soon as its digits overflow, before it reaches a later
/// character that is no digit.
fn integer_refusal(text: &str) -> TextDefect {
    if writes_an_integer(text) {
        TextDefect::DoesNotFit
    } else {
        TextDefect::Unreadable
    }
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
                    text.parse::<Self>().map_err(|_| integer_refusal(text))
                }
            }
        )+
    };
}

signed_integer_text!(i8, i16, i32, i64);

/// The zero a refused `text` writes as a negative zero, or why it does not read as an unsigned
/// integer. The standard reader refuses a minus sign for an unsigned type, and a negative number is
/// still an integer, which an unsigned type cannot hold unless it is zero.
fn unsigned_refusal<U: From<u8>>(text: &str) -> Result<U, TextDefect> {
    if let Some(digits) = text.strip_prefix('-')
        && !digits.is_empty()
        && digits.bytes().all(|byte| byte == b'0')
    {
        return Ok(U::from(0));
    }
    Err(integer_refusal(text))
}

macro_rules! unsigned_integer_text {
    ($($integer:ty),+ $(,)?) => {
        $(
            impl ReadText for $integer {
                const READER: TextReader = TextReader::Integer;

                fn read_text(text: &str) -> Result<Self, TextDefect> {
                    match text.parse::<Self>() {
                        Ok(value) => Ok(value),
                        Err(_) => unsigned_refusal(text),
                    }
                }
            }
        )+
    };
}

unsigned_integer_text!(u8, u16, u32, u64);

/// A float type `PARSE` reads from text.
trait FloatText: lexical_core::FromLexical + Copy {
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

/// The closest float of type `F` that `text` writes. `lexical-core`, the reader Arrow's own
/// parsing used, reads exactly the published grammar, rounds the digits to the closest value and
/// returns an infinity or zero beyond the type's range, which [`read_extreme_float`] refuses unless
/// the text writes an infinity or a zero itself.
fn read_float<F: FloatText>(text: &str) -> Result<F, TextDefect> {
    let Ok(value) = lexical_core::parse::<F>(text.as_bytes()) else {
        return Err(TextDefect::Unreadable);
    };
    // An infinity or a zero is rare, so its check stays out of the loop that reads every text,
    // which the compiler then keeps as tight as a read without it.
    if value.is_infinite() || value.is_zero() {
        return read_extreme_float(text, value);
    }
    Ok(value)
}

/// `value`, the infinity or zero the reader returned for `text`, or why `text` does not fit: the
/// reader returns an infinity for a finite number too large for the type and a zero for a nonzero
/// number too small for it.
#[cold]
#[inline(never)]
fn read_extreme_float<F: FloatText>(text: &str, value: F) -> Result<F, TextDefect> {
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

/// The instant `PARSE` reads from `text` as a `DATETIME`, or `None` when it reads none. Whoever takes
/// a constant's value from an expression it does not evaluate reads it here too.
pub fn read_datetime(text: &str) -> Option<DateTime<Utc>> {
    let Instant(nanoseconds) = Instant::read_text(text).ok()?;
    Some(DateTime::from_timestamp_nanos(nanoseconds))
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
        RegisterType::Decimal(decimal) => read_decimals(values, decimal),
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
        RegisterType::Decimal(decimal) => read_decimal(text, decimal.digits())
            .err()
            .map(|refusal| decimal_defect(text, refusal, disclosure)),
        RegisterType::Utf8
        | RegisterType::Binary
        | RegisterType::Duration
        | RegisterType::Generic => None,
    }
}

pub(super) fn decimal_defect(
    text: &str,
    refusal: DecimalTextRefusal,
    disclosure: Disclosure,
) -> ConversionDefect {
    let shown = || disclosure.show(|| ShownNumber::Written(ShownText::of(text)));
    match refusal {
        DecimalTextRefusal::Unreadable => unreadable(TextReader::Decimal, text, disclosure),
        DecimalTextRefusal::LostDigit { .. } => {
            ConversionDefect::FractionalDigitWouldBeLost { number: shown() }
        }
        DecimalTextRefusal::TooManyDigits { .. } => {
            ConversionDefect::NumberDoesNotFit { number: shown() }
        }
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

/// The values every text of `values` reads as, with a default value for each text that does not
/// read, and those texts. `failed` is `None` when every text read.
struct ReadValues<N> {
    values: Vec<N>,
    failed: Option<BooleanBuffer>,
}

impl<N: Copy + Default> ReadValues<N> {
    fn of<E>(values: &StringArray, read: impl Fn(&str) -> Result<N, E>) -> Self {
        let rows = values.len();
        // Every row starts at the default, which a null row and a failed row keep, so only the
        // texts present are read, one by one through the validity bitmap.
        let mut converted = vec![N::default(); rows];
        // A failure is rare, so the bitmap of failures is built only once a text fails, and a
        // batch whose every text reads pays for none.
        let mut failed: Option<BooleanBufferBuilder> = None;
        let mut read_row = |row: usize, slot: &mut N| match read(values.value(row)) {
            Ok(value) => *slot = value,
            Err(_) => failed
                .get_or_insert_with(|| no_failures(rows))
                .set_bit(row, true),
        };
        match values.nulls() {
            Some(nulls) => {
                for row in nulls.valid_indices() {
                    read_row(row, &mut converted[row]);
                }
            }
            None => {
                for (row, slot) in converted.iter_mut().enumerate() {
                    read_row(row, slot);
                }
            }
        }
        Self {
            values: converted,
            failed: failed.map(|mut failures| failures.finish()),
        }
    }

    /// The values read as a column of `T`, null where the input is null or its text failed, with
    /// the default beneath each, and the rows that failed. Only the texts present were read, so
    /// every failed row is valid in the input and needs no restriction to the valid rows.
    fn into_column<T>(
        self,
        nulls: Option<&NullBuffer>,
    ) -> (PrimitiveArray<T>, Option<BooleanBuffer>)
    where
        T: ArrowPrimitiveType<Native = N>,
        N: ArrowNativeType,
    {
        let values = ScalarBuffer::from(self.values);
        let Some(failed) = self.failed else {
            return (PrimitiveArray::new(values, nulls.cloned()), None);
        };
        let read = !&failed;
        let valid = match nulls {
            Some(nulls) => nulls.inner() & &read,
            None => read,
        };
        let column = PrimitiveArray::new(values, Some(NullBuffer::new(valid)));
        (column, Some(failed))
    }

    /// The values read, as lanes whose failures are a bitmap of every row even when no text
    /// failed.
    fn into_lanes(self) -> Lanes<N> {
        let rows = self.values.len();
        let failed = self
            .failed
            .unwrap_or_else(|| BooleanBuffer::new_unset(rows));
        Lanes::from_values(self.values, failed)
    }
}

/// A bitmap of `rows` rows none of which has failed yet.
fn no_failures(rows: usize) -> BooleanBufferBuilder {
    let mut failures = BooleanBufferBuilder::new(rows);
    failures.append_n(rows, false);
    failures
}

fn read_numbers<T>(values: &StringArray) -> Converted
where
    T: ArrowPrimitiveType,
    T::Native: ReadText,
    TypedArray: From<PrimitiveArray<T>>,
{
    let read = ReadValues::of(values, T::Native::read_text);
    let (column, failed) = read.into_column::<T>(values.nulls());
    Converted {
        column: column.into(),
        failed,
    }
}

fn read_decimals(values: &StringArray, target: DecimalType) -> Converted {
    let digits = target.digits();
    match target.width() {
        DecimalWidth::Bits128 => {
            let read = ReadValues::of(values, |text| {
                read_decimal(text, digits).map(decimal::narrow)
            });
            let (column, failed) = read.into_column::<Decimal128Type>(values.nulls());
            decimal::column(column, target, failed)
        }
        DecimalWidth::Bits256 => {
            let read = ReadValues::of(values, |text| {
                read_decimal(text, digits).map(DecimalValue::unscaled)
            });
            let (column, failed) = read.into_column::<Decimal256Type>(values.nulls());
            decimal::column(column, target, failed)
        }
    }
}

fn read_booleans(values: &StringArray) -> Converted {
    let read = ReadValues::of(values, bool::read_text);
    // A failed text holds `false`, the default of `BOOL`, beneath its null.
    let trues = BooleanBuffer::from(read.values);
    let Some(failed) = read.failed else {
        return Converted::unfailed(BooleanArray::new(trues, values.nulls().cloned()));
    };
    let converted = !&failed;
    let valid = match values.nulls() {
        Some(nulls) => nulls.inner() & &converted,
        None => converted,
    };
    Converted {
        column: TypedArray::Boolean(BooleanArray::new(trues, Some(NullBuffer::new(valid)))),
        failed: Some(failed),
    }
}

fn read_instants(values: &StringArray) -> Converted {
    let read = ReadValues::of(values, |text| {
        Instant::read_text(text).map(|instant| instant.0)
    });
    let lanes = read.into_lanes();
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
pub(super) fn write_column<V>(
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
