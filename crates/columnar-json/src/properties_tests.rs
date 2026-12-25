//! Generated rows written from typed columns, compared with an independent JSON reference.
//!
//! Layer: test harness.
//!
//! - **Owns.** Generated batches of every supported column type, sliced and nested, with every
//!   null policy, number and bytes encoding and duration form, and the reference rendering of their
//!   logical values.
//! - **Depends on.** The writer under test, Arrow arrays, `serde_json` for strings and numbers,
//!   `chrono` for RFC 3339 text, and 128-bit integers and the standard library's exact decimal
//!   parsing and printing of floats for durations. Of `nervix-duration-interchange` it names the
//!   forms and the refusals and calls no conversion.
//! - **Must not know.** Codecs, connector plans or emitters.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{cmp::Ordering, collections::BTreeSet, fmt::Write as _};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, DurationNanosecondArray, FixedSizeListArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray,
    RecordBatch, StringArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{Field, Schema};
use chrono::{DateTime, SecondsFormat};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_duration_interchange::{Form, Rounding, Unit, UnitCount, WriteRefusal};
use nervix_primitives::sync::StdArc;

use crate::{
    BytesEncoding, FieldNulls, Float32Encoding, JsonColumnSpec, JsonColumns, JsonWriteError,
    NestedNulls,
};

/// The characters generated text is drawn from: JSON's own syntax and escapes, control characters,
/// multi-byte characters and plain letters, so most strings mix clean runs and escapes.
const ALPHABET: [&str; 16] = [
    "a", "Z", " ", "\"", "\\", "\n", "\t", "\u{1}", "\u{1f}", "\u{7f}", "é", "ключ", "😀", "/",
    "0", "}",
];

/// A scalar Arrow type the writer reads.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum ScalarKind {
    Bool,
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    U64,
    I64,
    F32,
    F64,
    Text,
    Bytes,
    Timestamp,
    Duration(FormCase),
    Decimal128(u8),
    Decimal256(u8),
}

/// The form a codec rule gives a duration column: ISO 8601 text, or a number of a unit as an
/// integer, as a float, or as the one of the two that fits where the wire states no number type.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum FormCase {
    Text,
    Whole(CountCase),
    Float(CountCase),
    Fitting(CountCase),
}

/// The unit a codec rule counts, which carries a rounding word when it is coarser than a
/// nanosecond.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum CountCase {
    Nanos,
    Micros(RoundingCase),
    Millis(RoundingCase),
    Seconds(RoundingCase),
}

/// The direction a rule's rounding word names, or no word: a duration that is not a whole number
/// of the rule's unit then keeps its fraction or is refused.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum RoundingCase {
    Exact,
    Round,
    Ceil,
    Floor,
}

/// The shape of a generated column.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum ColumnKind {
    Scalar(ScalarKind),
    List(ScalarKind),
    FixedList { kind: ScalarKind, size: u8 },
    NestedList(ScalarKind),
}

/// One generated value: numbers, booleans, instants and durations read `raw`, and text and bytes
/// read `text`.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct Scalar {
    raw: u64,
    #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=8))]
    text: Vec<u8>,
}

/// A generated value that is null one time in eight, so most rows are written whole and a null
/// still reaches every null policy.
#[derive(Debug, Clone)]
struct Mostly<T>(Option<T>);

impl<T: bolero::generator::TypeGenerator> bolero::generator::TypeGenerator for Mostly<T> {
    fn generate<D: bolero::generator::bolero_generator::Driver>(driver: &mut D) -> Option<Self> {
        let draw = u8::generate(driver)?;
        let value = T::generate(driver)?;
        if draw < 32 {
            return Some(Self(None));
        }
        Some(Self(Some(value)))
    }
}

impl<T> Mostly<T> {
    fn get(&self) -> Option<&T> {
        self.0.as_ref()
    }
}

type Elements = Vec<Mostly<Scalar>>;

/// One generated cell, holding a value of every shape; the column's kind decides which it reads.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct Cell {
    scalar: Scalar,
    #[generator(bolero::generator::produce_with::<Elements>().len(0_usize..=3))]
    elements: Elements,
    #[generator(bolero::generator::produce_with::<Vec<Mostly<Elements>>>().len(0_usize..=2))]
    nested: Vec<Mostly<Elements>>,
}

#[derive(Debug, bolero::TypeGenerator)]
struct FieldCase {
    #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=6))]
    name: Vec<u8>,
    kind: ColumnKind,
    nulls: u8,
    widened: bool,
    octets: bool,
    /// Cells before the selected rows, which the column is sliced past.
    #[generator(bolero::generator::produce_with::<Vec<Mostly<Cell>>>().len(0_usize..=2))]
    before: Vec<Mostly<Cell>>,
    /// The cells of the selected rows, repeated as often as the batch has rows.
    #[generator(bolero::generator::produce_with::<Vec<Mostly<Cell>>>().len(1_usize..=4))]
    cells: Vec<Mostly<Cell>>,
}

/// A generated batch: up to four rows of every field, each field sliced past its own leading
/// cells, and the nested null policy of the whole row.
#[derive(Debug, bolero::TypeGenerator)]
struct BatchCase {
    rows: u8,
    write_nested_nulls: bool,
    #[generator(bolero::generator::produce_with::<Vec<FieldCase>>().len(1_usize..=5))]
    fields: Vec<FieldCase>,
}

fn text(bytes: &[u8]) -> String {
    let mut text = String::new();
    for byte in bytes {
        text.push_str(ALPHABET[usize::from(byte % 16)]);
    }
    text
}

impl Scalar {
    /// The ways `nanoseconds` draws a duration.
    const DURATION_DRAWS: u8 = 6;

    fn narrow_bits(&self) -> u32 {
        u32::try_from(self.raw & u64::from(u32::MAX)).assured("the low half of a u64 fits u32")
    }

    fn bytes(&self) -> Vec<u8> {
        self.text.clone()
    }

    fn text(&self) -> String {
        text(&self.text)
    }

    fn wide_coefficient(&self) -> arrow_buffer::i256 {
        let major = arrow_buffer::i256::from_i128(i128::from(self.raw.cast_signed()));
        let factor = arrow_buffer::i256::from_i128(10_i128.pow(30));
        let minor = arrow_buffer::i256::from_i128(i128::from(self.narrow_bits()));
        let scaled = major
            .checked_mul(factor)
            .assured("the wide coefficient fits");
        scaled
            .checked_add(minor)
            .assured("the wide coefficient fits")
    }

    /// The duration this value is in a column of `form`, drawn where the forms part. A 32-bit count
    /// of any unit, and what is added to it here, stay far inside 64 bits of nanoseconds.
    fn nanoseconds(&self, form: FormCase) -> i64 {
        let [draw, offset, unit, _, count @ ..] = self.raw.to_le_bytes();
        let offset = i64::from(offset.cast_signed());
        let count = i64::from(i32::from_le_bytes(count));
        let per_unit = form.nanoseconds_per_unit();
        match draw % Self::DURATION_DRAWS {
            // A whole number of the form's unit.
            0 => count * per_unit,
            // A whole number of any unit, which is a fraction of a coarser one.
            1 => count * [1, 1_000, 1_000_000, 1_000_000_000][usize::from(unit % 4)],
            // A few nanoseconds from a whole number of the form's unit.
            2 => count * per_unit + offset,
            // Halfway between two of them, where a rounding word decides, or a nanosecond away.
            3 => count * per_unit + per_unit / 2 + offset % 2,
            // An end of the 64-bit range, or a few nanoseconds inside it.
            4 if offset < 0 => i64::MIN - offset - 1,
            4 => i64::MAX - offset,
            // Any 64 bits.
            _ => self.raw.cast_signed(),
        }
    }
}

/// The text a row is expected to be: exact bytes, and float numbers whose exact digits are the
/// writer's choice. A float must be a JSON number of at most the significant digits its type needs
/// that reads back as exactly its bits.
#[derive(Debug, Default)]
struct Rendering {
    segments: Vec<Segment>,
}

#[derive(Debug)]
enum Segment {
    Bytes(Vec<u8>),
    Wide(f64),
    Narrow(f32),
}

impl Rendering {
    fn bytes(&mut self, bytes: &[u8]) {
        match self.segments.last_mut() {
            Some(Segment::Bytes(last)) => last.extend_from_slice(bytes),
            _ => self.segments.push(Segment::Bytes(bytes.to_vec())),
        }
    }

    fn wide(&mut self, value: f64) {
        if value.is_finite() {
            self.segments.push(Segment::Wide(value));
        } else {
            self.bytes(b"null");
        }
    }

    fn narrow(&mut self, value: f32) {
        if value.is_finite() {
            self.segments.push(Segment::Narrow(value));
        } else {
            self.bytes(b"null");
        }
    }

    fn append(&mut self, other: Self) {
        for segment in other.segments {
            match segment {
                Segment::Bytes(bytes) => self.bytes(&bytes),
                Segment::Wide(value) => self.segments.push(Segment::Wide(value)),
                Segment::Narrow(value) => self.segments.push(Segment::Narrow(value)),
            }
        }
    }

    /// Checks `written` against the rendering, segment by segment.
    fn assert_matches(&self, written: &[u8], row: usize) {
        let shown = String::from_utf8_lossy(written);
        let mut rest = written;
        for segment in &self.segments {
            match segment {
                Segment::Bytes(bytes) => {
                    assert!(
                        rest.starts_with(bytes),
                        "row {row} wrote {shown}, expected {} next",
                        String::from_utf8_lossy(bytes)
                    );
                    rest = &rest[bytes.len()..];
                }
                Segment::Wide(value) => {
                    let token = number_token(rest);
                    let read: f64 = parse_number(token, 17, row);
                    assert_eq!(read.to_bits(), value.to_bits(), "row {row} wrote {shown}");
                    rest = &rest[token.len()..];
                }
                Segment::Narrow(value) => {
                    let token = number_token(rest);
                    let read: f32 = parse_number(token, 9, row);
                    assert_eq!(read.to_bits(), value.to_bits(), "row {row} wrote {shown}");
                    rest = &rest[token.len()..];
                }
            }
        }
        assert!(
            rest.is_empty(),
            "row {row} wrote {shown} with trailing bytes"
        );
    }
}

/// Whether `text` is one or more ASCII digits.
fn digits_only(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// The longest prefix of `text` made of the characters a JSON number holds.
fn number_token(text: &[u8]) -> &[u8] {
    let mut length = 0;
    for byte in text {
        if !matches!(byte, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
            break;
        }
        length += 1;
    }
    &text[..length]
}

/// Reads a JSON number of at most `digits` significant digits, checking its grammar:
/// `-? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?`.
fn parse_number<F: std::str::FromStr>(token: &[u8], digits: usize, row: usize) -> F {
    let text = std::str::from_utf8(token).assured("a number token is ASCII");
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (unsigned, None),
    };
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((integer, fraction)) => (integer, Some(fraction)),
        None => (mantissa, None),
    };
    let integer_valid = integer == "0" || (digits_only(integer) && !integer.starts_with('0'));
    let fraction_valid = match fraction {
        Some(fraction) => digits_only(fraction),
        None => true,
    };
    let exponent_valid = match exponent {
        Some(exponent) => digits_only(exponent.strip_prefix(['+', '-']).unwrap_or(exponent)),
        None => true,
    };
    assert!(
        integer_valid && fraction_valid && exponent_valid,
        "row {row} wrote the number {text}, which JSON does not read"
    );
    // The significant digits run from the first nonzero digit of the mantissa to its last; a
    // zero counts only once a nonzero digit follows it.
    let mut significant = 0;
    let mut zeros_since_nonzero = 0;
    let mut started = false;
    for byte in mantissa.bytes() {
        if byte == b'.' {
            continue;
        }
        if byte == b'0' {
            if started {
                zeros_since_nonzero += 1;
            }
            continue;
        }
        started = true;
        significant += zeros_since_nonzero + 1;
        zeros_since_nonzero = 0;
    }
    assert!(
        significant <= digits.max(1),
        "row {row} wrote {text} with more digits than its type needs"
    );
    let Ok(number) = text.parse() else {
        panic!("row {row} wrote the number {text}, which does not read back");
    };
    number
}

/// A column of `values`, each present one read by `read`.
fn typed_column<T, A>(values: &[Option<&Scalar>], read: impl Fn(&Scalar) -> T) -> A
where
    A: FromIterator<Option<T>>,
{
    let mut cells = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Some(value) => cells.push(Some(read(value))),
            None => cells.push(None),
        }
    }
    cells.into_iter().collect()
}

/// The low bytes of a generated value, read as an integer of type `N`.
macro_rules! low_bytes {
    ($native:ty, $raw:expr) => {{
        let bytes = $raw.to_le_bytes();
        let (low, _) = bytes.split_at(size_of::<$native>());
        <$native>::from_le_bytes(
            low.try_into()
                .assured("the slice has the type's byte width"),
        )
    }};
}

impl ScalarKind {
    /// A column of `values`.
    fn array(self, values: &[Option<&Scalar>]) -> ArrayRef {
        match self {
            Self::Bool => StdArc::new(typed_column::<_, BooleanArray>(values, |value| {
                value.raw & 1 == 1
            })),
            Self::U8 => StdArc::new(typed_column::<_, UInt8Array>(values, |value| {
                low_bytes!(u8, value.raw)
            })),
            Self::I8 => StdArc::new(typed_column::<_, Int8Array>(values, |value| {
                low_bytes!(i8, value.raw)
            })),
            Self::U16 => StdArc::new(typed_column::<_, UInt16Array>(values, |value| {
                low_bytes!(u16, value.raw)
            })),
            Self::I16 => StdArc::new(typed_column::<_, Int16Array>(values, |value| {
                low_bytes!(i16, value.raw)
            })),
            Self::U32 => StdArc::new(typed_column::<_, UInt32Array>(values, |value| {
                low_bytes!(u32, value.raw)
            })),
            Self::I32 => StdArc::new(typed_column::<_, Int32Array>(values, |value| {
                low_bytes!(i32, value.raw)
            })),
            Self::U64 => StdArc::new(typed_column::<_, UInt64Array>(values, |value| value.raw)),
            Self::I64 => StdArc::new(typed_column::<_, Int64Array>(values, |value| {
                value.raw.cast_signed()
            })),
            Self::F32 => StdArc::new(typed_column::<_, Float32Array>(values, |value| {
                f32::from_bits(value.narrow_bits())
            })),
            Self::F64 => StdArc::new(typed_column::<_, Float64Array>(values, |value| {
                f64::from_bits(value.raw)
            })),
            Self::Text => StdArc::new(typed_column::<_, StringArray>(values, Scalar::text)),
            Self::Bytes => StdArc::new(typed_column::<_, BinaryArray>(values, Scalar::bytes)),
            Self::Timestamp => StdArc::new(typed_column::<_, TimestampNanosecondArray>(
                values,
                |value| value.raw.cast_signed(),
            )),
            Self::Duration(form) => StdArc::new(typed_column::<_, DurationNanosecondArray>(
                values,
                |value| value.nanoseconds(form),
            )),
            Self::Decimal128(scale) => {
                let scale = i8::try_from(scale % 39).assured("the scale is at most the precision");
                let values = typed_column::<_, arrow_array::Decimal128Array>(values, |value| {
                    i128::from(value.raw.cast_signed())
                });
                StdArc::new(
                    values
                        .with_precision_and_scale(38, scale)
                        .assured("valid digits"),
                )
            }
            Self::Decimal256(scale) => {
                let scale = i8::try_from(scale % 77).assured("the scale is at most the precision");
                let values = typed_column::<_, arrow_array::Decimal256Array>(
                    values,
                    Scalar::wide_coefficient,
                );
                StdArc::new(
                    values
                        .with_precision_and_scale(76, scale)
                        .assured("valid digits"),
                )
            }
        }
    }

    /// The JSON text of a present value, written without the writer: numbers as JSON numbers
    /// that read back as their exact bits, non-finite floats as null, text escaped by
    /// `serde_json`, bytes as padded base64 or as escaped octets, instants as RFC 3339 in UTC, and
    /// durations as their form's reference, or the refusal of one the form cannot write.
    fn reference(
        self,
        value: &Scalar,
        spec: &FieldCase,
        rendering: &mut Rendering,
    ) -> Result<(), WriteRefusal> {
        macro_rules! integer {
            ($native:ty) => {{
                let integer = low_bytes!($native, value.raw);
                rendering.bytes(integer.to_string().as_bytes());
            }};
        }
        match self {
            Self::Bool => {
                let text: &[u8] = if value.raw & 1 == 1 {
                    b"true"
                } else {
                    b"false"
                };
                rendering.bytes(text);
            }
            Self::U8 => integer!(u8),
            Self::I8 => integer!(i8),
            Self::U16 => integer!(u16),
            Self::I16 => integer!(i16),
            Self::U32 => integer!(u32),
            Self::I32 => integer!(i32),
            Self::U64 => integer!(u64),
            Self::I64 => integer!(i64),
            Self::F32 => {
                let number = f32::from_bits(value.narrow_bits());
                if spec.widened {
                    rendering.wide(f64::from(number));
                } else {
                    rendering.narrow(number);
                }
            }
            Self::F64 => rendering.wide(f64::from_bits(value.raw)),
            Self::Text => {
                let text = serde_json::to_vec(&value.text()).assured("a string serializes");
                rendering.bytes(&text);
            }
            Self::Bytes => {
                let mut written = vec![b'"'];
                if spec.octets {
                    escaped_octets(&value.bytes(), &mut written);
                } else {
                    reference_base64(&value.bytes(), &mut written);
                }
                written.push(b'"');
                rendering.bytes(&written);
            }
            Self::Timestamp => {
                let instant = DateTime::from_timestamp_nanos(value.raw.cast_signed());
                let text = instant.to_rfc3339_opts(SecondsFormat::AutoSi, false);
                let text = serde_json::to_vec(&text).assured("a string serializes");
                rendering.bytes(&text);
            }
            Self::Duration(form) => match form.reference(value.nanoseconds(form))? {
                DurationReference::Text(text) => {
                    let text = serde_json::to_vec(&text).assured("a string serializes");
                    rendering.bytes(&text);
                }
                DurationReference::Whole(whole) => rendering.bytes(whole.to_string().as_bytes()),
                DurationReference::Float(float) => rendering.wide(float),
            },
            Self::Decimal128(scale) => {
                let coefficient = value.raw.cast_signed().to_string();
                rendering
                    .bytes(decimal_reference(&coefficient, usize::from(scale % 39)).as_bytes());
            }
            Self::Decimal256(scale) => {
                let coefficient = value.wide_coefficient().to_string();
                rendering
                    .bytes(decimal_reference(&coefficient, usize::from(scale % 77)).as_bytes());
            }
        }
        Ok(())
    }
}

fn decimal_reference(coefficient: &str, scale: usize) -> String {
    if scale == 0 {
        return coefficient.to_string();
    }
    let (sign, magnitude) = match coefficient.strip_prefix('-') {
        Some(magnitude) => ("-", magnitude),
        None => ("", coefficient),
    };
    let padded = format!("{magnitude:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

/// A duration as an independent reading of its form writes it.
#[derive(Debug)]
enum DurationReference {
    Text(String),
    Whole(i128),
    Float(f64),
}

impl FormCase {
    /// Every form a rule gives a column.
    fn all() -> Vec<Self> {
        let mut forms = vec![Self::Text];
        for count in CountCase::all() {
            forms.extend([Self::Whole(count), Self::Float(count), Self::Fitting(count)]);
        }
        forms
    }

    /// The form as the writer takes it.
    fn form(self) -> Form {
        match self {
            Self::Text => Form::Text,
            Self::Whole(count) => Form::Whole(count.unit_count()),
            Self::Float(count) => Form::Float(count.unit_count()),
            Self::Fitting(count) => Form::Fitting(count.unit_count()),
        }
    }

    /// The nanoseconds in the unit the form counts; text counts seconds and their fraction.
    fn nanoseconds_per_unit(self) -> i64 {
        match self {
            Self::Text => 1_000_000_000,
            Self::Whole(count) | Self::Float(count) | Self::Fitting(count) => {
                count.nanoseconds_per_unit()
            }
        }
    }

    /// What the form writes for `nanoseconds`, or why it cannot, without the writer's conversions.
    fn reference(self, nanoseconds: i64) -> Result<DurationReference, WriteRefusal> {
        match self {
            Self::Text => Ok(DurationReference::Text(reference_iso8601(nanoseconds))),
            Self::Whole(count) => match count.reference_whole(nanoseconds) {
                Some(whole) => Ok(DurationReference::Whole(whole)),
                None => Err(WriteRefusal::NotWhole { unit: count.unit() }),
            },
            Self::Float(count) => {
                let float = count.reference_float(nanoseconds)?;
                Ok(DurationReference::Float(float))
            }
            Self::Fitting(count) => match count.reference_whole(nanoseconds) {
                Some(whole) => Ok(DurationReference::Whole(whole)),
                None => {
                    let float = count.reference_float(nanoseconds)?;
                    Ok(DurationReference::Float(float))
                }
            },
        }
    }
}

impl CountCase {
    /// Every count a rule writes: a rounding word only beside a unit coarser than a nanosecond.
    fn all() -> Vec<Self> {
        let mut counts = vec![Self::Nanos];
        for rounding in RoundingCase::ALL {
            counts.extend([
                Self::Micros(rounding),
                Self::Millis(rounding),
                Self::Seconds(rounding),
            ]);
        }
        counts
    }

    fn unit(self) -> Unit {
        match self {
            Self::Nanos => Unit::Nanoseconds,
            Self::Micros(_) => Unit::Microseconds,
            Self::Millis(_) => Unit::Milliseconds,
            Self::Seconds(_) => Unit::Seconds,
        }
    }

    fn rounding(self) -> RoundingCase {
        match self {
            Self::Nanos => RoundingCase::Exact,
            Self::Micros(rounding) | Self::Millis(rounding) | Self::Seconds(rounding) => rounding,
        }
    }

    /// The count as the writer's form holds it.
    fn unit_count(self) -> UnitCount {
        let rounding = match self.rounding() {
            RoundingCase::Exact => None,
            RoundingCase::Round => Some(Rounding::HalfAwayFromZero),
            RoundingCase::Ceil => Some(Rounding::Ceiling),
            RoundingCase::Floor => Some(Rounding::Floor),
        };
        UnitCount {
            unit: self.unit(),
            rounding,
        }
    }

    /// Nanoseconds in one of the unit, stated here rather than taken from the unit under test.
    fn nanoseconds_per_unit(self) -> i64 {
        match self {
            Self::Nanos => 1,
            Self::Micros(_) => 1_000,
            Self::Millis(_) => 1_000_000,
            Self::Seconds(_) => 1_000_000_000,
        }
    }

    /// Decimal places between a nanosecond and one of the unit.
    fn decimal_places(self) -> usize {
        match self {
            Self::Nanos => 0,
            Self::Micros(_) => 3,
            Self::Millis(_) => 6,
            Self::Seconds(_) => 9,
        }
    }

    /// The whole number of the unit `nanoseconds` is, or becomes in the direction of the rounding
    /// word, in 128-bit integers; `None` when it is not whole and the rule writes no word.
    fn reference_whole(self, nanoseconds: i64) -> Option<i128> {
        let nanoseconds = i128::from(nanoseconds);
        let per_unit = i128::from(self.nanoseconds_per_unit());
        let below = nanoseconds.div_euclid(per_unit);
        let past_below = nanoseconds.rem_euclid(per_unit);
        if past_below == 0 {
            return Some(below);
        }
        let rounds_up = match self.rounding() {
            RoundingCase::Exact => return None,
            RoundingCase::Floor => false,
            RoundingCase::Ceil => true,
            RoundingCase::Round => match (past_below * 2).cmp(&per_unit) {
                Ordering::Less => false,
                // Away from zero is up above it and down below it.
                Ordering::Equal => nanoseconds > 0,
                Ordering::Greater => true,
            },
        };
        Some(below + i128::from(rounds_up))
    }

    /// The float nearest to `nanoseconds` in the unit, or to the whole number of the unit a
    /// rounding word makes of it, refused unless the whole number nearest to that float is the one
    /// it was made from.
    fn reference_float(self, nanoseconds: i64) -> Result<f64, WriteRefusal> {
        let (number, places) = match self.rounding() {
            RoundingCase::Exact => (i128::from(nanoseconds), self.decimal_places()),
            RoundingCase::Round | RoundingCase::Ceil | RoundingCase::Floor => {
                let whole = self
                    .reference_whole(nanoseconds)
                    .assured("a rounding word makes every duration a whole number of its unit");
                (whole, 0)
            }
        };
        let float = format!("{number}e-{places}")
            .parse::<f64>()
            .assured("a decimal in scientific notation parses");
        if nearest_whole(float, places) != number {
            return Err(WriteRefusal::NoExactFloat { unit: self.unit() });
        }
        Ok(float)
    }
}

impl RoundingCase {
    const ALL: [Self; 4] = [Self::Exact, Self::Round, Self::Ceil, Self::Floor];
}

/// The whole number nearest to `float × 10^places`, a tie going to the even one, read from the
/// float's decimal expansion.
///
/// A float made from a duration is zero or at least a nanosecond in seconds, so its 53 significant
/// bits end above 2^-83 and the 100 digits printed here hold its expansion exactly.
fn nearest_whole(float: f64, places: usize) -> i128 {
    let expansion = format!("{:.100}", float.abs());
    let (integer, fraction) = expansion
        .split_once('.')
        .assured("a fixed precision prints a decimal point");
    let (kept, dropped) = fraction.split_at(places);
    let below = format!("{integer}{kept}")
        .parse::<i128>()
        .assured("the digits of a duration in any unit fit 128 bits");
    // As many digits as were dropped, so the texts compare as the fractions they spell.
    let half = format!("{:0<width$}", '5', width = dropped.len());
    let rounds_up = match dropped.cmp(half.as_str()) {
        Ordering::Less => false,
        Ordering::Equal => below % 2 == 1,
        Ordering::Greater => true,
    };
    let magnitude = below + i128::from(rounds_up);
    if float.is_sign_negative() {
        -magnitude
    } else {
        magnitude
    }
}

/// The ISO 8601 text of a duration, built from its parts: hours as the largest unit, only the
/// units it has, and only the fraction digits it needs.
fn reference_iso8601(nanoseconds: i64) -> String {
    let magnitude = nanoseconds.unsigned_abs();
    let fraction = magnitude % 1_000_000_000;
    let whole_seconds = magnitude / 1_000_000_000;
    let hours = whole_seconds / 3_600;
    let minutes = whole_seconds / 60 % 60;
    let seconds = whole_seconds % 60;
    let mut text = String::from(if nanoseconds < 0 { "-PT" } else { "PT" });
    if hours != 0 {
        write!(text, "{hours}H").assured("a String takes every write");
    }
    if minutes != 0 {
        write!(text, "{minutes}M").assured("a String takes every write");
    }
    if fraction != 0 {
        let digits = format!("{fraction:09}");
        let digits = digits.trim_end_matches('0');
        write!(text, "{seconds}.{digits}S").assured("a String takes every write");
    } else if seconds != 0 || magnitude == 0 {
        write!(text, "{seconds}S").assured("a String takes every write");
    }
    text
}

/// Padded standard base64, one group of three octets at a time.
fn reference_base64(octets: &[u8], written: &mut Vec<u8>) {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for group in octets.chunks(3) {
        let mut word = 0_u32;
        for (index, octet) in group.iter().enumerate() {
            word |= u32::from(*octet) << (16 - 8 * index);
        }
        for sextet in 0..4 {
            if sextet <= group.len() {
                let index = (word >> (18 - 6 * sextet)) & 0x3f;
                let index = usize::try_from(index).assured("a sextet fits usize");
                written.push(ALPHABET[index]);
            } else {
                written.push(b'=');
            }
        }
    }
}

/// Each octet as itself, except the quote, the backslash and the control octets, which are
/// escaped so a JSON reader yields exactly that octet.
fn escaped_octets(octets: &[u8], written: &mut Vec<u8>) {
    for octet in octets {
        match *octet {
            b'"' => written.extend_from_slice(b"\\\""),
            b'\\' => written.extend_from_slice(b"\\\\"),
            0x00..=0x1f => written.extend_from_slice(format!("\\u{octet:04x}").as_bytes()),
            other => written.push(other),
        }
    }
}

/// What a row is refused for: the first value the writer cannot write, named by its field and its
/// row, whether it is the cell itself or an element of the cell's lists.
#[derive(Debug, PartialEq)]
struct Refusal {
    cause: RefusalCause,
    field: String,
    row: usize,
}

/// Why a value refuses its row.
#[derive(Debug, PartialEq)]
enum RefusalCause {
    /// A null its policy does not allow.
    Null,
    /// A duration its form cannot write, for the reason beneath the writer's failure.
    Duration(WriteRefusal),
}

impl Refusal {
    /// The refusal `report` names, or `None` when the writer failed for anything else.
    fn reported(report: &Report<JsonWriteError>) -> Option<Self> {
        match report.current_context() {
            JsonWriteError::RequiredNull { field, row } => Some(Self {
                cause: RefusalCause::Null,
                field: field.clone(),
                row: *row,
            }),
            JsonWriteError::Duration { field, row } => {
                let reason = report.downcast_ref::<WriteRefusal>()?;
                Some(Self {
                    cause: RefusalCause::Duration(*reason),
                    field: field.clone(),
                    row: *row,
                })
            }
            _ => None,
        }
    }
}

impl ColumnKind {
    /// The scalar type of the column, or of its innermost elements.
    fn scalar(self) -> ScalarKind {
        match self {
            Self::Scalar(kind)
            | Self::List(kind)
            | Self::FixedList { kind, .. }
            | Self::NestedList(kind) => kind,
        }
    }
}

impl FieldCase {
    fn name(&self) -> String {
        text(&self.name)
    }

    fn nulls(&self) -> FieldNulls {
        match self.nulls % 3 {
            0 => FieldNulls::Omit,
            1 => FieldNulls::Reject,
            _ => FieldNulls::Write,
        }
    }

    fn spec(&self) -> JsonColumnSpec {
        let float32 = if self.widened {
            Float32Encoding::WidenedF64
        } else {
            Float32Encoding::Native
        };
        let bytes = if self.octets {
            BytesEncoding::Octets
        } else {
            BytesEncoding::Base64
        };
        let spec = JsonColumnSpec::new(&self.name(), self.nulls())
            .with_float32_encoding(float32)
            .with_bytes_encoding(bytes);
        match self.kind.scalar() {
            ScalarKind::Duration(form) => spec.with_duration_form(form.form()),
            _ => spec,
        }
    }

    fn fixed_size(size: u8) -> usize {
        usize::from(size % 4)
    }

    /// The refusal of `row` for a value of this column.
    fn refusal(&self, row: usize, cause: RefusalCause) -> Refusal {
        Refusal {
            cause,
            field: self.name(),
            row,
        }
    }

    /// The column of `cells`, sliced past this field's leading cells.
    fn column(&self, cells: &[Option<&Cell>]) -> ArrayRef {
        let mut all = Vec::with_capacity(self.before.len() + cells.len());
        for cell in &self.before {
            all.push(cell.get());
        }
        all.extend_from_slice(cells);
        let array = match self.kind {
            ColumnKind::Scalar(kind) => {
                let mut values = Vec::with_capacity(all.len());
                for cell in &all {
                    match cell {
                        Some(cell) => values.push(Some(&cell.scalar)),
                        None => values.push(None),
                    }
                }
                kind.array(&values)
            }
            ColumnKind::List(kind) => list_array(kind, &all),
            ColumnKind::FixedList { kind, size } => {
                fixed_list_array(kind, Self::fixed_size(size), &all)
            }
            ColumnKind::NestedList(kind) => nested_list_array(kind, &all),
        };
        array.slice(self.before.len(), cells.len())
    }

    /// The JSON of the cell present in `row`, or what the writer refuses the cell for.
    fn reference_value(
        &self,
        row: usize,
        cell: &Cell,
        nested_nulls: NestedNulls,
    ) -> Result<Rendering, Refusal> {
        let mut rendering = Rendering::default();
        match self.kind {
            ColumnKind::Scalar(kind) => {
                if let Err(reason) = kind.reference(&cell.scalar, self, &mut rendering) {
                    return Err(self.refusal(row, RefusalCause::Duration(reason)));
                }
            }
            ColumnKind::List(kind) => {
                let elements = cell.elements.iter().map(Mostly::get);
                self.reference_list(row, kind, elements, nested_nulls, &mut rendering)?;
            }
            ColumnKind::FixedList { kind, size } => {
                let elements = fixed_elements(cell, Self::fixed_size(size));
                self.reference_list(row, kind, elements, nested_nulls, &mut rendering)?;
            }
            ColumnKind::NestedList(kind) => {
                rendering.bytes(b"[");
                for (index, inner) in cell.nested.iter().enumerate() {
                    if index != 0 {
                        rendering.bytes(b",");
                    }
                    match inner.get() {
                        Some(inner) => {
                            let elements = inner.iter().map(Mostly::get);
                            self.reference_list(row, kind, elements, nested_nulls, &mut rendering)?;
                        }
                        None => self.nested_null(row, nested_nulls, &mut rendering)?,
                    }
                }
                rendering.bytes(b"]");
            }
        }
        Ok(rendering)
    }

    fn reference_list<'a>(
        &self,
        row: usize,
        kind: ScalarKind,
        elements: impl IntoIterator<Item = Option<&'a Scalar>>,
        nested_nulls: NestedNulls,
        rendering: &mut Rendering,
    ) -> Result<(), Refusal> {
        rendering.bytes(b"[");
        for (index, element) in elements.into_iter().enumerate() {
            if index != 0 {
                rendering.bytes(b",");
            }
            match element {
                Some(element) => {
                    if let Err(reason) = kind.reference(element, self, rendering) {
                        return Err(self.refusal(row, RefusalCause::Duration(reason)));
                    }
                }
                None => self.nested_null(row, nested_nulls, rendering)?,
            }
        }
        rendering.bytes(b"]");
        Ok(())
    }

    fn nested_null(
        &self,
        row: usize,
        nested_nulls: NestedNulls,
        rendering: &mut Rendering,
    ) -> Result<(), Refusal> {
        match nested_nulls {
            NestedNulls::Write => {
                rendering.bytes(b"null");
                Ok(())
            }
            NestedNulls::Reject => Err(self.refusal(row, RefusalCause::Null)),
        }
    }
}

/// The elements a fixed-size list cell holds: its first `size` elements, padded with nulls.
fn fixed_elements(cell: &Cell, size: usize) -> Vec<Option<&Scalar>> {
    let mut elements = Vec::with_capacity(size);
    for index in 0..size {
        match cell.elements.get(index) {
            Some(element) => elements.push(element.get()),
            None => elements.push(None),
        }
    }
    elements
}

fn element_field(kind: ScalarKind) -> StdArc<Field> {
    let data_type = kind.array(&[]).data_type().clone();
    StdArc::new(Field::new("item", data_type, true))
}

/// A list column whose rows are the elements of each present cell.
fn list_array(kind: ScalarKind, cells: &[Option<&Cell>]) -> ArrayRef {
    let mut values = Vec::new();
    let mut lengths = Vec::with_capacity(cells.len());
    for cell in cells {
        match cell {
            Some(cell) => {
                values.extend(cell.elements.iter().map(Mostly::get));
                lengths.push(cell.elements.len());
            }
            None => lengths.push(0),
        }
    }
    let child = kind.array(&values);
    let nulls = NullBuffer::from_iter(cells.iter().map(Option::is_some));
    let list = ListArray::try_new(
        element_field(kind),
        OffsetBuffer::from_lengths(lengths),
        child,
        Some(nulls),
    )
    .assured("the offsets were built from the child's own lengths");
    StdArc::new(list)
}

fn fixed_list_array(kind: ScalarKind, size: usize, cells: &[Option<&Cell>]) -> ArrayRef {
    let mut rows = Vec::with_capacity(cells.len());
    for cell in cells {
        match cell {
            Some(cell) => rows.push(fixed_elements(cell, size)),
            None => rows.push(vec![None; size]),
        }
    }
    let mut values = Vec::with_capacity(rows.len() * size);
    for row in &rows {
        values.extend_from_slice(row);
    }
    let child = kind.array(&values);
    let nulls = NullBuffer::from_iter(cells.iter().map(Option::is_some));
    let size = i32::try_from(size).assured("a fixed size is below four");
    let list = FixedSizeListArray::try_new(element_field(kind), size, child, Some(nulls))
        .assured("the child holds exactly size values for every row");
    StdArc::new(list)
}

fn nested_list_array(kind: ScalarKind, cells: &[Option<&Cell>]) -> ArrayRef {
    let mut inner_lists = Vec::new();
    let mut lengths = Vec::with_capacity(cells.len());
    for cell in cells {
        match cell {
            Some(cell) => {
                inner_lists.extend(cell.nested.iter().map(Mostly::get));
                lengths.push(cell.nested.len());
            }
            None => lengths.push(0),
        }
    }
    let mut inner_values = Vec::new();
    let mut inner_lengths = Vec::with_capacity(inner_lists.len());
    for inner in &inner_lists {
        match inner {
            Some(inner) => {
                inner_values.extend(inner.iter().map(Mostly::get));
                inner_lengths.push(inner.len());
            }
            None => inner_lengths.push(0),
        }
    }
    let inner_child = kind.array(&inner_values);
    let inner_nulls = NullBuffer::from_iter(inner_lists.iter().map(Option::is_some));
    let inner = ListArray::try_new(
        element_field(kind),
        OffsetBuffer::from_lengths(inner_lengths),
        inner_child,
        Some(inner_nulls),
    )
    .assured("the offsets were built from the child's own lengths");
    let inner_field = StdArc::new(Field::new("item", inner.data_type().clone(), true));
    let nulls = NullBuffer::from_iter(cells.iter().map(Option::is_some));
    let outer = ListArray::try_new(
        inner_field,
        OffsetBuffer::from_lengths(lengths),
        StdArc::new(inner),
        Some(nulls),
    )
    .assured("the offsets were built from the child's own lengths");
    StdArc::new(outer)
}

impl BatchCase {
    fn rows(&self) -> usize {
        usize::from(self.rows % 5)
    }

    /// The cell of `field` in `row`: the field's generated cells, repeated.
    fn cell(&self, row: usize, field: usize) -> Option<&Cell> {
        let cells = &self.fields[field].cells;
        cells[row % cells.len()].get()
    }

    fn nested_nulls(&self) -> NestedNulls {
        if self.write_nested_nulls {
            NestedNulls::Write
        } else {
            NestedNulls::Reject
        }
    }

    fn batch(&self) -> RecordBatch {
        let mut fields = Vec::with_capacity(self.fields.len());
        let mut columns = Vec::with_capacity(self.fields.len());
        for (index, field) in self.fields.iter().enumerate() {
            let cells = (0..self.rows())
                .map(|row| self.cell(row, index))
                .collect::<Vec<_>>();
            let column = field.column(&cells);
            fields.push(Field::new(
                format!("column_{index}"),
                column.data_type().clone(),
                true,
            ));
            columns.push(column);
        }
        RecordBatch::try_new(StdArc::new(Schema::new(fields)), columns)
            .assured("every generated column has one cell per row")
    }

    /// The object one row writes, or the first value the writer refuses in it.
    fn reference_row(&self, row: usize) -> Result<Rendering, Refusal> {
        let mut rendering = Rendering::default();
        rendering.bytes(b"{");
        let mut first = true;
        for (index, field) in self.fields.iter().enumerate() {
            let value = match self.cell(row, index) {
                Some(cell) => field.reference_value(row, cell, self.nested_nulls())?,
                None => match field.nulls() {
                    FieldNulls::Omit => continue,
                    FieldNulls::Reject => return Err(field.refusal(row, RefusalCause::Null)),
                    FieldNulls::Write => {
                        let mut null = Rendering::default();
                        null.bytes(b"null");
                        null
                    }
                },
            };
            if !first {
                rendering.bytes(b",");
            }
            first = false;
            let key = serde_json::to_vec(&field.name()).assured("a string serializes");
            rendering.bytes(&key);
            rendering.bytes(b":");
            rendering.append(value);
        }
        rendering.bytes(b"}");
        Ok(rendering)
    }

    /// Checks that the writer writes or refuses every row as its reference does, and that a row
    /// past the last is out of bounds.
    fn assert_rows_match_their_references(&self) {
        let batch = self.batch();
        let specs = self.fields.iter().map(FieldCase::spec).collect::<Vec<_>>();
        let columns = JsonColumns::new(&batch, &specs, self.nested_nulls())
            .assured("every generated column type is supported");
        for row in 0..self.rows() {
            let mut written = Vec::new();
            let outcome = columns.write_row(row, &mut written);
            match (outcome, self.reference_row(row)) {
                (Ok(()), Ok(expected)) => expected.assert_matches(&written, row),
                (Err(report), Err(expected)) => {
                    assert_eq!(Refusal::reported(&report), Some(expected), "{report:?}");
                }
                (outcome, expected) => {
                    panic!("row {row} wrote {outcome:?}, expected {expected:?}")
                }
            }
        }
        let rows = self.rows();
        let Err(outside) = columns.write_row(rows, &mut Vec::new()) else {
            panic!("the row past the last of {rows} was written");
        };
        let JsonWriteError::RowOutOfBounds {
            row,
            rows: batch_rows,
        } = outside.current_context()
        else {
            panic!("the row past the last failed with {outside:?}");
        };
        assert_eq!(*row, rows);
        assert_eq!(*batch_rows, rows);
    }
}

#[test]
fn bolero_rows_match_an_independent_json_rendering_of_their_values() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(8192)
        .with_type::<BatchCase>()
        .for_each(BatchCase::assert_rows_match_their_references);
}

/// What a form makes of a duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DurationOutcome {
    Text,
    Whole,
    Float,
    NotWhole,
    NoExactFloat,
}

impl DurationOutcome {
    const ALL: [Self; 5] = [
        Self::Text,
        Self::Whole,
        Self::Float,
        Self::NotWhole,
        Self::NoExactFloat,
    ];

    /// The outcome of the reference.
    fn of(reference: &Result<DurationReference, WriteRefusal>) -> Self {
        match reference {
            Ok(DurationReference::Text(_)) => Self::Text,
            Ok(DurationReference::Whole(_)) => Self::Whole,
            Ok(DurationReference::Float(_)) => Self::Float,
            Err(WriteRefusal::NotWhole { .. }) => Self::NotWhole,
            Err(WriteRefusal::NoExactFloat { .. }) => Self::NoExactFloat,
        }
    }
}

/// Values that reach every way a duration is drawn, with counts at zero, on either side of it and at
/// both ends of theirs.
fn swept_scalars() -> Vec<Scalar> {
    let mut scalars = Vec::new();
    for draw in 0..Scalar::DURATION_DRAWS {
        for (offset, unit) in [(0_i8, 0_u8), (1, 1), (-1, 2), (100, 3), (-128, 0)] {
            for count in [0_i32, 1, -1, 1_500, i32::MIN, i32::MAX] {
                let [first, second, third, fourth] = count.to_le_bytes();
                let offset = offset.cast_unsigned();
                let raw = [draw, offset, unit, 0, first, second, third, fourth];
                scalars.push(Scalar {
                    raw: u64::from_le_bytes(raw),
                    text: Vec::new(),
                });
            }
        }
    }
    scalars
}

impl Cell {
    /// A cell that holds `scalar` alone, and on both sides of a null in each of its lists.
    fn holding(scalar: &Scalar) -> Self {
        let elements = vec![
            Mostly(Some(scalar.clone())),
            Mostly(None),
            Mostly(Some(scalar.clone())),
        ];
        Self {
            scalar: scalar.clone(),
            elements: elements.clone(),
            nested: vec![Mostly(Some(elements)), Mostly(None)],
        }
    }
}

impl FieldCase {
    /// A column of `kind` whose rows hold `scalars` and then a null, sliced past a row that holds
    /// the last of them.
    fn holding(name: u8, kind: ColumnKind, scalars: &[Scalar]) -> Self {
        let mut cells = Vec::with_capacity(scalars.len() + 1);
        for scalar in scalars {
            cells.push(Mostly(Some(Cell::holding(scalar))));
        }
        let before = cells.last().cloned();
        cells.push(Mostly(None));
        Self {
            name: vec![name],
            kind,
            nulls: 2,
            widened: false,
            octets: false,
            before: before.into_iter().collect(),
            cells,
        }
    }
}

/// Every form of a duration column, alone and in every list, sliced and between other columns,
/// writes or refuses durations of every draw as its reference does. The rows of each column shape
/// reach every outcome between them, so none passes by holding nothing a form writes or refuses.
#[test]
fn durations_of_every_form_match_their_references_in_every_column_shape() {
    let shapes: [fn(ScalarKind) -> ColumnKind; 4] = [
        ColumnKind::Scalar,
        ColumnKind::List,
        |kind| ColumnKind::FixedList { kind, size: 3 },
        ColumnKind::NestedList,
    ];
    let scalars = swept_scalars();
    for shape in shapes {
        let mut reached = BTreeSet::new();
        for form in FormCase::all() {
            for rows in scalars.chunks(3) {
                let case = BatchCase {
                    rows: u8::try_from(rows.len() + 1).assured("three values and a null"),
                    write_nested_nulls: true,
                    fields: vec![
                        FieldCase::holding(0, ColumnKind::Scalar(ScalarKind::Text), rows),
                        FieldCase::holding(1, shape(ScalarKind::Duration(form)), rows),
                        FieldCase::holding(2, ColumnKind::Scalar(ScalarKind::I64), rows),
                    ],
                };
                case.assert_rows_match_their_references();
                for scalar in rows {
                    let reference = form.reference(scalar.nanoseconds(form));
                    reached.insert(DurationOutcome::of(&reference));
                }
            }
        }
        assert_eq!(reached, BTreeSet::from(DurationOutcome::ALL));
    }
}
