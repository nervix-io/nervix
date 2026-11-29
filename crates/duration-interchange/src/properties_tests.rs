//! Generated properties of every conversion, each compared with an independent reference.
//!
//! Layer: test harness.
//!
//! - **Owns.** The references the conversions are held to: the standard library's correctly
//!   rounded decimal parsing for the float nearest to a count, its exact decimal printing of a
//!   float for the whole number nearest to one, 128-bit integer rounding for whole counts, a
//!   separate reading of the ISO 8601 duration grammar for duration text, and the canonical text
//!   built from a duration's parts.
//! - **Depends on.** The public conversions of this crate and the standard library.
//! - **Must not know.** Anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::fmt::Write as _;

use bolero::TypeGenerator;

use crate::{
    CalendarUnit, Iso8601, Iso8601Refusal, Number, ReadRefusal, Rounding, Unit, UnitCount,
    WriteRefusal, read_iso8601,
};

/// Decimal places between nanoseconds and each unit, finest unit first.
fn decimal_places(unit: Unit) -> usize {
    match unit {
        Unit::Nanoseconds => 0,
        Unit::Microseconds => 3,
        Unit::Milliseconds => 6,
        Unit::Seconds => 9,
    }
}

fn unit_of(index: u8) -> Unit {
    Unit::ALL[usize::from(index) % Unit::ALL.len()]
}

fn rounding_of(index: u8) -> Option<Rounding> {
    match index % 4 {
        0 => None,
        choice => Some(Rounding::ALL[usize::from(choice - 1)]),
    }
}

/// A duration drawn near the values that matter: whole numbers of a unit, a few nanoseconds
/// either side of one, the edges of the range, and any 64 bits.
#[derive(Debug, Clone, Copy, TypeGenerator)]
struct DurationCase {
    shape: u8,
    whole: i32,
    offset: i16,
    unit: u8,
    raw: i64,
}

impl DurationCase {
    fn nanoseconds(self) -> i64 {
        let unit = unit_of(self.unit);
        let per_unit = i64::try_from(unit.nanoseconds()).expect("a unit fits an i64");
        match self.shape % 4 {
            0 => self.raw,
            1 => i64::from(self.whole)
                .checked_mul(per_unit)
                .and_then(|whole| whole.checked_add(i64::from(self.offset)))
                .unwrap_or(self.raw),
            2 => i64::MAX - i64::from(self.offset.unsigned_abs()),
            _ => i64::MIN + i64::from(self.offset.unsigned_abs()),
        }
    }
}

/// The float nearest to `whole ÷ 10^places`, by the standard library's correctly rounded parsing.
fn reference_nearest(whole: i128, places: usize) -> f64 {
    format!("{whole}e-{places}")
        .parse::<f64>()
        .expect("a decimal in scientific notation parses")
}

/// The whole number nearest to `value × 10^places`, a tie going to the even one, read from the
/// exact decimal expansion the standard library prints at 1100 fraction digits, which holds every
/// binary64 float exactly. `None` stands for a whole number of more than 30 digits.
fn reference_nearest_whole(value: f64, places: usize) -> Option<i128> {
    let text = format!("{:.1100}", value.abs());
    let (integer, fraction) = text
        .split_once('.')
        .expect("a fixed precision prints a point");
    let mut digits = integer.to_string();
    digits.push_str(&fraction[..places]);
    let rest = &fraction[places..];
    let digits = digits.trim_start_matches('0');
    if digits.len() > 30 {
        return None;
    }
    let mut whole: i128 = if digits.is_empty() {
        0
    } else {
        digits.parse().expect("decimal digits parse")
    };
    let first = rest.as_bytes()[0];
    let beyond = rest[1..].bytes().any(|digit| digit != b'0');
    if first > b'5' || (first == b'5' && (beyond || whole % 2 == 1)) {
        whole += 1;
    }
    if value.is_sign_negative() {
        whole = -whole;
    }
    Some(whole)
}

/// What reading `value` as a float count of `unit` gives, by the references.
fn reference_read_float(value: f64, unit: Unit) -> Result<i64, ReadRefusal> {
    if !value.is_finite() {
        return Err(ReadRefusal::NotFinite { unit });
    }
    let places = decimal_places(unit);
    let Some(whole) = reference_nearest_whole(value, places) else {
        return Err(ReadRefusal::OutOfRange { unit });
    };
    let Ok(nanoseconds) = i64::try_from(whole) else {
        return Err(ReadRefusal::OutOfRange { unit });
    };
    if reference_nearest(whole, places) == value {
        Ok(nanoseconds)
    } else {
        Err(ReadRefusal::NotWholeNanoseconds { unit })
    }
}

/// The whole number of `unit` a duration rounds to in 128-bit arithmetic, or `None` when it is not
/// whole and no rounding is named.
fn reference_whole(nanoseconds: i64, unit: Unit, rounding: Option<Rounding>) -> Option<i128> {
    let value = i128::from(nanoseconds);
    let per_unit = i128::from(unit.nanoseconds());
    let floor = value.div_euclid(per_unit);
    let exact = value.rem_euclid(per_unit) == 0;
    match rounding {
        _ if exact => Some(floor),
        None => None,
        Some(Rounding::Floor) => Some(floor),
        Some(Rounding::Ceiling) => Some(floor + 1),
        Some(Rounding::HalfAwayFromZero) => {
            let magnitude = (value.abs() * 2 + per_unit) / (per_unit * 2);
            Some(if value < 0 { -magnitude } else { magnitude })
        }
    }
}

#[test]
fn bolero_counts_read_back_as_the_nanoseconds_they_were_written_from() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<(DurationCase, u8)>()
        .for_each(|(case, rounding)| {
            let nanoseconds = case.nanoseconds();
            let unit = unit_of(case.unit);
            let rounding = rounding_of(*rounding);
            let rule = UnitCount { unit, rounding };
            let places = decimal_places(unit);
            let per_unit = i128::from(unit.nanoseconds());

            let whole = rule.write_whole(nanoseconds);
            let expected_whole = reference_whole(nanoseconds, unit, rounding);
            match (&whole, expected_whole) {
                (Ok(whole), Some(expected)) => {
                    assert_eq!(i128::from(*whole), expected, "{nanoseconds} {rule:?}");
                    let read = unit.read_whole(i128::from(*whole));
                    match i64::try_from(expected * per_unit) {
                        Ok(back) => assert_eq!(read.ok(), Some(back)),
                        Err(_) => assert_eq!(
                            read.expect_err("outside the range").current_context(),
                            &ReadRefusal::OutOfRange { unit }
                        ),
                    }
                    if rounding.is_none() {
                        assert_eq!(read_whole_back(unit, *whole), Some(nanoseconds));
                    }
                }
                (Err(refusal), None) => {
                    assert_eq!(refusal.current_context(), &WriteRefusal::NotWhole { unit });
                }
                (written, expected) => panic!("{nanoseconds} {rule:?}: {written:?} {expected:?}"),
            }

            let float = rule.write_float(nanoseconds);
            let expected_float = match expected_whole {
                Some(expected) if rounding.is_some() => {
                    let candidate = reference_nearest(expected, 0);
                    (reference_nearest_whole(candidate, 0) == Some(expected)).then_some(candidate)
                }
                _ if rounding.is_some() => None,
                _ => {
                    let candidate = reference_nearest(i128::from(nanoseconds), places);
                    (reference_read_float(candidate, unit) == Ok(nanoseconds)).then_some(candidate)
                }
            };
            match (&float, expected_float) {
                (Ok(float), Some(expected)) => {
                    assert_eq!(
                        float.to_bits(),
                        expected.to_bits(),
                        "{nanoseconds} {rule:?}"
                    );
                    if rounding.is_none() {
                        assert_eq!(unit.read_float(*float).ok(), Some(nanoseconds));
                    }
                }
                (Err(refusal), None) => assert_eq!(
                    refusal.current_context(),
                    &WriteRefusal::NoExactFloat { unit },
                    "{nanoseconds} {rule:?}"
                ),
                (written, expected) => panic!("{nanoseconds} {rule:?}: {written:?} {expected:?}"),
            }

            let fitting = rule.write_fitting(nanoseconds);
            match (whole, float, fitting) {
                (Ok(whole), _, Ok(Number::Whole(fitting))) => assert_eq!(whole, fitting),
                (Err(_), Ok(float), Ok(Number::Fraction(fitting))) => {
                    assert_eq!(float.to_bits(), fitting.to_bits());
                }
                (Err(_), Err(_), Err(refusal)) => assert_eq!(
                    refusal.current_context(),
                    &WriteRefusal::NoExactFloat { unit }
                ),
                (whole, float, fitting) => {
                    panic!("{nanoseconds} {rule:?}: {whole:?} {float:?} {fitting:?}")
                }
            }
        });
}

fn read_whole_back(unit: Unit, whole: i64) -> Option<i64> {
    unit.read_whole(i128::from(whole)).ok()
}

/// A whole count as wide as any wire integer: anywhere in 128 bits, within the range a unit's
/// counts read in, or a step or two beyond either edge of that range.
#[derive(Debug, Clone, Copy, TypeGenerator)]
struct WholeCase {
    shape: u8,
    wide: i128,
    narrow: i64,
    step: i8,
    unit: u8,
}

impl WholeCase {
    fn count(self, unit: Unit) -> i128 {
        let per_unit = i128::from(unit.nanoseconds());
        let step = i128::from(self.step % 3);
        match self.shape % 4 {
            0 => self.wide,
            1 => i128::from(self.narrow) / per_unit,
            2 => i128::from(i64::MAX) / per_unit + step,
            _ => i128::from(i64::MIN) / per_unit + step,
        }
    }
}

#[test]
fn bolero_whole_counts_read_as_their_nanoseconds_or_are_refused() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(48)
        .with_type::<WholeCase>()
        .for_each(|case| {
            let unit = unit_of(case.unit);
            let count = case.count(unit);
            let expected = count
                .checked_mul(i128::from(unit.nanoseconds()))
                .and_then(|nanoseconds| i64::try_from(nanoseconds).ok());
            match (unit.read_whole(count), expected) {
                (Ok(read), Some(expected)) => assert_eq!(read, expected, "{count} {unit}"),
                (Err(refusal), None) => assert_eq!(
                    refusal.current_context(),
                    &ReadRefusal::OutOfRange { unit },
                    "{count} {unit}"
                ),
                (read, expected) => panic!("{count} {unit}: {read:?} {expected:?}"),
            }
        });
}

/// A float drawn as any 64 bits or as a short decimal near the counts a payload holds.
#[derive(Debug, Clone, Copy, TypeGenerator)]
struct FloatCase {
    shape: u8,
    bits: u64,
    mantissa: i32,
    exponent: i8,
    unit: u8,
}

impl FloatCase {
    fn value(self) -> f64 {
        if self.shape.is_multiple_of(2) {
            f64::from_bits(self.bits)
        } else {
            format!("{}e{}", self.mantissa, self.exponent % 24)
                .parse::<f64>()
                .expect("a decimal in scientific notation parses")
        }
    }
}

#[test]
fn bolero_floats_read_as_the_whole_nanoseconds_nearest_to_them_or_are_refused() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(32)
        .with_type::<FloatCase>()
        .for_each(|case| {
            let value = case.value();
            let unit = unit_of(case.unit);
            let read = unit.read_float(value);
            match (read, reference_read_float(value, unit)) {
                (Ok(read), Ok(expected)) => assert_eq!(read, expected, "{value:e} {unit}"),
                (Err(refusal), Err(expected)) => {
                    assert_eq!(*refusal.current_context(), expected, "{value:e} {unit}");
                }
                (read, expected) => panic!("{value:e} {unit}: {read:?} {expected:?}"),
            }
        });
}

/// The canonical text of a duration, built from its parts as the crate documents it: hours as
/// the largest unit, only the units it has, and only the fraction digits it needs.
fn reference_canonical(nanoseconds: i64) -> String {
    let magnitude = nanoseconds.unsigned_abs();
    let hours = magnitude / 3_600_000_000_000;
    let minutes = magnitude / 60_000_000_000 % 60;
    let seconds = magnitude / 1_000_000_000 % 60;
    let fraction = magnitude % 1_000_000_000;
    let mut text = String::new();
    if nanoseconds < 0 {
        text.push('-');
    }
    text.push_str("PT");
    if hours > 0 {
        write!(text, "{hours}H").expect("writing to a String cannot fail");
    }
    if minutes > 0 {
        write!(text, "{minutes}M").expect("writing to a String cannot fail");
    }
    if seconds > 0 || fraction > 0 || magnitude == 0 {
        write!(text, "{seconds}").expect("writing to a String cannot fail");
        if fraction > 0 {
            let digits = format!("{fraction:09}");
            text.push('.');
            text.push_str(digits.trim_end_matches('0'));
        }
        text.push('S');
    }
    text
}

#[test]
fn bolero_iso8601_text_reads_back_as_the_duration_it_was_written_from() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<DurationCase>()
        .for_each(|case| {
            let nanoseconds = case.nanoseconds();
            let text = Iso8601(nanoseconds).to_string();
            assert_eq!(text, reference_canonical(nanoseconds));
            assert_eq!(read_iso8601(&text).ok(), Some(nanoseconds), "{text}");
        });
}

/// One symbol of generated duration text, from the alphabet the grammar reads and a few it does
/// not.
#[derive(Debug, Clone, Copy, TypeGenerator)]
enum Symbol {
    Digit(u8),
    Designator(u8),
    Point,
    Comma,
    Minus,
    Plus,
    Space,
    Other(u8),
}

impl Symbol {
    fn push_onto(self, text: &mut String) {
        const DESIGNATORS: &[u8; 18] = b"PTYMWDHSptymwdhsPT";
        const OTHERS: &[u8; 6] = b"x:Z/_e";
        match self {
            Self::Digit(digit) => text.push(char::from(b'0' + digit % 10)),
            Self::Designator(index) => {
                text.push(char::from(
                    DESIGNATORS[usize::from(index) % DESIGNATORS.len()],
                ));
            }
            Self::Point => text.push('.'),
            Self::Comma => text.push(','),
            Self::Minus => text.push('-'),
            Self::Plus => text.push('+'),
            Self::Space => text.push(' '),
            Self::Other(index) => text.push(char::from(OTHERS[usize::from(index) % OTHERS.len()])),
        }
    }
}

/// What the grammar's units are, largest first, as the reference reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ReferenceUnit {
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Year,
}

impl ReferenceUnit {
    fn nanoseconds(self) -> Option<i128> {
        match self {
            Self::Second => Some(1_000_000_000),
            Self::Minute => Some(60_000_000_000),
            Self::Hour => Some(3_600_000_000_000),
            Self::Day => Some(86_400_000_000_000),
            Self::Week | Self::Month | Self::Year => None,
        }
    }

    /// The calendar unit a duration in this unit is refused for, if it is one.
    fn calendar(self) -> Option<CalendarUnit> {
        match self {
            Self::Year => Some(CalendarUnit::Years),
            Self::Month => Some(CalendarUnit::Months),
            Self::Week => Some(CalendarUnit::Weeks),
            Self::Second | Self::Minute | Self::Hour | Self::Day => None,
        }
    }

    /// The unit `designator` names, in either case, before `T` or after it.
    fn designated(in_time: bool, designator: u8) -> Option<Self> {
        match (in_time, designator.to_ascii_uppercase()) {
            (false, b'Y') => Some(Self::Year),
            (false, b'M') => Some(Self::Month),
            (false, b'W') => Some(Self::Week),
            (false, b'D') => Some(Self::Day),
            (true, b'H') => Some(Self::Hour),
            (true, b'M') => Some(Self::Minute),
            (true, b'S') => Some(Self::Second),
            _ => None,
        }
    }
}

/// Why the reference read no duration from a text.
#[derive(Debug, Clone, Copy)]
enum ReferenceStop {
    /// The text is refused, for the reason jiff's reading must give too.
    Refused(Iso8601Refusal),
    /// A number longer than six digits, outside the domain the reference reads.
    Outside,
}

const UNREADABLE: ReferenceStop = ReferenceStop::Refused(Iso8601Refusal::Unreadable);

/// One unit the reference read: its count, and the fraction digits scaled to nine that only the
/// last unit, a time unit, carries.
struct ReferenceComponent {
    unit: ReferenceUnit,
    value: i128,
    fraction: Option<i128>,
}

/// What the reference read from a whole text: its sign and its units, largest first.
struct ReferenceDuration {
    negative: bool,
    components: Vec<ReferenceComponent>,
}

impl ReferenceDuration {
    /// The nanoseconds the units add up to, refusing a nonzero calendar unit and a total outside
    /// the 64-bit range.
    fn nanoseconds(&self) -> Result<i64, Iso8601Refusal> {
        for component in &self.components {
            if let Some(unit) = component.unit.calendar()
                && component.value != 0
            {
                return Err(Iso8601Refusal::CalendarUnit { unit });
            }
        }
        let mut total: i128 = 0;
        for component in &self.components {
            let Some(per_unit) = component.unit.nanoseconds() else {
                continue;
            };
            total += component.value * per_unit;
            if let Some(digits) = component.fraction {
                total += digits * per_unit / 1_000_000_000;
            }
        }
        if self.negative {
            total = -total;
        }
        i64::try_from(total).map_err(|_| Iso8601Refusal::OutOfRange)
    }
}

/// The reference's position in the text it reads.
struct ReferenceCursor<'a> {
    text: &'a str,
    position: usize,
}

impl<'a> ReferenceCursor<'a> {
    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.position).copied()
    }

    fn at_digit(&self) -> bool {
        match self.peek() {
            Some(byte) => byte.is_ascii_digit(),
            None => false,
        }
    }

    /// Takes a leading sign, returning whether the duration is negative.
    fn sign(&mut self) -> bool {
        match self.peek() {
            Some(b'-') => {
                self.position += 1;
                true
            }
            Some(b'+') => {
                self.position += 1;
                false
            }
            _ => false,
        }
    }

    /// Takes `designator` in either case.
    fn take_designator(&mut self, designator: u8) -> bool {
        let Some(byte) = self.peek() else {
            return false;
        };
        if !byte.eq_ignore_ascii_case(&designator) {
            return false;
        }
        self.position += 1;
        true
    }

    /// Takes a decimal point or comma.
    fn take_separator(&mut self) -> bool {
        if !matches!(self.peek(), Some(b'.' | b',')) {
            return false;
        }
        self.position += 1;
        true
    }

    /// Takes the ASCII digits at the cursor, at most `limit` of them.
    fn digits(&mut self, limit: usize) -> &'a str {
        let start = self.position;
        while self.position - start < limit && self.at_digit() {
            self.position += 1;
        }
        &self.text[start..self.position]
    }

    /// Takes the next unit with its count and fraction, or nothing when no digits follow.
    fn component(&mut self, in_time: bool) -> Result<Option<ReferenceComponent>, ReferenceStop> {
        let digits = self.digits(usize::MAX);
        if digits.is_empty() {
            return Ok(None);
        }
        if digits.len() > 6 {
            return Err(ReferenceStop::Outside);
        }
        let value: i128 = digits.parse().expect("ASCII digits parse");
        let mut fraction = None;
        if in_time && self.take_separator() {
            let fraction_digits = self.digits(9);
            if fraction_digits.is_empty() {
                return Err(UNREADABLE);
            }
            let scaled = format!("{fraction_digits:0<9}");
            fraction = Some(scaled.parse::<i128>().expect("ASCII digits parse"));
        }
        let Some(designator) = self.peek() else {
            return Err(UNREADABLE);
        };
        let Some(unit) = ReferenceUnit::designated(in_time, designator) else {
            return Err(UNREADABLE);
        };
        self.position += 1;
        Ok(Some(ReferenceComponent {
            unit,
            value,
            fraction,
        }))
    }

    /// Reads the whole text: a sign, `P`, date units, then `T` and time units, each unit smaller
    /// than the one before, and nothing after a unit with a fraction.
    fn duration(mut self) -> Result<ReferenceDuration, ReferenceStop> {
        let negative = self.sign();
        if !self.take_designator(b'P') {
            return Err(UNREADABLE);
        }
        let mut components: Vec<ReferenceComponent> = Vec::new();
        let mut in_time = false;
        loop {
            if !in_time && self.take_designator(b'T') {
                in_time = true;
                if !self.at_digit() {
                    return Err(UNREADABLE);
                }
                continue;
            }
            let Some(component) = self.component(in_time)? else {
                break;
            };
            if let Some(previous) = components.last()
                && previous.unit <= component.unit
            {
                return Err(UNREADABLE);
            }
            let has_fraction = component.fraction.is_some();
            components.push(component);
            if has_fraction {
                break;
            }
        }
        if self.position != self.text.len() || components.is_empty() {
            return Err(UNREADABLE);
        }
        Ok(ReferenceDuration {
            negative,
            components,
        })
    }
}

/// A separate reading of the Temporal ISO 8601 duration grammar: a sign, `P`, date units, then `T`
/// and time units with a fraction of up to nine digits on the last one, units in descending order,
/// every number at most six digits long so that no unit reaches a limit of jiff's own.
fn reference_read_iso8601(text: &str) -> Option<Result<i64, Iso8601Refusal>> {
    let cursor = ReferenceCursor { text, position: 0 };
    match cursor.duration() {
        Ok(duration) => Some(duration.nanoseconds()),
        Err(ReferenceStop::Refused(refusal)) => Some(Err(refusal)),
        Err(ReferenceStop::Outside) => None,
    }
}

#[test]
fn bolero_iso8601_text_is_read_exactly_or_refused() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<Vec<Symbol>>()
        .for_each(|symbols| {
            let mut text = String::new();
            for symbol in symbols {
                symbol.push_onto(&mut text);
            }
            let Some(expected) = reference_read_iso8601(&text) else {
                return;
            };
            let read = read_iso8601(&text).map_err(|report| *report.current_context());
            assert_eq!(read, expected, "{text:?}");
        });
}
