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
}

/// A separate reading of the Temporal ISO 8601 duration grammar: a sign, `P`, date units, then `T`
/// and time units with a fraction of up to nine digits on the last one, units in descending order,
/// every number at most six digits long so that no unit reaches a limit of jiff's own.
fn reference_read_iso8601(text: &str) -> Option<Result<i64, Iso8601Refusal>> {
    let bytes = text.as_bytes();
    let mut position = 0;
    let negative = match bytes.first() {
        Some(b'-') => {
            position += 1;
            true
        }
        Some(b'+') => {
            position += 1;
            false
        }
        _ => false,
    };
    if !matches!(bytes.get(position), Some(b'P' | b'p')) {
        return Some(Err(Iso8601Refusal::Unreadable));
    }
    position += 1;
    let mut units: Vec<(ReferenceUnit, i128)> = Vec::new();
    let mut in_time = false;
    let mut fraction: Option<(ReferenceUnit, i128)> = None;
    loop {
        if !in_time && matches!(bytes.get(position), Some(b'T' | b't')) {
            in_time = true;
            position += 1;
            if !matches!(bytes.get(position), Some(digit) if digit.is_ascii_digit()) {
                return Some(Err(Iso8601Refusal::Unreadable));
            }
            continue;
        }
        let start = position;
        while matches!(bytes.get(position), Some(digit) if digit.is_ascii_digit()) {
            position += 1;
        }
        if position == start {
            break;
        }
        if position - start > 6 {
            return None;
        }
        let value: i128 = text[start..position].parse().expect("ASCII digits parse");
        let mut fraction_value = None;
        if in_time && matches!(bytes.get(position), Some(b'.' | b',')) {
            position += 1;
            let fraction_start = position;
            while position - fraction_start < 9
                && matches!(bytes.get(position), Some(digit) if digit.is_ascii_digit())
            {
                position += 1;
            }
            if position == fraction_start {
                return Some(Err(Iso8601Refusal::Unreadable));
            }
            let digits = format!("{:0<9}", &text[fraction_start..position]);
            fraction_value = Some(digits.parse::<i128>().expect("ASCII digits parse"));
        }
        let unit = match (in_time, bytes.get(position)) {
            (false, Some(b'Y' | b'y')) => ReferenceUnit::Year,
            (false, Some(b'M' | b'm')) => ReferenceUnit::Month,
            (false, Some(b'W' | b'w')) => ReferenceUnit::Week,
            (false, Some(b'D' | b'd')) => ReferenceUnit::Day,
            (true, Some(b'H' | b'h')) => ReferenceUnit::Hour,
            (true, Some(b'M' | b'm')) => ReferenceUnit::Minute,
            (true, Some(b'S' | b's')) => ReferenceUnit::Second,
            _ => return Some(Err(Iso8601Refusal::Unreadable)),
        };
        position += 1;
        if let Some((previous, _)) = units.last()
            && *previous <= unit
        {
            return Some(Err(Iso8601Refusal::Unreadable));
        }
        units.push((unit, value));
        if let Some(fraction_value) = fraction_value {
            fraction = Some((unit, fraction_value));
            break;
        }
    }
    if position != bytes.len() || units.is_empty() {
        return Some(Err(Iso8601Refusal::Unreadable));
    }
    for (unit, value) in &units {
        let calendar = match unit {
            ReferenceUnit::Year => Some(CalendarUnit::Years),
            ReferenceUnit::Month => Some(CalendarUnit::Months),
            ReferenceUnit::Week => Some(CalendarUnit::Weeks),
            _ => None,
        };
        if let Some(calendar) = calendar
            && *value != 0
        {
            return Some(Err(Iso8601Refusal::CalendarUnit { unit: calendar }));
        }
    }
    let mut total: i128 = 0;
    for (unit, value) in &units {
        if let Some(per_unit) = unit.nanoseconds() {
            total += value * per_unit;
        }
    }
    if let Some((unit, digits)) = fraction {
        let per_unit = unit.nanoseconds().expect("a fraction is on a time unit");
        total += digits * per_unit / 1_000_000_000;
    }
    if negative {
        total = -total;
    }
    Some(i64::try_from(total).map_err(|_| Iso8601Refusal::OutOfRange))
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
