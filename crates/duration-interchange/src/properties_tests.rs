//! Generated properties of every conversion, each compared with an independent reference.
//!
//! Layer: test harness.
//!
//! - **Owns.** The references the conversions are held to: the standard library's correctly
//!   rounded decimal parsing for the float nearest to a count, its exact decimal printing of a
//!   float for the whole number nearest to one, 128-bit integer rounding for whole counts, a
//!   separate reading of the ISO 8601 duration grammar for duration text, and the canonical text
//!   built from a duration's parts; and the duration text drawn from the grammar's own parts, so
//!   that both readings meet text they read as often as text they refuse.
//! - **Depends on.** The public conversions of this crate and the standard library.
//! - **Must not know.** Anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, fmt::Write as _};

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
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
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
    /// Every unit, largest first.
    const ALL: [Self; 7] = [
        Self::Year,
        Self::Month,
        Self::Week,
        Self::Day,
        Self::Hour,
        Self::Minute,
        Self::Second,
    ];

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

    /// The largest count of the unit a span of jiff holds, as jiff documents it. jiff refuses text
    /// with a larger one, or spreads it over smaller units past the 64-bit nanosecond range.
    fn limit(self) -> u64 {
        match self {
            Self::Year => 19_998,
            Self::Month => 239_976,
            Self::Week => 1_043_497,
            Self::Day => 7_304_484,
            Self::Hour => 175_307_616,
            Self::Minute => 10_518_456_960,
            Self::Second => 631_107_417_600,
        }
    }

    /// The largest count of the unit alone that 64 bits of nanoseconds hold; a calendar unit, which
    /// they hold no count of, has its edge at one.
    fn edge(self) -> u64 {
        match self.nanoseconds() {
            Some(per_unit) => u64::try_from(i128::from(i64::MAX) / per_unit)
                .expect("the range holds a positive count of every fixed unit"),
            None => 1,
        }
    }

    fn designator(self) -> char {
        match self {
            Self::Year => 'Y',
            Self::Month | Self::Minute => 'M',
            Self::Week => 'W',
            Self::Day => 'D',
            Self::Hour => 'H',
            Self::Second => 'S',
        }
    }

    /// Whether text writes the unit after `T`.
    fn in_time(self) -> bool {
        self < Self::Day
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
    /// A count is past what jiff holds for its unit. Whatever else the text holds, jiff refuses it.
    PastLimit,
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
        let value = match digits.parse::<u64>() {
            Ok(value) if value <= unit.limit() => i128::from(value),
            Ok(_) | Err(_) => return Err(ReferenceStop::PastLimit),
        };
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
/// and time units with a fraction of up to nine digits on the last one, units in descending order.
fn reference_read_iso8601(text: &str) -> Result<i64, ReferenceStop> {
    let cursor = ReferenceCursor { text, position: 0 };
    let duration = cursor.duration()?;
    duration.nanoseconds().map_err(ReferenceStop::Refused)
}

/// What both readings made of a text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum TextOutcome {
    Read,
    CalendarUnit,
    OutOfRange,
    PastLimit,
    Unreadable,
}

impl TextOutcome {
    const ALL: [Self; 5] = [
        Self::Read,
        Self::CalendarUnit,
        Self::OutOfRange,
        Self::PastLimit,
        Self::Unreadable,
    ];
}

/// Holds the reading of `text` to the reference's, and names what both made of it.
fn assert_reads_as_the_reference(text: &str) -> TextOutcome {
    let read = read_iso8601(text).map_err(|report| *report.current_context());
    match reference_read_iso8601(text) {
        Ok(nanoseconds) => {
            assert_eq!(read, Ok(nanoseconds), "{text:?}");
            TextOutcome::Read
        }
        Err(ReferenceStop::Refused(refusal)) => {
            assert_eq!(read, Err(refusal), "{text:?}");
            match refusal {
                Iso8601Refusal::CalendarUnit { .. } => TextOutcome::CalendarUnit,
                Iso8601Refusal::OutOfRange => TextOutcome::OutOfRange,
                Iso8601Refusal::Unreadable => TextOutcome::Unreadable,
            }
        }
        Err(ReferenceStop::PastLimit) => {
            assert!(read.is_err(), "{text:?} read as {read:?}");
            TextOutcome::PastLimit
        }
    }
}

/// The symbols an edit writes: the alphabet the grammar reads and some symbols it does not, three
/// of them longer than a byte.
const SYMBOLS: [char; 40] = [
    'P', 'T', 'Y', 'M', 'W', 'D', 'H', 'S', 'p', 't', 'y', 'm', 'w', 'd', 'h', 's', '0', '1', '2',
    '3', '4', '5', '6', '7', '8', '9', '.', ',', '-', '+', ' ', 'x', ':', 'Z', '/', '_', 'e',
    '\u{b5}', '\u{2212}', '\u{663}',
];

fn symbol_of(index: u8) -> char {
    SYMBOLS[usize::from(index) % SYMBOLS.len()]
}

/// One unit's count in drawn text.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct CountCase {
    shape: u8,
    value: u64,
    zeros: u8,
}

impl CountCase {
    /// Every shape of count `digits` draws.
    const SHAPES: u8 = 8;

    /// None of the unit, a few, any count up to the most 64 bits of nanoseconds hold of the unit
    /// alone, one either side of that, any count jiff holds, or one past it, with up to two
    /// zeros before it.
    fn digits(self, unit: ReferenceUnit) -> String {
        let edge = unit.edge();
        let limit = unit.limit();
        let count = match self.shape % Self::SHAPES {
            0 => 0,
            1..=3 => self.value % 100,
            4 => self.value % (edge + 1),
            5 => edge - 1 + self.value % 4,
            6 => self.value % (limit + 1),
            _ => limit + 1 + self.value % 1_000,
        };
        let zeros = "0".repeat(usize::from(self.zeros % 3));
        format!("{zeros}{count}")
    }
}

/// The fraction of drawn text: up to nine digits, or a tenth the grammar does not read.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct FractionCase {
    digits: u32,
    length: u8,
    comma: u8,
}

impl FractionCase {
    fn separator(self) -> char {
        if self.comma.is_multiple_of(2) {
            '.'
        } else {
            ','
        }
    }

    /// The digits of a drawn fraction, none of them when the text has no fraction.
    fn drawn(self) -> String {
        let digits = format!("{:09}0", self.digits % 1_000_000_000);
        digits[..usize::from(self.length) % 11].to_string()
    }

    /// The digits of `nanoseconds`, all it needs and as many of its trailing zeros as drawn.
    fn spelled(self, nanoseconds: u128) -> String {
        let digits = format!("{nanoseconds:09}");
        let needed = digits.trim_end_matches('0').len();
        let length = needed.max(usize::from(self.length) % 10);
        digits[..length].to_string()
    }
}

/// One edit of drawn text: a symbol written before another, taken out, or written over one.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct EditCase {
    kind: u8,
    at: u8,
    symbol: u8,
}

impl EditCase {
    fn apply(self, symbols: &mut Vec<char>) {
        let at = usize::from(self.at) % (symbols.len() + 1);
        let symbol = symbol_of(self.symbol);
        match (self.kind % 3, symbols.get_mut(at)) {
            (1, Some(_)) => {
                symbols.remove(at);
            }
            (2, Some(written)) => *written = symbol,
            (_, _) => symbols.insert(at, symbol),
        }
    }
}

/// One unit of drawn text, as the text writes it.
struct DrawnPart {
    unit: ReferenceUnit,
    count: String,
    fraction: String,
}

/// Duration text drawn from the grammar's own parts, so that it is text both readings read, text
/// each refuses for every reason there is, and, once edited, most often text neither reads.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct TextCase {
    /// How the text is drawn: spelled from a duration, count by count or symbol by symbol.
    shape: u8,
    /// The units the text writes: a bit for each, seconds lowest, and the highest one asks for the
    /// calendar units among them.
    units: u8,
    sign: u8,
    /// The designators in lower case, a bit for each in the order the text writes them.
    lower: u16,
    /// The duration a spelled text names, `beyond` nanoseconds further from zero.
    duration: DurationCase,
    beyond: u8,
    /// Each unit's count, largest unit first.
    counts: [CountCase; 7],
    fraction: FractionCase,
    edits: u8,
    edit: [EditCase; 3],
    /// So few that no count among them has more digits than the 21 jiff reads, zeros included.
    symbols: [u8; 20],
}

impl TextCase {
    const SPELLED: u8 = 0;
    const COUNTED: u8 = 3;

    fn text(&self) -> String {
        let text = match self.shape % 8 {
            Self::SPELLED..Self::COUNTED => self.spelled(),
            Self::COUNTED..=6 => self.counted(),
            _ => self.drawn(),
        };
        let edits = [0, 0, 0, 0, 1, 1, 2, 3][usize::from(self.edits) % 8];
        let mut symbols: Vec<char> = text.chars().collect();
        for edit in &self.edit[..edits] {
            edit.apply(&mut symbols);
        }
        symbols.into_iter().collect()
    }

    fn writes(&self, unit: ReferenceUnit) -> bool {
        let bit = match unit {
            ReferenceUnit::Second => 0,
            ReferenceUnit::Minute => 1,
            ReferenceUnit::Hour => 2,
            ReferenceUnit::Day => 3,
            ReferenceUnit::Week => 4,
            ReferenceUnit::Month => 5,
            ReferenceUnit::Year => 6,
        };
        let asked = unit.calendar().is_none() || (self.units & (1 << 7)) != 0;
        asked && (self.units & (1 << bit)) != 0
    }

    /// The text of the duration through the units drawn, seconds holding what no other unit does.
    fn spelled(&self) -> String {
        let nanoseconds = self.duration.nanoseconds();
        let mut rest = u128::from(nanoseconds.unsigned_abs()) + u128::from(self.beyond % 3);
        let mut parts = Vec::new();
        for unit in ReferenceUnit::ALL {
            let Some(per_unit) = unit.nanoseconds() else {
                continue;
            };
            let per_unit = per_unit.unsigned_abs();
            let last = unit == ReferenceUnit::Second;
            let needed = last && (rest != 0 || parts.is_empty());
            if !needed && !self.writes(unit) {
                continue;
            }
            parts.push(DrawnPart {
                unit,
                count: (rest / per_unit).to_string(),
                fraction: if last {
                    self.fraction.spelled(rest % per_unit)
                } else {
                    String::new()
                },
            });
            rest %= per_unit;
        }
        let sign = if nanoseconds < 0 {
            Some('-')
        } else {
            self.sign.is_multiple_of(2).then_some('+')
        };
        self.written(sign, &parts)
    }

    /// The text of the counts drawn for the units drawn, with the fraction on the last of them.
    fn counted(&self) -> String {
        let mut parts = Vec::new();
        for (unit, count) in ReferenceUnit::ALL.into_iter().zip(self.counts) {
            if self.writes(unit) {
                parts.push(DrawnPart {
                    unit,
                    count: count.digits(unit),
                    fraction: String::new(),
                });
            }
        }
        // A date unit takes no fraction, so only one text in four puts one there.
        if let Some(last) = parts.last_mut()
            && (last.unit.in_time() || self.fraction.comma.is_multiple_of(4))
        {
            last.fraction = self.fraction.drawn();
        }
        let sign = match self.sign % 3 {
            0 => None,
            1 => Some('-'),
            _ => Some('+'),
        };
        self.written(sign, &parts)
    }

    /// Symbols in any order.
    fn drawn(&self) -> String {
        let length = usize::from(self.units) % (self.symbols.len() + 1);
        self.symbols[..length]
            .iter()
            .map(|index| symbol_of(*index))
            .collect()
    }

    /// `parts` as text, each designator in the case drawn for it.
    fn written(&self, sign: Option<char>, parts: &[DrawnPart]) -> String {
        let mut lower = self.lower;
        let mut designate = |text: &mut String, designator: char| {
            text.push(if lower & 1 == 0 {
                designator
            } else {
                designator.to_ascii_lowercase()
            });
            lower >>= 1;
        };
        let mut text = String::new();
        text.extend(sign);
        designate(&mut text, 'P');
        let mut in_time = false;
        for part in parts {
            if part.unit.in_time() && !in_time {
                in_time = true;
                designate(&mut text, 'T');
            }
            text.push_str(&part.count);
            if !part.fraction.is_empty() {
                text.push(self.fraction.separator());
                text.push_str(&part.fraction);
            }
            designate(&mut text, part.unit.designator());
        }
        text
    }
}

#[test]
fn bolero_iso8601_text_is_read_exactly_or_refused() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<TextCase>()
        .for_each(|case| {
            assert_reads_as_the_reference(&case.text());
        });
}

/// Every choice of units, under every shape of count and length of fraction, reads as the
/// reference does, spelled from a duration at either end of the range as well as count by count.
/// Between them the texts reach every outcome, so the property never passes by drawing nothing the
/// grammar reads.
#[test]
fn iso8601_text_of_every_choice_of_units_and_counts_reads_as_the_reference() {
    let mut reached = BTreeSet::new();
    let mut hold = |case: TextCase| reached.insert(assert_reads_as_the_reference(&case.text()));
    for units in 0..=u8::MAX {
        for length in 0..=10 {
            let fraction = FractionCase {
                digits: 854_775_807,
                length,
                comma: 1,
            };
            for shape in 0..CountCase::SHAPES {
                hold(TextCase {
                    shape: TextCase::COUNTED,
                    units,
                    sign: length,
                    counts: [CountCase {
                        shape,
                        value: 1,
                        zeros: length,
                    }; 7],
                    fraction,
                    ..TextCase::default()
                });
            }
            // The range's two ends, and the first lengths past them.
            for (end, beyond) in [(2, 0), (2, 1), (3, 0), (3, 1)] {
                hold(TextCase {
                    shape: TextCase::SPELLED,
                    units,
                    duration: DurationCase {
                        shape: end,
                        ..DurationCase::default()
                    },
                    beyond,
                    fraction,
                    ..TextCase::default()
                });
            }
        }
    }
    assert_eq!(reached, BTreeSet::from(TextOutcome::ALL));
}
