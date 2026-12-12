//! The contracts of each conversion, on the examples their documentation and the codec chapter
//! name and on the edges of the 64-bit nanosecond range.
//!
//! Layer: test harness.
//!
//! - **Owns.** Example-based checks of ISO 8601 text, whole and float counts and their reading.
//! - **Depends on.** The public conversions of this crate.
//! - **Must not know.** Anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use crate::{
    CalendarUnit, Iso8601, Iso8601Refusal, Number, ReadRefusal, Rounding, Unit, UnitCount,
    WriteRefusal, read_iso8601,
};

const SECOND: i64 = 1_000_000_000;

fn count(unit: Unit, rounding: Option<Rounding>) -> UnitCount {
    UnitCount { unit, rounding }
}

#[test]
fn iso8601_text_reads_every_spelling_of_a_fixed_length_duration() {
    let cases = [
        ("PT2S", 2 * SECOND),
        ("PT0S", 0),
        ("P0D", 0),
        ("P1DT2H3M4.5S", 93_784 * SECOND + SECOND / 2),
        ("PT1M30.5S", 90 * SECOND + SECOND / 2),
        ("-PT5S", -5 * SECOND),
        ("+PT1M", 60 * SECOND),
        ("pt1h0,5s", 3_600 * SECOND + SECOND / 2),
        ("PT1.5H", 5_400 * SECOND),
        ("PT0.000000001S", 1),
        ("P0Y1D", 86_400 * SECOND),
        ("P0Y0M0W1D", 86_400 * SECOND),
        ("P106751DT23H47M16.854775807S", i64::MAX),
        ("-PT153722867M16.854775808S", i64::MIN),
        ("-PT2562047H47M16.854775808S", i64::MIN),
        ("PT2562047H47M16.854775807S", i64::MAX),
    ];
    for (text, nanoseconds) in cases {
        assert_eq!(read_iso8601(text).ok(), Some(nanoseconds), "{text}");
    }
}

#[test]
fn iso8601_text_refuses_calendar_units_unreadable_text_and_what_no_duration_holds() {
    let cases = [
        (
            "P1Y",
            Iso8601Refusal::CalendarUnit {
                unit: CalendarUnit::Years,
            },
        ),
        (
            "P1Y2D",
            Iso8601Refusal::CalendarUnit {
                unit: CalendarUnit::Years,
            },
        ),
        (
            "P1M",
            Iso8601Refusal::CalendarUnit {
                unit: CalendarUnit::Months,
            },
        ),
        (
            "P2W",
            Iso8601Refusal::CalendarUnit {
                unit: CalendarUnit::Weeks,
            },
        ),
        ("1m 30s", Iso8601Refusal::Unreadable),
        ("30s", Iso8601Refusal::Unreadable),
        ("PT", Iso8601Refusal::Unreadable),
        ("P", Iso8601Refusal::Unreadable),
        ("P1DT", Iso8601Refusal::Unreadable),
        (" PT1S", Iso8601Refusal::Unreadable),
        ("PT1S ", Iso8601Refusal::Unreadable),
        ("PT0.0000000001S", Iso8601Refusal::Unreadable),
        ("PT1.5H30M", Iso8601Refusal::Unreadable),
        ("P19999Y", Iso8601Refusal::Unreadable),
        ("P239977M", Iso8601Refusal::Unreadable),
        ("P1043498W", Iso8601Refusal::Unreadable),
        ("P7304485D", Iso8601Refusal::Unreadable),
        ("PT99999999999999S", Iso8601Refusal::Unreadable),
        ("P7304484D", Iso8601Refusal::OutOfRange),
        ("PT9223372037S", Iso8601Refusal::OutOfRange),
        ("-PT2562047H47M16.854775809S", Iso8601Refusal::OutOfRange),
    ];
    for (text, refusal) in cases {
        let report = read_iso8601(text).expect_err(text);
        assert_eq!(*report.current_context(), refusal, "{text}");
    }
}

#[test]
fn iso8601_text_is_written_with_hours_as_the_largest_unit() {
    let cases = [
        (0, "PT0S"),
        (2 * SECOND, "PT2S"),
        (93_784 * SECOND + SECOND / 2, "PT26H3M4.5S"),
        (-5 * SECOND, "-PT5S"),
        (-(86_400 * SECOND + SECOND / 2), "-PT24H0.5S"),
        (1, "PT0.000000001S"),
        (i64::MIN, "-PT2562047H47M16.854775808S"),
        (i64::MAX, "PT2562047H47M16.854775807S"),
    ];
    for (nanoseconds, text) in cases {
        assert_eq!(Iso8601(nanoseconds).to_string(), text);
        assert_eq!(read_iso8601(text).ok(), Some(nanoseconds), "{text}");
    }
}

#[test]
fn a_whole_count_rounds_only_in_the_direction_named() {
    let one_and_a_half = SECOND + SECOND / 2;
    let cases = [
        (one_and_a_half, None, None),
        (one_and_a_half, Some(Rounding::HalfAwayFromZero), Some(2)),
        (one_and_a_half, Some(Rounding::Ceiling), Some(2)),
        (one_and_a_half, Some(Rounding::Floor), Some(1)),
        (-one_and_a_half, None, None),
        (-one_and_a_half, Some(Rounding::HalfAwayFromZero), Some(-2)),
        (-one_and_a_half, Some(Rounding::Ceiling), Some(-1)),
        (-one_and_a_half, Some(Rounding::Floor), Some(-2)),
        (
            SECOND + SECOND / 2 - 1,
            Some(Rounding::HalfAwayFromZero),
            Some(1),
        ),
        (-(SECOND / 2 - 1), Some(Rounding::HalfAwayFromZero), Some(0)),
        (2 * SECOND, None, Some(2)),
        (i64::MAX, Some(Rounding::Ceiling), Some(9_223_372_037)),
        (i64::MIN, Some(Rounding::Floor), Some(-9_223_372_037)),
    ];
    for (nanoseconds, rounding, whole) in cases {
        let written = count(Unit::Seconds, rounding).write_whole(nanoseconds);
        match whole {
            Some(whole) => assert_eq!(written.ok(), Some(whole), "{nanoseconds} {rounding:?}"),
            None => assert_eq!(
                *written.expect_err("not whole").current_context(),
                WriteRefusal::NotWhole {
                    unit: Unit::Seconds
                }
            ),
        }
    }
    assert_eq!(
        count(Unit::Nanoseconds, None).write_whole(i64::MIN).ok(),
        Some(i64::MIN)
    );
    assert_eq!(
        count(Unit::Microseconds, None).write_whole(-2_500_000).ok(),
        Some(-2_500)
    );
}

#[test]
fn a_whole_write_reports_the_unit_that_needs_rounding() {
    for unit in [Unit::Microseconds, Unit::Milliseconds, Unit::Seconds] {
        for nanoseconds in [-1, 1] {
            let report = count(unit, None)
                .write_whole(nanoseconds)
                .expect_err("a fraction needs a rounding rule");
            assert_eq!(*report.current_context(), WriteRefusal::NotWhole { unit });
        }
    }
}

#[test]
fn a_float_count_is_the_float_that_reads_back_as_the_same_nanoseconds() {
    let cases = [
        (Unit::Seconds, SECOND + SECOND / 2, Some(1.5)),
        (Unit::Seconds, SECOND / 10, Some(0.1)),
        (Unit::Seconds, SECOND / 4, Some(0.25)),
        (Unit::Seconds, 1, Some(1e-9)),
        (Unit::Milliseconds, 250_000, Some(0.25)),
        (Unit::Seconds, 1_000_000, Some(0.001)),
        (Unit::Nanoseconds, 1 << 53, Some(9_007_199_254_740_992.0)),
        (Unit::Nanoseconds, (1 << 53) + 1, None),
        (Unit::Nanoseconds, i64::MAX, None),
        (Unit::Seconds, 10_000_000_000_000_001, None),
    ];
    for (unit, nanoseconds, float) in cases {
        let written = count(unit, None).write_float(nanoseconds);
        match float {
            Some(float) => {
                assert_eq!(written.ok(), Some(float), "{nanoseconds} {unit}");
                assert_eq!(unit.read_float(float).ok(), Some(nanoseconds));
            }
            None => assert_eq!(
                *written.expect_err("inexact").current_context(),
                WriteRefusal::NoExactFloat { unit }
            ),
        }
    }
}

#[test]
fn a_rounded_float_count_holds_the_whole_number_it_rounds_to() {
    let one_and_a_half = SECOND + SECOND / 2;
    let cases = [
        (one_and_a_half, Rounding::HalfAwayFromZero, 2.0),
        (one_and_a_half, Rounding::Ceiling, 2.0),
        (one_and_a_half, Rounding::Floor, 1.0),
        (-one_and_a_half, Rounding::HalfAwayFromZero, -2.0),
        (-one_and_a_half, Rounding::Ceiling, -1.0),
        (-one_and_a_half, Rounding::Floor, -2.0),
    ];
    for (nanoseconds, rounding, float) in cases {
        assert_eq!(
            count(Unit::Seconds, Some(rounding))
                .write_float(nanoseconds)
                .ok(),
            Some(float),
            "{nanoseconds} {rounding:?}"
        );
    }
    // 2^53 + 1 microseconds is a whole number no float holds.
    let written =
        count(Unit::Microseconds, Some(Rounding::Floor)).write_float(((1 << 53) + 1) * 1_000);
    assert_eq!(
        *written.expect_err("no float holds it").current_context(),
        WriteRefusal::NoExactFloat {
            unit: Unit::Microseconds
        }
    );
}

#[test]
fn a_fitting_count_is_whole_where_it_can_be_and_a_float_otherwise() {
    let seconds = count(Unit::Seconds, None);
    assert_eq!(
        seconds.write_fitting(2 * SECOND).ok(),
        Some(Number::Whole(2))
    );
    assert_eq!(
        seconds.write_fitting(SECOND + SECOND / 2).ok(),
        Some(Number::Fraction(1.5))
    );
    assert_eq!(
        count(Unit::Seconds, Some(Rounding::HalfAwayFromZero))
            .write_fitting(SECOND + SECOND / 2)
            .ok(),
        Some(Number::Whole(2))
    );
    assert_eq!(
        count(Unit::Nanoseconds, None).write_fitting(i64::MAX).ok(),
        Some(Number::Whole(i64::MAX))
    );
    let written = seconds.write_fitting(10_000_000_000_000_001);
    assert_eq!(
        *written.expect_err("no float holds it").current_context(),
        WriteRefusal::NoExactFloat {
            unit: Unit::Seconds
        }
    );
}

#[test]
fn a_whole_count_reads_back_within_the_nanosecond_range() {
    assert_eq!(Unit::Seconds.read_whole(5_400).ok(), Some(5_400 * SECOND));
    assert_eq!(Unit::Microseconds.read_whole(-2_500).ok(), Some(-2_500_000));
    assert_eq!(
        Unit::Nanoseconds.read_whole(i128::from(i64::MIN)).ok(),
        Some(i64::MIN)
    );
    assert_eq!(
        Unit::Seconds.read_whole(9_223_372_036).ok(),
        Some(9_223_372_036 * SECOND)
    );
    for (unit, count) in [
        (Unit::Seconds, 9_223_372_037),
        (Unit::Nanoseconds, i128::from(i64::MAX) + 1),
        (Unit::Milliseconds, i128::from(u64::MAX)),
        (Unit::Microseconds, i128::MIN),
    ] {
        assert_eq!(
            *unit
                .read_whole(count)
                .expect_err("out of range")
                .current_context(),
            ReadRefusal::OutOfRange { unit }
        );
    }
}

#[test]
fn a_whole_read_reports_the_unit_on_both_sides_of_its_range() {
    for unit in Unit::ALL {
        let scale = i128::from(unit.nanoseconds());
        let lower = i128::from(i64::MIN) / scale;
        let upper = i128::from(i64::MAX) / scale;
        for count in [lower, upper] {
            assert_eq!(
                unit.read_whole(count).ok().map(i128::from),
                Some(count * scale)
            );
        }
        for count in [i128::MIN, lower - 1, upper + 1, i128::MAX] {
            let report = unit
                .read_whole(count)
                .expect_err("count outside the nanosecond range");
            assert_eq!(*report.current_context(), ReadRefusal::OutOfRange { unit });
        }
    }
}

#[test]
fn a_float_count_reads_as_the_whole_nanoseconds_it_names() {
    assert_eq!(Unit::Seconds.read_float(0.1).ok(), Some(SECOND / 10));
    assert_eq!(Unit::Milliseconds.read_float(1.5).ok(), Some(1_500_000));
    assert_eq!(Unit::Seconds.read_float(-0.0).ok(), Some(0));
    assert_eq!(Unit::Seconds.read_float(2.0).ok(), Some(2 * SECOND));
    let cases = [
        (
            Unit::Seconds,
            1e-10,
            ReadRefusal::NotWholeNanoseconds {
                unit: Unit::Seconds,
            },
        ),
        (
            Unit::Milliseconds,
            0.000_000_1,
            ReadRefusal::NotWholeNanoseconds {
                unit: Unit::Milliseconds,
            },
        ),
        (
            Unit::Nanoseconds,
            0.5,
            ReadRefusal::NotWholeNanoseconds {
                unit: Unit::Nanoseconds,
            },
        ),
        (
            Unit::Seconds,
            f64::NAN,
            ReadRefusal::NotFinite {
                unit: Unit::Seconds,
            },
        ),
        (
            Unit::Seconds,
            f64::INFINITY,
            ReadRefusal::NotFinite {
                unit: Unit::Seconds,
            },
        ),
        (
            Unit::Seconds,
            1e20,
            ReadRefusal::OutOfRange {
                unit: Unit::Seconds,
            },
        ),
        (
            Unit::Nanoseconds,
            9_223_372_036_854_775_808.0,
            ReadRefusal::OutOfRange {
                unit: Unit::Nanoseconds,
            },
        ),
    ];
    for (unit, float, refusal) in cases {
        let report = unit.read_float(float).expect_err("refused");
        assert_eq!(*report.current_context(), refusal, "{float} {unit}");
    }
}

#[test]
fn refusals_name_their_unit_without_the_value() {
    assert_eq!(
        WriteRefusal::NotWhole {
            unit: Unit::Seconds
        }
        .to_string(),
        "the duration is not a whole number of seconds, and no rounding was asked for"
    );
    assert_eq!(
        ReadRefusal::NotWholeNanoseconds {
            unit: Unit::Milliseconds
        }
        .to_string(),
        "the number of milliseconds names no whole number of nanoseconds"
    );
    for (unit, name) in [
        (CalendarUnit::Years, "years"),
        (CalendarUnit::Months, "months"),
        (CalendarUnit::Weeks, "weeks"),
    ] {
        assert_eq!(
            Iso8601Refusal::CalendarUnit { unit }.to_string(),
            format!("an ISO 8601 duration in {name} has no fixed length")
        );
    }
    for (unit, name) in [
        (Unit::Nanoseconds, "nanoseconds"),
        (Unit::Microseconds, "microseconds"),
        (Unit::Milliseconds, "milliseconds"),
        (Unit::Seconds, "seconds"),
    ] {
        assert_eq!(
            ReadRefusal::OutOfRange { unit }.to_string(),
            format!("the number of {name} is outside the 64-bit nanosecond range")
        );
    }
}

/// A refused text is a payload value, so no frame of the report quotes it: jiff's own errors, which
/// name the characters and numbers they stopped at, stay out of it, and the refusal alone remains.
#[test]
fn a_refused_text_is_never_quoted_in_its_report() {
    use error_stack::FrameKind;

    for (text, refusal, digits) in [
        ("1m 30s", Iso8601Refusal::Unreadable, "30"),
        ("PT4815162342X", Iso8601Refusal::Unreadable, "4815162342"),
        // Past jiff's own limit for a unit the grammar refuses the number as it reads it.
        ("P99999999D", Iso8601Refusal::Unreadable, "99999999"),
        ("PT2562048H", Iso8601Refusal::OutOfRange, "2562048"),
    ] {
        let report = read_iso8601(text).expect_err("the text names no duration");
        assert_eq!(report.current_context(), &refusal, "{text}");
        let contexts: Vec<String> = report
            .frames()
            .filter_map(|frame| match frame.kind() {
                FrameKind::Context(context) => Some(context.to_string()),
                FrameKind::Attachment(_) => None,
            })
            .collect();
        assert_eq!(contexts, [refusal.to_string()], "{text}");
        assert!(!contexts[0].contains(digits), "{text}: {contexts:?}");
    }
}
