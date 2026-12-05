//! ISO 8601 duration text, read and written through jiff.
//!
//! Layer: primitives.
//!
//! - **Owns.** Which ISO 8601 durations are a signed count of nanoseconds, and the one form this
//!   crate writes. jiff's Temporal ISO 8601 grammar reads the text whole: an optional `+` or `-`,
//!   `P`, date units, then `T` and time units, a fraction of up to nine digits after a `.` or a `,`
//!   on the last unit, and designators in either case. A day counts as exactly 24 hours, a nonzero
//!   count of years, months or weeks is refused because those have no fixed length, and the result
//!   must fit 64 bits of nanoseconds. Writing is jiff's printing of a signed duration: hours as the
//!   largest unit, uppercase designators, a leading `-` below zero and only the fraction digits the
//!   value needs, such as `PT26H3M4.5S`, `-PT5S` and `PT0S`.
//! - **Depends on.** jiff's span parser and span printer.
//! - **Must not know.** Wire formats, codecs or anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use std::fmt;

use error_stack::Report;
use jiff::{
    SignedDuration, SpanRelativeTo,
    fmt::{
        StdFmtWrite,
        temporal::{SpanParser, SpanPrinter},
    },
};
use thiserror::Error;

static PARSER: SpanParser = SpanParser::new();
static PRINTER: SpanPrinter = SpanPrinter::new();

/// A calendar unit ISO 8601 durations name, whose length depends on the date it starts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CalendarUnit {
    Years,
    Months,
    Weeks,
}

impl fmt::Display for CalendarUnit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Years => "years",
            Self::Months => "months",
            Self::Weeks => "weeks",
        })
    }
}

/// Why text is not an ISO 8601 duration a 64-bit count of nanoseconds holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading duration text is a pure conversion that refuses the text without \
                  quoting it"
    )
)]
pub enum Iso8601Refusal {
    /// jiff does not read the text: its grammar has no such text, or a count is past what jiff
    /// holds for its unit, such as 20,000 years. jiff's own report quotes the text it stopped at,
    /// so it is not kept: a payload value never enters a diagnostic.
    #[error("the text is not a readable ISO 8601 duration")]
    Unreadable,
    #[error("an ISO 8601 duration in {unit} has no fixed length")]
    CalendarUnit { unit: CalendarUnit },
    #[error("the ISO 8601 duration is outside the 64-bit nanosecond range")]
    OutOfRange,
}

/// The signed count of nanoseconds ISO 8601 duration `text` names.
///
/// A refusal carries its reason alone. jiff's errors quote the text or the numbers they could not
/// read, and the text is a payload value, so none of them is kept beneath it.
pub fn read_iso8601(text: &str) -> Result<i64, Report<Iso8601Refusal>> {
    let span = PARSER
        .parse_span(text)
        .map_err(|_| Iso8601Refusal::Unreadable)?;
    for (unit, count) in [
        (CalendarUnit::Years, i64::from(span.get_years())),
        (CalendarUnit::Months, i64::from(span.get_months())),
        (CalendarUnit::Weeks, i64::from(span.get_weeks())),
    ] {
        if count != 0 {
            return Err(Report::new(Iso8601Refusal::CalendarUnit { unit }));
        }
    }
    let duration = span
        .to_duration(SpanRelativeTo::days_are_24_hours())
        .map_err(|_| Iso8601Refusal::OutOfRange)?;
    match i64::try_from(duration.as_nanos()) {
        Ok(nanoseconds) => Ok(nanoseconds),
        Err(_) => Err(Report::new(Iso8601Refusal::OutOfRange)),
    }
}

/// A signed count of nanoseconds, displayed as the ISO 8601 duration text this crate writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Iso8601(pub i64);

impl fmt::Display for Iso8601 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        PRINTER
            .print_duration(&SignedDuration::from_nanos(self.0), StdFmtWrite(formatter))
            .map_err(|_| fmt::Error)
    }
}
