//! A signed count of nanoseconds as it travels outside Nervix.
//!
//! A duration leaves and enters Nervix in one of two forms. ISO 8601 duration text, such as
//! `PT1M30.5S`, names days, hours, minutes and seconds, with a fraction of the last of them; jiff's
//! Temporal ISO 8601 grammar reads it whole, a day counts as exactly 24 hours, and the years,
//! months and weeks the grammar also knows are refused because they have no fixed length. A count
//! is a number of one unit: nanoseconds, microseconds, milliseconds or seconds. A whole count is an
//! integer, which a duration that is not a whole number of the unit becomes only in the direction
//! its caller names. A float count is the binary64 float nearest to the duration in the unit, kept
//! only when it reads back as exactly the same nanoseconds, so every count this crate writes reads
//! back as the duration it was written from.
//!
//! Layer: primitives.
//!
//! - **Owns.** Reading and writing ISO 8601 duration text, the whole and the float count of a unit
//!   with its rounding directions, the exact conversion between a count of nanoseconds and the
//!   binary64 float nearest to it in a unit, and the form one wire value carries a duration in.
//! - **Depends on.** jiff's ISO 8601 duration parser and printer, and the standard library.
//! - **Must not know.** Anything in Nervix: no Model, codec, wire format or type name. A caller holds
//!   the signed count of nanoseconds, and decides what a refusal means for the value it carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

mod binary64;
mod count;
mod form;
mod iso8601;

use std::fmt;

pub use count::{Number, ReadRefusal, UnitCount, WriteRefusal};
pub use form::{Form, ReadFailure, WireValue, Written};
pub use iso8601::{CalendarUnit, Iso8601, Iso8601Refusal, read_iso8601};

/// A unit a duration is counted in outside Nervix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Unit {
    Nanoseconds,
    Microseconds,
    Milliseconds,
    Seconds,
}

impl Unit {
    /// Every unit, finest first.
    pub const ALL: [Self; 4] = [
        Self::Nanoseconds,
        Self::Microseconds,
        Self::Milliseconds,
        Self::Seconds,
    ];

    /// Nanoseconds in one of this unit.
    pub const fn nanoseconds(self) -> u64 {
        match self {
            Self::Nanoseconds => 1,
            Self::Microseconds => 1_000,
            Self::Milliseconds => 1_000_000,
            Self::Seconds => 1_000_000_000,
        }
    }

    /// The nanoseconds a whole count of this unit names.
    ///
    /// The count is as wide as any wire integer, so a count no 64-bit integer holds is refused
    /// here rather than before it reaches the conversion.
    pub fn read_whole(self, count: i128) -> Result<i64, error_stack::Report<ReadRefusal>> {
        count::read_whole(self, count)
    }

    /// The nanoseconds a float count of this unit names exactly: the whole number of nanoseconds
    /// nearest to it, accepted when the float nearest to that number of nanoseconds is the float
    /// itself.
    pub fn read_float(self, count: f64) -> Result<i64, error_stack::Report<ReadRefusal>> {
        count::read_float(self, count)
    }
}

impl fmt::Display for Unit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Nanoseconds => "nanoseconds",
            Self::Microseconds => "microseconds",
            Self::Milliseconds => "milliseconds",
            Self::Seconds => "seconds",
        })
    }
}

/// The direction a count that is not a whole number of its unit goes to become one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Rounding {
    /// To the nearest whole number, and away from zero from exactly halfway.
    HalfAwayFromZero,
    /// To the next whole number up, towards positive infinity.
    Ceiling,
    /// To the next whole number down, towards negative infinity.
    Floor,
}

impl Rounding {
    /// Every direction.
    pub const ALL: [Self; 3] = [Self::HalfAwayFromZero, Self::Ceiling, Self::Floor];
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "properties_tests.rs"]
mod properties;
