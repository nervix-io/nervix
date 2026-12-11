//! A duration as a number of one unit, and that number read back as nanoseconds.
//!
//! Layer: primitives.
//!
//! - **Owns.** The whole count of a unit, rounded only in a direction its caller names; the float
//!   count of a unit, kept only when it reads back as exactly the same nanoseconds; the form that
//!   fits a value when the wire states neither; and reading each back, refusing what no 64-bit count
//!   of nanoseconds holds exactly.
//! - **Depends on.** The exact binary64 conversions beside it.
//! - **Must not know.** Wire formats, codecs or anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use thiserror::Error;

use crate::{
    Rounding, Unit,
    binary64::{self, NearestWhole},
};

#[cfg(kani)]
mod kani_proofs;

/// How a duration is written as a number of `unit`: exactly, or rounded in the direction the
/// rounding names when it is not a whole number of the unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UnitCount {
    pub unit: Unit,
    pub rounding: Option<Rounding>,
}

/// A number written for a duration, in the form that fits it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Number {
    /// A whole number of the unit.
    Whole(i64),
    /// A number of the unit with a fraction, as the float that reads back as the same
    /// nanoseconds.
    Fraction(f64),
}

/// Why a duration cannot be written as a number of a unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "writing a count is a pure conversion that refuses a value without naming it"
    )
)]
pub enum WriteRefusal {
    #[error("the duration is not a whole number of {unit}, and no rounding was asked for")]
    NotWhole { unit: Unit },
    #[error(
        "no float holds the duration as a number of {unit} that reads back as the same nanoseconds"
    )]
    NoExactFloat { unit: Unit },
}

/// Why a number of a unit names no duration a 64-bit count of nanoseconds holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading a count is a pure conversion that refuses a value without naming it"
    )
)]
pub enum ReadRefusal {
    #[error("the number of {unit} is outside the 64-bit nanosecond range")]
    OutOfRange { unit: Unit },
    #[error("the number of {unit} is not finite")]
    NotFinite { unit: Unit },
    #[error("the number of {unit} names no whole number of nanoseconds")]
    NotWholeNanoseconds { unit: Unit },
}

impl UnitCount {
    /// `nanoseconds` as a whole number of the unit.
    ///
    /// A duration that is not a whole number of the unit is refused unless a rounding is named,
    /// which moves it to the whole number in its direction. The count of a coarser unit is always
    /// a smaller number than the nanoseconds, so it never overflows.
    pub fn write_whole(self, nanoseconds: i64) -> Result<i64, Report<WriteRefusal>> {
        match self.whole_count(nanoseconds) {
            Ok(whole) => Ok(whole),
            Err(refusal) => Err(Report::new(refusal)),
        }
    }

    fn whole_count(self, nanoseconds: i64) -> Result<i64, WriteRefusal> {
        let (quotient, remainder) = self.unit.split_whole(nanoseconds);
        self.round_whole_count(quotient, remainder)
    }

    fn round_whole_count(self, quotient: i64, remainder: i64) -> Result<i64, WriteRefusal> {
        if remainder == 0 {
            return Ok(quotient);
        }
        let Some(rounding) = self.rounding else {
            return Err(WriteRefusal::NotWhole { unit: self.unit });
        };
        // Division truncates towards zero, so the quotient is already the whole number on the
        // side of zero, and the remainder carries the sign of the duration.
        let step = match rounding {
            Rounding::Ceiling => i64::from(remainder > 0),
            Rounding::Floor => -i64::from(remainder < 0),
            Rounding::HalfAwayFromZero => {
                let reaches_half = remainder.unsigned_abs() * 2 >= self.unit.nanoseconds();
                if reaches_half { remainder.signum() } else { 0 }
            }
        };
        Ok(quotient
            .checked_add(step)
            .verified("a quotient by a unit of at least two nanoseconds is far from either limit"))
    }

    /// `nanoseconds` as a float number of the unit.
    ///
    /// Without a rounding the float is the one nearest to the duration in the unit, written only
    /// when it reads back as exactly the same nanoseconds. With a rounding the float holds the
    /// rounded whole number of the unit, written only when it holds that number exactly.
    pub fn write_float(self, nanoseconds: i64) -> Result<f64, Report<WriteRefusal>> {
        let no_exact_float = || Report::new(WriteRefusal::NoExactFloat { unit: self.unit });
        if self.rounding.is_some() {
            let whole = self.write_whole(nanoseconds)?;
            let float = binary64::nearest(whole, Unit::Nanoseconds);
            if binary64::nearest_whole(float, Unit::Nanoseconds) == NearestWhole::Of(whole) {
                return Ok(float);
            }
            return Err(no_exact_float());
        }
        let float = binary64::nearest(nanoseconds, self.unit);
        match self.unit.read_float(float) {
            Ok(read) if read == nanoseconds => Ok(float),
            Ok(_) | Err(_) => Err(no_exact_float()),
        }
    }

    /// `nanoseconds` in the form that fits it, for a wire that states no number type.
    ///
    /// A duration that is a whole number of the unit, after its rounding when one is named, is
    /// written whole, and any other one as the float that reads back as the same nanoseconds.
    pub fn write_fitting(self, nanoseconds: i64) -> Result<Number, Report<WriteRefusal>> {
        match self.write_whole(nanoseconds) {
            Ok(whole) => Ok(Number::Whole(whole)),
            Err(_) => self.write_float(nanoseconds).map(Number::Fraction),
        }
    }
}

/// The nanoseconds a whole count of `unit` names.
pub(crate) fn read_whole(unit: Unit, count: i128) -> Result<i64, Report<ReadRefusal>> {
    match unit.whole_nanoseconds(count) {
        Ok(nanoseconds) => Ok(nanoseconds),
        Err(refusal) => Err(Report::new(refusal)),
    }
}

impl Unit {
    fn split_whole(self, nanoseconds: i64) -> (i64, i64) {
        let per_unit = i64::try_from(self.nanoseconds())
            .assured("every unit holds fewer nanoseconds than a 64-bit integer");
        (nanoseconds / per_unit, nanoseconds % per_unit)
    }

    fn whole_nanoseconds(self, count: i128) -> Result<i64, ReadRefusal> {
        let nanoseconds = count.checked_mul(i128::from(self.nanoseconds()));
        match nanoseconds.map(i64::try_from) {
            Some(Ok(nanoseconds)) => Ok(nanoseconds),
            Some(Err(_)) | None => Err(ReadRefusal::OutOfRange { unit: self }),
        }
    }
}

/// The nanoseconds a float count of `unit` names exactly.
///
/// They are the whole number of nanoseconds nearest to the float, accepted when the float nearest
/// to them is the float itself. A float finer than a nanosecond names none, while one coarser than
/// a nanosecond names the nearest of those it cannot tell apart, which is the one it reads back
/// from.
pub(crate) fn read_float(unit: Unit, count: f64) -> Result<i64, Report<ReadRefusal>> {
    match binary64::nearest_whole(count, unit) {
        NearestWhole::NotFinite => Err(Report::new(ReadRefusal::NotFinite { unit })),
        NearestWhole::OutOfRange => Err(Report::new(ReadRefusal::OutOfRange { unit })),
        NearestWhole::Of(nanoseconds) => {
            if binary64::nearest(nanoseconds, unit) == count {
                Ok(nanoseconds)
            } else {
                Err(Report::new(ReadRefusal::NotWholeNanoseconds { unit }))
            }
        }
    }
}
