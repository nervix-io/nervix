//! The representation a duration takes in one wire value, and its reading and writing there.
//!
//! Layer: primitives.
//!
//! - **Owns.** The four forms a wire value can carry a duration in, ISO 8601 text, a whole number,
//!   a float, and the number that fits a value where the wire states no number type; what each form
//!   writes for a duration and which wire values it reads.
//! - **Depends on.** The ISO 8601 text and the counts beside it.
//! - **Must not know.** Wire formats, codecs or anything in Nervix: a caller presents the value its
//!   payload holds and writes what this module answers in its own syntax.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use error_stack::Report;

use crate::{Iso8601, Iso8601Refusal, Number, ReadRefusal, UnitCount, WriteRefusal, read_iso8601};

/// The representation a duration takes in one wire value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Form {
    /// ISO 8601 duration text.
    Text,
    /// A whole number of the unit, in a wire type that holds only integers.
    Whole(UnitCount),
    /// A float number of the unit, in a wire type that holds floats.
    Float(UnitCount),
    /// A number of the unit where the wire states no number type: a whole number of the unit as an
    /// integer, any other value as a float.
    Fitting(UnitCount),
}

/// A duration as one wire value holds it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Written {
    /// ISO 8601 text, displayed in the form this crate writes.
    Text(Iso8601),
    /// An integer.
    Whole(i64),
    /// A float.
    Float(f64),
}

/// A wire value a duration is read from, as a payload holds it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WireValue<'a> {
    Text(&'a str),
    /// An integer, as wide as any wire integer.
    Whole(i128),
    Float(f64),
}

/// Why a wire value names no duration in a form.
#[derive(Debug)]
pub enum ReadFailure {
    /// The value is of a kind the form does not read, such as a number where text is due.
    WrongKind,
    /// The text names no duration a 64-bit count of nanoseconds holds.
    Text(Report<Iso8601Refusal>),
    /// The number names no duration a 64-bit count of nanoseconds holds.
    Number(Report<ReadRefusal>),
}

impl Form {
    /// `nanoseconds` as this form writes it, or the refusal of a value it cannot write.
    pub fn write(self, nanoseconds: i64) -> Result<Written, Report<WriteRefusal>> {
        match self {
            Self::Text => Ok(Written::Text(Iso8601(nanoseconds))),
            Self::Whole(count) => count.write_whole(nanoseconds).map(Written::Whole),
            Self::Float(count) => count.write_float(nanoseconds).map(Written::Float),
            Self::Fitting(count) => match count.write_fitting(nanoseconds)? {
                Number::Whole(whole) => Ok(Written::Whole(whole)),
                Number::Fraction(float) => Ok(Written::Float(float)),
            },
        }
    }

    /// The nanoseconds `value` names in this form.
    ///
    /// Text reads only as ISO 8601. A whole-number form reads only integers, and a float or
    /// fitting form reads integers and floats alike, each exactly; a rounding word never applies to
    /// reading.
    pub fn read(self, value: WireValue<'_>) -> Result<i64, ReadFailure> {
        match (self, value) {
            (Self::Text, WireValue::Text(text)) => read_iso8601(text).map_err(ReadFailure::Text),
            (
                Self::Whole(count) | Self::Float(count) | Self::Fitting(count),
                WireValue::Whole(n),
            ) => count.unit.read_whole(n).map_err(ReadFailure::Number),
            (Self::Float(count) | Self::Fitting(count), WireValue::Float(float)) => {
                count.unit.read_float(float).map_err(ReadFailure::Number)
            }
            (Self::Text, WireValue::Whole(_) | WireValue::Float(_))
            | (Self::Whole(_), WireValue::Float(_))
            | (Self::Whole(_) | Self::Float(_) | Self::Fitting(_), WireValue::Text(_)) => {
                Err(ReadFailure::WrongKind)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Form, ReadFailure, WireValue, Written};
    use crate::{Iso8601, Rounding, Unit, UnitCount};

    const SECONDS: UnitCount = UnitCount {
        unit: Unit::Seconds,
        rounding: None,
    };

    #[test]
    fn each_form_writes_what_its_wire_type_holds() {
        let one_and_a_half = 1_500_000_000;
        assert_eq!(
            Form::Text.write(one_and_a_half).ok(),
            Some(Written::Text(Iso8601(one_and_a_half)))
        );
        assert!(Form::Whole(SECONDS).write(one_and_a_half).is_err());
        assert_eq!(
            Form::Whole(UnitCount {
                rounding: Some(Rounding::Floor),
                ..SECONDS
            })
            .write(one_and_a_half)
            .ok(),
            Some(Written::Whole(1))
        );
        assert_eq!(
            Form::Float(SECONDS).write(one_and_a_half).ok(),
            Some(Written::Float(1.5))
        );
        assert_eq!(
            Form::Fitting(SECONDS).write(2_000_000_000).ok(),
            Some(Written::Whole(2))
        );
        assert_eq!(
            Form::Fitting(SECONDS).write(one_and_a_half).ok(),
            Some(Written::Float(1.5))
        );
    }

    #[test]
    fn each_form_reads_the_kinds_its_wire_type_holds() {
        assert_eq!(
            Form::Text.read(WireValue::Text("PT2S")).ok(),
            Some(2_000_000_000)
        );
        assert_eq!(
            Form::Whole(SECONDS).read(WireValue::Whole(2)).ok(),
            Some(2_000_000_000)
        );
        assert_eq!(
            Form::Float(SECONDS).read(WireValue::Whole(2)).ok(),
            Some(2_000_000_000)
        );
        assert_eq!(
            Form::Fitting(SECONDS).read(WireValue::Float(0.1)).ok(),
            Some(100_000_000)
        );
        for (form, value) in [
            (Form::Text, WireValue::Whole(2)),
            (Form::Whole(SECONDS), WireValue::Float(2.0)),
            (Form::Float(SECONDS), WireValue::Text("PT2S")),
        ] {
            assert!(
                matches!(form.read(value), Err(ReadFailure::WrongKind)),
                "{form:?} {value:?}"
            );
        }
        assert!(matches!(
            Form::Text.read(WireValue::Text("P1Y")),
            Err(ReadFailure::Text(_))
        ));
        assert!(matches!(
            Form::Float(SECONDS).read(WireValue::Float(1e-10)),
            Err(ReadFailure::Number(_))
        ));
    }
}
