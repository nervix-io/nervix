//! The values a statement binds, in the text the SQL API documents for each.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The binding type and the value text of everything a statement's `?` placeholders
//!   stand for: `TEXT` for characters, for the hexadecimal digits of bytes and for numbers whose
//!   digits must survive, `FIXED` for integers, `BOOLEAN`, and `TIMESTAMP_LTZ` as nanoseconds since
//!   the Unix epoch. The specification is "Using bind variables in a statement" of the Snowflake
//!   SQL API's developer guide, version 2.
//! - **Depends on.** `serde`, `data-encoding` for hexadecimal digits and `ryu` for doubles.
//! - **Must not know.** SQL, Arrow, or where a value goes in its table.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the bound values of the Snowflake SQL API")
)]

use std::fmt::{self, Display};

use arch_into::ArchInto as _;
use data_encoding::HEXUPPER;
use meticulous::OptionExt as _;
use serde::{Serialize, Serializer, ser::SerializeStruct as _};

/// One value a placeholder stands for. A missing value is never bound: the statement writes `NULL`
/// in its place, because the SQL API documents no binding for one.
///
/// `Debug` names the kind of the value only, so no report or log can show what a row holds.
#[derive(Clone, PartialEq)]
pub(crate) enum Binding<'a> {
    Boolean(bool),
    /// An integer of up to 64 bits, signed or unsigned.
    Integer(i128),
    Text(&'a str),
    /// Bytes, written as the upper-case hexadecimal digits the documentation gives for `BINARY`.
    Bytes(&'a [u8]),
    /// A decimal number with every digit it has, written without an exponent.
    Decimal(String),
    /// A 64-bit float, written as the shortest digits that read back as the same float. The special
    /// values are `NaN`, `inf` and `-inf`, as Snowflake writes them.
    Double(f64),
    /// An instant, in nanoseconds since the Unix epoch.
    Instant(i64),
}

/// The least a bound value adds to the body of its request beside its own text: its number, as
/// `"1":`, and an object with the shortest type there is, as `{"type":"TEXT","value":""}`.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "counts the characters the SQL API's JSON has around the shortest bound value"
    )
)]
const LEAST_FRAME_BYTES: usize = 30;
/// Why the size of a value cannot pass what a `usize` counts.
const HELD: &str = "a value held in memory has far fewer bytes than half of what a usize counts";

impl Binding<'_> {
    /// A number of bytes this value adds to the body of its request at least, known without writing
    /// it. The body can only grow by more.
    pub(crate) fn least_bytes(&self) -> u64 {
        let text = match self {
            Self::Boolean(_) => "true".len(),
            Self::Integer(_) | Self::Instant(_) => "0".len(),
            Self::Text(value) => value.len(),
            // Two hexadecimal digits for each byte.
            Self::Bytes(value) => value.len().checked_mul(2).assured(HELD),
            Self::Decimal(value) => value.len(),
            Self::Double(_) => "0.0".len(),
        };
        LEAST_FRAME_BYTES
            .checked_add(text)
            .assured(HELD)
            .arch_into()
    }

    /// The bytes this value holds beside itself. Those it only shows belong to someone else.
    pub(crate) fn held_bytes(&self) -> u64 {
        match self {
            Self::Decimal(value) => value.capacity().arch_into(),
            Self::Boolean(_)
            | Self::Integer(_)
            | Self::Text(_)
            | Self::Bytes(_)
            | Self::Double(_)
            | Self::Instant(_) => 0,
        }
    }

    /// The `type` member of the binding.
    fn kind(&self) -> &'static str {
        match self {
            Self::Boolean(_) => "BOOLEAN",
            Self::Integer(_) => "FIXED",
            // The API reads `FIXED` and `REAL` values as integers when their target is a number, and
            // documents text for fractions, floats and hexadecimal digits.
            Self::Text(_) | Self::Bytes(_) | Self::Decimal(_) | Self::Double(_) => "TEXT",
            Self::Instant(_) => "TIMESTAMP_LTZ",
        }
    }
}

impl fmt::Debug for Binding<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Binding")
            .field("type", &self.kind())
            .finish_non_exhaustive()
    }
}

/// The `value` member of a binding, which the API always takes as text.
struct BoundText<'a>(&'a Binding<'a>);

impl Serialize for BoundText<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        fn shown<S: Serializer>(serializer: S, value: &dyn Display) -> Result<S::Ok, S::Error> {
            serializer.collect_str(value)
        }

        match self.0 {
            Binding::Boolean(value) => shown(serializer, value),
            Binding::Integer(value) => shown(serializer, value),
            Binding::Text(value) => serializer.serialize_str(value),
            Binding::Bytes(value) => shown(serializer, &HEXUPPER.encode_display(value)),
            Binding::Decimal(value) => serializer.serialize_str(value),
            Binding::Double(value) => serializer.serialize_str(ryu::Buffer::new().format(*value)),
            Binding::Instant(value) => shown(serializer, value),
        }
    }
}

impl Serialize for Binding<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut binding = serializer.serialize_struct("Binding", 2)?;
        binding.serialize_field("type", self.kind())?;
        binding.serialize_field("value", &BoundText(self))?;
        binding.end()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn every_value_is_bound_in_its_documented_text() {
        for (binding, expected) in [
            (
                Binding::Boolean(true),
                json!({"type": "BOOLEAN", "value": "true"}),
            ),
            (
                Binding::Boolean(false),
                json!({"type": "BOOLEAN", "value": "false"}),
            ),
            // The documentation's own example.
            (
                Binding::Integer(123),
                json!({"type": "FIXED", "value": "123"}),
            ),
            (
                Binding::Integer(i128::from(u64::MAX)),
                json!({"type": "FIXED", "value": "18446744073709551615"}),
            ),
            (
                Binding::Integer(i128::from(i64::MIN)),
                json!({"type": "FIXED", "value": "-9223372036854775808"}),
            ),
            (
                Binding::Text("teststring"),
                json!({"type": "TEXT", "value": "teststring"}),
            ),
            (Binding::Text(""), json!({"type": "TEXT", "value": ""})),
            (
                Binding::Text("O'Reilly \"\\\u{0}\u{1F600}"),
                json!({"type": "TEXT", "value": "O'Reilly \"\\\u{0}\u{1F600}"}),
            ),
            (
                Binding::Bytes(&[0, 0xAB, 0xFF]),
                json!({"type": "TEXT", "value": "00ABFF"}),
            ),
            (Binding::Bytes(&[]), json!({"type": "TEXT", "value": ""})),
            (
                Binding::Decimal("-0.0000000000000000000000000000000000001".to_owned()),
                json!({"type": "TEXT", "value": "-0.0000000000000000000000000000000000001"}),
            ),
            (
                Binding::Instant(-1),
                json!({"type": "TIMESTAMP_LTZ", "value": "-1"}),
            ),
            (
                Binding::Instant(1_796_515_200_123_456_789),
                json!({"type": "TIMESTAMP_LTZ", "value": "1796515200123456789"}),
            ),
        ] {
            let sent = serde_json::to_value(&binding).expect("a binding is written as JSON");
            assert_eq!(sent, expected);
        }
    }

    #[test]
    fn doubles_keep_their_bits_and_name_the_special_values() {
        for value in [
            0.0,
            -0.0,
            0.1,
            1.0 + f64::EPSILON,
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
        ] {
            let sent =
                serde_json::to_value(Binding::Double(value)).expect("a binding is written as JSON");
            let text = sent["value"].as_str().expect("the value is text");
            let read: f64 = text.parse().expect("the text is a float");
            assert_eq!(read.to_bits(), value.to_bits(), "{text}");
        }
        for (value, expected) in [
            (f64::NAN, "NaN"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
        ] {
            let sent =
                serde_json::to_value(Binding::Double(value)).expect("a binding is written as JSON");
            assert_eq!(sent, json!({"type": "TEXT", "value": expected}));
        }
    }

    #[test]
    fn no_value_adds_fewer_bytes_than_it_says() {
        for binding in [
            Binding::Boolean(true),
            Binding::Boolean(false),
            Binding::Integer(0),
            Binding::Integer(i128::from(i64::MIN)),
            Binding::Text(""),
            Binding::Text("\"\\\u{0}\u{1F600}"),
            Binding::Bytes(&[]),
            Binding::Bytes(&[1, 2, 3]),
            Binding::Decimal("0".to_owned()),
            Binding::Double(0.0),
            Binding::Double(f64::NAN),
            Binding::Double(f64::MIN_POSITIVE),
            Binding::Instant(0),
        ] {
            let written = serde_json::to_string(&binding).expect("a binding is written as JSON");
            let numbered: u64 = format!("\"1\":{written}").len().arch_into();
            assert!(binding.least_bytes() <= numbered, "{written}");
        }
        // The shortest of all is told exactly.
        assert_eq!(Binding::Text("").least_bytes(), 30);
    }

    #[test]
    fn debug_never_shows_the_value() {
        let shown = format!("{:?}", Binding::Text("the patient's name"));
        assert_eq!(shown, "Binding { type: \"TEXT\", .. }");
    }
}
