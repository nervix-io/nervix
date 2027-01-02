//! The `DECIMAL<p, s>` type a schema field declares, and the decimal value every layer passes.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The Plexus decimal type: a decimal's digits as a schema type, their canonical
//!   spelling `DECIMAL<p, s>`, and their stored and serialized forms, each checked against the
//!   bounds on the way in, so that no Model holds a precision or scale outside them.
//! - **Depends on.** `nervix-decimal`, which alone decides the bounds of a decimal's digits and owns
//!   the value, its comparison, its digits and its canonical text.
//! - **Must not know.** Arrow arrays, the VM, wire formats, codecs or any client.
//!
//! A value of the type is `nervix_decimal::DecimalValue`, re-exported here as the one semantic
//! vocabulary type every layer passes for a decimal: a literal, a branch key field or a binding is
//! never its raw unscaled integer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt;

use meticulous::ResultExt as _;
pub use nervix_decimal::{
    BytesRefusal as DecimalBytesRefusal, DecimalDigits, DecimalValue, DecimalWidth,
    DigitsRefusal as DecimalDigitsRefusal, FixedPointBounds,
    FixedPointScale as DecimalFixedPointScale, FixedPointScaleRefusal, FixedPointWriteRefusal,
    RescaleRefusal as DecimalRescaleRefusal, ScaleComparison as DecimalScaleComparison,
    TextRefusal as DecimalTextRefusal, UnscaledBytes as DecimalUnscaledBytes,
    ValueRefusal as DecimalValueRefusal, i256,
};
use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize,
    rancor::{Fallible, Source},
};
use serde::{Deserialize, Serialize};

/// The `DECIMAL<p, s>` type: a decimal of precision `p` digits in total, `s` of them after the
/// point, with `p` from 1 to 76 and `s` from 0 to `p`.
///
/// Every form of the type is decoded through the bounds check: the serde form through its fields,
/// the archived form through the same check.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
)]
#[serde(try_from = "DecimalTypeFields", into = "DecimalTypeFields")]
pub struct DecimalType {
    precision: u8,
    scale: u8,
}

/// The fields of a [`DecimalType`] as serde writes them, before the bounds are checked.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct DecimalTypeFields {
    precision: u8,
    scale: u8,
}

impl DecimalType {
    /// The type of `precision` digits, `scale` of them after the point, or the bound the pair
    /// leaves.
    pub fn new(precision: u64, scale: u64) -> Result<Self, DecimalDigitsRefusal> {
        DecimalDigits::new(precision, scale).map(Self::from)
    }

    /// How many digits the type holds in total.
    pub const fn precision(self) -> u8 {
        self.precision
    }

    /// How many of its digits come after the point.
    pub const fn scale(self) -> u8 {
        self.scale
    }

    /// The digits a value of the type is declared with.
    pub fn digits(self) -> DecimalDigits {
        DecimalDigits::new(u64::from(self.precision), u64::from(self.scale)).assured(
            "a DecimalType is built only from digits within the bounds, and every decoded form is \
             checked against them",
        )
    }

    /// The width a value of the type is stored in.
    pub fn width(self) -> DecimalWidth {
        self.digits().width()
    }
}

impl From<DecimalDigits> for DecimalType {
    fn from(digits: DecimalDigits) -> Self {
        Self {
            precision: digits.precision(),
            scale: digits.scale(),
        }
    }
}

impl TryFrom<DecimalTypeFields> for DecimalType {
    type Error = DecimalDigitsRefusal;

    fn try_from(fields: DecimalTypeFields) -> Result<Self, Self::Error> {
        Self::new(u64::from(fields.precision), u64::from(fields.scale))
    }
}

impl From<DecimalType> for DecimalTypeFields {
    fn from(decimal: DecimalType) -> Self {
        Self {
            precision: decimal.precision,
            scale: decimal.scale,
        }
    }
}

impl<D> RkyvDeserialize<DecimalType, D> for ArchivedDecimalType
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<DecimalType, D::Error> {
        let precision: u8 = self.precision.deserialize(deserializer)?;
        let scale: u8 = self.scale.deserialize(deserializer)?;
        DecimalType::new(u64::from(precision), u64::from(scale)).map_err(D::Error::new)
    }
}

impl fmt::Display for DecimalType {
    /// The canonical spelling, such as `DECIMAL<10, 2>`.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DECIMAL<{}, {}>", self.precision, self.scale)
    }
}

/// A validated fixed-point wire scale `0..=76` for `ENCODE <field> AS FIXED POINT <n>`.
///
/// Every serialized and archived form is decoded through [`DecimalFixedPointScale::new`] so no
/// Model holds a scale outside the exact decimal contract.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
)]
#[serde(try_from = "u8", into = "u8")]
pub struct FixedPointScale {
    scale: u8,
}

impl FixedPointScale {
    /// Scale zero: the integer itself, with no fractional digits.
    pub const ZERO: Self = Self { scale: 0 };

    /// The fixed-point scale `scale` names, or the bound it leaves.
    pub fn new(scale: u64) -> Result<Self, FixedPointScaleRefusal> {
        DecimalFixedPointScale::new(scale).map(Self::from)
    }

    /// How many fractional digits the wire integer carries.
    pub const fn scale(self) -> u8 {
        self.scale
    }

    /// The primitive scale value for exact fixed-point conversions.
    pub fn digits_scale(self) -> DecimalFixedPointScale {
        DecimalFixedPointScale::new(u64::from(self.scale)).assured(
            "a FixedPointScale is built only from a scale within 0..=76, and every decoded form \
             is checked against that bound",
        )
    }
}

impl From<DecimalFixedPointScale> for FixedPointScale {
    fn from(scale: DecimalFixedPointScale) -> Self {
        Self {
            scale: scale.scale(),
        }
    }
}

impl TryFrom<u8> for FixedPointScale {
    type Error = FixedPointScaleRefusal;

    fn try_from(scale: u8) -> Result<Self, Self::Error> {
        Self::new(u64::from(scale))
    }
}

impl From<FixedPointScale> for u8 {
    fn from(scale: FixedPointScale) -> Self {
        scale.scale
    }
}

impl<D> RkyvDeserialize<FixedPointScale, D> for ArchivedFixedPointScale
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<FixedPointScale, D::Error> {
        let scale: u8 = self.scale.deserialize(deserializer)?;
        FixedPointScale::new(u64::from(scale)).map_err(D::Error::new)
    }
}

impl fmt::Display for FixedPointScale {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.scale)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_decimal_type_holds_only_digits_within_the_bounds() {
        let price = DecimalType::new(10, 2).assured("ten digits, two after the point");
        assert_eq!((price.precision(), price.scale()), (10, 2));
        assert_eq!(price.to_string(), "DECIMAL<10, 2>");
        assert_eq!(price.width(), DecimalWidth::Bits128);
        assert_eq!(
            DecimalType::new(76, 0)
                .assured("the widest decimal")
                .width(),
            DecimalWidth::Bits256
        );
        assert_eq!(
            DecimalType::new(77, 0),
            Err(DecimalDigitsRefusal::Precision { precision: 77 })
        );
        assert_eq!(
            DecimalType::new(0, 0),
            Err(DecimalDigitsRefusal::Precision { precision: 0 })
        );
        assert_eq!(
            DecimalType::new(5, 6),
            Err(DecimalDigitsRefusal::Scale {
                precision: 5,
                scale: 6
            })
        );
    }

    #[test]
    fn every_decoded_form_is_checked_against_the_bounds() {
        let price = DecimalType::new(40, 4).assured("forty digits, four after the point");
        let json = serde_json::to_string(&price).assured("a decimal type serializes");
        assert_eq!(json, r#"{"precision":40,"scale":4}"#);
        assert_eq!(
            serde_json::from_str::<DecimalType>(&json).assured("its own form reads back"),
            price
        );
        for refused in [
            r#"{"precision":77,"scale":0}"#,
            r#"{"precision":0,"scale":0}"#,
            r#"{"precision":5,"scale":6}"#,
        ] {
            assert!(
                serde_json::from_str::<DecimalType>(refused).is_err(),
                "{refused}"
            );
        }
        let archived =
            rkyv::to_bytes::<rkyv::rancor::Error>(&price).assured("a decimal type archives");
        assert_eq!(
            rkyv::from_bytes::<DecimalType, rkyv::rancor::Error>(&archived)
                .assured("its own archive reads back"),
            price
        );
        let out_of_bounds = rkyv::to_bytes::<rkyv::rancor::Error>(&DecimalTypeFieldsArchive {
            precision: 9,
            scale: 10,
        })
        .assured("raw fields archive");
        assert!(rkyv::from_bytes::<DecimalType, rkyv::rancor::Error>(&out_of_bounds).is_err());
    }

    /// The archived layout of a [`DecimalType`], written without its bounds check, as a damaged
    /// archive would hold it.
    #[derive(Archive, RkyvSerialize)]
    struct DecimalTypeFieldsArchive {
        precision: u8,
        scale: u8,
    }
}
