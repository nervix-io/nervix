//! The rules a codec states for writing a field outside Nervix.
//!
//! Layer: vocabulary.
//! - **Owns.** A codec's `ENCODE <field> AS <rule>` rules, the rounding words of the coarse
//!   duration units and the internal type each rule writes.
//! - **Depends on.** Vocabulary field names and parse types.
//! - **Must not know.** Wire formats, registry validation or the codec engines that apply a rule.

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumIter};

use crate::{FieldName, ParseAsType};

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CodecEncodingRule {
    pub field: FieldName,
    pub encoding: CodecEncoding,
}

/// How a codec writes one field of a non-text internal type outside Nervix, named by its
/// `ENCODE <field> AS <rule>` clause.
///
/// `Rfc3339` and `Base64` declare the single text representation of a `DATETIME` and of `BYTES`.
/// A `DURATION` has several: `Iso8601` text, or a number of nanoseconds, microseconds,
/// milliseconds or seconds. `Iso8601` and `Nanos` carry every duration exactly; the three coarser
/// units cannot, so they carry the rounding the rule writes, or none, in which case a value that is
/// not a whole number of the unit is refused rather than changed. The variant name is the rule's
/// keyword, which its `AsRef` spells.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    EnumIter,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum CodecEncoding {
    Rfc3339,
    Base64,
    Iso8601,
    Nanos,
    Micros { rounding: Option<DurationRounding> },
    Millis { rounding: Option<DurationRounding> },
    Seconds { rounding: Option<DurationRounding> },
}

impl CodecEncoding {
    /// The innermost internal type a field under this rule holds, alone or as list elements.
    pub fn internal_type(self) -> ParseAsType {
        match self {
            Self::Rfc3339 => ParseAsType::Datetime,
            Self::Base64 => ParseAsType::Bytes,
            Self::Iso8601
            | Self::Nanos
            | Self::Micros { .. }
            | Self::Millis { .. }
            | Self::Seconds { .. } => ParseAsType::Duration,
        }
    }

    /// Whether this rule writes a duration as a number of a unit rather than as text.
    pub fn counts_units(self) -> bool {
        match self {
            Self::Nanos | Self::Micros { .. } | Self::Millis { .. } | Self::Seconds { .. } => true,
            Self::Rfc3339 | Self::Base64 | Self::Iso8601 => false,
        }
    }

    /// The rounding this rule writes. Only a unit coarser than a nanosecond takes one.
    pub fn rounding(self) -> Option<DurationRounding> {
        match self {
            Self::Micros { rounding } | Self::Millis { rounding } | Self::Seconds { rounding } => {
                rounding
            }
            Self::Rfc3339 | Self::Base64 | Self::Iso8601 | Self::Nanos => None,
        }
    }

    /// Whether this rule takes a rounding word: a unit coarser than a nanosecond, whose values a
    /// rule may need to round.
    pub fn takes_rounding(self) -> bool {
        match self {
            Self::Micros { .. } | Self::Millis { .. } | Self::Seconds { .. } => true,
            Self::Rfc3339 | Self::Base64 | Self::Iso8601 | Self::Nanos => false,
        }
    }

    /// This rule with `rounding` in place of its own, or `None` for a rule that takes no rounding
    /// word.
    pub fn with_rounding(self, rounding: Option<DurationRounding>) -> Option<Self> {
        match self {
            Self::Micros { .. } => Some(Self::Micros { rounding }),
            Self::Millis { .. } => Some(Self::Millis { rounding }),
            Self::Seconds { .. } => Some(Self::Seconds { rounding }),
            Self::Rfc3339 | Self::Base64 | Self::Iso8601 | Self::Nanos => None,
        }
    }
}

impl std::fmt::Display for CodecEncoding {
    /// The rule as `ENCODE <field> AS` writes it: its keyword, and a coarse unit's rounding word
    /// after it, such as `SECONDS ROUND`.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_ref())?;
        if let Some(rounding) = self.rounding() {
            write!(formatter, " {}", rounding.as_ref())?;
        }
        Ok(())
    }
}

/// The direction a `MICROS`, `MILLIS` or `SECONDS` rule moves a duration that is not a whole
/// number of its unit: `ROUND` to the nearest, away from zero from halfway, `CEIL` up and `FLOOR`
/// down. A rule without one refuses such a value.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    EnumIter,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum DurationRounding {
    Round,
    Ceil,
    Floor,
}
