//! The rules a codec states for reading and writing a field outside Nervix, and schemaful codec
//! alterations.
//!
//! Layer: vocabulary.
//! - **Owns.** A codec's `ENCODE <field> AS <rule>` rules, the rounding words of the coarse
//!   duration units, fixed-point scales, the internal type each rule applies to, and kinded
//!   `ALTER WIRE JSON|CBOR|AVRO CODEC` Models and application.
//! - **Depends on.** Vocabulary names, parse types, fixed-point scales and `CreateCodec`.
//! - **Must not know.** Wire formats' runtime encoders/decoders or registry validation.

use error_stack::Report;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumIter};
use thiserror::Error;

use crate::{
    CodecName, CodecWireFormat, CreateCodec, FieldName, FixedPointScale, ParseAsType, SchemaName,
    WireSchemaName,
};

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CodecEncodingRule {
    pub field: FieldName,
    pub encoding: CodecEncoding,
}

/// How a codec reads and writes one field of a non-text internal type outside Nervix, named by its
/// `ENCODE <field> AS <rule>` clause.
///
/// `Rfc3339` and `Base64` declare the single text representation of a `DATETIME` and of `BYTES`.
/// A `DURATION` has several: `Iso8601` text, or a number of nanoseconds, microseconds,
/// milliseconds or seconds. `Iso8601` and `Nanos` carry every duration exactly; the three coarser
/// units cannot, so they carry the rounding the rule writes, or none, in which case a value that is
/// not a whole number of the unit is refused rather than changed. `FixedPoint` maps an exact
/// `DECIMAL<p, s>` to and from a wire integer scaled by `10^scale`. The variant name is the rule's
/// keyword phrase, which its `AsRef` spells.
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
    Micros {
        rounding: Option<DurationRounding>,
    },
    Millis {
        rounding: Option<DurationRounding>,
    },
    Seconds {
        rounding: Option<DurationRounding>,
    },
    #[strum(serialize = "FIXED POINT")]
    FixedPoint {
        scale: FixedPointScale,
    },
}

impl CodecEncoding {
    /// Whether this rule applies to an innermost internal scalar type `ty`.
    pub fn matches_internal_type(self, ty: &ParseAsType) -> bool {
        match self {
            Self::Rfc3339 => *ty == ParseAsType::Datetime,
            Self::Base64 => *ty == ParseAsType::Bytes,
            Self::Iso8601
            | Self::Nanos
            | Self::Micros { .. }
            | Self::Millis { .. }
            | Self::Seconds { .. } => *ty == ParseAsType::Duration,
            Self::FixedPoint { .. } => matches!(ty, ParseAsType::Decimal(_)),
        }
    }

    /// The Plexus name of the internal type a field under this rule holds, alone or as list
    /// elements.
    pub fn expected_internal_type_name(self) -> &'static str {
        match self {
            Self::Rfc3339 => "DATETIME",
            Self::Base64 => "BYTES",
            Self::Iso8601
            | Self::Nanos
            | Self::Micros { .. }
            | Self::Millis { .. }
            | Self::Seconds { .. } => "DURATION",
            Self::FixedPoint { .. } => "DECIMAL",
        }
    }

    /// Whether this rule writes a duration as a number of a unit rather than as text.
    pub fn counts_units(self) -> bool {
        match self {
            Self::Nanos | Self::Micros { .. } | Self::Millis { .. } | Self::Seconds { .. } => true,
            Self::Rfc3339 | Self::Base64 | Self::Iso8601 | Self::FixedPoint { .. } => false,
        }
    }

    /// Whether this rule governs a `DURATION` field.
    pub fn is_duration(self) -> bool {
        matches!(
            self,
            Self::Iso8601
                | Self::Nanos
                | Self::Micros { .. }
                | Self::Millis { .. }
                | Self::Seconds { .. }
        )
    }

    /// The fixed-point wire scale when this rule is `FIXED POINT <n>`.
    pub fn fixed_point_scale(self) -> Option<FixedPointScale> {
        match self {
            Self::FixedPoint { scale } => Some(scale),
            Self::Rfc3339
            | Self::Base64
            | Self::Iso8601
            | Self::Nanos
            | Self::Micros { .. }
            | Self::Millis { .. }
            | Self::Seconds { .. } => None,
        }
    }

    /// Whether this rule takes a fixed-point scale.
    pub fn takes_fixed_point_scale(self) -> bool {
        matches!(self, Self::FixedPoint { .. })
    }

    /// This rule with `scale` in place of its own, or `None` for a rule that takes no fixed-point
    /// scale.
    pub fn with_fixed_point_scale(self, scale: FixedPointScale) -> Option<Self> {
        match self {
            Self::FixedPoint { .. } => Some(Self::FixedPoint { scale }),
            Self::Rfc3339
            | Self::Base64
            | Self::Iso8601
            | Self::Nanos
            | Self::Micros { .. }
            | Self::Millis { .. }
            | Self::Seconds { .. } => None,
        }
    }

    /// The rounding this rule writes. Only a unit coarser than a nanosecond takes one.
    pub fn rounding(self) -> Option<DurationRounding> {
        match self {
            Self::Micros { rounding } | Self::Millis { rounding } | Self::Seconds { rounding } => {
                rounding
            }
            Self::Rfc3339
            | Self::Base64
            | Self::Iso8601
            | Self::Nanos
            | Self::FixedPoint { .. } => None,
        }
    }

    /// Whether this rule takes a rounding word: a unit coarser than a nanosecond, whose values a
    /// rule may need to round.
    pub fn takes_rounding(self) -> bool {
        match self {
            Self::Micros { .. } | Self::Millis { .. } | Self::Seconds { .. } => true,
            Self::Rfc3339
            | Self::Base64
            | Self::Iso8601
            | Self::Nanos
            | Self::FixedPoint { .. } => false,
        }
    }

    /// This rule with `rounding` in place of its own, or `None` for a rule that takes no rounding
    /// word.
    pub fn with_rounding(self, rounding: Option<DurationRounding>) -> Option<Self> {
        match self {
            Self::Micros { .. } => Some(Self::Micros { rounding }),
            Self::Millis { .. } => Some(Self::Millis { rounding }),
            Self::Seconds { .. } => Some(Self::Seconds { rounding }),
            Self::Rfc3339
            | Self::Base64
            | Self::Iso8601
            | Self::Nanos
            | Self::FixedPoint { .. } => None,
        }
    }
}

impl std::fmt::Display for CodecEncoding {
    /// The rule as `ENCODE <field> AS` writes it: its keyword, a coarse unit's rounding word
    /// after it such as `SECONDS ROUND`, or `FIXED POINT <n>`.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_ref())?;
        if let Some(rounding) = self.rounding() {
            write!(formatter, " {}", rounding.as_ref())?;
        }
        if let Some(scale) = self.fixed_point_scale() {
            write!(formatter, " {scale}")?;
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

/// The schemaful wire format named in an `ALTER WIRE <FORMAT> CODEC` head.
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
pub enum WireCodecKind {
    Json,
    Cbor,
    Avro,
}

impl WireCodecKind {
    /// The Plexus head phrase for this schemaful codec kind, such as `WIRE JSON`.
    pub const fn head_phrase(self) -> &'static str {
        match self {
            Self::Json => "WIRE JSON",
            Self::Cbor => "WIRE CBOR",
            Self::Avro => "WIRE AVRO",
        }
    }
}

/// `ALTER WIRE JSON|CBOR|AVRO CODEC <name> <operation>, ...`: alters a stored schemaful codec
/// while preserving its wire format kind.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AlterCodec {
    pub kind: WireCodecKind,
    pub codec: CodecName,
    pub operations: Vec<AlterCodecOperation>,
}

/// One operation inside `ALTER WIRE JSON|CBOR|AVRO CODEC`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum AlterCodecOperation {
    /// `SET WIRE SCHEMA <wire_schema>`: replaces the referenced wire schema of the same format.
    SetWireSchema { wire_schema: WireSchemaName },
    /// `SET SCHEMA <schema>`: replaces the target internal schema.
    SetSchema { schema: SchemaName },
    /// `SET ENCODE <field> AS <rule>`: sets or replaces the encoding rule for `<field>`.
    SetEncode { rule: CodecEncodingRule },
    /// `DROP ENCODE <field>`: removes the encoding rule for `<field>`.
    DropEncode { field: FieldName },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "applying a codec alteration is a pure vocabulary check returning a typed refusal"
    )
)]
pub enum AlterCodecError {
    #[error("ALTER targets codec '{requested}', but the stored codec is '{stored}'")]
    CodecNameMismatch {
        requested: CodecName,
        stored: CodecName,
    },
    #[error(
        "the stored codec is {stored}, so ALTER {} CODEC cannot alter it",
        requested.head_phrase()
    )]
    KindMismatch {
        requested: WireCodecKind,
        stored: &'static str,
    },
    #[error("codec '{codec}' has no encoding rule for field '{field}' to drop")]
    EncodingRuleNotFound { codec: CodecName, field: FieldName },
}

impl<Version> CreateCodec<Version> {
    fn stored_kind_label(&self) -> &'static str {
        match &self.wire_format {
            CodecWireFormat::Json { .. } => "WIRE JSON",
            CodecWireFormat::Cbor { .. } => "WIRE CBOR",
            CodecWireFormat::Avro { .. } => "WIRE AVRO",
            CodecWireFormat::Syslog => "SYSLOG",
            CodecWireFormat::JaqNative { .. } => "JAQ",
            CodecWireFormat::Protobuf(_) => "PROTOBUF",
        }
    }

    pub fn apply_alter(&mut self, alter: &AlterCodec) -> error_stack::Result<(), AlterCodecError> {
        if self.name != alter.codec {
            return Err(Report::new(AlterCodecError::CodecNameMismatch {
                requested: alter.codec.clone(),
                stored: self.name.clone(),
            }));
        }
        let stored_kind = self.stored_kind_label();
        let wire_schema_slot = match (alter.kind, &mut self.wire_format) {
            (WireCodecKind::Json, CodecWireFormat::Json { wire_schema })
            | (WireCodecKind::Cbor, CodecWireFormat::Cbor { wire_schema })
            | (WireCodecKind::Avro, CodecWireFormat::Avro { wire_schema }) => wire_schema,
            _ => {
                return Err(Report::new(AlterCodecError::KindMismatch {
                    requested: alter.kind,
                    stored: stored_kind,
                }));
            }
        };
        for operation in &alter.operations {
            match operation {
                AlterCodecOperation::SetWireSchema { wire_schema } => {
                    *wire_schema_slot = wire_schema.clone();
                }
                AlterCodecOperation::SetSchema { schema } => {
                    self.schema = schema.clone();
                }
                AlterCodecOperation::SetEncode { rule } => {
                    if let Some(existing) = self
                        .encoding_rules
                        .iter_mut()
                        .find(|existing| existing.field == rule.field)
                    {
                        existing.encoding = rule.encoding;
                    } else {
                        self.encoding_rules.push(rule.clone());
                    }
                }
                AlterCodecOperation::DropEncode { field } => {
                    let Some(index) = self
                        .encoding_rules
                        .iter()
                        .position(|existing| existing.field == *field)
                    else {
                        return Err(Report::new(AlterCodecError::EncodingRuleNotFound {
                            codec: self.name.clone(),
                            field: field.clone(),
                        }));
                    };
                    self.encoding_rules.remove(index);
                }
            }
        }
        Ok(())
    }
}
