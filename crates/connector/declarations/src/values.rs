//! Closed `VALUES { <key> = <expression>, ... }` field declarations and exact mapped value types.
//!
//! Layer: connector declarations.
//! - **Owns.** The mapped value section and type families, per-field presence and value rules,
//!   closed value shape tables, and unsupported feature notes declared by an emitter entity.
//! - **Depends on.** Emitter entity kinds and, behind the `arrow` feature, Arrow schema types.
//! - **Must not know.** Expressions, AST/Model types, registry decisions or OTLP/driver encoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns closed VALUES declarations in the declaration contract"
    )
)]

#[cfg(feature = "arrow")]
use arrow_schema::{DataType, TimeUnit};

use crate::{EmitterEntityKind, const_str_eq};

/// The group in which a statement declares a mapping. Keys in separate groups are independent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum MappedValueSection {
    Values,
    Attributes,
    Resource,
    Labels,
    #[strum(serialize = "DOCUMENT ID")]
    DocumentId,
}

/// An exact type or a declared type family, without coercion between its members.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display, strum::IntoStaticStr)]
pub enum MappedValueType {
    #[strum(serialize = "STRING")]
    String,
    #[strum(serialize = "I32")]
    I32,
    #[strum(serialize = "U64")]
    U64,
    #[strum(serialize = "F32 or F64")]
    Float,
    #[strum(serialize = "DATETIME")]
    Datetime,
    #[strum(serialize = "an integer-family value")]
    Integer,
    #[strum(serialize = "an integer-family or F64 value")]
    IntegerOrF64,
    #[strum(serialize = "an integer-family, F32, or F64 value")]
    Number,
    #[strum(serialize = "a U64 ARRAY or VEC")]
    U64Sequence,
    #[strum(serialize = "an F32 or F64 ARRAY or VEC")]
    FloatSequence,
    #[strum(serialize = "a string, boolean, number, datetime or an ARRAY or VEC of those")]
    Attribute,
    #[strum(serialize = "a literal string, boolean, I64, F64, null or ARRAY")]
    Literal,
    /// Every Plexus scalar and every `ARRAY` or `VEC` of those; the store's `StoreEncodings` then
    /// decides which of them it holds.
    #[strum(serialize = "a Plexus scalar, ARRAY or VEC")]
    Column,
}

impl MappedValueType {
    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::String, Self::String)
                | (Self::I32, Self::I32)
                | (Self::U64, Self::U64)
                | (Self::Float, Self::Float)
                | (Self::Datetime, Self::Datetime)
                | (Self::Integer, Self::Integer)
                | (Self::IntegerOrF64, Self::IntegerOrF64)
                | (Self::Number, Self::Number)
                | (Self::U64Sequence, Self::U64Sequence)
                | (Self::FloatSequence, Self::FloatSequence)
                | (Self::Attribute, Self::Attribute)
                | (Self::Literal, Self::Literal)
                | (Self::Column, Self::Column)
        )
    }

    #[cfg(feature = "arrow")]
    /// Whether an expression's inferred Arrow type is in this declaration's exact domain.
    pub fn admits(self, actual: &DataType) -> bool {
        match self {
            Self::String => *actual == DataType::Utf8,
            Self::I32 => *actual == DataType::Int32,
            Self::U64 => *actual == DataType::UInt64,
            Self::Float => matches!(actual, DataType::Float32 | DataType::Float64),
            Self::Datetime => matches!(actual, DataType::Timestamp(TimeUnit::Nanosecond, _)),
            Self::Integer => matches!(
                actual,
                DataType::UInt8
                    | DataType::Int8
                    | DataType::UInt16
                    | DataType::Int16
                    | DataType::UInt32
                    | DataType::Int32
                    | DataType::UInt64
                    | DataType::Int64
            ),
            Self::IntegerOrF64 => Self::Integer.admits(actual) || *actual == DataType::Float64,
            Self::Number => {
                Self::Integer.admits(actual)
                    || matches!(actual, DataType::Float32 | DataType::Float64)
            }
            Self::U64Sequence => {
                if let Some(element) = Self::sequence_element(actual) {
                    Self::U64.admits(element)
                } else {
                    false
                }
            }
            Self::FloatSequence => {
                if let Some(element) = Self::sequence_element(actual) {
                    matches!(element, DataType::Float32 | DataType::Float64)
                } else {
                    false
                }
            }
            Self::Literal => {
                if matches!(
                    actual,
                    DataType::Utf8
                        | DataType::Boolean
                        | DataType::Int64
                        | DataType::Float64
                        | DataType::Null
                ) {
                    return true;
                }
                if let Some(element) = Self::sequence_element(actual) {
                    self.admits(element)
                } else {
                    false
                }
            }
            Self::Attribute | Self::Column => {
                if Self::Number.admits(actual)
                    || Self::Datetime.admits(actual)
                    || matches!(actual, DataType::Utf8 | DataType::Boolean)
                {
                    return true;
                }
                if self == Self::Column
                    && matches!(
                        actual,
                        DataType::Binary
                            | DataType::Duration(TimeUnit::Nanosecond)
                            | DataType::Decimal128(_, _)
                            | DataType::Decimal256(_, _)
                    )
                {
                    return true;
                }
                if let Some(element) = Self::sequence_element(actual) {
                    self.admits(element)
                } else {
                    false
                }
            }
        }
    }

    #[cfg(feature = "arrow")]
    fn sequence_element(actual: &DataType) -> Option<&DataType> {
        match actual {
            DataType::List(element) | DataType::FixedSizeList(element, _) => {
                Some(element.data_type())
            }
            _ => None,
        }
    }
}

/// Whether a closed `VALUES` mapping must occur in the statement. Required fields also refuse NULL
/// records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum ValueFieldPresence {
    #[strum(serialize = "required")]
    Required,
    #[strum(serialize = "optional")]
    Optional,
    #[strum(serialize = "required for DELTA; optional otherwise")]
    Delta,
}

impl ValueFieldPresence {
    pub const fn is_required(self, delta: bool) -> bool {
        match self {
            Self::Required => true,
            Self::Optional => false,
            Self::Delta => delta,
        }
    }

    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Required, Self::Required)
                | (Self::Optional, Self::Optional)
                | (Self::Delta, Self::Delta)
        )
    }
}

/// A closed `VALUES` field's type and value domain belong together, so a rule cannot contradict
/// its type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueFieldRule {
    String,
    Timestamp,
    SeverityNumber,
    TraceId,
    SpanId,
    SpanKind,
    StatusCode,
    IntegerOrF64,
    Number,
    Count,
    Float,
    BucketCounts,
    ExplicitBounds,
}

impl ValueFieldRule {
    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::String, Self::String)
                | (Self::Timestamp, Self::Timestamp)
                | (Self::SeverityNumber, Self::SeverityNumber)
                | (Self::TraceId, Self::TraceId)
                | (Self::SpanId, Self::SpanId)
                | (Self::SpanKind, Self::SpanKind)
                | (Self::StatusCode, Self::StatusCode)
                | (Self::IntegerOrF64, Self::IntegerOrF64)
                | (Self::Number, Self::Number)
                | (Self::Count, Self::Count)
                | (Self::Float, Self::Float)
                | (Self::BucketCounts, Self::BucketCounts)
                | (Self::ExplicitBounds, Self::ExplicitBounds)
        )
    }

    pub fn admits_integer(self, value: i128) -> bool {
        match self {
            Self::SeverityNumber => (0..=24).contains(&value),
            _ => true,
        }
    }

    pub fn admits_string(self, value: &str) -> bool {
        match self {
            Self::TraceId => Self::admits_hex_id(value, 16),
            Self::SpanId => Self::admits_hex_id(value, 8),
            Self::SpanKind => matches!(
                value,
                "SERVER" | "CLIENT" | "INTERNAL" | "PRODUCER" | "CONSUMER"
            ),
            Self::StatusCode => matches!(value, "OK" | "ERROR" | "UNSET"),
            _ => true,
        }
    }

    fn admits_hex_id(value: &str, byte_len: usize) -> bool {
        value.len() == byte_len * 2
            && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            && value.bytes().any(|byte| byte != b'0')
    }

    pub const fn value_type(self) -> MappedValueType {
        match self {
            Self::String | Self::TraceId | Self::SpanId | Self::SpanKind | Self::StatusCode => {
                MappedValueType::String
            }
            Self::Timestamp => MappedValueType::Datetime,
            Self::SeverityNumber => MappedValueType::I32,
            Self::IntegerOrF64 => MappedValueType::IntegerOrF64,
            Self::Number => MappedValueType::Number,
            Self::Count => MappedValueType::U64,
            Self::Float => MappedValueType::Float,
            Self::BucketCounts => MappedValueType::U64Sequence,
            Self::ExplicitBounds => MappedValueType::FloatSequence,
        }
    }

    /// The current record constraint, including relationships with another field.
    pub const fn constraint(self) -> &'static str {
        match self {
            Self::String => "no additional value constraint",
            Self::Timestamp => "not before the Unix epoch",
            Self::SeverityNumber => "0..=24",
            Self::TraceId => "32 hexadecimal characters; not all zero",
            Self::SpanId => "16 hexadecimal characters; not all zero",
            Self::SpanKind => "SERVER, CLIENT, INTERNAL, PRODUCER or CONSUMER; case-sensitive",
            Self::StatusCode => "OK, ERROR or UNSET; case-sensitive",
            Self::IntegerOrF64 => "no additional value constraint",
            Self::Number => "integer values must fit I64; floating-point values use OTLP as_double",
            Self::Count => "the complete U64 range",
            Self::Float => "no additional value constraint",
            Self::BucketCounts => "no NULL elements; length equals explicit_bounds length plus one",
            Self::ExplicitBounds => "no NULL elements",
        }
    }
}

/// One public field in an emitter entity's closed `VALUES` table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedValueField {
    pub key: &'static str,
    pub presence: ValueFieldPresence,
    pub rule: ValueFieldRule,
}

impl ClosedValueField {
    pub const fn const_eq(&self, other: &Self) -> bool {
        const_str_eq(self.key, other.key)
            && self.presence.const_eq(other.presence)
            && self.rule.const_eq(other.rule)
    }
}

/// One shape of closed `VALUES` fields an emitter entity accepts (for example, `OTEL METRICS`
/// declares one shape for `GAUGE / SUM` and one for `HISTOGRAM`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueShapeDeclaration {
    pub shape: &'static str,
    pub fields: &'static [ClosedValueField],
}

impl ValueShapeDeclaration {
    pub fn field(&self, key: &str) -> Option<&'static ClosedValueField> {
        self.fields.iter().find(|field| field.key == key)
    }

    pub const fn const_eq(&self, other: &Self) -> bool {
        if !const_str_eq(self.shape, other.shape) || self.fields.len() != other.fields.len() {
            return false;
        }
        let mut index = 0;
        while index < self.fields.len() {
            if !self.fields[index].const_eq(&other.fields[index]) {
                return false;
            }
            index += 1;
        }
        true
    }
}

/// A protocol feature an emitter's closed `VALUES` table cannot express, with its public reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsupportedValueFeature {
    pub feature: &'static str,
    pub reason: &'static str,
}

impl UnsupportedValueFeature {
    pub const fn const_eq(&self, other: &Self) -> bool {
        const_str_eq(self.feature, other.feature) && const_str_eq(self.reason, other.reason)
    }
}

/// The complete closed `VALUES` contract declared for one emitter entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmitterValuesDeclaration {
    pub entity: EmitterEntityKind,
    pub shapes: &'static [ValueShapeDeclaration],
    pub attributes_type: Option<MappedValueType>,
    pub resource_type: Option<MappedValueType>,
    pub labels_type: Option<MappedValueType>,
    pub attributes_encoding: &'static str,
    pub resource_encoding: &'static str,
    pub unsupported: &'static [UnsupportedValueFeature],
}

const fn const_opt_mapped_value_type_eq(
    left: Option<MappedValueType>,
    right: Option<MappedValueType>,
) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.const_eq(right),
        (None, None) => true,
        _ => false,
    }
}

impl EmitterValuesDeclaration {
    /// Look up one shape by its declared label.
    pub const fn shape(&self, shape: &str) -> Option<&'static ValueShapeDeclaration> {
        let mut index = 0;
        while index < self.shapes.len() {
            if const_str_eq(self.shapes[index].shape, shape) {
                return Some(&self.shapes[index]);
            }
            index += 1;
        }
        None
    }

    pub const fn const_eq(&self, other: &Self) -> bool {
        if !self.entity.const_eq(other.entity)
            || self.shapes.len() != other.shapes.len()
            || !const_opt_mapped_value_type_eq(self.attributes_type, other.attributes_type)
            || !const_opt_mapped_value_type_eq(self.resource_type, other.resource_type)
            || !const_opt_mapped_value_type_eq(self.labels_type, other.labels_type)
            || !const_str_eq(self.attributes_encoding, other.attributes_encoding)
            || !const_str_eq(self.resource_encoding, other.resource_encoding)
            || self.unsupported.len() != other.unsupported.len()
        {
            return false;
        }
        let mut index = 0;
        while index < self.shapes.len() {
            if !self.shapes[index].const_eq(&other.shapes[index]) {
                return false;
            }
            index += 1;
        }
        let mut index = 0;
        while index < self.unsupported.len() {
            if !self.unsupported[index].const_eq(&other.unsupported[index]) {
                return false;
            }
            index += 1;
        }
        true
    }
}
