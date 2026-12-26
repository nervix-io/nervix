//! Why a mapped row cannot become an OTLP record, and the rejection the host delivers for it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The rules a mapped value can break, each typed with the key it was mapped to and
//!   worded once, the message and field of the rejection a refused row becomes, and the failure of
//!   a preparation whose own observed time breaks one.
//! - **Depends on.** The connector contract's rejections and write failures, vocabulary values, and
//!   the parent module's value errors.
//! - **Must not know.** How a record is built, encoded or sent, the host's retries, or another
//!   connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::Report;
use nervix_connector::{EmitterRecordPosition, EmitterWriteError, RejectedEmitterMember};
use nervix_connector_otel_declarations::{
    histogram_fields, log_fields, number_fields, trace_fields,
};
use nervix_models::{ConnectorKind, FieldPath, MappedValueType, Timestamp};
use thiserror::Error;

use super::{OtelValueError, OtlpEncoder};

/// The rule a mapped value breaks, with the key it was mapped to. A rule only one key can break
/// names that key itself, so a refusal never pairs a key with another key's rule.
///
/// Each rule reads as the sentence its rejection delivers, which names the key and never the value.
/// [`Self::Value`] and [`Self::Attribute`] name only the key: the [`OtelValueError`] beneath them
/// is the rule, and its sentence is the one delivered.
#[derive(Debug, Error, PartialEq, Eq)]
pub(super) enum OtelRecordError {
    /// The host's projection has no column where the plan placed this key's.
    #[error("OTEL VALUES output omitted key '{key}'")]
    OmittedValue { key: &'static str },
    /// The host's projection has no column where the plan placed this attribute's.
    #[error("OTEL ATTRIBUTES output omitted key '{key}'")]
    OmittedAttribute { key: String },
    /// The emitter maps nothing to a key every histogram point requires.
    #[error("OTEL VALUES requires key '{key}'")]
    UnmappedValue { key: &'static str },
    #[error("OTEL metric VALUES requires key '{key}'", key = number_fields::VALUE.key)]
    UnmappedMetricValue,
    #[error("OTEL VALUES key '{key}' cannot be NULL")]
    NullValue { key: &'static str },
    #[error("OTEL metric value cannot be NULL")]
    NullMetricValue,
    #[error("OTEL {key} cannot contain NULL elements")]
    NullElement { key: &'static str },
    #[error("OTEL VALUES key '{key}' is not {expected}")]
    ValueType {
        key: &'static str,
        expected: MappedValueType,
    },
    #[error("OTEL {key} is not I32", key = log_fields::SEVERITY_NUMBER.key)]
    SeverityNumberType,
    #[error(
        "OTEL {key} must be in the range 0..=24",
        key = log_fields::SEVERITY_NUMBER.key
    )]
    SeverityNumberRange,
    #[error(
        "OTEL span {key} must be INTERNAL, SERVER, CLIENT, PRODUCER, or CONSUMER",
        key = trace_fields::KIND.key
    )]
    SpanKind,
    #[error(
        "OTEL span {key} must be UNSET, OK, or ERROR",
        key = trace_fields::STATUS_CODE.key
    )]
    SpanStatusCode,
    /// A trace or span identifier of another length, or with a character that is no digit.
    #[error("OTEL {key} must contain exactly {digits} hexadecimal characters")]
    IdentifierDigits { key: &'static str, digits: usize },
    #[error("OTEL {key} cannot be all zeroes")]
    ZeroIdentifier { key: &'static str },
    #[error(
        "OTEL histogram {buckets} length must equal {bounds} length plus one",
        buckets = histogram_fields::BUCKET_COUNTS.key,
        bounds = histogram_fields::EXPLICIT_BOUNDS.key
    )]
    BucketCountsLength,
    #[error("OTEL {key} cannot be before the Unix epoch")]
    BeforeUnixEpoch { key: &'static str },
    /// OTLP cannot carry the value of a signal's own key: its [`OtelValueError`] is beneath.
    #[error("invalid value for OTEL VALUES key '{key}'")]
    Value { key: &'static str },
    /// OTLP cannot carry an attribute's value: its [`OtelValueError`] is beneath.
    #[error("invalid value for OTEL ATTRIBUTES key '{key}'")]
    Attribute { key: String },
}

impl OtelRecordError {
    /// The key whose value breaks the rule.
    fn key(&self) -> &str {
        match self {
            Self::OmittedAttribute { key } | Self::Attribute { key } => key,
            Self::OmittedValue { key }
            | Self::UnmappedValue { key }
            | Self::NullValue { key }
            | Self::NullElement { key }
            | Self::ValueType { key, .. }
            | Self::IdentifierDigits { key, .. }
            | Self::ZeroIdentifier { key }
            | Self::BeforeUnixEpoch { key }
            | Self::Value { key } => key,
            Self::UnmappedMetricValue | Self::NullMetricValue => number_fields::VALUE.key,
            Self::SeverityNumberType | Self::SeverityNumberRange => log_fields::SEVERITY_NUMBER.key,
            Self::SpanKind => trace_fields::KIND.key,
            Self::SpanStatusCode => trace_fields::STATUS_CODE.key,
            Self::BucketCountsLength => histogram_fields::BUCKET_COUNTS.key,
        }
    }

    /// The rejection the host delivers for the row this refuses. The sentence of the broken rule is
    /// rendered here, once, and nowhere while the row was converted.
    pub(super) fn rejected(
        refused: Report<Self>,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        let rule = refused.current_context();
        let connector = ConnectorKind::Otel.keyword();
        let mut path = [connector, ".", rule.key()].concat();
        // Field paths lowercase the connector's name and keep the mapped key as written.
        let (namespace, _) = path.split_at_mut(connector.len());
        namespace.make_ascii_lowercase();
        let message = match refused.downcast_ref::<OtelValueError>() {
            Some(value_rule) => value_rule.to_string(),
            None => rule.to_string(),
        };
        RejectedEmitterMember::invalid(position, occurred_at, message, [FieldPath::new(path)])
    }

    /// The failure of a whole preparation, when the time it observed breaks the rule and no row
    /// does. The host retries it and shows the rule's sentence as the emitter's failure.
    pub(super) fn failed_preparation(refused: Report<Self>) -> Report<EmitterWriteError> {
        let description = refused.current_context().to_string();
        refused
            .change_context(EmitterWriteError::Publish {
                connector: OtlpEncoder::connector_name(),
            })
            .attach_printable(description)
    }
}
