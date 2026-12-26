//! The AMQP Basic properties of one prepared message.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Exact conversion of a retained record envelope to AMQP properties and typed refusals.
//! - **Depends on.** Connector records, declared RabbitMQ property types and Lapin wire values.
//! - **Must not know.** Models, expression evaluation, graph ownership or host retry policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns AMQP property conversion")
)]

use error_stack::{Report, ResultExt as _};
use lapin::{BasicProperties, types::ShortString};
use nervix_connector::{EmitterRecord, PropertyValue};
use nervix_connector_rabbitmq_declarations::RabbitMqProperty;
use nervix_models::PropertyType;
use thiserror::Error;

use super::{RabbitMqChannel, RabbitMqMessage};

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "AMQP timestamps carry whole Unix seconds")
)]
const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// A record whose envelope AMQP cannot carry is refused before any transport write.
#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the publisher rejects this record before transport admission"
    )
)]
pub(super) enum RabbitMqPropertyError {
    #[error("TIMESTAMP must be a nonnegative whole Unix second")]
    TimestampUnrepresentable,
    #[error(
        "PROPERTIES key '{name}' has {bytes} UTF-8 bytes, exceeding the AMQP short-string limit"
    )]
    StringTooLong { name: &'static str, bytes: usize },
    #[error("PROPERTIES key '{name}' requires {expected}, received {actual}")]
    InvalidType {
        name: &'static str,
        expected: PropertyType,
        actual: PropertyType,
    },
    #[error("no AMQP property conversion is declared for '{name}'")]
    UnmappedProperty { name: &'static str },
}

impl RabbitMqMessage {
    /// Converts once when a record becomes a message; every channel attempt retains this result.
    pub(super) fn properties(
        record: &EmitterRecord,
    ) -> error_stack::Result<BasicProperties, RabbitMqPropertyError> {
        let mut properties = RabbitMqChannel::properties(&record.headers);
        if record.envelope.persistent {
            properties = properties.with_delivery_mode(2);
        }
        if let Some(timestamp) = record.envelope.timestamp {
            let nanos = timestamp.unix_nanos();
            if nanos < 0 || nanos % NANOS_PER_SECOND != 0 {
                return Err(Report::new(RabbitMqPropertyError::TimestampUnrepresentable));
            }
            let seconds = u64::try_from(nanos / NANOS_PER_SECOND)
                .change_context(RabbitMqPropertyError::TimestampUnrepresentable)?;
            properties = properties.with_timestamp(seconds);
        }
        // The host admits each of the ten declared keys at most once, bounding these lookups.
        for property in &record.envelope.properties {
            let name = property.name;
            let declared = RabbitMqProperty::from_name(name)
                .ok_or_else(|| Report::new(RabbitMqPropertyError::UnmappedProperty { name }))?;
            let expected = declared.declaration().ty;
            let actual = property.value.ty();
            if actual != expected {
                return Err(Report::new(RabbitMqPropertyError::InvalidType {
                    name,
                    expected,
                    actual,
                }));
            }
            properties = match declared {
                RabbitMqProperty::ContentType => {
                    properties.with_content_type(short_string(name, &property.value)?)
                }
                RabbitMqProperty::ContentEncoding => {
                    properties.with_content_encoding(short_string(name, &property.value)?)
                }
                RabbitMqProperty::MessageId => {
                    properties.with_message_id(short_string(name, &property.value)?)
                }
                RabbitMqProperty::CorrelationId => {
                    properties.with_correlation_id(short_string(name, &property.value)?)
                }
                RabbitMqProperty::ReplyTo => {
                    properties.with_reply_to(short_string(name, &property.value)?)
                }
                RabbitMqProperty::Expiration => {
                    properties.with_expiration(short_string(name, &property.value)?)
                }
                RabbitMqProperty::Priority => match &property.value {
                    PropertyValue::U8(value) => properties.with_priority(*value),
                    _ => {
                        return Err(Report::new(RabbitMqPropertyError::UnmappedProperty {
                            name,
                        }));
                    }
                },
                RabbitMqProperty::Type => {
                    properties.with_type(short_string(name, &property.value)?)
                }
                RabbitMqProperty::AppId => {
                    properties.with_app_id(short_string(name, &property.value)?)
                }
                RabbitMqProperty::UserId => {
                    properties.with_user_id(short_string(name, &property.value)?)
                }
            };
        }
        Ok(properties)
    }
}

fn short_string(
    name: &'static str,
    value: &PropertyValue,
) -> error_stack::Result<ShortString, RabbitMqPropertyError> {
    let PropertyValue::String(value) = value else {
        return Err(Report::new(RabbitMqPropertyError::UnmappedProperty {
            name,
        }));
    };
    ShortString::try_new(value).change_context(RabbitMqPropertyError::StringTooLong {
        name,
        bytes: value.len(),
    })
}
