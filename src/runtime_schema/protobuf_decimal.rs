//! Exact numeric projection at the protobuf codec boundary.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Keeping the binary number a protobuf field stores and checking that a number
//!   supplied by a caller fits the field without changing value.
//! - **Depends on.** Protobuf reflection, JSON and exact decimal arithmetic.
//! - **Must not know.** The connector that uses a message or the graph that consumes its row.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "checks protobuf's exact numeric representation")
)]

use std::str::FromStr;

use bigdecimal::BigDecimal;
use prost_reflect::{MapKey, ReflectMessage as _, Value};
use serde_json::value::{RawValue, Serializer as JsonSerializer};

use super::*;

pub(super) fn decode(
    descriptor: &MessageDescriptor,
    payload: &[u8],
) -> error_stack::Result<JsonValue, RuntimeSchemaError> {
    let message = decode_protobuf_message(descriptor, payload)?;
    let options = ProtobufSerializeOptions::new()
        .use_proto_field_name(true)
        .stringify_64_bit_integers(false);
    // The value serializer widens an f32 to its exact f64 value, preserving its bits. The
    // text serializer would print the shortest spelling that reads back to the f32.
    message
        .serialize_with_options(JsonSerializer, &options)
        .map_err(|source| {
            Report::new(RuntimeSchemaError::ProtobufJson {
                message: descriptor.full_name().to_string(),
                operation: ProtobufJsonOperation::SerializeMessage,
                source,
            })
        })
}

pub(super) fn encode(
    descriptor: &MessageDescriptor,
    raw: &RawValue,
) -> error_stack::Result<Vec<u8>, RuntimeSchemaError> {
    let message = parse_protobuf_json(descriptor, raw.get().as_bytes())?;
    check_message(&message, raw, descriptor.full_name())?;
    encode_protobuf_message(&message, descriptor.full_name())
}

fn check_message(
    message: &DynamicMessage,
    raw: &RawValue,
    location: &str,
) -> error_stack::Result<(), RuntimeSchemaError> {
    let descriptor = message.descriptor();
    match descriptor.full_name() {
        "google.protobuf.FloatValue"
        | "google.protobuf.DoubleValue"
        | "google.protobuf.Int32Value"
        | "google.protobuf.Int64Value"
        | "google.protobuf.UInt32Value"
        | "google.protobuf.UInt64Value" => {
            return check_named(message, "value", raw, location);
        }
        "google.protobuf.Struct" => return check_named(message, "fields", raw, location),
        "google.protobuf.ListValue" => return check_named(message, "values", raw, location),
        "google.protobuf.Value" => {
            let field = match raw.get().as_bytes().first() {
                Some(b'-' | b'0'..=b'9') => "number_value",
                Some(b'{') => "struct_value",
                Some(b'[') => "list_value",
                _ => return Ok(()),
            };
            return check_named(message, field, raw, location);
        }
        "google.protobuf.Any" => return check_any(message, raw, location),
        _ => {}
    }
    if !raw.get().starts_with('{') {
        // Well-known text or scalar forms have no approximate number in their wire view.
        return Ok(());
    }
    let fields = serde_json::from_str::<HashMap<String, &RawValue>>(raw.get())
        .change_context_lazy(|| inexact(location))?;
    for (name, value) in fields {
        if let Some(field) = descriptor
            .get_field_by_name(&name)
            .or_else(|| descriptor.get_field_by_json_name(&name))
        {
            let location = format!("{location}.{}", field.name());
            check_value(message.get_field(&field).as_ref(), value, &location)?;
        }
    }
    Ok(())
}

fn check_any(
    message: &DynamicMessage,
    raw: &RawValue,
    location: &str,
) -> error_stack::Result<(), RuntimeSchemaError> {
    let Some(type_url) = message.get_field_by_name("type_url") else {
        return Err(Report::new(inexact(location)));
    };
    let Some(payload) = message.get_field_by_name("value") else {
        return Err(Report::new(inexact(location)));
    };
    let (Value::String(type_url), Value::Bytes(payload)) = (type_url.as_ref(), payload.as_ref())
    else {
        return Err(Report::new(inexact(location)));
    };
    let name = type_url
        .rsplit('/')
        .next()
        .ok_or_else(|| inexact(location))?;
    let descriptor = message.descriptor();
    let embedded = descriptor
        .parent_pool()
        .get_message_by_name(name)
        .ok_or_else(|| inexact(location))?;
    let embedded = decode_protobuf_message(&embedded, payload)?;
    let fields = serde_json::from_str::<HashMap<String, &RawValue>>(raw.get())
        .change_context_lazy(|| inexact(location))?;
    let inner = match name {
        // Only these well-known types have a custom JSON form with numeric content.
        "google.protobuf.Any"
        | "google.protobuf.Struct"
        | "google.protobuf.Value"
        | "google.protobuf.ListValue"
        | "google.protobuf.FloatValue"
        | "google.protobuf.DoubleValue"
        | "google.protobuf.Int32Value"
        | "google.protobuf.Int64Value"
        | "google.protobuf.UInt32Value"
        | "google.protobuf.UInt64Value" => fields.get("value").copied().unwrap_or(raw),
        _ => raw,
    };
    check_message(&embedded, inner, location)
}

fn check_named(
    message: &DynamicMessage,
    name: &str,
    raw: &RawValue,
    location: &str,
) -> error_stack::Result<(), RuntimeSchemaError> {
    let value = message
        .get_field_by_name(name)
        .ok_or_else(|| inexact(location))?;
    check_value(value.as_ref(), raw, location)
}

fn check_value(
    value: &Value,
    raw: &RawValue,
    location: &str,
) -> error_stack::Result<(), RuntimeSchemaError> {
    if raw.get() == "null" {
        return Ok(());
    }
    let stored = match value {
        Value::F32(value) => BigDecimal::try_from(f64::from(*value)).ok(),
        Value::F64(value) => BigDecimal::try_from(*value).ok(),
        Value::I32(value) | Value::EnumNumber(value) => Some(BigDecimal::from(*value)),
        Value::I64(value) => Some(BigDecimal::from(*value)),
        Value::U32(value) => Some(BigDecimal::from(*value)),
        Value::U64(value) => Some(BigDecimal::from(*value)),
        Value::Message(message) => return check_message(message, raw, location),
        Value::List(values) => {
            let inputs = serde_json::from_str::<Vec<&RawValue>>(raw.get())
                .change_context_lazy(|| inexact(location))?;
            for (value, raw) in values.iter().zip(inputs) {
                check_value(value, raw, location)?;
            }
            return Ok(());
        }
        Value::Map(values) => {
            let inputs = serde_json::from_str::<HashMap<String, &RawValue>>(raw.get())
                .change_context_lazy(|| inexact(location))?;
            for (key, value) in values {
                let key = json_key(key);
                let raw = inputs.get(&key).ok_or_else(|| inexact(location))?;
                check_value(value, raw, location)?;
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    let expected = match raw.get().as_bytes().first() {
        Some(b'-' | b'0'..=b'9') => {
            BigDecimal::from_str(raw.get()).change_context_lazy(|| inexact(location))?
        }
        Some(b'"') if !matches!(value, Value::EnumNumber(_)) => {
            // ProtoJSON also accepts numeric strings and spells non-finite floats as strings.
            let text = serde_json::from_str::<String>(raw.get())
                .change_context_lazy(|| inexact(location))?;
            match text.as_str() {
                "NaN" | "Infinity" | "-Infinity" => return Ok(()),
                _ => BigDecimal::from_str(&text).change_context_lazy(|| inexact(location))?,
            }
        }
        _ => return Ok(()),
    };
    if stored.as_ref() == Some(&expected) {
        return Ok(());
    }
    Err(Report::new(inexact(location)))
}

fn json_key(key: &MapKey) -> String {
    match key {
        MapKey::Bool(key) => key.to_string(),
        MapKey::I32(key) => key.to_string(),
        MapKey::I64(key) => key.to_string(),
        MapKey::U32(key) => key.to_string(),
        MapKey::U64(key) => key.to_string(),
        MapKey::String(key) => key.clone(),
    }
}

fn inexact(location: &str) -> RuntimeSchemaError {
    RuntimeSchemaError::ProtobufInexactNumber {
        field: location.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quote_descriptor() -> MessageDescriptor {
        let directory = tempfile::tempdir().expect("create a test directory");
        let path = directory.path().join("quote.proto");
        std::fs::write(
            &path,
            r#"syntax = "proto3";
               package test;
               message Quote {
                 double price = 1;
                 repeated float rates = 2;
                 uint64 external_id = 3;
               }"#,
        )
        .expect("write the test schema");
        let descriptors =
            protox::compile([path], [directory.path()]).expect("compile the test schema");
        ProtobufDescriptorPool::from_file_descriptor_set(descriptors)
            .expect("build the test descriptor pool")
            .message("test.Quote")
            .expect("find the Quote message")
    }

    #[test]
    fn encoding_requires_exact_numbers_in_scalar_and_repeated_fields() {
        let descriptor = quote_descriptor();
        let exact = serde_json::from_str::<&RawValue>(
            r#"{"price":19.75,"rates":[0.125],"externalId":18446744073709551615}"#,
        )
        .expect("valid JSON");
        let bytes = encode(&descriptor, exact).expect("each protobuf field holds its exact value");
        let decoded = decode(&descriptor, &bytes).expect("decode the encoded quote");
        assert_eq!(decoded["price"], 19.75);
        assert_eq!(decoded["rates"][0], 0.125);
        assert_eq!(decoded["external_id"], u64::MAX);

        for (raw, field) in [
            (r#"{"price":19.99}"#, "test.Quote.price"),
            (r#"{"price":"19.99"}"#, "test.Quote.price"),
            (r#"{"rates":[0.125,19.99]}"#, "test.Quote.rates"),
        ] {
            let raw = serde_json::from_str::<&RawValue>(raw).expect("valid JSON");
            let error = encode(&descriptor, raw).expect_err("encoding would change the value");
            assert!(
                matches!(error.current_context(), RuntimeSchemaError::ProtobufInexactNumber {
                    field: actual,
                } if actual == field),
                "{error:#}",
            );
            assert!(!format!("{error:#}").contains("19.99"));
        }
    }
}
