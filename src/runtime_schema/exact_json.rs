//! JSON decoding for fields that need the original digits of a number.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading a JSON object and its decimal fields from the original number text.
//! - **Depends on.** The compiled schema, serde's borrowed JSON reader and the Arrow row builder.
//! - **Must not know.** The connector that supplied a payload or the graph that consumes its row.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "decodes a payload under its compiled schema")
)]

use serde_json::value::RawValue;

use super::*;

fn value_kind(value: &RawValue) -> JsonValueKind {
    match value.get().as_bytes().first() {
        Some(b'"') => JsonValueKind::String,
        Some(b'[') => JsonValueKind::Array,
        Some(b'{') => JsonValueKind::Object,
        Some(b't' | b'f') => JsonValueKind::Boolean,
        Some(b'n') => JsonValueKind::Null,
        _ => JsonValueKind::Number,
    }
}

fn syntax_error(codec: &CompiledCodec) -> CodecError {
    CodecError::JsonSyntax {
        codec: codec.name.as_str().to_string(),
    }
}

fn object<'a>(
    codec: &CompiledCodec,
    value: &'a RawValue,
) -> error_stack::Result<HashMap<String, &'a RawValue>, CodecError> {
    if value_kind(value) != JsonValueKind::Object {
        return Err(Report::new(CodecError::ExpectedObject {
            codec: codec.name.as_str().to_string(),
        }));
    }
    serde_json::from_str(value.get()).change_context_lazy(|| syntax_error(codec))
}

pub(super) fn decode_wire(
    codec: &CompiledCodec,
    wire: &CompiledJsonWireSchema<JsonType>,
    payload: &[u8],
    decoder: &mut JsonDecoder,
    builder: &mut RuntimeRecordBatchBuilder,
) -> error_stack::Result<(), CodecError> {
    let value: &RawValue =
        serde_json::from_slice(payload).change_context_lazy(|| syntax_error(codec))?;
    let object = object(codec, value)?;
    if !wire.strictness.allows_unknown_fields() {
        for field in object.keys() {
            if !wire.fields.contains_key(field) {
                return Err(Report::new(CodecError::UnexpectedField {
                    codec: codec.name.as_str().to_string(),
                    field: field.clone(),
                }));
            }
        }
    }
    for (field, decode_field) in codec.schema.fields().iter().zip(&wire.decode_fields) {
        let Some(wire_field) = decode_field.wire else {
            return Err(
                codec.contract_violation(CodecContractError::MissingWireField {
                    field: field.name.clone(),
                }),
            );
        };
        let Some(value) = present(
            codec,
            field,
            field.optional && wire_field.optional,
            object.get(&field.name).copied(),
            builder,
        )?
        else {
            continue;
        };
        if field.ty.holds_decimal() {
            if let Some(fixed_point) = wire_field.fixed_point {
                if !fixed_point_wire_kind(wire_field.ty, value) {
                    return Err(codec.field_decode_failure(
                        &field.name,
                        FieldDecodeError::WireType {
                            expected: wire_field.ty,
                            found: value_kind(value),
                        },
                    ));
                }
                append_decimal(builder, value, Some(fixed_point))
                    .change_context_lazy(|| codec.parse_field(&field.name))?;
            } else {
                if !decimal_wire_kind(wire_field.ty, value_kind(value)) {
                    return Err(codec.field_decode_failure(
                        &field.name,
                        FieldDecodeError::WireType {
                            expected: wire_field.ty,
                            found: value_kind(value),
                        },
                    ));
                }
                append_decimal(builder, value, None)
                    .change_context_lazy(|| codec.parse_field(&field.name))?;
            }
        } else {
            decode_wire_field(codec, field, wire_field, value, decoder, builder)?;
        }
    }
    Ok(())
}

fn decimal_wire_kind(wire: JsonType, kind: JsonValueKind) -> bool {
    matches!(
        (wire, kind),
        (JsonType::Number, JsonValueKind::Number) | (JsonType::Array, JsonValueKind::Array)
    )
}

fn fixed_point_wire_kind(wire: JsonType, value: &RawValue) -> bool {
    match wire {
        JsonType::Integer => parse_json_integer_i128(value).is_some(),
        JsonType::Array => value_kind(value) == JsonValueKind::Array,
        _ => false,
    }
}

/// Parses an exact JSON 64-bit signed or unsigned integer (`i64::MIN..=u64::MAX`), refusing
/// floats, exponents, and non-numbers.
fn parse_json_integer_i128(raw: &RawValue) -> Option<i128> {
    if value_kind(raw) != JsonValueKind::Number {
        return None;
    }
    let text = raw.get();
    if let Ok(value) = serde_json::from_str::<i64>(text) {
        return Some(i128::from(value));
    }
    serde_json::from_str::<u64>(text).ok().map(i128::from)
}

fn present<'a>(
    codec: &CompiledCodec,
    field: &CompiledSchemaField,
    optional: bool,
    value: Option<&'a RawValue>,
    builder: &mut RuntimeRecordBatchBuilder,
) -> error_stack::Result<Option<&'a RawValue>, CodecError> {
    match value {
        Some(value) if value_kind(value) != JsonValueKind::Null => Ok(Some(value)),
        _ if optional => {
            builder
                .append_null()
                .change_context_lazy(|| codec.invalid())?;
            Ok(None)
        }
        Some(_) => Err(codec.field_decode_failure(&field.name, FieldDecodeError::RequiredNull)),
        None => Err(Report::new(CodecError::MissingField {
            codec: codec.name.as_str().to_string(),
            field: field.name.clone(),
        })),
    }
}

fn decode_wire_field(
    codec: &CompiledCodec,
    field: &CompiledSchemaField,
    wire: CompiledJsonWireField<JsonType>,
    value: &RawValue,
    decoder: &mut JsonDecoder,
    builder: &mut RuntimeRecordBatchBuilder,
) -> error_stack::Result<(), CodecError> {
    decoder.input.clear();
    decoder.input.extend_from_slice(value.get().as_bytes());
    let value = simd_json::to_borrowed_value_with_buffers(
        decoder.input.as_mut_slice(),
        &mut decoder.buffers,
    )
    .map_err(|source| {
        Report::new(CodecError::JsonDecode {
            codec: codec.name.as_str().to_string(),
            source,
        })
    })?;
    if !borrowed_json_value_matches_wire_type(&value, wire.ty) {
        return Err(codec.field_decode_failure(
            &field.name,
            FieldDecodeError::WireType {
                expected: wire.ty,
                found: borrowed_json_value_kind(&value),
            },
        ));
    }
    builder
        .append_borrowed_json_value(&value, wire.duration)
        .change_context_lazy(|| codec.parse_field(&field.name))
}

pub(super) fn decode_transformed(
    codec: &CompiledCodec,
    value: &RawValue,
    builder: &mut RuntimeRecordBatchBuilder,
) -> error_stack::Result<(), CodecError> {
    let object = object(codec, value)?;
    for field in codec.schema.fields() {
        let Some(value) = present(
            codec,
            field,
            field.optional,
            object.get(&field.name).copied(),
            builder,
        )?
        else {
            continue;
        };
        if field.ty.holds_decimal() {
            append_decimal(builder, value, None)
                .change_context_lazy(|| codec.parse_field(&field.name))?;
        } else {
            let value =
                serde_json::from_str(value.get()).change_context_lazy(|| syntax_error(codec))?;
            builder
                .append_json_value(&value)
                .change_context_lazy(|| codec.parse_field(&field.name))?;
        }
    }
    Ok(())
}

fn append_decimal(
    builder: &mut RuntimeRecordBatchBuilder,
    value: &RawValue,
    fixed_point: Option<FixedPointScale>,
) -> error_stack::Result<(), RuntimeSchemaError> {
    let column = builder.next_field_index()?;
    let field = &builder.fields[column];
    let location = RuntimeValueLocationRef::CodecField { field: &field.name };
    let value = read_decimal(value, &field.ty, fixed_point, &location)?;
    append_runtime_value_to_arrow(
        builder.builders[column].as_mut(),
        &field.ty,
        Some(&value),
        &location,
    )?;
    builder.next_column += 1;
    Ok(())
}

fn read_decimal(
    raw: &RawValue,
    ty: &ParseAsType,
    fixed_point: Option<FixedPointScale>,
    location: &RuntimeValueLocationRef<'_>,
) -> error_stack::Result<RuntimeValue, RuntimeSchemaError> {
    match ty {
        ParseAsType::Decimal(digits) => {
            if let Some(wire_scale) = fixed_point {
                let Some(integer) = parse_json_integer_i128(raw) else {
                    return Err(Report::new(mismatch(raw, ty, location)));
                };
                let value = DecimalValue::from_fixed_point(
                    integer,
                    wire_scale.digits_scale(),
                    digits.digits(),
                )
                .change_context_lazy(|| RuntimeSchemaError::WireDecimal {
                    location: location.to_runtime_location(),
                    digits: *digits,
                })?;
                Ok(RuntimeValue::Decimal(Box::new(value)))
            } else if value_kind(raw) == JsonValueKind::Number {
                let value =
                    DecimalValue::read(raw.get(), digits.digits()).change_context_lazy(|| {
                        RuntimeSchemaError::WireDecimal {
                            location: location.to_runtime_location(),
                            digits: *digits,
                        }
                    })?;
                Ok(RuntimeValue::Decimal(Box::new(value)))
            } else {
                Err(Report::new(mismatch(raw, ty, location)))
            }
        }
        ParseAsType::Array { element, len } => {
            let values = list_values(raw, ty, location)?;
            if values.len() != len.get().arch_into() {
                return Err(Report::new(
                    RuntimeSchemaError::RuntimeArrayLengthMismatch {
                        location: location.to_runtime_location(),
                        expected: *len,
                        found: values.len(),
                    },
                ));
            }
            Ok(RuntimeValue::Array(read_elements(
                values,
                element,
                fixed_point,
                location,
            )?))
        }
        ParseAsType::Vec { element } => {
            let values = list_values(raw, ty, location)?;
            Ok(RuntimeValue::Vec(read_elements(
                values,
                element,
                fixed_point,
                location,
            )?))
        }
        _ => Err(Report::new(mismatch(raw, ty, location))),
    }
}

fn mismatch(
    raw: &RawValue,
    ty: &ParseAsType,
    location: &RuntimeValueLocationRef<'_>,
) -> RuntimeSchemaError {
    RuntimeSchemaError::JsonValueTypeMismatch {
        location: location.to_runtime_location(),
        expected: ty.clone(),
        found: value_kind(raw),
    }
}

fn list_values<'a>(
    raw: &'a RawValue,
    ty: &ParseAsType,
    location: &RuntimeValueLocationRef<'_>,
) -> error_stack::Result<Vec<&'a RawValue>, RuntimeSchemaError> {
    if value_kind(raw) != JsonValueKind::Array {
        return Err(Report::new(mismatch(raw, ty, location)));
    }
    serde_json::from_str(raw.get()).change_context_lazy(|| mismatch(raw, ty, location))
}

fn read_elements(
    values: Vec<&RawValue>,
    ty: &ParseAsType,
    fixed_point: Option<FixedPointScale>,
    location: &RuntimeValueLocationRef<'_>,
) -> error_stack::Result<Vec<RuntimeValue>, RuntimeSchemaError> {
    let mut decoded = Vec::with_capacity(values.len());
    for (index, value) in values.into_iter().enumerate() {
        let location = RuntimeValueLocationRef::Element {
            parent: location,
            index,
        };
        decoded.push(read_decimal(value, ty, fixed_point, &location)?);
    }
    Ok(decoded)
}
