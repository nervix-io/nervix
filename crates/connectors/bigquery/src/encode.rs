//! Direct Arrow-to-proto2 row encoding, exact value checks, and `< 20 MB` AppendRows sizing.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Encoding host-projected Arrow columns directly into BigQuery Storage Write proto2
//!   wire bytes without intermediate row maps, validating every value against the compiled table
//!   schema, measuring the exact protobuf byte length of the complete first `AppendRowsRequest`,
//!   and tracking owned encoded row buffers through the host's [`HeldLine`].
//! - **Depends on.** Arrow arrays, `prost::encoding`, `googleapis-tonic-google-cloud-bigquery-storage-v1`,
//!   `nervix-connector` (`HeldBytes`, `HeldLine`, `SqlDecimalDigits`), and [`crate::schema`].
//! - **Must not know.** Network connections, retries, BigQuery error responses or graph state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns direct Arrow-to-proto2 encoding and exact request sizing"
    )
)]

use std::num::NonZeroU64;

use arch_into::ArchInto as _;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Decimal256Array,
    FixedSizeListArray, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeBinaryArray, LargeStringArray, ListArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::DataType;
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, ProtoRows, ProtoSchema,
    append_rows_request::{ProtoData, Rows},
};
use meticulous::OptionExt as _;
use nervix_connector::{HeldBytes, HeldLine, SqlDecimalRefusal};
use prost::{
    Message as _,
    encoding::{self, WireType},
};
use prost_types::DescriptorProto;
use thiserror::Error;

use crate::schema::{ColumnPlan, CompiledTableSchema, ElementPlan, ScalarTarget, ValuePlan};

/// Strict Storage Write API `AppendRowsRequest` limit: strictly less than 20 MB (20,000,000 bytes).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "BigQuery Storage Write API enforces a strict < 20 MB (20,000,000 byte) limit on \
                  each AppendRowsRequest protobuf message"
    )
)]
pub(crate) const BIGQUERY_MAX_APPEND_ROWS_BYTES: NonZeroU64 = match NonZeroU64::new(19_999_999) {
    Some(limit) => limit,
    None => unreachable!(),
};

/// Why a single row's mapped column value cannot be represented in the destination BigQuery table.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "row-level value refusals name the column and reason without quoting row values"
    )
)]
pub(crate) struct RowValueError {
    pub(crate) column: String,
    pub(crate) reason: RowValueReason,
}

impl std::fmt::Display for RowValueError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "BIGQUERY column '{}': {}",
            self.column, self.reason
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "internal row value refusal reason wrapped into RowValueError without quoting \
                  row values"
    )
)]
pub(crate) enum RowValueReason {
    #[error("NULL value is not allowed for REQUIRED column")]
    NullInRequiredColumn,
    #[error("NULL element is not allowed inside a BigQuery ARRAY")]
    NullListElement,
    #[error("FLOAT64 value -0.0 cannot be stored losslessly")]
    NegativeZero,
    #[error("FLOAT64 value NaN cannot be stored")]
    FloatNaN,
    #[error("TIMESTAMP value has sub-microsecond precision that BigQuery would truncate")]
    SubMicrosecondTimestamp,
    #[error("TIMESTAMP value is outside signed 64-bit microsecond range")]
    TimestampOutOfRange,
    #[error("STRING value exceeds BigQuery column maxLength ({max_length} characters)")]
    StringTooLong { max_length: usize },
    #[error("BYTES value exceeds BigQuery column maxLength ({max_length} bytes)")]
    BytesTooLong { max_length: usize },
    #[error("fixed-size list length {actual} does not match declared ARRAY length {expected}")]
    FixedListLengthMismatch { expected: usize, actual: usize },
    #[error("{0}")]
    Decimal(#[from] SqlDecimalRefusal),
    #[error("Arrow column type does not match compiled BigQuery column plan")]
    ArrowTypeMismatch,
}

/// Tracks memory held by encoded proto2 rows while a write is being packed and sent.
pub(crate) struct EncodedBatchMemory {
    held: Option<HeldBytes>,
}

impl EncodedBatchMemory {
    pub(crate) fn new(line: Option<&HeldLine>) -> Self {
        Self {
            held: line.map(|line| line.hold(0)),
        }
    }

    pub(crate) fn add(&mut self, bytes: usize) {
        if let Some(held) = self.held.as_mut() {
            let add: u64 = bytes.arch_into();
            let total = held
                .bytes()
                .checked_add(add)
                .assured("encoded batch allocations fit u64");
            held.resize(total);
        }
    }
}

/// Precomputed protobuf overhead for the complete first `AppendRowsRequest` on a connection
/// (`write_stream` + `writer_schema`), allowing exact O(1) incremental byte measurement per row.
#[derive(Debug, Clone)]
pub(crate) struct FirstRequestSizer {
    write_stream_envelope_bytes: u64,
    writer_schema_field_bytes: u64,
}

impl FirstRequestSizer {
    pub(crate) fn new(write_stream: &str, descriptor: &DescriptorProto) -> Self {
        let prefix = AppendRowsRequest {
            write_stream: write_stream.to_owned(),
            rows: None,
            ..AppendRowsRequest::default()
        };
        let schema_only = ProtoData {
            writer_schema: Some(ProtoSchema {
                proto_descriptor: Some(descriptor.clone()),
            }),
            rows: None,
        };
        Self {
            write_stream_envelope_bytes: prefix.encoded_len().arch_into(),
            writer_schema_field_bytes: schema_only.encoded_len().arch_into(),
        }
    }

    /// Exact byte size of one serialized row inside `ProtoRows.serialized_rows` (field tag 1).
    pub(crate) fn row_entry_bytes(row_len: usize) -> u64 {
        let len: u64 = row_len.arch_into();
        let tag_bytes = 1_u64;
        let len_varint: u64 = encoding::encoded_len_varint(len).arch_into();
        tag_bytes
            .checked_add(len_varint)
            .and_then(|sum| sum.checked_add(len))
            .assured("a single serialized row fits u64")
    }

    /// Exact `prost::Message::encoded_len` of a complete first `AppendRowsRequest` carrying rows
    /// whose `ProtoRows.serialized_rows` entries sum to `proto_rows_inner_bytes`.
    pub(crate) fn measure_with_rows_inner_bytes(&self, proto_rows_inner_bytes: u64) -> u64 {
        // ProtoData.rows is field 2 (tag = 1 byte) carrying a ProtoRows submessage.
        let proto_rows_field_bytes = 1_u64
            .checked_add(encoding::encoded_len_varint(proto_rows_inner_bytes).arch_into())
            .and_then(|sum| sum.checked_add(proto_rows_inner_bytes))
            .assured("ProtoRows field size fits u64");
        let proto_data_bytes = self
            .writer_schema_field_bytes
            .checked_add(proto_rows_field_bytes)
            .assured("ProtoData size fits u64");
        // AppendRowsRequest.proto_rows is field 4 (tag = 1 byte) carrying a ProtoData submessage.
        let proto_data_field_bytes = 1_u64
            .checked_add(encoding::encoded_len_varint(proto_data_bytes).arch_into())
            .and_then(|sum| sum.checked_add(proto_data_bytes))
            .assured("AppendRowsRequest.proto_rows field size fits u64");
        self.write_stream_envelope_bytes
            .checked_add(proto_data_field_bytes)
            .assured("AppendRowsRequest encoded_len fits u64")
    }

    /// Computes exact complete first-request byte length for a slice of encoded rows.
    #[cfg(test)]
    pub(crate) fn measure_rows(&self, rows: &[Vec<u8>]) -> u64 {
        let mut inner = 0_u64;
        for row in rows {
            inner = inner
                .checked_add(Self::row_entry_bytes(row.len()))
                .assured("serialized rows total fits u64");
        }
        self.measure_with_rows_inner_bytes(inner)
    }

    /// Builds a complete first `AppendRowsRequest` and verifies its actual protobuf `encoded_len`
    /// matches `expected_bytes` byte-for-byte.
    pub(crate) fn build_verified_first_request(
        write_stream: String,
        descriptor: DescriptorProto,
        serialized_rows: Vec<Vec<u8>>,
        expected_bytes: u64,
    ) -> AppendRowsRequest {
        let request = AppendRowsRequest {
            write_stream,
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema: Some(ProtoSchema {
                    proto_descriptor: Some(descriptor),
                }),
                rows: Some(ProtoRows { serialized_rows }),
            })),
            ..AppendRowsRequest::default()
        };
        let actual: u64 = request.encoded_len().arch_into();
        debug_assert_eq!(
            actual, expected_bytes,
            "measured first AppendRowsRequest byte length must match prost::Message::encoded_len"
        );
        request
    }
}

/// Encodes one projected Arrow row directly into proto2 binary wire bytes according to `schema`.
pub(crate) fn encode_row(
    batch: &RecordBatch,
    row_index: usize,
    schema: &CompiledTableSchema,
) -> Result<Vec<u8>, RowValueError> {
    let mut buf = Vec::new();
    for (col_index, col_plan) in schema.columns.iter().enumerate() {
        let array = batch.column(col_index);
        encode_column_value(array, row_index, col_plan, &mut buf)?;
    }
    Ok(buf)
}

fn encode_column_value(
    array: &ArrayRef,
    row_index: usize,
    plan: &ColumnPlan,
    out: &mut Vec<u8>,
) -> Result<(), RowValueError> {
    let err = |reason: RowValueReason| RowValueError {
        column: plan.mapped_name.clone(),
        reason,
    };

    if array.is_null(row_index) {
        if plan.required {
            return Err(err(RowValueReason::NullInRequiredColumn));
        }
        // Omitting a declared optional proto2 field sends an explicit NULL to BigQuery.
        return Ok(());
    }

    match &plan.value {
        ValuePlan::Scalar(target) => {
            encode_scalar(array, row_index, plan.field_number, *target, out).map_err(err)
        }
        ValuePlan::Repeated { fixed_len, element } => {
            let (values, start, end) =
                extract_list_slice(array, row_index, *fixed_len).map_err(err)?;
            encode_repeated_elements(&values, start..end, plan.field_number, element, out)
                .map_err(err)
        }
        ValuePlan::WrappedList {
            fixed_len,
            items_field_number,
            element,
        } => {
            let (values, start, end) =
                extract_list_slice(array, row_index, *fixed_len).map_err(err)?;
            let mut nested = Vec::new();
            encode_repeated_elements(
                &values,
                start..end,
                *items_field_number,
                element,
                &mut nested,
            )
            .map_err(err)?;
            // Emit the length-delimited wrapper message even when `nested` is empty (0 bytes) so
            // BigQuery distinguishes an empty list STRUCT([] AS items) from NULL.
            write_message_field(plan.field_number, &nested, out);
            Ok(())
        }
    }
}

fn extract_list_slice(
    array: &ArrayRef,
    row_index: usize,
    expected_fixed_len: Option<usize>,
) -> Result<(ArrayRef, usize, usize), RowValueReason> {
    match array.data_type() {
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            let offsets = list.value_offsets();
            let start = usize::try_from(offsets[row_index])
                .map_err(|_| RowValueReason::ArrowTypeMismatch)?;
            let end = usize::try_from(offsets[row_index + 1])
                .map_err(|_| RowValueReason::ArrowTypeMismatch)?;
            if let Some(expected) = expected_fixed_len {
                let actual = end
                    .checked_sub(start)
                    .ok_or(RowValueReason::ArrowTypeMismatch)?;
                if actual != expected {
                    return Err(RowValueReason::FixedListLengthMismatch { expected, actual });
                }
            }
            Ok((list.values().clone(), start, end))
        }
        DataType::FixedSizeList(_, len) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            let width = usize::try_from(*len).map_err(|_| RowValueReason::ArrowTypeMismatch)?;
            if let Some(expected) = expected_fixed_len
                && width != expected
            {
                return Err(RowValueReason::FixedListLengthMismatch {
                    expected,
                    actual: width,
                });
            }
            let start = row_index
                .checked_mul(width)
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            let end = start
                .checked_add(width)
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            Ok((list.values().clone(), start, end))
        }
        _ => Err(RowValueReason::ArrowTypeMismatch),
    }
}

fn encode_repeated_elements(
    values: &ArrayRef,
    range: std::ops::Range<usize>,
    field_number: u32,
    plan: &ElementPlan,
    out: &mut Vec<u8>,
) -> Result<(), RowValueReason> {
    for index in range {
        if values.is_null(index) {
            return Err(RowValueReason::NullListElement);
        }
        match plan {
            ElementPlan::Scalar(target) => {
                encode_scalar(values, index, field_number, *target, out)?;
            }
            ElementPlan::WrappedList {
                fixed_len,
                items_field_number,
                element,
            } => {
                let (inner_values, start, end) = extract_list_slice(values, index, *fixed_len)?;
                let mut nested = Vec::new();
                encode_repeated_elements(
                    &inner_values,
                    start..end,
                    *items_field_number,
                    element,
                    &mut nested,
                )?;
                write_message_field(field_number, &nested, out);
            }
        }
    }
    Ok(())
}

fn write_message_field(field_number: u32, payload: &[u8], out: &mut Vec<u8>) {
    encoding::encode_key(field_number, WireType::LengthDelimited, out);
    encoding::encode_varint(payload.len().arch_into(), out);
    out.extend_from_slice(payload);
}

fn encode_scalar(
    array: &ArrayRef,
    row_index: usize,
    field_number: u32,
    target: ScalarTarget,
    out: &mut Vec<u8>,
) -> Result<(), RowValueReason> {
    match target {
        ScalarTarget::Bool => {
            let typed = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            encoding::bool::encode(field_number, &typed.value(row_index), out);
            Ok(())
        }
        ScalarTarget::Int64 => {
            let value = extract_i64(array, row_index)?;
            encoding::int64::encode(field_number, &value, out);
            Ok(())
        }
        ScalarTarget::Float64 => {
            let typed = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            let value = typed.value(row_index);
            if value.is_nan() {
                return Err(RowValueReason::FloatNaN);
            }
            if value == 0.0 && value.is_sign_negative() {
                return Err(RowValueReason::NegativeZero);
            }
            encoding::double::encode(field_number, &value, out);
            Ok(())
        }
        ScalarTarget::String { max_length } => {
            let text = extract_str(array, row_index)?;
            if let Some(limit) = max_length
                && text.chars().count() > limit
            {
                return Err(RowValueReason::StringTooLong { max_length: limit });
            }
            encoding::encode_key(field_number, WireType::LengthDelimited, out);
            encoding::encode_varint(text.len().arch_into(), out);
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
        ScalarTarget::Bytes { max_length } => {
            let bytes = extract_bytes(array, row_index)?;
            if let Some(limit) = max_length
                && bytes.len() > limit
            {
                return Err(RowValueReason::BytesTooLong { max_length: limit });
            }
            encoding::encode_key(field_number, WireType::LengthDelimited, out);
            encoding::encode_varint(bytes.len().arch_into(), out);
            out.extend_from_slice(bytes);
            Ok(())
        }
        ScalarTarget::TimestampMicros => {
            let micros = extract_timestamp_micros(array, row_index)?;
            encoding::int64::encode(field_number, &micros, out);
            Ok(())
        }
        ScalarTarget::NumericFromU64 { digits } => {
            let typed = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            let text = typed.value(row_index).to_string();
            digits.check(&text)?;
            encoding::encode_key(field_number, WireType::LengthDelimited, out);
            encoding::encode_varint(text.len().arch_into(), out);
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
        ScalarTarget::NumericFromDecimal { digits } => {
            let text = extract_decimal_string(array, row_index)?;
            digits.check(&text)?;
            encoding::encode_key(field_number, WireType::LengthDelimited, out);
            encoding::encode_varint(text.len().arch_into(), out);
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
    }
}

fn extract_i64(array: &ArrayRef, row_index: usize) -> Result<i64, RowValueReason> {
    match array.data_type() {
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| i64::from(a.value(row_index))),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| i64::from(a.value(row_index))),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| i64::from(a.value(row_index))),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row_index)),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| i64::from(a.value(row_index))),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| i64::from(a.value(row_index))),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| i64::from(a.value(row_index))),
        _ => None,
    }
    .ok_or(RowValueReason::ArrowTypeMismatch)
}

fn extract_str(array: &ArrayRef, row_index: usize) -> Result<&str, RowValueReason> {
    match array.data_type() {
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row_index)),
        DataType::LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| a.value(row_index)),
        _ => None,
    }
    .ok_or(RowValueReason::ArrowTypeMismatch)
}

fn extract_bytes(array: &ArrayRef, row_index: usize) -> Result<&[u8], RowValueReason> {
    match array.data_type() {
        DataType::Binary => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map(|a| a.value(row_index)),
        DataType::LargeBinary => array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .map(|a| a.value(row_index)),
        _ => None,
    }
    .ok_or(RowValueReason::ArrowTypeMismatch)
}

fn extract_timestamp_micros(array: &ArrayRef, row_index: usize) -> Result<i64, RowValueReason> {
    match array.data_type() {
        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _) => {
            let typed = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            let nanos = typed.value(row_index);
            if nanos % 1_000 != 0 {
                return Err(RowValueReason::SubMicrosecondTimestamp);
            }
            Ok(nanos / 1_000)
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
            let typed = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            Ok(typed.value(row_index))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => {
            let typed = array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            typed
                .value(row_index)
                .checked_mul(1_000)
                .ok_or(RowValueReason::TimestampOutOfRange)
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Second, _) => {
            let typed = array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            typed
                .value(row_index)
                .checked_mul(1_000_000)
                .ok_or(RowValueReason::TimestampOutOfRange)
        }
        _ => Err(RowValueReason::ArrowTypeMismatch),
    }
}

fn extract_decimal_string(array: &ArrayRef, row_index: usize) -> Result<String, RowValueReason> {
    match array.data_type() {
        DataType::Decimal128(_, _) => {
            let typed = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            Ok(typed.value_as_string(row_index))
        }
        DataType::Decimal256(_, _) => {
            let typed = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or(RowValueReason::ArrowTypeMismatch)?;
            Ok(typed.value_as_string(row_index))
        }
        _ => Err(RowValueReason::ArrowTypeMismatch),
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests Arrow-to-proto2 encoding and exact request sizing"
    )
)]
mod tests {
    use arrow_array::{
        BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray, TimestampNanosecondArray,
        UInt64Array,
        builder::{Int64Builder, ListBuilder},
    };
    use arrow_schema::{Field, Schema, TimeUnit};
    use nervix_primitives::sync::StdArc as Arc;
    use prost_reflect::{DescriptorPool, DynamicMessage};
    use prost_types::{FileDescriptorProto, FileDescriptorSet};
    use serde_json::json;

    use super::*;
    use crate::schema::{CompiledTableSchema, TableMetadata};

    #[test]
    fn encodes_all_supported_scalars_and_nested_lists_and_matches_prost_encoded_len() {
        let metadata: TableMetadata = serde_json::from_value(json!({
            "type": "TABLE",
            "schema": { "fields": [
                { "name": "flag", "type": "BOOL", "mode": "NULLABLE" },
                { "name": "count", "type": "INT64", "mode": "REQUIRED" },
                { "name": "big_u64", "type": "NUMERIC", "mode": "NULLABLE" },
                { "name": "temp", "type": "FLOAT64", "mode": "NULLABLE" },
                { "name": "label", "type": "STRING", "mode": "NULLABLE", "maxLength": "10" },
                { "name": "raw", "type": "BYTES", "mode": "NULLABLE", "maxLength": "4" },
                { "name": "ts", "type": "TIMESTAMP", "mode": "NULLABLE" },
                { "name": "opt_list", "type": "RECORD", "mode": "NULLABLE", "fields": [
                    { "name": "items", "type": "INT64", "mode": "REPEATED" }
                ]}
            ]}
        }))
        .expect("valid metadata");

        let schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, true),
            Field::new("count", DataType::Int64, false),
            Field::new("big_u64", DataType::UInt64, true),
            Field::new("temp", DataType::Float64, true),
            Field::new("label", DataType::Utf8, true),
            Field::new("raw", DataType::Binary, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            Field::new(
                "opt_list",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
                true,
            ),
        ]));

        let mut opt_list_builder = ListBuilder::new(Int64Builder::new()).with_field(Field::new(
            "item",
            DataType::Int64,
            false,
        ));
        // Row 0: empty list [] (distinct from NULL)
        opt_list_builder.append(true);
        // Row 1: NULL
        opt_list_builder.append(false);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BooleanArray::from(vec![Some(false), None])),
                Arc::new(Int64Array::from(vec![42, -7])),
                Arc::new(UInt64Array::from(vec![Some(u64::MAX), None])),
                Arc::new(Float64Array::from(vec![Some(0.0_f64), Some(f64::INFINITY)])),
                Arc::new(StringArray::from(vec![Some("hello"), None])),
                Arc::new(BinaryArray::from_opt_vec(vec![Some(&[1_u8, 2, 3]), None])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(1_760_000_000_123_456_000), None])
                        .with_timezone("UTC"),
                ),
                Arc::new(opt_list_builder.finish()),
            ],
        )
        .expect("valid record batch");

        let target_columns: Vec<String> =
            schema.fields().iter().map(|f| f.name().clone()).collect();
        let compiled = CompiledTableSchema::compile(&metadata, &target_columns, &schema)
            .expect("schema compiles");

        let row0 = encode_row(&batch, 0, &compiled).expect("row 0 encodes");
        let row1 = encode_row(&batch, 1, &compiled).expect("row 1 encodes");

        // Verify prost_reflect decodes both rows against the self-contained descriptor!
        let pool = DescriptorPool::from_file_descriptor_set(FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("row.proto".into()),
                message_type: vec![compiled.descriptor.clone()],
                ..FileDescriptorProto::default()
            }],
        })
        .expect("self-contained descriptor pool");
        let msg_desc = pool.get_message_by_name("Row").expect("Row descriptor");
        let decoded0 = DynamicMessage::decode(msg_desc.clone(), row0.as_slice()).expect("decode 0");
        let decoded1 = DynamicMessage::decode(msg_desc, row1.as_slice()).expect("decode 1");
        assert!(decoded0.has_field_by_name("opt_list"));
        assert!(!decoded1.has_field_by_name("opt_list"));

        // Verify FirstRequestSizer matches actual AppendRowsRequest::encoded_len byte-for-byte.
        let stream = "projects/p/datasets/d/tables/t/streams/_default";
        let sizer = FirstRequestSizer::new(stream, &compiled.descriptor);
        let rows = vec![row0, row1];
        let measured = sizer.measure_rows(&rows);
        let request = FirstRequestSizer::build_verified_first_request(
            stream.to_owned(),
            compiled.descriptor,
            rows,
            measured,
        );
        assert_eq!(measured, u64::try_from(request.encoded_len()).unwrap());
    }

    #[test]
    fn rejects_negative_zero_nan_and_submicrosecond_timestamp() {
        let metadata: TableMetadata = serde_json::from_value(json!({
            "type": "TABLE",
            "schema": { "fields": [
                { "name": "temp", "type": "FLOAT64", "mode": "NULLABLE" },
                { "name": "ts", "type": "TIMESTAMP", "mode": "NULLABLE" }
            ]}
        }))
        .expect("valid metadata");
        let schema = Arc::new(Schema::new(vec![
            Field::new("temp", DataType::Float64, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
        ]));
        let compiled =
            CompiledTableSchema::compile(&metadata, &["temp".into(), "ts".into()], &schema)
                .expect("compiles");

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(-0.0_f64),
                    Some(f64::NAN),
                    Some(1.0),
                ])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(1_000), Some(1_000), Some(1_001)])
                        .with_timezone("UTC"),
                ),
            ],
        )
        .expect("batch");

        assert_eq!(
            encode_row(&batch, 0, &compiled).unwrap_err().reason,
            RowValueReason::NegativeZero
        );
        assert_eq!(
            encode_row(&batch, 1, &compiled).unwrap_err().reason,
            RowValueReason::FloatNaN
        );
        assert_eq!(
            encode_row(&batch, 2, &compiled).unwrap_err().reason,
            RowValueReason::SubMicrosecondTimestamp
        );
    }

    #[test]
    fn bolero_bigquery_first_request_sizer_matches_prost_encoded_len() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut cursor = bytes;
                let take_u8 = |buf: &mut &[u8]| -> u8 {
                    if let Some((&first, rest)) = buf.split_first() {
                        *buf = rest;
                        first
                    } else {
                        0
                    }
                };
                let stream_len = usize::from(take_u8(&mut cursor) % 64) + 1;
                let write_stream = format!(
                    "projects/p/datasets/d/tables/t{}/streams/_default",
                    "a".repeat(stream_len)
                );
                let field_count = usize::from(take_u8(&mut cursor) % 6) + 1;
                let mut fields = Vec::with_capacity(field_count);
                for idx in 1..=field_count {
                    fields.push(prost_types::FieldDescriptorProto {
                        name: Some(format!("col_{idx}")),
                        number: Some(i32::try_from(idx).unwrap_or(1)),
                        label: Some(prost_types::field_descriptor_proto::Label::Optional.into()),
                        r#type: Some(prost_types::field_descriptor_proto::Type::String.into()),
                        ..prost_types::FieldDescriptorProto::default()
                    });
                }
                let descriptor = DescriptorProto {
                    name: Some("Row".to_owned()),
                    field: fields,
                    ..DescriptorProto::default()
                };
                let row_count = usize::from(take_u8(&mut cursor) % 8);
                let mut rows = Vec::with_capacity(row_count);
                for _ in 0..row_count {
                    let len = usize::from(take_u8(&mut cursor) % 48);
                    let take = len.min(cursor.len());
                    let (slice, rest) = cursor.split_at(take);
                    cursor = rest;
                    rows.push(slice.to_vec());
                }
                let sizer = FirstRequestSizer::new(&write_stream, &descriptor);
                let measured = sizer.measure_rows(&rows);
                let req = FirstRequestSizer::build_verified_first_request(
                    write_stream,
                    descriptor,
                    rows,
                    measured,
                );
                assert_eq!(measured, u64::try_from(req.encoded_len()).unwrap());
            });
    }
}

#[cfg(kani)]
mod kani_proofs {
    use arch_into::ArchInto as _;
    use prost::encoding;

    use super::FirstRequestSizer;

    #[kani::proof]
    fn first_request_sizer_length_arithmetic_is_monotonic_and_overflow_free() {
        let row_len_a: usize = kani::any();
        let row_len_b: usize = kani::any();
        kani::assume(row_len_a <= 20_000_000);
        kani::assume(row_len_b <= 20_000_000);
        let write_stream_envelope_bytes: u64 = kani::any();
        let writer_schema_field_bytes: u64 = kani::any();
        kani::assume(write_stream_envelope_bytes <= 1_024);
        kani::assume(writer_schema_field_bytes <= 65_536);

        let entry_a = FirstRequestSizer::row_entry_bytes(row_len_a);
        let entry_b = FirstRequestSizer::row_entry_bytes(row_len_b);
        let raw_a: u64 = row_len_a.arch_into();
        assert!(entry_a > raw_a);
        if row_len_a <= row_len_b {
            assert!(entry_a <= entry_b);
        }
        let inner_ab = entry_a
            .checked_add(entry_b)
            .expect("bounded row entries fit u64");
        assert!(inner_ab >= entry_a);

        let sizer = FirstRequestSizer {
            write_stream_envelope_bytes,
            writer_schema_field_bytes,
        };
        let total_a = sizer.measure_with_rows_inner_bytes(entry_a);
        let total_ab = sizer.measure_with_rows_inner_bytes(inner_ab);
        assert!(total_a > entry_a);
        assert!(total_ab >= total_a);
        assert!(encoding::encoded_len_varint(inner_ab) >= 1);

        kani::cover!(row_len_a == 0, "empty encoded row");
        kani::cover!(row_len_a == 128, "two-byte varint boundary");
        kani::cover!(row_len_a == 16_384, "three-byte varint boundary");
        kani::cover!(
            row_len_a == 19_999_999,
            "maximum single-request payload boundary"
        );
    }
}
