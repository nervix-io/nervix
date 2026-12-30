//! Exact JSON lines for Elasticsearch create actions and typed Arrow documents.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The conversion of one Arrow row and its optional ID to the two JSON lines in a
//!   create, including data-dependent refusals with field paths.
//! - **Depends on.** The verified field encodings, Arrow, and maintained JSON lines, date and
//!   base64 encoders.
//! - **Must not know.** The connection, retry policy, acknowledgements, or graph state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "maps verified Arrow values to Elasticsearch documents"
    )
)]

use std::{cell::RefCell, io};

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeListArray, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, RecordBatch, StringArray, StringViewArray,
    TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use base64::{display::Base64Display, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector_elasticsearch_declarations::{MAX_DOCUMENT_ID_BYTES, admits_document_id_size};
use serde::{
    Serialize, Serializer,
    ser::{SerializeMap, SerializeSeq},
};
use serde_jsonlines::JsonLinesWriter;
use thiserror::Error;

use super::mapping::FieldEncoding;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Lucene admits at most 32766 UTF-8 bytes in one indexed term"
    )
)]
const KEYWORD_BYTES: usize = 32_766;
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "one millisecond contains one million nanoseconds")
)]
const NANOS_PER_MILLISECOND: i64 = 1_000_000;

#[derive(Debug, Error)]
pub(super) enum DocumentError {
    #[error("DOCUMENT ID must contain between 1 and {MAX_DOCUMENT_ID_BYTES} UTF-8 bytes")]
    Id,
    #[error("an Elasticsearch data stream requires a non-null DATETIME @timestamp")]
    Timestamp,
    #[error("Elasticsearch field '{field}' at list path {path:?}: {reason}")]
    Field {
        field: String,
        path: Vec<usize>,
        reason: ValueRefusal,
    },
    #[error("encoding an Elasticsearch bulk create")]
    Output,
}

#[derive(Debug, Error)]
pub(super) enum ValueRefusal {
    #[error("a non-finite number has no Elasticsearch JSON representation")]
    NonFinite,
    #[error("the keyword would exceed the destination's indexable length")]
    KeywordLength,
    #[error("the instant needs finer precision than the date field stores")]
    DatePrecision,
    #[error("the instant is before the supported date_nanos epoch")]
    DateRange,
    #[error("the Arrow value has no Elasticsearch document representation")]
    Unsupported,
}

#[derive(Serialize)]
struct Action<'a> {
    create: ActionMetadata<'a>,
}

#[derive(Serialize)]
struct ActionMetadata<'a> {
    #[serde(rename = "_id", skip_serializing_if = "Option::is_none")]
    id: Option<&'a str>,
}

pub(super) struct Document<'a> {
    pub(super) batch: &'a RecordBatch,
    pub(super) row: usize,
    pub(super) fields: &'a [String],
    pub(super) encodings: &'a [FieldEncoding],
    pub(super) id_column: Option<usize>,
    pub(super) timestamp_column: Option<usize>,
}

impl<'a> Document<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "reads the Arrow document ID column's validity and data type")
    )]
    pub(super) fn id(&self) -> error_stack::Result<Option<&'a str>, DocumentError> {
        let Some(index) = self.id_column else {
            return Ok(None);
        };
        let column = self.batch.column(index).as_ref();
        if column.is_null(self.row) {
            return Err(Report::new(DocumentError::Id));
        }
        let value = match column.data_type() {
            DataType::Utf8 => typed::<StringArray>(column).value(self.row),
            DataType::Utf8View => typed::<StringViewArray>(column).value(self.row),
            DataType::LargeUtf8 => typed::<LargeStringArray>(column).value(self.row),
            _ => return Err(Report::new(DocumentError::Id)),
        };
        if !admits_document_id_size(value.len()) {
            return Err(Report::new(DocumentError::Id));
        }
        Ok(Some(value))
    }

    pub(super) fn write(
        &self,
        id: Option<&str>,
        output: impl io::Write,
    ) -> error_stack::Result<(), DocumentError> {
        if self
            .timestamp_column
            .is_some_and(|index| self.batch.column(index).is_null(self.row))
        {
            return Err(Report::new(DocumentError::Timestamp));
        }
        let mut lines = JsonLinesWriter::new(output);
        lines
            .write(&Action {
                create: ActionMetadata { id },
            })
            .change_context(DocumentError::Output)?;
        let object = Object {
            document: self,
            context: RefCell::new(EncodingContext::default()),
        };
        if let Err(error) = lines.write(&object) {
            if let Some(refusal) = object.context.into_inner().refusal {
                return Err(Report::new(refusal));
            }
            return Err(Report::new(error).change_context(DocumentError::Output));
        }
        Ok(())
    }
}

#[derive(Default)]
struct EncodingContext {
    path: Vec<usize>,
    refusal: Option<DocumentError>,
}

struct Object<'a> {
    document: &'a Document<'a>,
    context: RefCell<EncodingContext>,
}

impl Serialize for Object<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let document = self.document;
        let mut object = serializer.serialize_map(Some(document.fields.len()))?;
        for (index, (name, encoding)) in document.fields.iter().zip(document.encodings).enumerate()
        {
            object.serialize_entry(
                name,
                &Value {
                    column: document.batch.column(index).as_ref(),
                    position: document.row,
                    field: name,
                    encoding: *encoding,
                    context: &self.context,
                },
            )?;
        }
        object.end()
    }
}

struct Value<'a> {
    column: &'a dyn Array,
    position: usize,
    field: &'a str,
    encoding: FieldEncoding,
    context: &'a RefCell<EncodingContext>,
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "downcasts the Arrow array to the type identified by its schema")
)]
fn typed<A: Array + 'static>(column: &dyn Array) -> &A {
    column
        .as_any()
        .downcast_ref()
        .verified("the Arrow data type names its concrete array")
}

impl Serialize for Value<'_> {
    fn serialize<S: Serializer>(&self, output: S) -> Result<S::Ok, S::Error> {
        let column = self.column;
        let row = self.position;
        if column.is_null(row) {
            return output.serialize_none();
        }
        match column.data_type() {
            DataType::Boolean => output.serialize_bool(typed::<BooleanArray>(column).value(row)),
            DataType::Int8 => output.serialize_i8(typed::<Int8Array>(column).value(row)),
            DataType::Int16 => output.serialize_i16(typed::<Int16Array>(column).value(row)),
            DataType::Int32 => output.serialize_i32(typed::<Int32Array>(column).value(row)),
            DataType::Int64 => output.serialize_i64(typed::<Int64Array>(column).value(row)),
            DataType::UInt8 => output.serialize_u8(typed::<UInt8Array>(column).value(row)),
            DataType::UInt16 => output.serialize_u16(typed::<UInt16Array>(column).value(row)),
            DataType::UInt32 => output.serialize_u32(typed::<UInt32Array>(column).value(row)),
            DataType::UInt64 => output.serialize_u64(typed::<UInt64Array>(column).value(row)),
            DataType::Float32 => self.finite_f32(typed::<Float32Array>(column).value(row), output),
            DataType::Float64 => self.finite_f64(typed::<Float64Array>(column).value(row), output),
            DataType::Utf8 => self.text(typed::<StringArray>(column).value(row), output),
            DataType::LargeUtf8 => self.text(typed::<LargeStringArray>(column).value(row), output),
            DataType::Utf8View => self.text(typed::<StringViewArray>(column).value(row), output),
            DataType::Binary => output.collect_str(&Base64Display::new(
                typed::<BinaryArray>(column).value(row),
                &STANDARD,
            )),
            DataType::LargeBinary => output.collect_str(&Base64Display::new(
                typed::<LargeBinaryArray>(column).value(row),
                &STANDARD,
            )),
            DataType::BinaryView => output.collect_str(&Base64Display::new(
                typed::<BinaryViewArray>(column).value(row),
                &STANDARD,
            )),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                self.timestamp(typed::<TimestampNanosecondArray>(column).value(row), output)
            }
            DataType::List(_) => self.list(typed::<ListArray>(column).value(row).as_ref(), output),
            DataType::LargeList(_) => {
                self.list(typed::<LargeListArray>(column).value(row).as_ref(), output)
            }
            DataType::FixedSizeList(..) => self.list(
                typed::<FixedSizeListArray>(column).value(row).as_ref(),
                output,
            ),
            _ => Err(self.refuse(ValueRefusal::Unsupported)),
        }
    }
}

impl Value<'_> {
    fn refuse<E: serde::ser::Error>(&self, reason: ValueRefusal) -> E {
        let mut context = self.context.borrow_mut();
        context.refusal = Some(DocumentError::Field {
            field: self.field.to_string(),
            path: context.path.clone(),
            reason,
        });
        E::custom("the Elasticsearch document contains an unrepresentable value")
    }

    fn finite_f32<S: Serializer>(&self, value: f32, output: S) -> Result<S::Ok, S::Error> {
        if !value.is_finite() {
            return Err(self.refuse(ValueRefusal::NonFinite));
        }
        output.serialize_f32(value)
    }

    fn finite_f64<S: Serializer>(&self, value: f64, output: S) -> Result<S::Ok, S::Error> {
        if !value.is_finite() {
            return Err(self.refuse(ValueRefusal::NonFinite));
        }
        output.serialize_f64(value)
    }

    fn text<S: Serializer>(&self, value: &str, output: S) -> Result<S::Ok, S::Error> {
        if let FieldEncoding::Keyword { maximum_chars } = self.encoding
            && (value.len() > KEYWORD_BYTES
                || maximum_chars.is_some_and(|maximum| value.encode_utf16().count() > maximum))
        {
            return Err(self.refuse(ValueRefusal::KeywordLength));
        }
        output.serialize_str(value)
    }

    fn timestamp<S: Serializer>(&self, nanos: i64, output: S) -> Result<S::Ok, S::Error> {
        let precision =
            timestamp_precision(self.encoding, nanos).map_err(|reason| self.refuse(reason))?;
        let value = DateTime::from_timestamp_nanos(nanos).to_rfc3339_opts(precision, true);
        output.serialize_str(&value)
    }

    fn list<S: Serializer>(&self, elements: &dyn Array, output: S) -> Result<S::Ok, S::Error> {
        let mut sequence = output.serialize_seq(Some(elements.len()))?;
        for position in 0..elements.len() {
            self.context.borrow_mut().path.push(position);
            let written = sequence.serialize_element(&Value {
                column: elements,
                position,
                field: self.field,
                encoding: self.encoding,
                context: self.context,
            });
            self.context.borrow_mut().path.pop();
            written?;
        }
        sequence.end()
    }
}

fn timestamp_precision(encoding: FieldEncoding, nanos: i64) -> Result<SecondsFormat, ValueRefusal> {
    match encoding {
        FieldEncoding::Date if nanos.rem_euclid(NANOS_PER_MILLISECOND) == 0 => {
            Ok(SecondsFormat::Millis)
        }
        FieldEncoding::Date => Err(ValueRefusal::DatePrecision),
        FieldEncoding::DateNanos if nanos >= 0 => Ok(SecondsFormat::Nanos),
        FieldEncoding::DateNanos => Err(ValueRefusal::DateRange),
        FieldEncoding::Scalar | FieldEncoding::Keyword { .. } => Err(ValueRefusal::Unsupported),
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn date_encodings_accept_only_exact_representable_timestamps() {
        let nanos: i64 = kani::any();
        let millis = timestamp_precision(FieldEncoding::Date, nanos);
        let fine = timestamp_precision(FieldEncoding::DateNanos, nanos);
        assert_eq!(
            matches!(millis, Ok(SecondsFormat::Millis)),
            nanos % 1_000_000 == 0
        );
        assert_eq!(matches!(fine, Ok(SecondsFormat::Nanos)), nanos >= 0);
        kani::cover!(nanos == -1_000_000 && millis.is_ok() && fine.is_err());
        kani::cover!(nanos == 1 && millis.is_err() && fine.is_ok());
        kani::cover!(nanos == i64::MAX && fine.is_ok());
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the public wire shape with independent decoding"
    )
)]
mod tests {
    use arrow_array::{ArrayRef, types::Int32Type};
    use arrow_schema::Field;
    use meticulous::ResultExt as _;
    use nervix_primitives::sync::StdArc;
    use serde_json::json;

    use super::*;

    fn values(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(columns).assured("the test columns have the same number of rows")
    }

    fn document<'a>(
        batch: &'a RecordBatch,
        row: usize,
        fields: &'a [String],
        encodings: &'a [FieldEncoding],
        id_column: Option<usize>,
    ) -> Document<'a> {
        Document {
            batch,
            row,
            fields,
            encodings,
            id_column,
            timestamp_column: None,
        }
    }

    #[test]
    fn native_scalars_keep_their_domains_and_every_create_finishes_with_a_newline() {
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("boolean", StdArc::new(BooleanArray::from(vec![true]))),
            ("byte", StdArc::new(Int8Array::from(vec![i8::MIN]))),
            ("short", StdArc::new(Int16Array::from(vec![i16::MIN]))),
            ("u8", StdArc::new(UInt8Array::from(vec![u8::MAX]))),
            ("integer", StdArc::new(Int32Array::from(vec![i32::MIN]))),
            ("u16", StdArc::new(UInt16Array::from(vec![u16::MAX]))),
            ("long", StdArc::new(Int64Array::from(vec![i64::MIN]))),
            ("u32", StdArc::new(UInt32Array::from(vec![u32::MAX]))),
            (
                "unsigned_long",
                StdArc::new(UInt64Array::from(vec![u64::MAX])),
            ),
            ("float", StdArc::new(Float32Array::from(vec![-0.0_f32]))),
            ("double", StdArc::new(Float64Array::from(vec![-0.0_f64]))),
            (
                "binary",
                StdArc::new(BinaryArray::from_vec(vec![&[0xff, 0x01]])),
            ),
            ("text", StdArc::new(StringArray::from(vec!["é\n\"\\"]))),
            (
                "millis",
                StdArc::new(TimestampNanosecondArray::from(vec![-1_000_000])),
            ),
            (
                "nanos",
                StdArc::new(TimestampNanosecondArray::from(vec![i64::MAX])),
            ),
            ("_id", StdArc::new(StringArray::from(vec!["é\n\""]))),
        ];
        let fields: Vec<_> = columns
            .iter()
            .take(15)
            .map(|(name, _)| (*name).to_owned())
            .collect();
        let batch = values(columns);
        let mut encodings = vec![FieldEncoding::Scalar; 15];
        encodings[13] = FieldEncoding::Date;
        encodings[14] = FieldEncoding::DateNanos;
        let document = document(&batch, 0, &fields, &encodings, Some(15));
        let mut counted = crate::CountBytes::default();
        let id = document.id().assured("the supplied ID is valid");
        document
            .write(id, &mut counted)
            .assured("all the values are exact");
        let mut body = Vec::new();
        document
            .write(id, &mut body)
            .assured("the same document fits its measured body");
        assert_eq!(usize::try_from(counted.0).ok(), Some(body.len()));
        let lines: Vec<_> = body.split(|byte| *byte == b'\n').collect();
        let [action, source, final_line] = lines.as_slice() else {
            panic!("a create consists of exactly two terminated lines");
        };
        assert!(final_line.is_empty());
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(action).assured("the action is JSON"),
            json!({"create": {"_id": "é\n\""}}),
        );
        let source: serde_json::Value =
            serde_json::from_slice(source).assured("the document is JSON");
        assert_eq!(source["boolean"], json!(true));
        assert_eq!(source["byte"], json!(i8::MIN));
        assert_eq!(source["short"], json!(i16::MIN));
        assert_eq!(source["u8"], json!(u8::MAX));
        assert_eq!(source["integer"], json!(i32::MIN));
        assert_eq!(source["u16"], json!(u16::MAX));
        assert_eq!(source["long"], json!(i64::MIN));
        assert_eq!(source["u32"], json!(u32::MAX));
        assert_eq!(source["unsigned_long"], json!(u64::MAX));
        for field in ["float", "double"] {
            assert_eq!(
                source[field].as_f64().map(f64::to_bits),
                Some((-0.0_f64).to_bits())
            );
        }
        assert_eq!(source["binary"], json!("/wE="));
        assert_eq!(source["text"], json!("é\n\"\\"));
        assert_eq!(source["millis"], json!("1969-12-31T23:59:59.999Z"));
        assert_eq!(source["nanos"], json!("2262-04-11T23:47:16.854775807Z"));
        assert!(source.get("_id").is_none());
    }

    #[test]
    fn a_fixed_axis_inside_a_document_keeps_empty_lists_null_and_repetitions() {
        let child = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(3), Some(3), None]),
            None,
            Some(vec![]),
        ]);
        let item = StdArc::new(Field::new("item", child.data_type().clone(), true));
        let array = FixedSizeListArray::try_new(item, 3, StdArc::new(child), None)
            .assured("the fixed axis has three children");
        let batch = values(vec![("nested", StdArc::new(array))]);
        let fields = ["nested".to_owned()];
        let encodings = [FieldEncoding::Scalar];
        let document = document(&batch, 0, &fields, &encodings, None);
        let mut output = Vec::new();
        document
            .write(None, &mut output)
            .assured("mixed list axes map exactly");
        assert_eq!(
            output,
            b"{\"create\":{}}\n{\"nested\":[[3,3,null],null,[]]}\n"
        );
    }

    #[test]
    fn unrepresentable_values_name_only_the_field_and_path() {
        let batch = values(vec![
            (
                "instant",
                StdArc::new(TimestampNanosecondArray::from(vec![-1, 1])),
            ),
            (
                "number",
                StdArc::new(Float64Array::from(vec![f64::INFINITY, f64::NAN])),
            ),
        ]);
        let cases = [
            ("instant", FieldEncoding::DateNanos, ValueRefusal::DateRange),
            ("instant", FieldEncoding::Date, ValueRefusal::DatePrecision),
        ];
        for (name, encoding, expected) in cases {
            let fields = [name.to_owned()];
            let encodings = [encoding];
            let error = document(&batch, 0, &fields, &encodings, None)
                .write(None, io::sink())
                .expect_err("an inexact instant is refused");
            assert!(
                matches!(error.current_context(), DocumentError::Field { field, path, reason }
                if field == name && path.is_empty() && std::mem::discriminant(reason) == std::mem::discriminant(&expected))
            );
        }
        let floats = batch.project(&[1]).assured("select the float column");
        let fields = ["number".to_owned()];
        let encodings = [FieldEncoding::Scalar];
        let error = document(&floats, 1, &fields, &encodings, None)
            .write(None, io::sink())
            .expect_err("JSON has no non-finite value");
        assert!(matches!(
            error.current_context(),
            DocumentError::Field {
                reason: ValueRefusal::NonFinite,
                ..
            }
        ));
    }

    #[test]
    fn identity_bounds_measure_bytes_and_never_coerce_or_accept_null() {
        let equality = "é".repeat(256);
        let oversized = "é".repeat(257);
        let batch = values(vec![(
            "_id",
            StdArc::new(StringArray::from(vec![
                Some(equality.as_str()),
                Some(oversized.as_str()),
                Some(""),
                None,
            ])),
        )]);
        assert_eq!(
            document(&batch, 0, &[], &[], Some(0)).id().ok(),
            Some(Some(equality.as_str()))
        );
        for row in 1..4 {
            assert!(document(&batch, row, &[], &[], Some(0)).id().is_err());
        }
        let numeric = values(vec![("_id", StdArc::new(Int16Array::from(vec![16])))]);
        assert!(document(&numeric, 0, &[], &[], Some(0)).id().is_err());
    }

    #[test]
    fn bolero_timestamp_writes_the_exact_instant_or_refuses_the_row() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(8)
            .for_each(|bytes: &[u8]| {
                let mut sample = [0; 8];
                sample[..bytes.len()].copy_from_slice(bytes);
                let nanos = i64::from_le_bytes(sample);
                let column = StdArc::new(TimestampNanosecondArray::from(vec![nanos]));
                let batch = values(vec![("@timestamp", column)]);
                let fields = ["@timestamp".to_owned()];
                for (encoding, accepted) in [
                    (FieldEncoding::Date, nanos % 1_000_000 == 0),
                    (FieldEncoding::DateNanos, nanos >= 0),
                ] {
                    let encodings = [encoding];
                    let mut encoded = Vec::new();
                    let written =
                        document(&batch, 0, &fields, &encodings, None).write(None, &mut encoded);
                    assert_eq!(written.is_ok(), accepted);
                    if written.is_ok() {
                        let source = encoded
                            .splitn(2, |byte| *byte == b'\n')
                            .nth(1)
                            .assured("the action ends on its own line");
                        let source: serde_json::Value =
                            serde_json::from_slice(source).expect("the source is JSON");
                        let timestamp = source["@timestamp"]
                            .as_str()
                            .expect("the timestamp is text");
                        let decoded = DateTime::parse_from_rfc3339(timestamp)
                            .expect("the instant is RFC 3339");
                        assert_eq!(decoded.timestamp_nanos_opt(), Some(nanos));
                    }
                }
            });
    }

    #[test]
    fn bolero_create_size_equals_the_encoded_json_lines() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let text = String::from_utf8_lossy(bytes);
                let batch = values(vec![(
                    "value",
                    StdArc::new(StringArray::from(vec![text.as_ref()])),
                )]);
                let fields = ["value".to_owned()];
                let encodings = [FieldEncoding::Scalar];
                let document = document(&batch, 0, &fields, &encodings, None);
                let mut counted = crate::CountBytes::default();
                document
                    .write(None, &mut counted)
                    .assured("an arbitrary UTF-8 string can be measured");
                let mut encoded = Vec::new();
                document
                    .write(None, &mut encoded)
                    .assured("the same string can be encoded");
                assert_eq!(usize::try_from(counted.0).ok(), Some(encoded.len()));
                let mut lines = serde_jsonlines::JsonLinesReader::new(encoded.as_slice());
                assert_eq!(
                    lines.read::<serde_json::Value>().ok().flatten(),
                    Some(json!({"create": {}}))
                );
                assert_eq!(
                    lines.read::<serde_json::Value>().ok().flatten(),
                    Some(json!({"value": text.as_ref()}))
                );
                assert!(
                    lines
                        .read::<serde_json::Value>()
                        .assured("the exact body ends here")
                        .is_none()
                );
            });
    }
}
