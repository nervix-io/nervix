//! Exact fixed-point `DECIMAL` rules through `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO`.
//!
//! Layer: test harness.
//!
//! - **Owns.** Generated `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` (`int` and `long`) codecs whose
//!   field holds 128-bit or 256-bit `DECIMAL<p, s>` values, alone or inside nested `VEC`/`ARRAY`
//!   containers, under any `FIXED POINT <scale>` rule (`0..=76`); the round-trip and exact-refusal
//!   property across all three formats; and malformed/overflowing wire payload refusal properties.
//! - **Depends on.** The codec property harness, `DecimalValue::to_fixed_point` / `from_fixed_point`,
//!   and the generated batches' logical oracle.
//! - **Must not know.** Ingestors, emitters, connectors or the ingest group that owns a builder.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{
    ArrayRef, Decimal128Array, Decimal256Array, FixedSizeListArray, ListArray, RecordBatch,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::DataType;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_models::{
    AvroType, CborType, CodecEncoding, CodecEncodingRule, CreateAvroWireSchema,
    CreateCborWireSchema, CreateJsonWireSchema, CreateSchema, DecimalType, DecimalValue,
    DecimalWidth, FieldName, FixedPointBounds, FixedPointScale, FixedPointWriteRefusal, JsonType,
    ParseAsType, SchemaField, SchemaName, WireSchemaField, WireSchemaName, WireSchemaStrictness,
    i256,
};
use nervix_primitives::sync::StdArc;

use super::{
    JsonDecoder,
    codec_properties::{CodecCase, GeneratedWireSchema, SchemafulFormat},
    decode_with_codec,
    generated_batches::{GeneratedSchema, LogicalValue},
};

/// Bytes one case reads its codec and rows from.
const CASE_BYTES: usize = 2048;

/// Most rows of one case, and most sliced away before and after.
const ROWS: usize = 6;
const MARGIN: usize = 2;
const FURTHER_ROWS: usize = ROWS - 1;
const ELEMENTS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContainerShape {
    Scalar,
    Vec,
    FixedArray,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AvroIntegerKind {
    Int,
    Long,
}

struct FixedPointCase {
    codec: CodecCase,
    digits: DecimalType,
    wire_scale: FixedPointScale,
    bounds: FixedPointBounds,
    shape: ContainerShape,
    optional: bool,
    sensitive: bool,
}

impl FixedPointCase {
    fn new(arbitrary: &mut Arbitrary<'_>) -> Self {
        let entropy = arbitrary.entropy();
        let format = entropy.pick(SchemafulFormat::ALL);
        let avro_int = entropy.pick([AvroIntegerKind::Int, AvroIntegerKind::Long]);
        let wide = entropy.flag();
        let precision = if wide {
            // 39..=76 -> 256-bit decimal storage.
            u64::try_from(entropy.count(37))
                .verified("small count")
                .checked_add(39)
                .verified("39..=76")
        } else {
            // 1..=38 -> 128-bit decimal storage.
            u64::try_from(entropy.count(37))
                .verified("small count")
                .checked_add(1)
                .verified("1..=38")
        };
        let scale = u64::try_from(entropy.count(usize::try_from(precision).verified("1..=76")))
            .verified("0..=precision");
        let digits = DecimalType::new(precision, scale).assured("drawn within 1..=76 and 0..=p");
        let wire_scale_raw = if entropy.flag() {
            // Bias near the internal scale so rescaling up, equal, and down all occur frequently.
            let delta = i64::try_from(entropy.count(6))
                .verified("small count")
                .checked_sub(3)
                .verified("delta in -3..=3");
            let candidate = i64::from(digits.scale()).saturating_add(delta).clamp(0, 76);
            u64::try_from(candidate).verified("clamped to 0..=76")
        } else {
            u64::try_from(entropy.count(76)).verified("0..=76")
        };
        let wire_scale = FixedPointScale::new(wire_scale_raw).assured("0..=76 is valid");
        let shape = entropy.pick([
            ContainerShape::Scalar,
            ContainerShape::Vec,
            ContainerShape::FixedArray,
        ]);
        let optional = entropy.flag();
        let sensitive = entropy.flag();
        let strictness = entropy.pick([WireSchemaStrictness::Strict, WireSchemaStrictness::Loose]);

        let bounds = match format {
            SchemafulFormat::Json => {
                FixedPointBounds::new(i128::from(i64::MIN), i128::from(u64::MAX))
            }
            SchemafulFormat::Cbor => {
                FixedPointBounds::new(!i128::from(u64::MAX), i128::from(u64::MAX))
            }
            SchemafulFormat::Avro => match avro_int {
                AvroIntegerKind::Int => {
                    FixedPointBounds::new(i128::from(i32::MIN), i128::from(i32::MAX))
                }
                AvroIntegerKind::Long => {
                    FixedPointBounds::new(i128::from(i64::MIN), i128::from(i64::MAX))
                }
            },
        };

        let field = FieldName::parse("reading").assured("literal field name");
        let scalar_ty = ParseAsType::Decimal(digits);
        let ty = match shape {
            ContainerShape::Scalar => scalar_ty,
            ContainerShape::Vec => ParseAsType::Vec {
                element: Box::new(scalar_ty),
            },
            ContainerShape::FixedArray => ParseAsType::Array {
                element: Box::new(scalar_ty),
                len: nonzero_ext::nonzero!(2u32),
            },
        };
        let schema = GeneratedSchema::new(CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("meter").assured("literal schema name"),
            fields: vec![SchemaField {
                name: field.clone(),
                ty,
                optional,
                sensitive,
            }],
        });
        let wire_name = WireSchemaName::parse("meter_wire").assured("literal wire schema name");
        let wire = match format {
            SchemafulFormat::Json => GeneratedWireSchema::Json(CreateJsonWireSchema {
                labels: Default::default(),
                name: wire_name,
                strictness,
                fields: vec![WireSchemaField {
                    name: field.clone(),
                    ty: match shape {
                        ContainerShape::Scalar => JsonType::Integer,
                        ContainerShape::Vec | ContainerShape::FixedArray => JsonType::Array,
                    },
                    optional,
                }],
            }),
            SchemafulFormat::Cbor => GeneratedWireSchema::Cbor(CreateCborWireSchema {
                labels: Default::default(),
                name: wire_name,
                strictness,
                fields: vec![WireSchemaField {
                    name: field.clone(),
                    ty: match shape {
                        ContainerShape::Scalar => CborType::Integer,
                        ContainerShape::Vec | ContainerShape::FixedArray => CborType::Array,
                    },
                    optional,
                }],
            }),
            SchemafulFormat::Avro => {
                let item = match avro_int {
                    AvroIntegerKind::Int => AvroType::Int,
                    AvroIntegerKind::Long => AvroType::Long,
                };
                GeneratedWireSchema::Avro(CreateAvroWireSchema {
                    labels: Default::default(),
                    name: wire_name,
                    strictness,
                    fields: vec![WireSchemaField {
                        name: field.clone(),
                        ty: match shape {
                            ContainerShape::Scalar => item,
                            ContainerShape::Vec | ContainerShape::FixedArray => {
                                AvroType::array_of(item)
                            }
                        },
                        optional,
                    }],
                })
            }
        };
        let rules = vec![CodecEncodingRule {
            field,
            encoding: CodecEncoding::FixedPoint { scale: wire_scale },
        }];
        Self {
            codec: CodecCase::compiled(schema, format, wire, rules),
            digits,
            wire_scale,
            bounds,
            shape,
            optional,
            sensitive,
        }
    }

    fn rows(&self, arbitrary: &mut Arbitrary<'_>) -> (RecordBatch, Vec<Option<Vec<DecimalValue>>>) {
        let entropy = arbitrary.entropy();
        let before = entropy.count(MARGIN);
        let rows = entropy
            .count(FURTHER_ROWS)
            .checked_add(1)
            .verified("bounded row count");
        let after = entropy.count(MARGIN);
        let through_rows = before.checked_add(rows).verified("small counts");
        let total = through_rows.checked_add(after).verified("small counts");

        let mut values: Vec<Option<Vec<DecimalValue>>> = Vec::with_capacity(total);
        for _ in 0..total {
            if self.optional && arbitrary.entropy().byte().is_multiple_of(4) {
                values.push(None);
                continue;
            }
            let count = match self.shape {
                ContainerShape::Scalar => 1,
                ContainerShape::Vec => arbitrary.entropy().count(ELEMENTS),
                ContainerShape::FixedArray => 2,
            };
            values.push(Some(
                (0..count).map(|_| self.draw_decimal(arbitrary)).collect(),
            ));
        }

        let column: ArrayRef = match self.shape {
            ContainerShape::Scalar => {
                let scalars: Vec<Option<DecimalValue>> = values
                    .iter()
                    .map(|row| row.as_ref().and_then(|items| items.first().copied()))
                    .collect();
                decimal_array(self.digits, &scalars)
            }
            ContainerShape::Vec => {
                let mut offsets = Vec::with_capacity(total + 1);
                offsets.push(0_i32);
                let mut flat: Vec<Option<DecimalValue>> = Vec::new();
                for row in &values {
                    if let Some(items) = row {
                        flat.extend(items.iter().copied().map(Some));
                    }
                    offsets.push(i32::try_from(flat.len()).verified("bounded element count"));
                }
                let ty = ParseAsType::Vec {
                    element: Box::new(ParseAsType::Decimal(self.digits)),
                };
                let DataType::List(field) = ty.arrow_data_type() else {
                    unreachable!("VEC compiles to Arrow List")
                };
                let validity: Vec<bool> = values.iter().map(Option::is_some).collect();
                StdArc::new(
                    ListArray::try_new(
                        field,
                        OffsetBuffer::new(ScalarBuffer::from(offsets)),
                        decimal_array(self.digits, &flat),
                        Some(NullBuffer::from(validity)),
                    )
                    .assured("offsets match elements"),
                )
            }
            ContainerShape::FixedArray => {
                let mut flat: Vec<Option<DecimalValue>> = Vec::with_capacity(total * 2);
                for row in &values {
                    match row {
                        Some(items) => flat.extend(items.iter().copied().map(Some)),
                        None => flat.extend([
                            Some(DecimalValue::zero(self.digits.digits())),
                            Some(DecimalValue::zero(self.digits.digits())),
                        ]),
                    }
                }
                let ty = ParseAsType::Array {
                    element: Box::new(ParseAsType::Decimal(self.digits)),
                    len: nonzero_ext::nonzero!(2u32),
                };
                let DataType::FixedSizeList(field, size) = ty.arrow_data_type() else {
                    unreachable!("ARRAY compiles to Arrow FixedSizeList")
                };
                let validity: Vec<bool> = values.iter().map(Option::is_some).collect();
                StdArc::new(
                    FixedSizeListArray::try_new(
                        field,
                        size,
                        decimal_array(self.digits, &flat),
                        Some(NullBuffer::from(validity)),
                    )
                    .assured("fixed-size elements match array length"),
                )
            }
        };

        let batch = RecordBatch::try_new(self.codec.schema.compiled.arrow_schema(), vec![column])
            .assured("column matches schema");
        let kept = values.drain(before..through_rows).collect();
        (batch.slice(before, rows), kept)
    }

    fn draw_decimal(&self, arbitrary: &mut Arbitrary<'_>) -> DecimalValue {
        match arbitrary.entropy().count(4) {
            0 => DecimalValue::zero(self.digits.digits()),
            1 => {
                // Draw a small wire integer and decode it so round-trip hits both signs and rescaling.
                let raw = i128::from(arbitrary.entropy().any_i64());
                DecimalValue::from_fixed_point(
                    raw,
                    self.wire_scale.digits_scale(),
                    self.digits.digits(),
                )
                .unwrap_or_else(|_| arbitrary.decimal_value(self.digits))
            }
            2 => {
                // Draw near the boundary of the format's bounds.
                let boundary = match arbitrary.entropy().count(3) {
                    0 => self.bounds.min(),
                    1 => self.bounds.max(),
                    2 => self.bounds.max().saturating_add(1),
                    _ => self.bounds.min().saturating_sub(1),
                };
                DecimalValue::from_fixed_point(
                    boundary,
                    self.wire_scale.digits_scale(),
                    self.digits.digits(),
                )
                .unwrap_or_else(|_| arbitrary.decimal_value(self.digits))
            }
            _ => arbitrary.decimal_value(self.digits),
        }
    }

    fn expected(&self, value: Option<&[DecimalValue]>) -> Outcome {
        let Some(decimals) = value else {
            return Outcome::Decodes(None);
        };
        for decimal in decimals {
            if let Err(refusal) =
                decimal.to_fixed_point(self.wire_scale.digits_scale(), self.bounds)
            {
                return Outcome::Refused(refusal);
            }
        }
        let mut items = decimals
            .iter()
            .map(|decimal| LogicalValue::Decimal(decimal.unscaled()));
        match self.shape {
            ContainerShape::Scalar => Outcome::Decodes(items.next()),
            ContainerShape::Vec => {
                Outcome::Decodes(Some(LogicalValue::Vec(items.map(Some).collect())))
            }
            ContainerShape::FixedArray => {
                Outcome::Decodes(Some(LogicalValue::Array(items.map(Some).collect())))
            }
        }
    }
}

fn decimal_array(digits: DecimalType, values: &[Option<DecimalValue>]) -> ArrayRef {
    match digits.width() {
        DecimalWidth::Bits128 => {
            let narrow: Vec<Option<i128>> = values
                .iter()
                .map(|value| {
                    value.map(|decimal| {
                        decimal
                            .unscaled_i128()
                            .verified("128-bit decimal fits i128")
                    })
                })
                .collect();
            StdArc::new(Decimal128Array::from(narrow).with_data_type(digits.arrow_data_type()))
        }
        DecimalWidth::Bits256 => {
            let wide: Vec<Option<i256>> = values
                .iter()
                .map(|value| value.map(DecimalValue::unscaled))
                .collect();
            StdArc::new(Decimal256Array::from(wide).with_data_type(digits.arrow_data_type()))
        }
    }
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Refused(FixedPointWriteRefusal),
    Decodes(Option<LogicalValue>),
}

/// Every `FIXED POINT <scale>` rule through `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` (`int` and
/// `long`), across 128-bit and 256-bit decimals, scalar and nested `VEC`/`ARRAY` containers,
/// optional nulls and sensitive fields, encodes and decodes back to the exact original values or
/// refuses its row with the exact `FixedPointWriteRefusal` naming the field without leaking
/// sensitive values.
#[test]
fn bolero_fixed_point_codecs_round_trip_or_refuse_exactly() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let case = FixedPointCase::new(&mut arbitrary);
            let (rows, values) = case.rows(&mut arbitrary);
            let batch = case.codec.schema.runtime_batch(rows);
            let encoder = case
                .codec
                .codec
                .batch_encoder(&batch)
                .assured("batch of codec's schema opens encoder");
            for (row, value) in values.iter().enumerate() {
                let expected = case.expected(value.as_deref());
                let mut payload = encoder.next_payload();
                let actual = match encoder.encode_row_into(row, &mut payload) {
                    Err(report) => {
                        let rendered = format!("{report:#}");
                        assert!(
                            rendered.contains("reading"),
                            "refusal must name the failing field: {rendered}"
                        );
                        if case.sensitive
                            && let Some(items) = value
                        {
                            for decimal in items {
                                let text = decimal.to_string();
                                // Ignore short strings like "0" or "1" that can appear in scale text.
                                if text.len() >= 5 {
                                    assert!(
                                        !rendered.contains(&text),
                                        "sensitive decimal value '{text}' leaked in error: \
                                         {rendered}"
                                    );
                                }
                            }
                        }
                        Outcome::Refused(
                            *report
                                .downcast_ref::<FixedPointWriteRefusal>()
                                .assured("refused fixed-point row carries FixedPointWriteRefusal"),
                        )
                    }
                    Ok(()) => {
                        let group = case.codec.decode_group(std::slice::from_ref(&payload));
                        assert!(
                            group.accepted[0],
                            "{:?} scale {} encoded payload must decode back",
                            case.codec.format, case.wire_scale
                        );
                        let mut decoded = LogicalValue::rows(group.batch.batch());
                        let mut decoded_row =
                            decoded.pop().assured("an accepted payload is one row");
                        Outcome::Decodes(decoded_row.pop().assured("the row has one field"))
                    }
                };
                assert_eq!(
                    actual, expected,
                    "{:?} {:?} scale {}: row {row} holding {value:?}",
                    case.codec.format, case.digits, case.wire_scale
                );
            }
        });
}

/// Malformed wire values (wrong wire types, CBOR bignum/decimal tags, JSON floats, lost
/// fractional digits, precision overflow) are refused cleanly with a typed `CodecError` naming
/// the field, without leaking sensitive payload values and without corrupting neighboring rows.
#[test]
fn bolero_fixed_point_codecs_refuse_malformed_or_overflowing_wire_payloads() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            let mut entropy = Entropy::new(input);
            let digits = DecimalType::new(6, 2).assured("DECIMAL<6, 2>");
            let scale = FixedPointScale::new(3).assured("scale 3");
            let field = FieldName::parse("reading").assured("field name");
            let schema = GeneratedSchema::new(CreateSchema {
                labels: Default::default(),
                name: SchemaName::parse("meter").assured("schema name"),
                fields: vec![SchemaField {
                    name: field.clone(),
                    ty: ParseAsType::Decimal(digits),
                    optional: false,
                    sensitive: true,
                }],
            });
            let wire_name = WireSchemaName::parse("meter_wire").assured("wire name");
            let rules = vec![CodecEncodingRule {
                field: field.clone(),
                encoding: CodecEncoding::FixedPoint { scale },
            }];
            let json_codec = CodecCase::compiled(
                schema.clone(),
                SchemafulFormat::Json,
                GeneratedWireSchema::Json(CreateJsonWireSchema {
                    labels: Default::default(),
                    name: wire_name.clone(),
                    strictness: WireSchemaStrictness::Strict,
                    fields: vec![WireSchemaField {
                        name: field.clone(),
                        ty: JsonType::Integer,
                        optional: false,
                    }],
                }),
                rules.clone(),
            );
            let cbor_codec = CodecCase::compiled(
                schema,
                SchemafulFormat::Cbor,
                GeneratedWireSchema::Cbor(CreateCborWireSchema {
                    labels: Default::default(),
                    name: wire_name,
                    strictness: WireSchemaStrictness::Strict,
                    fields: vec![WireSchemaField {
                        name: field,
                        ty: CborType::Integer,
                        optional: false,
                    }],
                }),
                rules,
            );

            // Good value (23070 at scale 3 -> 23.07) beside a bad value in the same batch.
            let good_json = br#"{"reading":23070}"#.to_vec();
            let bad_json = match entropy.count(4) {
                0 => br#"{"reading":230.7}"#.to_vec(),
                1 => format!(
                    r#"{{"reading":{}}}"#,
                    23_071 + i64::from(entropy.byte()) * 10
                )
                .into_bytes(),
                2 => br#"{"reading":99999999999}"#.to_vec(),
                3 => br#"{"reading":"23070"}"#.to_vec(),
                _ => br#"{"reading":18446744073709551616}"#.to_vec(),
            };
            let mut builder = json_codec.codec.schema().batch_builder(2);
            let mut decoder = JsonDecoder::default();
            decode_with_codec(&json_codec.codec, &good_json, &mut decoder, &mut builder)
                .assured("valid fixed-point JSON decodes");
            let err = decode_with_codec(&json_codec.codec, &bad_json, &mut decoder, &mut builder)
                .expect_err("bad fixed-point JSON must fail");
            let error = format!("{err:#}");
            assert!(error.contains("reading"), "{error}");
            assert!(!error.contains("99999999999"), "{error}");
            let batch = builder
                .finish()
                .assured("batch keeps good row after failed row");
            let rows = LogicalValue::rows(batch.batch());
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0][0],
                Some(LogicalValue::Decimal(i256::from_i128(2307)))
            );

            let mut good_cbor = Vec::new();
            ciborium::into_writer(
                &ciborium::value::Value::Map(vec![(
                    ciborium::value::Value::Text("reading".to_string()),
                    ciborium::value::Value::Integer(23070.into()),
                )]),
                &mut good_cbor,
            )
            .assured("encode valid CBOR");
            let mut bad_cbor = Vec::new();
            let bad_val = match entropy.count(3) {
                0 => ciborium::value::Value::Float(230.7),
                1 => ciborium::value::Value::Integer(23071.into()),
                2 => ciborium::value::Value::Tag(
                    4,
                    Box::new(ciborium::value::Value::Array(vec![
                        ciborium::value::Value::Integer((-1).into()),
                        ciborium::value::Value::Integer(2307.into()),
                    ])),
                ),
                _ => ciborium::value::Value::Text("23070".to_string()),
            };
            ciborium::into_writer(
                &ciborium::value::Value::Map(vec![(
                    ciborium::value::Value::Text("reading".to_string()),
                    bad_val,
                )]),
                &mut bad_cbor,
            )
            .assured("encode bad CBOR");
            let mut cbor_builder = cbor_codec.codec.schema().batch_builder(2);
            decode_with_codec(
                &cbor_codec.codec,
                &good_cbor,
                &mut decoder,
                &mut cbor_builder,
            )
            .assured("valid fixed-point CBOR decodes");
            let cbor_err = decode_with_codec(
                &cbor_codec.codec,
                &bad_cbor,
                &mut decoder,
                &mut cbor_builder,
            )
            .expect_err("bad fixed-point CBOR must fail");
            let cbor_error = format!("{cbor_err:#}");
            assert!(cbor_error.contains("reading"), "{cbor_error}");
            let cbor_batch = cbor_builder
                .finish()
                .assured("CBOR batch keeps good row after failed row");
            let cbor_rows = LogicalValue::rows(cbor_batch.batch());
            assert_eq!(cbor_rows.len(), 1);
            assert_eq!(
                cbor_rows[0][0],
                Some(LogicalValue::Decimal(i256::from_i128(2307)))
            );
        });
}
