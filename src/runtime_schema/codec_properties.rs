//! Generated schemaful codecs and rows through their encoders and decoders.
//!
//! Layer: test harness.
//!
//! - **Owns.** Generated `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` codecs of the shapes the registry
//!   accepts, the framing each format's batch container wraps around its members, the round trip
//!   of every row of a batch through one of them, and the property that a group of payloads
//!   decodes to exactly what each payload decodes to alone.
//! - **Depends on.** The generated batches and their logical oracle, the codec Models and the
//!   compiled codecs' row encoder and payload decoder.
//! - **Must not know.** Ingestors, emitters, connectors or the ingest group that owns a builder.
//!
//! The JAQ-native, protobuf and syslog codecs stay outside these properties: their contracts are
//! transformations and fixed field projections, which their own tests state. The numbers a
//! JAQ-native or protobuf codec carries through unchanged programs are held by
//! `transforming_codec_properties`.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use apache_avro::reader::datum::GenericDatumReader;
use arrow_array::{ArrayRef, Decimal128Array, Decimal256Array, RecordBatch};
use bigdecimal::{
    BigDecimal,
    num_bigint::{BigInt, Sign},
};
use ciborium::{
    tag::{Captured, Required},
    value::Value as CborValue,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_models::{
    AvroType, CborType, CodecEncoding, CodecEncodingRule, CodecName, CodecWireFormat,
    CreateAvroWireSchema, CreateCborWireSchema, CreateCodec, CreateJsonWireSchema, CreateSchema,
    DecimalType, DecimalValue, DecimalWidth, FieldName, JsonType, ParseAsType,
    ResolvedCodecWireFormat, SchemaField, SchemaName, WireSchemaField, WireSchemaName,
    WireSchemaStrictness,
};
use nervix_primitives::sync::{Arc, StdArc};
use serde::Deserialize;
use serde_json::Value as JsonValue;

use super::{CodecError, CompiledCodec, JsonDecoder, compile_codec, decode_with_codec};
use crate::runtime_schema::{
    RuntimeRecordBatch,
    generated_batches::{
        BatchRows, Damage, GeneratedDomain, GeneratedSchema, LogicalValue, Place, assert_same_batch,
    },
};

/// The bytes one case reads its codec, rows and damage from.
const CASE_BYTES: usize = 4096;

/// The most damaged payloads one group interleaves with the valid ones.
const DAMAGED_PAYLOADS: usize = 4;

/// The most damaged payloads a group reads after its first.
const FURTHER_DAMAGED_PAYLOADS: usize = DAMAGED_PAYLOADS - 1;

/// A schemaful wire format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemafulFormat {
    Json,
    Cbor,
    Avro,
}

impl SchemafulFormat {
    pub(crate) const ALL: [Self; 3] = [Self::Json, Self::Cbor, Self::Avro];

    /// The values this format's codecs promise to preserve.
    pub(crate) fn domain(self) -> GeneratedDomain {
        match self {
            Self::Json => GeneratedDomain::Json,
            Self::Cbor => GeneratedDomain::Cbor,
            Self::Avro => GeneratedDomain::Avro,
        }
    }

    /// The batch container this format writes around `members`, framed from the formats'
    /// specifications rather than the codec: a JSON array, a definite-length CBOR array, and one
    /// Avro array block of zig-zag counted items ended by a zero count.
    pub(crate) fn framed(self, members: &[Vec<u8>]) -> Vec<u8> {
        let mut container = Vec::new();
        match self {
            Self::Json => {
                container.push(b'[');
                for (index, member) in members.iter().enumerate() {
                    if index > 0 {
                        container.push(b',');
                    }
                    container.extend_from_slice(member);
                }
                container.push(b']');
            }
            Self::Cbor => {
                // Major type 4 with the count as its argument: inline below 24, then the shortest
                // big-endian width that holds it.
                let count = members.len();
                if count < 24 {
                    let count = u8::try_from(count).verified("the branch holds counts below 24");
                    container.push(0x80 | count);
                } else if let Ok(count) = u8::try_from(count) {
                    container.extend_from_slice(&[0x98, count]);
                } else {
                    let count = u16::try_from(count)
                        .assured("a generated batch holds far fewer than 65,536 members");
                    container.push(0x99);
                    container.extend_from_slice(&count.to_be_bytes());
                }
                for member in members {
                    container.extend_from_slice(member);
                }
            }
            Self::Avro => {
                // One block: its count, a positive long `n` zig-zagged to `2n` and written seven
                // bits at a time, low first; its items; and the zero count that ends the array.
                let mut zigzag = u64::try_from(members.len())
                    .assured("a member count fits u64")
                    .checked_mul(2)
                    .assured("a generated batch holds far fewer than 2^63 members");
                loop {
                    let low = u8::try_from(zigzag & 0x7f).assured("seven bits fit u8");
                    zigzag >>= 7;
                    if zigzag == 0 {
                        container.push(low);
                        break;
                    }
                    container.push(low | 0x80);
                }
                for member in members {
                    container.extend_from_slice(member);
                }
                container.push(0);
            }
        }
        container
    }
}

/// The wire schema a generated codec reads from and writes to.
#[derive(Debug, Clone)]
pub(crate) enum GeneratedWireSchema {
    Json(CreateJsonWireSchema),
    Cbor(CreateCborWireSchema),
    Avro(CreateAvroWireSchema),
}

impl GeneratedWireSchema {
    /// The wire format a codec resolves when it names this wire schema.
    pub(crate) fn resolved(&self) -> ResolvedCodecWireFormat<'_> {
        match self {
            Self::Json(schema) => ResolvedCodecWireFormat::Json(schema.into()),
            Self::Cbor(schema) => ResolvedCodecWireFormat::Cbor(schema.into()),
            Self::Avro(schema) => ResolvedCodecWireFormat::Avro(schema.into()),
        }
    }
}

/// A schemaful codec of a generated schema, of the shape the registry accepts, and the codec
/// compiled from it.
#[derive(Debug, Clone)]
pub(crate) struct CodecCase {
    pub(crate) schema: GeneratedSchema,
    pub(crate) format: SchemafulFormat,
    pub(crate) wire: GeneratedWireSchema,
    pub(crate) model: CreateCodec,
    pub(crate) codec: Arc<CompiledCodec>,
}

impl CodecCase {
    pub(crate) fn new(arbitrary: &mut Arbitrary<'_>) -> Self {
        let format = arbitrary.entropy().pick(SchemafulFormat::ALL);
        let schema = format.domain().schema(arbitrary);
        Self::with_schema(arbitrary, format, schema)
    }

    /// A codec of `format` for `schema`, its wire schema drawn from `arbitrary`.
    pub(crate) fn with_schema(
        arbitrary: &mut Arbitrary<'_>,
        format: SchemafulFormat,
        schema: GeneratedSchema,
    ) -> Self {
        let strictness = arbitrary
            .entropy()
            .pick([WireSchemaStrictness::Strict, WireSchemaStrictness::Loose]);
        let wire_name =
            WireSchemaName::parse("generated_wire").assured("the wire schema name is a literal");
        // A wire schema lists the fields in any order; Avro writes them in this order, and every
        // codec still decodes into the internal schema's column order.
        let mut order: Vec<usize> = (0..schema.model.fields.len()).collect();
        for position in (1..order.len()).rev() {
            let other = arbitrary.entropy().count(position);
            order.swap(position, other);
        }
        let mut encoding_rules = Vec::new();
        let wire = match format {
            SchemafulFormat::Json => {
                let mut fields = Vec::with_capacity(order.len());
                for index in &order {
                    let field = &schema.model.fields[*index];
                    let duration_as_text = exact_duration_as_text(arbitrary, &field.ty);
                    let ty = json_wire_type(&field.ty, duration_as_text);
                    // A rule on a list field governs its innermost elements, as on a scalar.
                    let encoding = match field.ty.innermost_element() {
                        ParseAsType::Datetime => Some(CodecEncoding::Rfc3339),
                        ParseAsType::Bytes => Some(CodecEncoding::Base64),
                        ParseAsType::Duration => Some(exact_duration_rule(duration_as_text)),
                        _ => None,
                    };
                    if let Some(encoding) = encoding {
                        encoding_rules.push(CodecEncodingRule {
                            field: field.name.clone(),
                            encoding,
                        });
                    }
                    fields.push(WireSchemaField {
                        name: field.name.clone(),
                        ty,
                        optional: field.optional,
                    });
                }
                GeneratedWireSchema::Json(CreateJsonWireSchema {
                    labels: Default::default(),
                    name: wire_name,
                    strictness,
                    fields,
                })
            }
            SchemafulFormat::Cbor => {
                let mut fields = Vec::with_capacity(order.len());
                for index in &order {
                    let field = &schema.model.fields[*index];
                    let duration_as_text = exact_duration_as_text(arbitrary, &field.ty);
                    let ty = cbor_wire_type(&field.ty, duration_as_text);
                    let encoding = match field.ty.innermost_element() {
                        ParseAsType::Datetime => Some(CodecEncoding::Rfc3339),
                        ParseAsType::Duration => Some(exact_duration_rule(duration_as_text)),
                        _ => None,
                    };
                    if let Some(encoding) = encoding {
                        encoding_rules.push(CodecEncodingRule {
                            field: field.name.clone(),
                            encoding,
                        });
                    }
                    fields.push(WireSchemaField {
                        name: field.name.clone(),
                        ty,
                        optional: field.optional,
                    });
                }
                let definition = CreateCborWireSchema {
                    labels: Default::default(),
                    name: wire_name,
                    strictness,
                    fields,
                };
                GeneratedWireSchema::Cbor(definition)
            }
            SchemafulFormat::Avro => {
                let mut fields = Vec::with_capacity(order.len());
                for index in &order {
                    let field = &schema.model.fields[*index];
                    let innermost = field.ty.innermost_element();
                    let bytes_as_text =
                        *innermost == ParseAsType::Bytes && arbitrary.entropy().flag();
                    let duration_as_text = exact_duration_as_text(arbitrary, &field.ty);
                    let ty = avro_wire_type(&field.ty, bytes_as_text, duration_as_text);
                    if bytes_as_text {
                        encoding_rules.push(CodecEncodingRule {
                            field: field.name.clone(),
                            encoding: CodecEncoding::Base64,
                        });
                    }
                    if *innermost == ParseAsType::Datetime {
                        encoding_rules.push(CodecEncodingRule {
                            field: field.name.clone(),
                            encoding: CodecEncoding::Rfc3339,
                        });
                    }
                    if *innermost == ParseAsType::Duration {
                        encoding_rules.push(CodecEncodingRule {
                            field: field.name.clone(),
                            encoding: exact_duration_rule(duration_as_text),
                        });
                    }
                    fields.push(WireSchemaField {
                        name: field.name.clone(),
                        ty,
                        optional: field.optional,
                    });
                }
                GeneratedWireSchema::Avro(CreateAvroWireSchema {
                    labels: Default::default(),
                    name: wire_name,
                    strictness,
                    fields,
                })
            }
        };
        Self::compiled(schema, format, wire, encoding_rules)
    }

    /// The codec of `format` for `schema` that reads and writes `wire` under `encoding_rules`,
    /// which must be a shape the registry accepts.
    pub(crate) fn compiled(
        schema: GeneratedSchema,
        format: SchemafulFormat,
        wire: GeneratedWireSchema,
        encoding_rules: Vec<CodecEncodingRule>,
    ) -> Self {
        let wire_name = match &wire {
            GeneratedWireSchema::Json(definition) => definition.name.clone(),
            GeneratedWireSchema::Cbor(definition) => definition.name.clone(),
            GeneratedWireSchema::Avro(definition) => definition.name.clone(),
        };
        let wire_format = match format {
            SchemafulFormat::Json => CodecWireFormat::Json {
                wire_schema: wire_name,
            },
            SchemafulFormat::Cbor => CodecWireFormat::Cbor {
                wire_schema: wire_name,
            },
            SchemafulFormat::Avro => CodecWireFormat::Avro {
                wire_schema: wire_name,
            },
        };
        let model = CreateCodec {
            labels: Default::default(),
            name: CodecName::parse("generated_codec").assured("the codec name is a literal"),
            wire_format,
            schema: schema.model.name.clone(),
            encoding_rules,
        };
        let codec = compile_codec(&model, schema.compiled.clone(), wire.resolved())
            .assured("a generated codec of an accepted shape compiles");
        Self {
            schema,
            format,
            wire,
            model,
            codec,
        }
    }

    /// The payload the codec writes for every row of `batch`, in order.
    fn encode(&self, batch: &RuntimeRecordBatch) -> Vec<Vec<u8>> {
        let encoder = self
            .codec
            .batch_encoder(batch)
            .assured("a batch of the codec's schema opens an encoder");
        let mut payloads = Vec::with_capacity(batch.batch().num_rows());
        for row in 0..batch.batch().num_rows() {
            let mut payload = encoder.next_payload();
            encoder
                .encode_row_into(row, &mut payload)
                .assured("every value of the codec's domain encodes");
            payloads.push(payload);
        }
        payloads
    }

    /// Decodes `payloads` in order into one batch, as one ingest group decodes them, answering for
    /// each payload whether it decoded into its one message.
    pub(crate) fn decode_group(&self, payloads: &[Vec<u8>]) -> GroupDecoding {
        let mut builder = self.codec.schema().batch_builder(payloads.len());
        let mut decoder = JsonDecoder::default();
        let mut accepted = Vec::with_capacity(payloads.len());
        for payload in payloads {
            match decode_with_codec(&self.codec, payload, &mut decoder, &mut builder) {
                Ok(()) => accepted.push(true),
                Err(refused) => {
                    assert_typed_decode_failure(&refused);
                    accepted.push(false);
                }
            }
        }
        let batch = builder
            .finish()
            .assured("the builder holds whole rows after every payload");
        GroupDecoding { accepted, batch }
    }
}

/// The payloads one group decoded and the batch it decoded them into.
pub(crate) struct GroupDecoding {
    pub(crate) accepted: Vec<bool>,
    pub(crate) batch: RuntimeRecordBatch,
}

/// A failure a decoder reports for the payload it was handed, not one of the codec's own contract.
fn assert_typed_decode_failure(refused: &error_stack::Report<CodecError>) {
    assert!(
        matches!(
            refused.current_context(),
            CodecError::JsonDecode { .. }
                | CodecError::JsonSyntax { .. }
                | CodecError::CborDecode { .. }
                | CodecError::CborHeaderScan { .. }
                | CodecError::AvroDecode { .. }
                | CodecError::ExpectedObject { .. }
                | CodecError::MissingField { .. }
                | CodecError::UnexpectedField { .. }
                | CodecError::ParseField { .. }
        ),
        "a payload is refused with the defect of its own bytes: {refused:?}"
    );
}

/// Whether a field of `ty` writes its `DURATION` values as ISO 8601 text rather than as whole
/// nanoseconds, the two rules that carry every duration exactly; drawn only for a field that holds
/// durations.
fn exact_duration_as_text(arbitrary: &mut Arbitrary<'_>, ty: &ParseAsType) -> bool {
    *ty.innermost_element() == ParseAsType::Duration && arbitrary.entropy().flag()
}

/// The rule that carries every duration exactly in the representation drawn for its field.
fn exact_duration_rule(as_text: bool) -> CodecEncoding {
    if as_text {
        CodecEncoding::Iso8601
    } else {
        CodecEncoding::Nanos
    }
}

/// The JSON representation for one internal field; text interchange is declared by the codec, and
/// a `DURATION` travels as ISO 8601 text or a whole number of nanoseconds.
fn json_wire_type(ty: &ParseAsType, duration_as_text: bool) -> JsonType {
    match ty {
        ParseAsType::U8
        | ParseAsType::I8
        | ParseAsType::U16
        | ParseAsType::I16
        | ParseAsType::U32
        | ParseAsType::I32
        | ParseAsType::U64
        | ParseAsType::I64 => JsonType::Integer,
        ParseAsType::F32 | ParseAsType::F64 | ParseAsType::Decimal(_) => JsonType::Number,
        ParseAsType::Datetime | ParseAsType::String | ParseAsType::Bytes => JsonType::String,
        ParseAsType::Bool => JsonType::Boolean,
        ParseAsType::Array { .. } | ParseAsType::Vec { .. } => JsonType::Array,
        ParseAsType::Duration if duration_as_text => JsonType::String,
        ParseAsType::Duration => JsonType::Integer,
    }
}

/// The CBOR wire type the registry binds to an internal field of type `ty`, a `DURATION` as text
/// or an integer.
fn cbor_wire_type(ty: &ParseAsType, duration_as_text: bool) -> CborType {
    match ty {
        ParseAsType::U8
        | ParseAsType::I8
        | ParseAsType::U16
        | ParseAsType::I16
        | ParseAsType::U32
        | ParseAsType::I32
        | ParseAsType::U64
        | ParseAsType::I64 => CborType::Integer,
        ParseAsType::F32 | ParseAsType::F64 => CborType::Float,
        ParseAsType::Datetime | ParseAsType::String => CborType::Text,
        ParseAsType::Bool => CborType::Boolean,
        ParseAsType::Bytes => CborType::Bytes,
        ParseAsType::Array { .. } | ParseAsType::Vec { .. } => CborType::Array,
        ParseAsType::Duration if duration_as_text => CborType::Text,
        ParseAsType::Duration => CborType::Integer,
        ParseAsType::Decimal(_) => CborType::Decimal,
    }
}

/// Ciborium widens an `F32` before writing it, which quiets a signaling NaN while retaining its
/// sign and payload. The CBOR codec preserves every other float bit, including signed zero, so
/// only that one conversion belongs in the expected value of a generated row.
fn cbor_value_as_written(value: LogicalValue) -> LogicalValue {
    match value {
        LogicalValue::F32(bits)
            if bits & 0x7f80_0000 == 0x7f80_0000
                && bits & 0x007f_ffff != 0
                && bits & 0x0040_0000 == 0 =>
        {
            LogicalValue::F32(bits | 0x0040_0000)
        }
        LogicalValue::Array(values) => LogicalValue::Array(
            values
                .into_iter()
                .map(|value| value.map(cbor_value_as_written))
                .collect(),
        ),
        LogicalValue::Vec(values) => LogicalValue::Vec(
            values
                .into_iter()
                .map(|value| value.map(cbor_value_as_written))
                .collect(),
        ),
        value => value,
    }
}

fn assert_schemaful_batch(
    actual: &arrow_array::RecordBatch,
    expected: &arrow_array::RecordBatch,
    format: SchemafulFormat,
) {
    if format != SchemafulFormat::Cbor {
        assert_same_batch(actual, expected);
        return;
    }
    assert_eq!(
        actual.schema(),
        expected.schema(),
        "the schema is preserved"
    );
    assert_eq!(
        actual.num_rows(),
        expected.num_rows(),
        "every row is preserved"
    );
    let expected_rows: Vec<Vec<Option<LogicalValue>>> = LogicalValue::rows(expected)
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| value.map(cbor_value_as_written))
                .collect()
        })
        .collect();
    assert_eq!(
        LogicalValue::rows(actual),
        expected_rows,
        "every CBOR value and null is preserved after signaling F32 NaNs are quieted"
    );
}

/// The Avro wire type the registry binds to an internal field of type `ty`: an array for each list
/// level, around the item its innermost element binds, a `BYTES` element written as `string`
/// under `BASE64` when `bytes_as_text`, and a `DURATION` as `string` or `long`.
fn avro_wire_type(ty: &ParseAsType, bytes_as_text: bool, duration_as_text: bool) -> AvroType {
    match ty {
        ParseAsType::Array { element, .. } | ParseAsType::Vec { element } => {
            AvroType::array_of(avro_wire_type(element, bytes_as_text, duration_as_text))
        }
        ParseAsType::Bool => AvroType::Boolean,
        ParseAsType::I32 => AvroType::Int,
        ParseAsType::I64 => AvroType::Long,
        ParseAsType::F32 => AvroType::Float,
        ParseAsType::F64 => AvroType::Double,
        ParseAsType::String | ParseAsType::Datetime => AvroType::String,
        ParseAsType::Bytes if bytes_as_text => AvroType::String,
        ParseAsType::Bytes => AvroType::Bytes,
        ParseAsType::U8
        | ParseAsType::I8
        | ParseAsType::U16
        | ParseAsType::I16
        | ParseAsType::U32
        | ParseAsType::U64 => {
            unreachable!("the Avro domain declares no narrow or unsigned integer at any depth")
        }
        ParseAsType::Duration if duration_as_text => AvroType::String,
        ParseAsType::Duration => AvroType::Long,
        ParseAsType::Decimal(digits) => AvroType::Decimal(*digits),
    }
}

/// Every row a schemaful codec encodes decodes back into exactly that row: the payloads of a whole
/// batch, decoded in order into one builder as an ingest group decodes them, form a batch of the
/// codec's schema holding every value and null of the original, floats by their bits except for
/// ciborium's signaling `F32` NaN quieting, datetimes to the nanosecond, bytes, Unicode text and
/// nested lists, whatever order the wire schema lists the fields in.
#[test]
fn bolero_schemaful_codecs_decode_every_row_they_encode() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let case = CodecCase::new(&mut arbitrary);
            let rows = case.format.domain().batch(&mut arbitrary, &case.schema);
            let batch = case.schema.runtime_batch(rows.clone());
            let payloads = case.encode(&batch);
            let decoded = case.decode_group(&payloads);
            assert!(
                decoded.accepted.iter().all(|accepted| *accepted),
                "every encoded row decodes"
            );
            assert_schemaful_batch(decoded.batch.batch(), &rows, case.format);
        });
}

fn assert_cbor_floats_beside_a_decimal(ty: ParseAsType, value: f64) {
    let digits = DecimalType::new(10, 2).assured("the payment has two decimal places");
    let fields = [
        ("price", ParseAsType::Decimal(digits)),
        ("reading", ty.clone()),
        (
            "history",
            ParseAsType::Vec {
                element: Box::new(ty),
            },
        ),
    ];
    let schema = GeneratedSchema::new(CreateSchema {
        labels: Default::default(),
        name: SchemaName::parse("payment").assured("a literal schema name"),
        fields: fields
            .into_iter()
            .map(|(name, ty)| SchemaField {
                name: FieldName::parse(name).assured("a literal field name"),
                ty,
                optional: false,
                sensitive: false,
            })
            .collect(),
    });
    let mut arbitrary = Arbitrary::new(&[], Domain::Vocabulary);
    let codec = CodecCase::with_schema(&mut arbitrary, SchemafulFormat::Cbor, schema);
    let float = CborValue::Float(value);
    let history = vec![float.clone(), CborValue::Float(-0.0)];
    let price = CborValue::Tag(
        4,
        Box::new(CborValue::Array(vec![
            CborValue::Integer((-2_i64).into()),
            CborValue::Integer(1999_i64.into()),
        ])),
    );
    let row = CborValue::Map(vec![
        (CborValue::Text("price".into()), price),
        (CborValue::Text("reading".into()), float.clone()),
        (
            CborValue::Text("history".into()),
            CborValue::Array(history.clone()),
        ),
    ]);
    let mut input = Vec::new();
    ciborium::into_writer(&row, &mut input).assured("the input record can be written as CBOR");
    let original = codec.decode_group(&[input]);
    assert_eq!(original.accepted, [true]);
    let output = codec.encode(&original.batch);
    assert_eq!(output.len(), 1);

    #[derive(Deserialize)]
    struct Payment {
        price: Required<(i64, i64), 4>,
        reading: CborValue,
        history: Vec<CborValue>,
    }
    let payment: Payment =
        ciborium::from_reader(output[0].as_slice()).assured("the writer emits a CBOR payment");
    assert_eq!(payment.price.0, (-2, 1999));
    assert_eq!(payment.reading, float, "the scalar is a native CBOR float");
    assert_eq!(
        payment.history, history,
        "the list holds native CBOR floats"
    );

    let decoded = codec.decode_group(&output);
    assert_eq!(decoded.accepted, [true]);
    assert_schemaful_batch(
        decoded.batch.batch(),
        original.batch.batch(),
        SchemafulFormat::Cbor,
    );
}

#[test]
fn cbor_f32_stays_a_float_beside_a_decimal() {
    assert_cbor_floats_beside_a_decimal(ParseAsType::F32, f64::from(f32::from_bits(1)));
}

#[test]
fn cbor_f64_stays_a_float_beside_a_decimal() {
    assert_cbor_floats_beside_a_decimal(ParseAsType::F64, 1.0_f64.next_up());
}

/// Each library reads the amount Nervix wrote from a record with one exact decimal field.
fn assert_native_decimal(
    format: SchemafulFormat,
    digits: DecimalType,
    expected: BigInt,
    payload: &[u8],
) {
    match format {
        SchemafulFormat::Avro => {
            let schema = apache_avro::Schema::parse(&serde_json::json!({
                "type": "record", "name": "amounts",
                "fields": [{ "name": "amount", "type": {
                    "type": "bytes", "logicalType": "decimal",
                    "precision": digits.precision(), "scale": digits.scale(),
                }}],
            }))
            .assured("the independent Avro schema is valid");
            let mut input = payload;
            let value = GenericDatumReader::builder(&schema)
                .build()
                .assured("the independent Avro schema resolves")
                .read_value(&mut input)
                .assured("Avro reads its native decimal record");
            let apache_avro::types::Value::Record(fields) = value else {
                panic!("expected an Avro record");
            };
            let [(name, apache_avro::types::Value::Decimal(decimal))] = fields.as_slice() else {
                panic!("expected one Avro logical decimal");
            };
            assert_eq!(name, "amount");
            assert_eq!(BigInt::from(decimal.clone()), expected);
            assert!(
                input.is_empty(),
                "the Avro reader consumed the whole record"
            );
        }
        SchemafulFormat::Cbor => {
            #[derive(Deserialize)]
            struct Record {
                amount: Required<(Captured<CborValue>, Captured<CborValue>), 4>,
            }
            // Captured reads bignum tags before ciborium's ordinary Value visitor normalizes them.
            let record: Record =
                ciborium::from_reader(payload).assured("CBOR reads tag 4 and its two items");
            let (exponent, mantissa) = record.amount.0;
            let Captured(None, CborValue::Integer(exponent)) = exponent else {
                panic!("the decimal exponent is a native integer");
            };
            assert_eq!(i128::from(exponent), -i128::from(digits.scale()));
            let actual = match mantissa {
                Captured(None, CborValue::Integer(mantissa)) => BigInt::from(i128::from(mantissa)),
                Captured(Some(tag @ (2 | 3)), CborValue::Bytes(bytes)) => {
                    assert!(bytes.len() > 8, "a shorter integer needs no bignum tag");
                    assert_ne!(
                        bytes.first(),
                        Some(&0),
                        "the bignum has no redundant leading zero"
                    );
                    let magnitude = BigInt::from_bytes_be(Sign::Plus, &bytes);
                    if tag == 3 { !magnitude } else { magnitude }
                }
                other => panic!("expected a native integer or bignum: {other:?}"),
            };
            assert_eq!(actual, expected);
        }
        SchemafulFormat::Json => {
            #[derive(Deserialize)]
            struct Record<'a> {
                #[serde(borrow)]
                amount: &'a serde_json::value::RawValue,
            }
            let record: Record<'_> =
                serde_json::from_slice(payload).assured("JSON reads one decimal amount");
            let reference = bigdecimal::BigDecimal::new(expected, i64::from(digits.scale()));
            assert_eq!(record.amount.get(), reference.to_plain_string());
        }
    }
}

fn check_native_decimal(arbitrary: &mut Arbitrary<'_>, digits: DecimalType, value: DecimalValue) {
    let schema = GeneratedSchema::new(CreateSchema {
        labels: Default::default(),
        name: SchemaName::parse("amounts").assured("a literal schema name"),
        fields: vec![SchemaField {
            name: FieldName::parse("amount").assured("a literal field name"),
            ty: ParseAsType::Decimal(digits),
            optional: false,
            sensitive: false,
        }],
    });
    let column: ArrayRef = match digits.width() {
        DecimalWidth::Bits128 => StdArc::new(
            Decimal128Array::from(vec![
                value.unscaled_i128().assured("this precision fits i128"),
            ])
            .with_data_type(digits.arrow_data_type()),
        ),
        DecimalWidth::Bits256 => StdArc::new(
            Decimal256Array::from(vec![value.unscaled()]).with_data_type(digits.arrow_data_type()),
        ),
    };
    let rows = RecordBatch::try_new(schema.compiled.arrow_schema(), vec![column])
        .assured("the decimal column has the schema's type");
    let batch = schema.runtime_batch(rows.clone());
    for format in [
        SchemafulFormat::Avro,
        SchemafulFormat::Cbor,
        SchemafulFormat::Json,
    ] {
        let case = CodecCase::with_schema(arbitrary, format, schema.clone());
        let mut payloads = case.encode(&batch);
        let payload = payloads.pop().assured("the encoder wrote one row");
        let expected = BigInt::from_signed_bytes_be(&value.unscaled().to_be_bytes());
        assert_native_decimal(format, digits, expected.clone(), &payload);
        let mut truncated = payload.clone();
        truncated.pop().assured("the encoded record has bytes");
        let decoded = case.decode_group(&[truncated, payload]);
        assert_eq!(decoded.accepted, [false, true]);
        assert_schemaful_batch(decoded.batch.batch(), &rows, format);
        if format == SchemafulFormat::Json {
            check_json_decimal_spellings(&case, digits, &expected, &rows);
        }
    }
}

/// The reference reads a number with unbounded precision before testing the declared digits.
fn check_json_decimal_spellings(
    case: &CodecCase,
    digits: DecimalType,
    coefficient: &BigInt,
    rows: &RecordBatch,
) {
    let places = i64::from(digits.scale());
    let expected = BigDecimal::new(coefficient.clone(), places);
    let exact = format!("{coefficient}e-{places}");
    let extra_digit = format!("{}1e-{}", coefficient, places + 1);
    let too_large = format!("1e{}", i64::from(digits.precision()) - places);
    let spellings = [extra_digit.as_str(), &too_large, "1e-", &exact];
    let accepted = spellings.map(|text| {
        let Ok(value) = text.parse::<BigDecimal>() else {
            return false;
        };
        let scaled = value.with_scale(places);
        value == scaled && scaled.digits() <= u64::from(digits.precision())
    });
    assert_eq!(accepted, [false, false, false, true]);
    assert_eq!(exact.parse::<BigDecimal>().ok().as_ref(), Some(&expected));
    let payloads = spellings.map(|text| format!(r#"{{"amount":{text}}}"#).into_bytes());
    let decoded = case.decode_group(&payloads);
    assert_eq!(decoded.accepted, accepted);
    assert_schemaful_batch(decoded.batch.batch(), rows, SchemafulFormat::Json);
}

#[test]
fn bolero_native_decimals_round_trip_and_match_the_format_readers() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            for width in [DecimalWidth::Bits128, DecimalWidth::Bits256] {
                let digits = arbitrary.decimal_type_of(width);
                let value = arbitrary.decimal_value(digits);
                check_native_decimal(&mut arbitrary, digits, value);
            }
        });
}

#[test]
fn a_negative_bignum_with_sixteen_magnitude_bytes_round_trips() {
    let digits = DecimalType::new(40, 0).assured("40 digits hold the test coefficient");
    let value = DecimalValue::read("-170141183460469231731687303715884105729", digits.digits())
        .assured("the value is one below the minimum i128");
    check_native_decimal(&mut Arbitrary::new(&[], Domain::Vocabulary), digits, value);
}

/// How one damaged payload of a group differs from a payload the codec wrote.
#[derive(Debug, Clone)]
enum PayloadDamage {
    /// The bytes are damaged the way any encoding can be.
    Bytes(Damage),
    /// The format's value model is damaged, so the payload still parses and fails, if at all,
    /// while its row is being appended.
    Model(ModelDamage),
}

impl PayloadDamage {
    /// One damage of a payload in `format`, read from the front of `entropy`. An Avro payload is
    /// damaged as bytes.
    fn draw(entropy: &mut Entropy<'_>, format: SchemafulFormat) -> Self {
        if format == SchemafulFormat::Avro {
            return Self::Bytes(Damage::draw(entropy));
        }
        let choices = if format == SchemafulFormat::Cbor {
            7
        } else {
            4
        };
        match entropy.byte() % choices {
            0 => Self::Bytes(Damage::draw(entropy)),
            1 => Self::Model(ModelDamage::Value {
                leaf: Place::draw(entropy),
                replacement: replacement_value(entropy),
            }),
            2 => Self::Model(ModelDamage::KeyRemoved {
                key: Place::draw(entropy),
            }),
            3 => Self::Model(ModelDamage::KeyAdded),
            4 => Self::Model(ModelDamage::CborTag),
            5 => Self::Model(ModelDamage::CborNonTextKey),
            _ => Self::Model(ModelDamage::CborDuplicateKey),
        }
    }
}

/// What a damage does to the JSON or CBOR value model of a payload.
#[derive(Debug, Clone)]
enum ModelDamage {
    /// One scalar value holds a value of another kind or out of range.
    Value {
        /// Which of the payload's scalar values is replaced.
        leaf: Place,
        replacement: JsonValue,
    },
    /// The object loses one key.
    KeyRemoved {
        /// Which of the object's keys is removed.
        key: Place,
    },
    /// The object gains a key the wire schema does not declare.
    KeyAdded,
    /// A CBOR field contains a tagged item.
    CborTag,
    /// A CBOR field contains a map with a non-text key.
    CborNonTextKey,
    /// A CBOR map repeats a field key.
    CborDuplicateKey,
}

impl ModelDamage {
    /// Damages `value`, which stays as it is when it holds nothing this damage could change.
    fn apply(&self, value: &mut JsonValue) {
        match self {
            Self::Value { leaf, replacement } => {
                let leaves = count_leaves(value);
                if leaves > 0 {
                    replace_leaf(value, leaf.among(leaves), &mut 0, replacement.clone());
                }
            }
            Self::KeyRemoved { key } => {
                if let JsonValue::Object(members) = value {
                    let keys: Vec<String> = members.keys().cloned().collect();
                    if !keys.is_empty() {
                        members.remove(&keys[key.among(keys.len())]);
                    }
                }
            }
            Self::KeyAdded => {
                if let JsonValue::Object(members) = value {
                    members.insert("undeclared field".to_string(), JsonValue::Bool(true));
                }
            }
            Self::CborTag | Self::CborNonTextKey | Self::CborDuplicateKey => {
                unreachable!("CBOR structural damage is never applied to JSON")
            }
        }
    }

    fn apply_cbor(&self, value: &mut CborValue) {
        match self {
            Self::Value { leaf, replacement } => {
                let leaves = count_cbor_leaves(value);
                if leaves > 0 {
                    let replacement = CborValue::serialized(replacement)
                        .assured("a generated JSON scalar has a CBOR value");
                    replace_cbor_leaf(value, leaf.among(leaves), &mut 0, &mut Some(replacement));
                }
            }
            Self::KeyRemoved { key } => {
                if let CborValue::Map(members) = value
                    && !members.is_empty()
                {
                    members.remove(key.among(members.len()));
                }
            }
            Self::KeyAdded => {
                if let CborValue::Map(members) = value {
                    members.push((
                        CborValue::Text("undeclared field".to_string()),
                        CborValue::Bool(true),
                    ));
                }
            }
            Self::CborTag => {
                if let CborValue::Map(members) = value
                    && let Some((_, field)) = members.first_mut()
                {
                    *field = CborValue::Tag(42, Box::new(field.clone()));
                }
            }
            Self::CborNonTextKey => {
                if let CborValue::Map(members) = value
                    && let Some((_, field)) = members.first_mut()
                {
                    *field =
                        CborValue::Map(vec![(CborValue::Integer(7.into()), CborValue::Bool(true))]);
                }
            }
            Self::CborDuplicateKey => {
                if let CborValue::Map(members) = value
                    && let Some(field) = members.first().cloned()
                {
                    members.push(field);
                }
            }
        }
    }
}

/// One damaged payload a group holds beside the codec's own: which of them it is damaged from,
/// how, and where it stands in the group.
#[derive(Debug, Clone)]
struct DamagedMember {
    source: Place,
    damage: PayloadDamage,
    position: Place,
}

impl DamagedMember {
    /// One damaged payload of a group in `format`, read from the front of `entropy`.
    fn draw(entropy: &mut Entropy<'_>, format: SchemafulFormat) -> Self {
        Self {
            source: Place::draw(entropy),
            damage: PayloadDamage::draw(entropy, format),
            position: Place::draw(entropy),
        }
    }

    /// `payload`, a payload the codec wrote in `format`, with this member's damage.
    fn apply(&self, format: SchemafulFormat, payload: Vec<u8>) -> Vec<u8> {
        let damage = match &self.damage {
            PayloadDamage::Bytes(damage) => return damage.apply(payload),
            PayloadDamage::Model(damage) => damage,
        };
        match format {
            SchemafulFormat::Json => {
                let Some(mut value) = serde_json::from_slice::<JsonValue>(&payload).ok() else {
                    return payload;
                };
                damage.apply(&mut value);
                serde_json::to_vec(&value).assured("a generated JSON value writes into memory")
            }
            SchemafulFormat::Cbor => {
                let Some(mut value) = ciborium::from_reader::<CborValue, _>(&payload[..]).ok()
                else {
                    return payload;
                };
                damage.apply_cbor(&mut value);
                let mut bytes = Vec::new();
                ciborium::into_writer(&value, &mut bytes)
                    .assured("a generated CBOR value writes into memory");
                bytes
            }
            SchemafulFormat::Avro => unreachable!("an Avro payload is damaged as bytes"),
        }
    }
}

fn count_cbor_leaves(value: &CborValue) -> usize {
    match value {
        CborValue::Array(items) => items.iter().map(count_cbor_leaves).sum(),
        CborValue::Map(members) => members
            .iter()
            .map(|(_, value)| count_cbor_leaves(value))
            .sum(),
        _ => 1,
    }
}

fn replace_cbor_leaf(
    value: &mut CborValue,
    target: usize,
    seen: &mut usize,
    replacement: &mut Option<CborValue>,
) {
    match value {
        CborValue::Array(items) => {
            for item in items {
                replace_cbor_leaf(item, target, seen, replacement);
            }
        }
        CborValue::Map(members) => {
            for (_, item) in members {
                replace_cbor_leaf(item, target, seen, replacement);
            }
        }
        _ => {
            if *seen == target
                && let Some(next) = replacement.take()
            {
                *value = next;
            }
            *seen = seen
                .checked_add(1)
                .verified("a bounded payload has few leaves");
        }
    }
}

/// How many scalar values `value` holds at any depth.
fn count_leaves(value: &JsonValue) -> usize {
    match value {
        JsonValue::Array(items) => items.iter().map(count_leaves).sum(),
        JsonValue::Object(members) => members.values().map(count_leaves).sum(),
        JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) | JsonValue::String(_) => 1,
    }
}

/// Replaces the `target`th scalar of `value`, counting depth first from `seen`.
fn replace_leaf(value: &mut JsonValue, target: usize, seen: &mut usize, replacement: JsonValue) {
    let mut replacement = Some(replacement);
    replace_leaf_with(value, target, seen, &mut replacement);
}

fn replace_leaf_with(
    value: &mut JsonValue,
    target: usize,
    seen: &mut usize,
    replacement: &mut Option<JsonValue>,
) {
    match value {
        JsonValue::Array(items) => {
            for item in items {
                replace_leaf_with(item, target, seen, replacement);
            }
        }
        JsonValue::Object(members) => {
            for member in members.values_mut() {
                replace_leaf_with(member, target, seen, replacement);
            }
        }
        JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) | JsonValue::String(_) => {
            if *seen == target
                && let Some(next) = replacement.take()
            {
                *value = next;
            }
            *seen = seen
                .checked_add(1)
                .verified("a bounded payload has few leaves");
        }
    }
}

/// A value of another kind than most leaves hold, or an integer beyond every narrow type.
fn replacement_value(entropy: &mut Entropy<'_>) -> JsonValue {
    let choice = entropy.byte() % 8;
    match choice {
        0 => JsonValue::from(300_u64),
        1 => JsonValue::from(-1_i64),
        2 => JsonValue::from(u64::MAX),
        3 => JsonValue::from(i64::MIN),
        4 => JsonValue::String("not a value of this type".to_string()),
        5 => JsonValue::Bool(true),
        6 => JsonValue::Null,
        _ => JsonValue::from(1.5_f64),
    }
}

/// Payloads that fail to decode leave the group's batch exactly as it was: whatever damaged
/// payloads are interleaved with a codec's own payloads, each payload is accepted or refused in a
/// group exactly as it is alone, with a typed failure of its own bytes, and the group's batch holds
/// exactly the rows the accepted payloads decode to alone, in order. Every payload the codec wrote
/// is accepted and decodes to the row it was written from.
#[test]
fn bolero_damaged_payloads_leave_a_group_as_its_payloads_decode_alone() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            // The format, the number of rows and one damaged payload are read before the schema
            // and its values: an ordinary run's few bytes run out while those are generated, and a
            // group read after them would hold no row and the same truncation to nothing as its
            // damaged payload. The other damaged payloads are read after the values, so that they
            // take none of the bytes an ordinary run has for them.
            let format = arbitrary.entropy().pick(SchemafulFormat::ALL);
            let shape = BatchRows::draw(arbitrary.entropy());
            let mut damaged_members = vec![DamagedMember::draw(arbitrary.entropy(), format)];
            let schema = format.domain().schema(&mut arbitrary);
            let case = CodecCase::with_schema(&mut arbitrary, format, schema);
            let rows = case
                .format
                .domain()
                .batch_of(&mut arbitrary, &case.schema, shape);
            let further = arbitrary.entropy().count(FURTHER_DAMAGED_PAYLOADS);
            for _ in 0..further {
                damaged_members.push(DamagedMember::draw(arbitrary.entropy(), format));
            }
            let batch = case.schema.runtime_batch(rows.clone());
            let valid = case.encode(&batch);
            let mut group: Vec<(Vec<u8>, Option<usize>)> = valid
                .iter()
                .cloned()
                .enumerate()
                .map(|(row, payload)| (payload, Some(row)))
                .collect();
            for member in &damaged_members {
                // A group without a payload of the codec's own damages the empty payload.
                let source = if valid.is_empty() {
                    Vec::new()
                } else {
                    valid[member.source.among(valid.len())].clone()
                };
                let damaged = member.apply(case.format, source);
                // A group of `n` payloads has `n + 1` places for one more.
                let places = group
                    .len()
                    .checked_add(1)
                    .assured("a small group has room for one more");
                group.insert(member.position.among(places), (damaged, None));
            }
            let payloads: Vec<Vec<u8>> = group.iter().map(|(payload, _)| payload.clone()).collect();
            let decoded = case.decode_group(&payloads);
            let mut expected_rows = Vec::new();
            for (index, (payload, original)) in group.iter().enumerate() {
                let alone = case.decode_group(std::slice::from_ref(payload));
                assert_eq!(
                    decoded.accepted[index], alone.accepted[0],
                    "payload {index} is accepted in a group exactly as it is alone"
                );
                if let Some(row) = original {
                    assert!(alone.accepted[0], "a payload the codec wrote decodes");
                    assert_schemaful_batch(alone.batch.batch(), &rows.slice(*row, 1), case.format);
                }
                if alone.accepted[0] {
                    expected_rows.extend(LogicalValue::rows(alone.batch.batch()));
                }
            }
            assert_eq!(
                LogicalValue::rows(decoded.batch.batch()),
                expected_rows,
                "the group holds exactly the rows its accepted payloads decode to alone"
            );
        });
}

/// A payload of `format` holding `value`, written the way an external producer writes it, so it
/// may hold values the codec itself never writes for the schema.
fn foreign_payload(case: &CodecCase, value: &JsonValue) -> Vec<u8> {
    match case.format {
        SchemafulFormat::Json | SchemafulFormat::Cbor => encode_foreign_value(case.format, value),
        SchemafulFormat::Avro => {
            let super::CompiledWireSchema::Avro(wire) = &case.codec.wire_schema else {
                unreachable!("an Avro case compiles an Avro wire schema")
            };
            let JsonValue::Object(members) = value else {
                unreachable!("a payload value is an object")
            };
            let mut fields = Vec::with_capacity(members.len());
            for (name, member) in members {
                fields.push((name.clone(), avro_value(member)));
            }
            let GeneratedWireSchema::Avro(definition) = &case.wire else {
                unreachable!("an Avro case declares an Avro wire schema")
            };
            // An Avro datum holds its fields in the order the wire schema lists them.
            let mut ordered = Vec::with_capacity(fields.len());
            for field in &definition.fields {
                let position = fields
                    .iter()
                    .position(|(name, _)| name == field.name.as_str())
                    .assured("every field of the wire schema is in the value");
                ordered.push(fields.swap_remove(position));
            }
            apache_avro::writer::datum::GenericDatumWriter::builder(&wire.schema)
                .build()
                .assured("the generated wire schema resolves")
                .write_value_to_vec(apache_avro::types::Value::Record(ordered))
                .assured("the value matches the codec's Avro schema")
        }
    }
}

fn encode_foreign_value(format: SchemafulFormat, value: &JsonValue) -> Vec<u8> {
    match format {
        SchemafulFormat::Json => {
            serde_json::to_vec(value).assured("a generated JSON value writes into memory")
        }
        SchemafulFormat::Cbor => {
            let value =
                CborValue::serialized(value).assured("a generated foreign scalar has a CBOR value");
            let mut bytes = Vec::new();
            ciborium::into_writer(&value, &mut bytes)
                .assured("a generated CBOR value writes into memory");
            bytes
        }
        SchemafulFormat::Avro => unreachable!("an Avro foreign value uses its schema"),
    }
}

/// The Avro value of a string, a whole number or a list of them.
fn avro_value(value: &JsonValue) -> apache_avro::types::Value {
    use apache_avro::types::Value as AvroValue;
    match value {
        JsonValue::String(text) => AvroValue::String(text.clone()),
        JsonValue::Number(number) => {
            AvroValue::Long(number.as_i64().assured("the fixture's numbers are whole"))
        }
        JsonValue::Array(items) => AvroValue::Array(items.iter().map(avro_value).collect()),
        other => unreachable!("the fixture holds no {other}"),
    }
}

/// A payload refused part-way through a list nested inside a list leaves none of its elements in
/// the group: in every schemaful format, the payload decoded after it holds exactly its own
/// nested elements.
#[test]
fn a_payload_refused_inside_a_nested_list_leaves_the_next_row_exact() {
    use nervix_models::{CreateSchema, FieldName, SchemaField, SchemaName};
    use serde_json::json;

    use super::generated_batches::LogicalValue as Value;

    /// A nested list's element type, a payload refused at the second element of its second list,
    /// a payload accepted after it, and the accepted row's lists.
    struct NestedCase {
        element: ParseAsType,
        refused: JsonValue,
        accepted: JsonValue,
        lists: [Vec<Value>; 2],
    }

    /// JSON and CBOR range-check an integer element. An Avro array writes the item its schema
    /// declares, so an Avro element is refused by its codec rule: a datetime that is no RFC 3339
    /// text.
    fn nested_case(format: SchemafulFormat) -> NestedCase {
        match format {
            SchemafulFormat::Json | SchemafulFormat::Cbor => NestedCase {
                element: ParseAsType::U8,
                refused: json!({"tenant": "acme", "matrix": [[1], [2, 300]]}),
                accepted: json!({"tenant": "beta", "matrix": [[3], [4, 5]]}),
                lists: [vec![Value::U8(3)], vec![Value::U8(4), Value::U8(5)]],
            },
            SchemafulFormat::Avro => NestedCase {
                element: ParseAsType::Datetime,
                refused: json!({
                    "tenant": "acme",
                    "matrix": [["2024-01-01T00:00:00Z"], ["2024-01-02T00:00:00Z", "January 2"]],
                }),
                accepted: json!({
                    "tenant": "beta",
                    "matrix": [
                        ["2024-01-03T00:00:00Z"],
                        ["2024-01-04T00:00:00Z", "2024-01-05T00:00:00Z"],
                    ],
                }),
                lists: [
                    vec![Value::Datetime(1_704_240_000_000_000_000)],
                    vec![
                        Value::Datetime(1_704_326_400_000_000_000),
                        Value::Datetime(1_704_412_800_000_000_000),
                    ],
                ],
            },
        }
    }

    let field = |name: &str, ty: ParseAsType| SchemaField {
        name: FieldName::parse(name).assured("a literal field name"),
        ty,
        optional: false,
        sensitive: false,
    };
    for format in SchemafulFormat::ALL {
        let NestedCase {
            element,
            refused,
            accepted,
            lists,
        } = nested_case(format);
        let matrix = ParseAsType::Vec {
            element: Box::new(ParseAsType::Vec {
                element: Box::new(element),
            }),
        };
        let schema = GeneratedSchema::new(CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("nested").assured("a literal schema name"),
            fields: vec![
                field("tenant", ParseAsType::String),
                field("matrix", matrix),
            ],
        });
        let case =
            CodecCase::with_schema(&mut Arbitrary::new(&[], Domain::Vocabulary), format, schema);
        let refused = foreign_payload(&case, &refused);
        let accepted = foreign_payload(&case, &accepted);
        let group = case.decode_group(&[refused, accepted]);
        assert_eq!(
            group.accepted,
            [false, true],
            "{format:?}: the second element of the second list does not decode"
        );
        let mut matrix = Vec::with_capacity(lists.len());
        for list in lists {
            matrix.push(Some(Value::Vec(list.into_iter().map(Some).collect())));
        }
        assert_eq!(
            Value::rows(group.batch.batch()),
            vec![vec![
                Some(Value::String("beta".to_string())),
                Some(Value::Vec(matrix)),
            ]],
            "{format:?}: the row after a refused payload holds only its own elements"
        );
    }
}

/// A JSON number for an `F32` field reads as the `F32` whose shortest decimal it is. The decoder
/// reads the number as an `f64` first; for `7.038531e-26` that `f64` lies exactly halfway between
/// two `F32` values, and rounding it half to even names the wrong one.
#[test]
fn a_number_reads_as_the_f32_whose_shortest_decimal_it_is() {
    use nervix_models::{CreateSchema, FieldName, SchemaField, SchemaName};

    let written = f32::from_bits(0x15ae_43fd);
    let format = SchemafulFormat::Json;
    {
        let schema = GeneratedSchema::new(CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("single").assured("a literal schema name"),
            fields: vec![SchemaField {
                name: FieldName::parse("value").assured("a literal field name"),
                ty: ParseAsType::F32,
                optional: false,
                sensitive: false,
            }],
        });
        let case =
            CodecCase::with_schema(&mut Arbitrary::new(&[], Domain::Vocabulary), format, schema);
        let payload = br#"{"value":7.038531e-26}"#.to_vec();
        let group = case.decode_group(&[payload]);
        assert_eq!(group.accepted, [true]);
        assert_eq!(
            LogicalValue::rows(group.batch.batch()),
            vec![vec![Some(LogicalValue::F32(written.to_bits()))]],
            "{format:?}: the number reads as the F32 it was written for"
        );
    }
}

/// Whether `value` is a non-finite float or a list holding one at any depth.
fn holds_non_finite_float(value: &LogicalValue) -> bool {
    match value {
        LogicalValue::F32(bits) => !f32::from_bits(*bits).is_finite(),
        LogicalValue::F64(bits) => !f64::from_bits(*bits).is_finite(),
        LogicalValue::Array(elements) | LogicalValue::Vec(elements) => {
            elements.iter().flatten().any(holds_non_finite_float)
        }
        LogicalValue::U8(_)
        | LogicalValue::I8(_)
        | LogicalValue::U16(_)
        | LogicalValue::I16(_)
        | LogicalValue::U32(_)
        | LogicalValue::I32(_)
        | LogicalValue::U64(_)
        | LogicalValue::I64(_)
        | LogicalValue::Bool(_)
        | LogicalValue::String(_)
        | LogicalValue::Bytes(_)
        | LogicalValue::Datetime(_)
        | LogicalValue::Duration(_)
        | LogicalValue::Decimal(_) => false,
    }
}

/// What a `WIRE JSON` payload of a row decodes to, given the floats JSON has no
/// number for.
#[derive(Debug, PartialEq)]
enum Projected {
    /// The row with each non-finite float of an optional top-level field read as a null.
    Row(Vec<Option<LogicalValue>>),
    /// The payload is refused: a required field or a list element held a non-finite float.
    Refused,
}

impl Projected {
    fn of(schema: &GeneratedSchema, row: Vec<Option<LogicalValue>>) -> Self {
        let mut projected = Vec::with_capacity(row.len());
        for (field, value) in schema.model.fields.iter().zip(row) {
            let Some(value) = value else {
                projected.push(None);
                continue;
            };
            if !holds_non_finite_float(&value) {
                projected.push(Some(value));
                continue;
            }
            let top_level_float = matches!(value, LogicalValue::F32(_) | LogicalValue::F64(_));
            if top_level_float && field.optional {
                projected.push(None);
                continue;
            }
            return Self::Refused;
        }
        Self::Row(projected)
    }
}

/// JSON has no number for a NaN or an infinity, so over every float bit pattern a `WIRE JSON`
/// codec follows its projection rather than a round trip: a row whose non-finite floats
/// all sit in optional top-level fields reads back with those fields null and every other value
/// intact, and a row holding one in a required field or a list element is refused with a typed
/// failure of its own payload.
#[test]
fn bolero_non_finite_floats_follow_the_json_projection() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let format = SchemafulFormat::Json;
            let schema = GeneratedDomain::Codec.schema(&mut arbitrary);
            let case = CodecCase::with_schema(&mut arbitrary, format, schema);
            let rows = GeneratedDomain::Codec.batch(&mut arbitrary, &case.schema);
            let batch = case.schema.runtime_batch(rows.clone());
            let payloads = case.encode(&batch);
            for (row, payload) in LogicalValue::rows(&rows).into_iter().zip(&payloads) {
                let expected = Projected::of(&case.schema, row);
                let alone = case.decode_group(std::slice::from_ref(payload));
                let decoded = if alone.accepted[0] {
                    let mut decoded_rows = LogicalValue::rows(alone.batch.batch());
                    let decoded_row = decoded_rows.pop().assured("an accepted payload is one row");
                    Projected::Row(decoded_row)
                } else {
                    Projected::Refused
                };
                assert_eq!(
                    decoded, expected,
                    "{format:?}: the row follows the JSON projection"
                );
            }
        });
}

/// A JSON or CBOR float beyond the range of an `F32` field rounds to the infinity of its sign, the
/// nearest float, as reading it as an `F32` does.
#[test]
fn a_number_beyond_the_f32_range_reads_as_an_infinity() {
    use nervix_models::{CreateSchema, FieldName, SchemaField, SchemaName};

    for format in [SchemafulFormat::Json, SchemafulFormat::Cbor] {
        let schema = GeneratedSchema::new(CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("single").assured("a literal schema name"),
            fields: vec![SchemaField {
                name: FieldName::parse("value").assured("a literal field name"),
                ty: ParseAsType::F32,
                optional: false,
                sensitive: false,
            }],
        });
        let case =
            CodecCase::with_schema(&mut Arbitrary::new(&[], Domain::Vocabulary), format, schema);
        for (number, expected) in [(1e39_f64, f32::INFINITY), (-1e39_f64, f32::NEG_INFINITY)] {
            let mut members = serde_json::Map::new();
            members.insert("value".to_string(), JsonValue::from(number));
            let payload = encode_foreign_value(format, &JsonValue::Object(members));
            let group = case.decode_group(&[payload]);
            assert_eq!(group.accepted, [true]);
            assert_eq!(
                LogicalValue::rows(group.batch.batch()),
                vec![vec![Some(LogicalValue::F32(expected.to_bits()))]],
                "{format:?}: {number} reads as the infinity of its sign"
            );
        }
    }
}
