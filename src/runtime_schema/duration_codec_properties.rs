//! Every `DURATION` rule through each schemaful format.
//!
//! Layer: test harness.
//!
//! - **Owns.** Generated `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` codecs whose one field holds
//!   `DURATION` values, or lists of them, under any duration rule and in every wire type the rule
//!   binds; durations drawn where a rule's outcome changes; and the property that a format carries
//!   each value exactly as its rule's form writes it, or refuses its row as the form does.
//! - **Depends on.** The codec property harness, the generated batches' logical oracle and the
//!   forms of `nervix-duration-interchange`, whose own properties hold every conversion to an
//!   independent reference.
//! - **Must not know.** Ingestors, emitters, connectors or the ingest group that owns a builder.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{ArrayRef, DurationNanosecondArray, ListArray, RecordBatch};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::DataType;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_duration_interchange::{
    Form, Rounding, Unit, UnitCount, WireValue, WriteRefusal, Written,
};
use nervix_models::{
    AvroType, CborType, CodecEncoding, CodecEncodingRule, CreateAvroWireSchema,
    CreateCborWireSchema, CreateJsonWireSchema, CreateSchema, DurationRounding, FieldName,
    JsonType, ParseAsType, SchemaField, SchemaName, WireSchemaField, WireSchemaName,
    WireSchemaStrictness,
};
use nervix_primitives::sync::StdArc;

use super::{
    codec_properties::{CodecCase, GeneratedWireSchema, SchemafulFormat},
    generated_batches::{GeneratedSchema, LogicalValue},
};

/// The bytes one case reads its codec and rows from.
const CASE_BYTES: usize = 2048;

/// The most rows of one case, and the most cut away before and after them.
const ROWS: usize = 6;
const MARGIN: usize = 2;

/// The most rows of one case after its first.
const FURTHER_ROWS: usize = ROWS - 1;

/// The most durations one list value holds.
const ELEMENTS: usize = 3;

/// The wire type of the field, or of each item of an Avro array, a case's rule writes into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueWire {
    Text,
    Integer,
    Float,
}

/// A codec whose field `wait` holds `DURATION` values, or lists of them, under one rule.
struct DurationCase {
    codec: CodecCase,
    /// The form the rule gives each value, as the chapter binds the rule to the wire type.
    form: Form,
    list: bool,
    optional: bool,
}

impl DurationCase {
    fn new(arbitrary: &mut Arbitrary<'_>) -> Self {
        let entropy = arbitrary.entropy();
        let format = entropy.pick(SchemafulFormat::ALL);
        let rounding = entropy.pick([
            None,
            Some(DurationRounding::Round),
            Some(DurationRounding::Ceil),
            Some(DurationRounding::Floor),
        ]);
        let encoding = entropy.pick([
            CodecEncoding::Iso8601,
            CodecEncoding::Nanos,
            CodecEncoding::Micros { rounding },
            CodecEncoding::Millis { rounding },
            CodecEncoding::Seconds { rounding },
        ]);
        let value_wire = if encoding == CodecEncoding::Iso8601 {
            ValueWire::Text
        } else {
            entropy.pick([ValueWire::Integer, ValueWire::Float])
        };
        let list = entropy.flag();
        let optional = entropy.flag();
        let strictness = entropy.pick([WireSchemaStrictness::Strict, WireSchemaStrictness::Loose]);

        let form = match (unit_count(encoding), value_wire) {
            (None, _) => Form::Text,
            // A JSON or CBOR array declares no item type, so each element takes the number that
            // fits it; an Avro array names its items.
            (Some(count), _) if list && format != SchemafulFormat::Avro => Form::Fitting(count),
            (Some(count), ValueWire::Integer) => Form::Whole(count),
            (Some(count), ValueWire::Float | ValueWire::Text) => Form::Float(count),
        };

        let field = FieldName::parse("wait").assured("a literal field name");
        let ty = if list {
            ParseAsType::Vec {
                element: Box::new(ParseAsType::Duration),
            }
        } else {
            ParseAsType::Duration
        };
        let schema = GeneratedSchema::new(CreateSchema {
            labels: Default::default(),
            name: SchemaName::parse("timed").assured("a literal schema name"),
            fields: vec![SchemaField {
                name: field.clone(),
                ty,
                optional,
                sensitive: false,
            }],
        });
        let name = WireSchemaName::parse("timed_wire").assured("a literal wire schema name");
        let wire = match format {
            SchemafulFormat::Json => GeneratedWireSchema::Json(CreateJsonWireSchema {
                labels: Default::default(),
                name,
                strictness,
                fields: vec![WireSchemaField {
                    name: field.clone(),
                    ty: match (list, value_wire) {
                        (true, _) => JsonType::Array,
                        (false, ValueWire::Text) => JsonType::String,
                        (false, ValueWire::Integer) => JsonType::Integer,
                        (false, ValueWire::Float) => JsonType::Number,
                    },
                    optional,
                }],
            }),
            SchemafulFormat::Cbor => GeneratedWireSchema::Cbor(CreateCborWireSchema {
                labels: Default::default(),
                name,
                strictness,
                fields: vec![WireSchemaField {
                    name: field.clone(),
                    ty: match (list, value_wire) {
                        (true, _) => CborType::Array,
                        (false, ValueWire::Text) => CborType::Text,
                        (false, ValueWire::Integer) => CborType::Integer,
                        (false, ValueWire::Float) => CborType::Float,
                    },
                    optional,
                }],
            }),
            SchemafulFormat::Avro => {
                let item = match value_wire {
                    ValueWire::Text => AvroType::String,
                    ValueWire::Integer => AvroType::Long,
                    ValueWire::Float => AvroType::Double,
                };
                GeneratedWireSchema::Avro(CreateAvroWireSchema {
                    labels: Default::default(),
                    name,
                    strictness,
                    fields: vec![WireSchemaField {
                        name: field.clone(),
                        ty: if list { AvroType::array_of(item) } else { item },
                        optional,
                    }],
                })
            }
        };
        let rules = vec![CodecEncodingRule { field, encoding }];
        Self {
            codec: CodecCase::compiled(schema, format, wire, rules),
            form,
            list,
            optional,
        }
    }

    /// The number of nanoseconds in the rule's unit; one for ISO 8601 text, which counts
    /// nanoseconds.
    fn per_unit(&self) -> i64 {
        let unit = match self.form {
            Form::Text => Unit::Nanoseconds,
            Form::Whole(count) | Form::Float(count) | Form::Fitting(count) => count.unit,
        };
        i64::try_from(unit.nanoseconds()).assured("a unit holds at most a second's nanoseconds")
    }

    /// Rows of this case's field, cut from a larger batch, and the value each row holds.
    fn rows(&self, entropy: &mut Entropy<'_>) -> (RecordBatch, Vec<Option<Vec<i64>>>) {
        let before = entropy.count(MARGIN);
        let rows = entropy
            .count(FURTHER_ROWS)
            .checked_add(1)
            .verified("a count below the row bound");
        let after = entropy.count(MARGIN);
        let through_rows = before.checked_add(rows).verified("two small counts add up");
        let total = through_rows
            .checked_add(after)
            .verified("three small counts add up");
        let per_unit = self.per_unit();
        let mut values: Vec<Option<Vec<i64>>> = Vec::with_capacity(total);
        for _ in 0..total {
            if self.optional && entropy.byte().is_multiple_of(4) {
                values.push(None);
                continue;
            }
            let count = if self.list {
                entropy.count(ELEMENTS)
            } else {
                1
            };
            values.push(Some(
                (0..count)
                    .map(|_| duration_where_rules_differ(entropy, per_unit))
                    .collect(),
            ));
        }
        let column: ArrayRef = if self.list {
            let mut offsets = Vec::with_capacity(total.checked_add(1).verified("a small count"));
            offsets.push(0_i32);
            let mut elements = Vec::new();
            for value in &values {
                if let Some(value) = value {
                    elements.extend_from_slice(value);
                }
                offsets.push(i32::try_from(elements.len()).verified("a bounded element count"));
            }
            let ty = ParseAsType::Vec {
                element: Box::new(ParseAsType::Duration),
            };
            let DataType::List(field) = ty.arrow_data_type() else {
                unreachable!("a VEC is carried as an Arrow list")
            };
            let validity: Vec<bool> = values.iter().map(Option::is_some).collect();
            StdArc::new(
                ListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    StdArc::new(DurationNanosecondArray::from(elements)),
                    Some(NullBuffer::from(validity)),
                )
                .assured("the offsets address the elements in order"),
            )
        } else {
            let scalars: Vec<Option<i64>> = values
                .iter()
                .map(|value| value.as_ref().and_then(|value| value.first().copied()))
                .collect();
            StdArc::new(DurationNanosecondArray::from(scalars))
        };
        let batch = RecordBatch::try_new(self.codec.schema.compiled.arrow_schema(), vec![column])
            .assured("the column holds one value of the field's type per row");
        let kept = values.drain(before..through_rows).collect();
        (batch.slice(before, rows), kept)
    }

    /// What a row holding `value` becomes, by the form alone: the refusal of its first duration
    /// the form cannot write, or the value its payload reads back as, `None` when a duration its
    /// rule rounded lies outside the 64-bit nanosecond range.
    fn expected(&self, value: Option<&[i64]>) -> Outcome {
        let Some(durations) = value else {
            return Outcome::Decodes(None);
        };
        let mut read_back = Vec::with_capacity(durations.len());
        for duration in durations {
            match self.round_trip(*duration) {
                Err(refusal) => return Outcome::Refused(refusal),
                Ok(back) => read_back.push(back),
            }
        }
        let Some(read_back) = read_back.into_iter().collect::<Option<Vec<i64>>>() else {
            return Outcome::Unreadable;
        };
        let mut values = read_back.into_iter().map(LogicalValue::Duration);
        if self.list {
            Outcome::Decodes(Some(LogicalValue::Vec(values.map(Some).collect())))
        } else {
            Outcome::Decodes(values.next())
        }
    }

    /// The nanoseconds `duration` reads back as after the form writes it, `None` when what it
    /// wrote names no duration, or the refusal of a duration the form cannot write.
    ///
    /// Without a rounding word every duration the form writes reads back as itself; under one it
    /// reads back as a whole number of the unit less than one unit away.
    fn round_trip(&self, duration: i64) -> Result<Option<i64>, WriteRefusal> {
        let written = self
            .form
            .write(duration)
            .map_err(|refusal| *refusal.current_context())?;
        let text;
        let wire = match written {
            Written::Text(iso) => {
                text = iso.to_string();
                WireValue::Text(&text)
            }
            Written::Whole(whole) => WireValue::Whole(i128::from(whole)),
            Written::Float(float) => WireValue::Float(float),
        };
        let back = self.form.read(wire).ok();
        let rounding = match self.form {
            Form::Text => None,
            Form::Whole(count) | Form::Float(count) | Form::Fitting(count) => count.rounding,
        };
        match (rounding, back) {
            (None, back) => assert_eq!(
                back,
                Some(duration),
                "{:?} writes {duration} ns exactly",
                self.form
            ),
            (Some(rounding), Some(back)) => {
                let per_unit = i128::from(self.per_unit());
                let moved = i128::from(back)
                    .checked_sub(i128::from(duration))
                    .verified("two 64-bit values differ by what 128 bits hold");
                assert_eq!(
                    i128::from(back).rem_euclid(per_unit),
                    0,
                    "{rounding:?} lands on a whole unit"
                );
                assert!(
                    moved.abs() < per_unit,
                    "{rounding:?} moves {duration} ns less than one unit, to {back} ns"
                );
            }
            (Some(_), None) => {}
        }
        Ok(back)
    }
}

/// The unit and rounding of a rule that writes a duration as a number, `None` for `ISO8601`.
fn unit_count(encoding: CodecEncoding) -> Option<UnitCount> {
    let unit = match encoding {
        CodecEncoding::Nanos => Unit::Nanoseconds,
        CodecEncoding::Micros { .. } => Unit::Microseconds,
        CodecEncoding::Millis { .. } => Unit::Milliseconds,
        CodecEncoding::Seconds { .. } => Unit::Seconds,
        CodecEncoding::Iso8601
        | CodecEncoding::Rfc3339
        | CodecEncoding::Base64
        | CodecEncoding::FixedPoint { .. } => return None,
    };
    let rounding = encoding.rounding().map(|rounding| match rounding {
        DurationRounding::Round => Rounding::HalfAwayFromZero,
        DurationRounding::Ceil => Rounding::Ceiling,
        DurationRounding::Floor => Rounding::Floor,
    });
    Some(UnitCount { unit, rounding })
}

/// A duration where the rules' outcomes differ: any 64 bits, a whole number of the unit, a few
/// nanoseconds either side of one, or a short decimal at any scale, which a float holds exactly
/// as often as not.
fn duration_where_rules_differ(entropy: &mut Entropy<'_>, per_unit: i64) -> i64 {
    let whole = |entropy: &mut Entropy<'_>| {
        // A whole number of units rounds toward zero, so it is never further from zero than the
        // drawn value.
        (entropy.any_i64() / per_unit)
            .checked_mul(per_unit)
            .verified("a value rounded toward zero to a whole unit fits where it was drawn")
    };
    match entropy.count(3) {
        0 => entropy.any_i64(),
        1 => whole(entropy),
        2 => {
            let whole = whole(entropy);
            let offset = i64::try_from(entropy.count(6))
                .verified("a small count")
                .checked_sub(3)
                .verified("a small count less three");
            // Near either end of the range the nanoseconds past the edge saturate onto it, which
            // is still a duration a few nanoseconds from a whole unit.
            whole.saturating_add(offset)
        }
        _ => {
            let digits = i64::try_from(entropy.count(99_999)).verified("a small count");
            let places = u32::try_from(entropy.count(12)).verified("a small count");
            let magnitude = 10_i64
                .checked_pow(places)
                .and_then(|scale| scale.checked_mul(digits))
                .verified("five digits at up to twelve places fit 64 bits");
            if entropy.flag() {
                magnitude
                    .checked_neg()
                    .verified("a positive i64 has a negation")
            } else {
                magnitude
            }
        }
    }
}

/// What one row becomes.
#[derive(Debug, PartialEq)]
enum Outcome {
    /// The encoder refuses the row with the refusal of its first duration the form cannot write.
    Refused(WriteRefusal),
    /// The row encodes, and its payload decodes back to this value.
    Decodes(Option<LogicalValue>),
    /// The row encodes, and its payload is refused as it is read: a duration its rule rounded
    /// lies outside the 64-bit nanosecond range.
    Unreadable,
}

/// Every duration rule carries each value through `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` exactly
/// as its form writes it, in a scalar field of each wire type the rule binds and in a list:
/// a value the form writes decodes back to what the form reads from it, the original itself
/// without a rounding word and a whole number of the unit less than one unit away under one; a
/// value the form cannot write refuses its row with the conversion's typed refusal; and a rounded
/// value outside the 64-bit nanosecond range is refused as its payload is read.
#[test]
fn bolero_every_duration_rule_carries_the_values_its_form_writes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let case = DurationCase::new(&mut arbitrary);
            let (rows, values) = case.rows(arbitrary.entropy());
            let batch = case.codec.schema.runtime_batch(rows);
            let encoder = case
                .codec
                .codec
                .batch_encoder(&batch)
                .assured("a batch of the codec's schema opens an encoder");
            for (row, value) in values.iter().enumerate() {
                let expected = case.expected(value.as_deref());
                let mut payload = encoder.next_payload();
                let actual = match encoder.encode_row_into(row, &mut payload) {
                    Err(report) => Outcome::Refused(
                        *report
                            .downcast_ref::<WriteRefusal>()
                            .assured("a refused DURATION row carries the conversion's refusal"),
                    ),
                    Ok(()) => {
                        let group = case.codec.decode_group(std::slice::from_ref(&payload));
                        if group.accepted[0] {
                            let mut decoded = LogicalValue::rows(group.batch.batch());
                            let mut decoded_row =
                                decoded.pop().assured("an accepted payload is one row");
                            Outcome::Decodes(decoded_row.pop().assured("the row has one field"))
                        } else {
                            Outcome::Unreadable
                        }
                    }
                };
                assert_eq!(
                    actual, expected,
                    "{:?} {:?}: row {row} holding {value:?}",
                    case.codec.format, case.form
                );
            }
        });
}
