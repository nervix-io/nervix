//! Properties of the PostgreSQL table emitter's native Arrow bindings.
//!
//! Layer: test harness.
//! - **Owns.** Bounded inputs and complete value and shape oracles for mapped columns.
//! - **Depends on.** Arrow, the production binder and SQLx's argument interface.
//! - **Must not know.** Graph execution, PostgreSQL catalog contents or runtime retry policy.

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, StringArray, TimestampNanosecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
    builder::{BinaryBuilder, Decimal256Builder, ListBuilder},
};
use arrow_schema::{Field, Schema};
use nervix_connector::MappedEmitterCarrier;
use nervix_models::{DecimalDigits, DecimalValue, Timestamp};
use nervix_primitives::sync::StdArc;
use sqlx::{Arguments as _, Execute as _};

use super::*;

fn check_binding(array: ArrayRef, check: impl FnOnce(&Bindings<'_>)) {
    let name = "mapped".to_string();
    let schema = Schema::new(vec![Field::new(&name, array.data_type().clone(), true)]);
    let batch = RecordBatch::try_new(StdArc::new(schema), vec![array])
        .assured("the fixture schema describes its one column");
    let selected: Vec<_> = (0..batch.num_rows()).collect();
    let rows = MappedEmitterRows {
        target_columns: &[name],
        carriers: vec![MappedEmitterCarrier {
            batch_index: 0,
            batch: &batch,
            selected_rows: &selected,
            occurred_at: Timestamp::from_unix_nanos(0),
            acknowledgements: None,
        }],
    };
    let mut outcome = PerRecordOutcome::empty();
    let binding = Bindings::new(&rows, &mut outcome)
        .assured("the fixture generates the declared types and representable values");
    assert_eq!(binding.members, rows.members());
    let parts = outcome.into_parts();
    assert!(parts.rejected.is_empty());
    assert!(parts.delivered.is_empty());
    assert!(parts.infrastructure_error.is_none());
    assert!(parts.lost_in_flight.is_empty());
    check(&binding);
}

#[derive(Debug, bolero::TypeGenerator)]
struct ScalarSamples {
    boolean: [Option<bool>; 4],
    i8: [Option<i8>; 4],
    u8: [Option<u8>; 4],
    i16: [Option<i16>; 4],
    u16: [Option<u16>; 4],
    i32: [Option<i32>; 4],
    u32: [Option<u32>; 4],
    i64: [Option<i64>; 4],
    u64: [Option<u64>; 4],
    f32_bits: [Option<u32>; 4],
    f64_bits: [Option<u64>; 4],
    utf8: [Option<[u8; 4]>; 4],
    bytes: [Option<[u8; 4]>; 4],
    nanoseconds: [Option<i64>; 4],
}

fn arguments_for(bindings: &Bindings<'_>, rows: Range<usize>) -> PgArguments {
    let mut query = bindings.bind(sqlx::query("SELECT 1"), rows);
    query
        .take_arguments()
        .assured("SQLx can encode the bound values")
        .assured("the query carries the bound parameters")
}

// Use the same assertions for every SQL type without hiding which Arrow type and oracle each
// mapping uses. Compare float bits so signed zero and NaN payloads remain significant.
macro_rules! assert_scalar {
    ($array:expr, $kind:ident, $expected:expr, $actual_values:expr) => {{
        let array = $array;
        let count = array.len();
        check_binding(StdArc::new(array), |bindings| {
            let [column] = bindings.columns.as_slice() else {
                panic!("one mapping binds one column");
            };
            let Values::$kind(values) = &column.values else {
                panic!("the mapping binds as {}", stringify!($kind));
            };
            assert!(column.array_rows.is_none());
            assert_eq!($actual_values(values), $expected);
            assert_eq!(arguments_for(bindings, 0..count).len(), 1);
        });
    }};
}

impl ScalarSamples {
    fn check_integers(&self) {
        assert_scalar!(
            BooleanArray::from(self.boolean.to_vec()),
            Bool,
            self.boolean,
            Vec::as_slice
        );
        assert_scalar!(
            Int8Array::from(self.i8.to_vec()),
            Int2,
            self.i8.map(|value| value.map(i16::from)),
            Vec::as_slice
        );
        assert_scalar!(
            UInt8Array::from(self.u8.to_vec()),
            Int2,
            self.u8.map(|value| value.map(i16::from)),
            Vec::as_slice
        );
        assert_scalar!(
            Int16Array::from(self.i16.to_vec()),
            Int2,
            self.i16,
            Vec::as_slice
        );
        assert_scalar!(
            UInt16Array::from(self.u16.to_vec()),
            Int4,
            self.u16.map(|value| value.map(i32::from)),
            Vec::as_slice
        );
        assert_scalar!(
            Int32Array::from(self.i32.to_vec()),
            Int4,
            self.i32,
            Vec::as_slice
        );
        assert_scalar!(
            UInt32Array::from(self.u32.to_vec()),
            Int8,
            self.u32.map(|value| value.map(i64::from)),
            Vec::as_slice
        );
        assert_scalar!(
            Int64Array::from(self.i64.to_vec()),
            Int8,
            self.i64,
            Vec::as_slice
        );
        let unsigned = self.u64.map(|value| value.map(|bits| bits >> 1));
        let expected = unsigned.map(|value| {
            value.map(|number| i64::try_from(number).assured("the high bit is clear"))
        });
        assert_scalar!(
            UInt64Array::from(unsigned.to_vec()),
            Int8,
            expected,
            Vec::as_slice
        );
    }

    fn check_floats(&self) {
        let small = self.f32_bits.map(|bits| bits.map(f32::from_bits));
        let large = self.f64_bits.map(|bits| bits.map(f64::from_bits));
        assert_scalar!(
            Float32Array::from(small.to_vec()),
            Float4,
            self.f32_bits,
            |values: &[Option<f32>]| values
                .iter()
                .map(|value| value.map(f32::to_bits))
                .collect::<Vec<_>>()
        );
        assert_scalar!(
            Float64Array::from(large.to_vec()),
            Float8,
            self.f64_bits,
            |values: &[Option<f64>]| values
                .iter()
                .map(|value| value.map(f64::to_bits))
                .collect::<Vec<_>>()
        );
    }

    fn check_text_bytes_and_time(&self) {
        let text = self.utf8.map(|value| {
            value.map(|bytes| {
                bytes
                    .into_iter()
                    .map(|byte| char::from(byte.max(1)))
                    .collect::<String>()
            })
        });
        let encoded = text.each_ref().map(|value| value.as_deref());
        assert_scalar!(
            StringArray::from(encoded.to_vec()),
            Text,
            encoded,
            Vec::as_slice
        );
        let expected = self
            .bytes
            .each_ref()
            .map(|value| value.as_ref().map(<[u8; 4]>::as_slice));
        let bytes: BinaryArray = expected.into_iter().collect();
        assert_scalar!(bytes, Bytea, expected, Vec::as_slice);

        let micros = self
            .nanoseconds
            .map(|value| value.map(|nanos| nanos / 1_000));
        let aligned = micros.map(|value| {
            value.map(|micros| {
                micros
                    .checked_mul(1_000)
                    .assured("the source nanoseconds fit i64")
            })
        });
        let time = TimestampNanosecondArray::from(aligned.to_vec()).with_timezone("UTC");
        assert_scalar!(time, Timestamptz, micros, |values: &[Option<
            DateTime<Utc>,
        >]| values
            .iter()
            .map(|value| value.map(|instant| instant.timestamp_micros()))
            .collect::<Vec<_>>());
    }
}

#[test]
fn bolero_native_scalar_bindings_preserve_all_values() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<ScalarSamples>()
        .for_each(|samples| {
            samples.check_integers();
            samples.check_floats();
            samples.check_text_bytes_and_time();
        });
}

#[derive(Debug, bolero::TypeGenerator)]
struct NestedSamples {
    wide: [[Option<[u8; 2]>; 3]; 2],
    narrow: [[Option<[u8; 2]>; 2]; 1],
}

impl NestedSamples {
    fn array(&self) -> ArrayRef {
        let mut list = ListBuilder::new(ListBuilder::new(BinaryBuilder::new()));
        list.append(false);
        list.append(true);
        for sublist in &self.wide {
            for bytes in sublist {
                list.values().values().append_option(bytes.as_ref());
            }
            list.values().append(true);
        }
        list.append(true);
        for sublist in &self.narrow {
            for bytes in sublist {
                list.values().values().append_option(bytes.as_ref());
            }
            list.values().append(true);
        }
        list.append(true);
        StdArc::new(list.finish())
    }

    fn check(&self, bindings: &Bindings<'_>) {
        let [column] = bindings.columns.as_slice() else {
            panic!("one mapping binds one column");
        };
        let Values::Bytea(values) = &column.values else {
            panic!("every nested element remains bytea");
        };
        let expected: Vec<_> = self
            .wide
            .iter()
            .flatten()
            .chain(self.narrow.iter().flatten())
            .map(|bytes| bytes.as_ref().map(<[u8; 2]>::as_slice))
            .collect();
        assert_eq!(values, &expected);
        let arrays = column
            .array_rows
            .as_ref()
            .assured("the mapping has two list levels");
        assert_eq!(arrays.dimensions, 2);
        assert_eq!(arrays.stride_count, 1);
        let [None, Some(empty), Some(wide), Some(narrow)] = arrays.rows.as_slice() else {
            panic!("the mapping preserves the null list, the empty list and the two filled lists");
        };
        assert_eq!(empty.elements, 0..0);
        assert_eq!(empty.strides, [0, 0, 0, 0, 0, 0]);
        assert_eq!(wide.elements, 0..6);
        assert_eq!(wide.strides, [3, 0, 0, 0, 0, 0]);
        assert_eq!(narrow.elements, 6..8);
        assert_eq!(narrow.strides, [2, 0, 0, 0, 0, 0]);
        assert_eq!(arguments_for(bindings, 0..4).len(), 4);
        assert_eq!(arguments_for(bindings, 3..4).len(), 4);
    }
}

#[test]
fn bolero_native_nested_bindings_preserve_shape_and_elements() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(128)
        .with_type::<NestedSamples>()
        .for_each(|samples| {
            check_binding(samples.array(), |bindings| samples.check(bindings));
        });
}

/// Reads PostgreSQL's NUMERIC header and base-10,000 digits independently of SQLx.
fn numeric_value(bytes: &[u8]) -> bigdecimal::BigDecimal {
    use bigdecimal::{BigDecimal, num_bigint::BigInt};

    let field = |offset| i16::from_be_bytes(bytes[offset..offset + 2].try_into().unwrap());
    let groups = usize::try_from(field(0)).unwrap();
    let weight = i64::from(field(2));
    let sign = field(4);
    let scale = i64::from(field(6));
    assert_eq!(bytes.len(), 8 + 2 * groups);
    let mut coefficient = BigInt::from(0);
    for offset in (8..bytes.len()).step_by(2) {
        let digit = field(offset);
        assert!((0..10_000).contains(&digit));
        coefficient = coefficient * 10_000 + digit;
    }
    match sign {
        0 => {}
        16_384 => coefficient = -coefficient,
        _ => panic!("unexpected PostgreSQL numeric sign {sign}"),
    }
    let group_scale = 4 * (i64::try_from(groups).unwrap() - 1 - weight);
    BigDecimal::new(coefficient, group_scale).with_scale(scale)
}

fn check_numeric(array: ArrayRef, expected: &str, list: bool) {
    use bigdecimal::BigDecimal;
    use sqlx::Encode as _;

    check_binding(array, |bindings| {
        let [column] = bindings.columns.as_slice() else {
            panic!("one field makes one native binding");
        };
        let Values::Numeric(values) = &column.values else {
            panic!("decimals use native NUMERIC arguments");
        };
        assert_eq!(values.len(), 2);
        assert!(values[1].is_none());
        let value = values[0].as_ref().expect("the first element is present");
        let mut bytes = sqlx::postgres::PgArgumentBuffer::default();
        let _null = value.encode_by_ref(&mut bytes).unwrap();
        let expected: BigDecimal = expected.parse().unwrap();
        let actual = numeric_value(&bytes);
        assert_eq!(actual, expected);
        assert_eq!(
            actual.fractional_digit_count(),
            expected.fractional_digit_count()
        );
        let mut size = 2 * ELEMENT_LENGTH_BYTES + count(bytes.len());
        if list {
            let shape = column.array_rows.as_ref().unwrap();
            assert_eq!(shape.dimensions, 1);
            assert_eq!(shape.rows[0].as_ref().unwrap().elements, 0..2);
            assert!(shape.rows[1].is_none());
            size += shape.shape_bytes(true) + shape.shape_bytes(false);
        }
        assert_eq!(bindings.element_bytes(0..2), size);
        assert_eq!(
            arguments_for(bindings, 0..2).len(),
            if list { 3 } else { 1 }
        );
    });
}

#[test]
fn bolero_numeric_bindings_preserve_digits_and_wire_size() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<(i64, u64, u16)>()
        .for_each(|&(whole, more, fraction)| {
            let whole = if whole == 0 { 1 } else { whole };
            let fraction = fraction % 10_000;
            let narrow = format!("{whole}.{fraction:04}");
            let digits = DecimalDigits::new(38, 4).unwrap();
            let value = DecimalValue::read(&narrow, digits).unwrap();
            let scalar = Decimal128Array::from(vec![value.unscaled_i128(), None])
                .with_precision_and_scale(38, 4)
                .unwrap();
            check_numeric(StdArc::new(scalar), &narrow, false);

            let wide = format!("{whole}{more:020}.{fraction:04}");
            let digits = DecimalDigits::new(76, 4).unwrap();
            let value = DecimalValue::read(&wide, digits).unwrap();
            let builder = Decimal256Builder::new()
                .with_precision_and_scale(76, 4)
                .unwrap();
            let mut lists = ListBuilder::new(builder);
            lists.values().append_value(value.unscaled());
            lists.values().append_null();
            lists.append(true);
            lists.append(false);
            check_numeric(StdArc::new(lists.finish()), &wide, true);
        });
}
