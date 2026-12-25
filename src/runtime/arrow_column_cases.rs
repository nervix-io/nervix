//! Typed Arrow columns the state representation properties share: a schema type of any shape Plexus
//! declares, and a column of it with generated values where it is not null.
//!
//! Layer: harness.
//! - **Owns.** Drawing a declared type, nested lists included, and a column of that type.
//! - **Depends on.** Vocabulary types, Arrow arrays and the bounded choices of a property's input.
//! - **Must not know.** Which state the columns belong to, or how a copy of it is framed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "generates test-only typed columns")
)]

use std::num::NonZeroU32;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::sync::StdArc;

/// A schema type of any scalar kind, or, while `depth` remains, a list of one.
pub(super) fn generated_schema_type(
    arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    depth: u8,
) -> nervix_models::ParseAsType {
    use nervix_models::{ParseAsType, ScalarKind};

    let Some(element_depth) = depth.checked_sub(1) else {
        return arbitrary.scalar_type();
    };
    // Each of the two lists is drawn about as often as one scalar kind.
    let choice = usize::from(arbitrary.entropy().byte()) % (ScalarKind::ALL.len() + 2);
    match choice {
        0 => ParseAsType::Vec {
            element: Box::new(generated_schema_type(arbitrary, element_depth)),
        },
        1 => ParseAsType::Array {
            element: Box::new(generated_schema_type(arbitrary, element_depth)),
            len: NonZeroU32::new(u32::from(arbitrary.entropy().byte() % 4) + 1)
                .assured("generated fixed-size lists contain one to four elements"),
        },
        _ => arbitrary.scalar_type(),
    }
}

/// A column of `ty` with a generated value in every row `valid` marks and null in the others. The
/// elements of a list are never null, as in every list Nervix builds.
pub(super) fn generated_columns(
    arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
    ty: &nervix_models::ParseAsType,
    valid: &[bool],
) -> arrow_array::ArrayRef {
    use arrow_array::*;
    use nervix_models::ParseAsType as T;
    macro_rules! primitive {
        ($array:ty, $value:expr) => {
            StdArc::new(<$array>::from(
                valid
                    .iter()
                    .map(|valid| valid.then(|| $value))
                    .collect::<Vec<_>>(),
            ))
        };
    }
    match ty {
        T::U8 => primitive!(UInt8Array, arbitrary.entropy().byte()),
        T::I8 => primitive!(Int8Array, i8::from_le_bytes([arbitrary.entropy().byte()])),
        T::U16 => primitive!(
            UInt16Array,
            u16::from_le_bytes(std::array::from_fn(|_| arbitrary.entropy().byte()))
        ),
        T::I16 => primitive!(
            Int16Array,
            i16::from_le_bytes(std::array::from_fn(|_| arbitrary.entropy().byte()))
        ),
        T::U32 => primitive!(
            UInt32Array,
            u32::from_le_bytes(std::array::from_fn(|_| arbitrary.entropy().byte()))
        ),
        T::I32 => primitive!(
            Int32Array,
            i32::from_le_bytes(std::array::from_fn(|_| arbitrary.entropy().byte()))
        ),
        T::U64 => primitive!(UInt64Array, arbitrary.entropy().any_u64()),
        T::I64 => primitive!(Int64Array, arbitrary.entropy().any_i64()),
        T::Bool => primitive!(BooleanArray, arbitrary.entropy().flag()),
        T::String => StdArc::new(StringArray::from_iter(
            valid.iter().map(|valid| valid.then(|| arbitrary.string())),
        )),
        T::Datetime => StdArc::new(
            TimestampNanosecondArray::from(
                valid
                    .iter()
                    .map(|valid| valid.then(|| arbitrary.entropy().any_i64()))
                    .collect::<Vec<_>>(),
            )
            .with_timezone("+00:00"),
        ),
        T::F32 => primitive!(
            Float32Array,
            f32::from_bits(u32::from_le_bytes(std::array::from_fn(|_| arbitrary
                .entropy()
                .byte())))
        ),
        T::F64 => primitive!(Float64Array, f64::from_bits(arbitrary.entropy().any_u64())),
        T::Duration => primitive!(DurationNanosecondArray, arbitrary.entropy().any_i64()),
        T::Decimal(decimal) => {
            let values = valid
                .iter()
                .map(|valid| valid.then(|| arbitrary.decimal_value(*decimal).unscaled()))
                .collect::<Vec<_>>();
            match decimal.width() {
                nervix_models::DecimalWidth::Bits128 => StdArc::new(
                    Decimal128Array::from(
                        values
                            .into_iter()
                            .map(|value| value.map(|value| value.as_i128()))
                            .collect::<Vec<_>>(),
                    )
                    .with_data_type(decimal.arrow_data_type()),
                ),
                nervix_models::DecimalWidth::Bits256 => StdArc::new(
                    Decimal256Array::from(values).with_data_type(decimal.arrow_data_type()),
                ),
            }
        }
        T::Bytes => {
            StdArc::new(BinaryArray::from_iter(valid.iter().map(|valid| {
                valid.then(|| arbitrary.entropy().any_u64().to_le_bytes())
            })))
        }
        T::Array { element, len } => {
            let child_count = valid
                .len()
                .checked_mul(usize::try_from(len.get()).verified("generated array length fits"))
                .assured("bounded generated array fits");
            let child = generated_columns(arbitrary, element, &vec![true; child_count]);
            let arrow_schema::DataType::FixedSizeList(field, length) = ty.arrow_data_type() else {
                unreachable!("a fixed-array type has a fixed-list carrier")
            };
            StdArc::new(
                FixedSizeListArray::try_new(
                    field,
                    length,
                    child,
                    Some(arrow_buffer::NullBuffer::from(valid.to_vec())),
                )
                .assured("generated fixed-list columns match their type"),
            )
        }
        T::Vec { element } => {
            let mut offsets = vec![0_i32];
            let mut count = 0_usize;
            for present in valid {
                let length = if *present {
                    usize::from(arbitrary.entropy().byte() % 4)
                } else {
                    0
                };
                count = count
                    .checked_add(length)
                    .assured("bounded vector count fits");
                offsets.push(i32::try_from(count).verified("bounded vector offsets fit"));
            }
            let child = generated_columns(arbitrary, element, &vec![true; count]);
            let arrow_schema::DataType::List(field) = ty.arrow_data_type() else {
                unreachable!("a vector type has a list carrier")
            };
            StdArc::new(
                ListArray::try_new(
                    field,
                    arrow_buffer::OffsetBuffer::new(offsets.into()),
                    child,
                    Some(arrow_buffer::NullBuffer::from(valid.to_vec())),
                )
                .assured("generated list columns match their type"),
            )
        }
    }
}
