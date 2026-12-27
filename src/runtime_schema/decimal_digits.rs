//! The digits a decimal column's values are held to where the column enters the node.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Checking that every value of every decimal column of a decoded batch, at any list
//!   depth, holds no more digits than its column's type declares, and naming the first field
//!   whose values do not, or the rows with a value outside its precision in one column.
//! - **Depends on.** Arrow's decimal arrays and their precision check.
//! - **Must not know.** Where the batch came from or what happens to it next.
//!
//! Arrow builds a decimal column from the integers a stream carries without checking that each
//! fits the column's precision, so every decoder of a stream the node did not write, a client's
//! batch, a peer's body, a stored checkpoint or a restored archive, holds the batch to its digits
//! here before any owner reads a value.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arrow_array::{
    Array, RecordBatch,
    cast::AsArray as _,
    types::{Decimal128Type, Decimal256Type, DecimalType as _},
};
use arrow_schema::DataType as ArrowDataType;

/// The first field of `batch` with a decimal value that holds more digits than its column's type,
/// at any list depth, or `None` when every value fits.
pub(crate) fn field_beyond_decimal_digits(batch: &RecordBatch) -> Option<String> {
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        if !values_fit(column.as_ref()) {
            return Some(field.name().clone());
        }
    }
    None
}

/// Rows whose visible decimal values do not fit the declared precision. A null list owns no
/// values, and a sliced list can share child values that lie outside the slice.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the external Arrow array supplies its immutable logical row count")
)]
pub(crate) fn rows_beyond_decimal_digits(array: &dyn Array) -> impl Iterator<Item = usize> + '_ {
    let end = if values_fit(array) { 0 } else { array.len() };
    (0..end).filter(|row| !value_fits(array, *row))
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "external Arrow arrays own their generic data access effects")
)]
fn value_fits(array: &dyn Array, row: usize) -> bool {
    if array.is_null(row) {
        return true;
    }
    let values = match array.data_type() {
        ArrowDataType::Decimal128(precision, _) => {
            return Decimal128Type::is_valid_decimal_precision(
                array.as_primitive::<Decimal128Type>().value(row),
                *precision,
            );
        }
        ArrowDataType::Decimal256(precision, _) => {
            return Decimal256Type::is_valid_decimal_precision(
                array.as_primitive::<Decimal256Type>().value(row),
                *precision,
            );
        }
        ArrowDataType::List(_) => array.as_list::<i32>().value(row),
        ArrowDataType::FixedSizeList(_, _) => array.as_fixed_size_list().value(row),
        _ => return true,
    };
    (0..values.len()).all(|index| value_fits(values.as_ref(), index))
}

/// Whether every decimal value `array` holds, at any list depth, fits its type's precision. An
/// array of another type holds no decimal value and fits.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "external Arrow arrays own their generic data access effects")
)]
fn values_fit(array: &dyn Array) -> bool {
    match array.data_type() {
        ArrowDataType::Decimal128(precision, _) => array
            .as_primitive::<Decimal128Type>()
            .validate_decimal_precision(*precision)
            .is_ok(),
        ArrowDataType::Decimal256(precision, _) => array
            .as_primitive::<Decimal256Type>()
            .validate_decimal_precision(*precision)
            .is_ok(),
        ArrowDataType::List(_) => values_fit(array.as_list::<i32>().values().as_ref()),
        ArrowDataType::FixedSizeList(_, _) => {
            values_fit(array.as_fixed_size_list().values().as_ref())
        }
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Decimal128Array, Decimal256Array, Int64Array, ListArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{Field, Schema};
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::i256;
    use nervix_primitives::sync::StdArc;

    use super::*;

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields = columns
            .iter()
            .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
            .collect::<Vec<_>>();
        let arrays = columns.into_iter().map(|(_, column)| column).collect();
        RecordBatch::try_new(StdArc::new(Schema::new(fields)), arrays)
            .assured("the test columns make one batch")
    }

    #[test]
    fn a_decimal_value_beyond_its_digits_names_its_field_at_any_list_depth() {
        let narrow = |values: Vec<Option<i128>>| -> ArrayRef {
            StdArc::new(
                Decimal128Array::from(values).with_data_type(ArrowDataType::Decimal128(4, 2)),
            )
        };
        let fits = batch(vec![
            ("count", StdArc::new(Int64Array::from(vec![1, 2]))),
            ("price", narrow(vec![Some(9_999), None])),
        ]);
        assert_eq!(field_beyond_decimal_digits(&fits), None);

        // A null slot holds whatever its bytes are and is not a value.
        let null_slot = Decimal128Array::from(vec![Some(1), Some(123_456)])
            .with_data_type(ArrowDataType::Decimal128(4, 2));
        let null_slot = arrow_array::Decimal128Array::new(
            null_slot.values().clone(),
            Some(arrow_buffer::NullBuffer::from(vec![true, false])),
        )
        .with_data_type(ArrowDataType::Decimal128(4, 2));
        assert_eq!(
            field_beyond_decimal_digits(&batch(vec![("price", StdArc::new(null_slot))])),
            None
        );

        let wide = batch(vec![
            ("count", StdArc::new(Int64Array::from(vec![1]))),
            ("price", narrow(vec![Some(-10_000)])),
        ]);
        assert_eq!(
            field_beyond_decimal_digits(&wide),
            Some("price".to_string())
        );

        let ten_digits = i256::from_i128(10_000_000_000);
        let elements = Decimal256Array::from(vec![i256::ONE, ten_digits])
            .with_data_type(ArrowDataType::Decimal256(40, 0));
        let listed = ListArray::new(
            StdArc::new(Field::new("item", ArrowDataType::Decimal256(40, 0), false)),
            OffsetBuffer::from_lengths([2]),
            StdArc::new(elements),
            None,
        );
        assert_eq!(
            field_beyond_decimal_digits(&batch(vec![("amounts", StdArc::new(listed))])),
            None
        );
        let beyond = i256::from_i128(10)
            .checked_pow(40)
            .assured("ten to the fortieth fits 256 bits");
        let elements =
            Decimal256Array::from(vec![beyond]).with_data_type(ArrowDataType::Decimal256(40, 0));
        let listed = ListArray::new(
            StdArc::new(Field::new("item", ArrowDataType::Decimal256(40, 0), false)),
            OffsetBuffer::from_lengths([1]),
            StdArc::new(elements),
            None,
        );
        assert_eq!(
            field_beyond_decimal_digits(&batch(vec![("amounts", StdArc::new(listed))])),
            Some("amounts".to_string())
        );
    }

    #[test]
    fn invalid_rows_follow_list_offsets_and_ignore_null_lists() {
        let decimals = Decimal128Array::from(vec![10_000, -9_999, -10_000, 10_000, 1])
            .with_data_type(ArrowDataType::Decimal128(4, 2));
        let lists = ListArray::new(
            StdArc::new(Field::new("item", decimals.data_type().clone(), false)),
            OffsetBuffer::from_lengths([1, 1, 1, 1, 1]),
            StdArc::new(decimals),
            Some(NullBuffer::from(vec![true, true, true, false, true])),
        );
        let sliced = lists.slice(1, 4);
        assert_eq!(rows_beyond_decimal_digits(&sliced).collect::<Vec<_>>(), [1]);
    }
}
