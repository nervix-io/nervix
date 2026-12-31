//! The values a row store declares it cannot hold, found in a mapped batch before its write.
//!
//! Layer: data plane.
//! - **Owns.** Deciding, once per emitter, which mapped columns carry a type whose store holds only
//!   part of its values, and finding, in each projected batch, the rows that carry a value outside
//!   that part at any depth, each refused as that row's `validation` error naming its field.
//! - **Depends on.** The store's declaration in the vocabulary, Arrow arrays, and the message
//!   error a refused row carries.
//! - **Must not know.** Which store it is, how its emitter encodes or writes a value, or graph
//!   routing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_array::{
    Array, FixedSizeListArray, Float32Array, Float64Array, ListArray, TimestampNanosecondArray,
    UInt64Array,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    FieldPath, MessageErrorOperation, RaisedMessageError, RejectedErrorClass, StoreEncodings,
    StorePrecision, StoreScalar, Timestamp,
};
use thiserror::Error;

use super::message_error::raised_message_error;

/// Why a row's mapped value never reaches its store: the store declares the part of the type it
/// holds, and the value lies outside it. The value itself is never named.
#[derive(Debug, Error)]
#[error("{label} VALUES key '{column}' holds {refused}, which the store does not hold")]
pub(in crate::runtime) struct RefusedStoreValue {
    label: &'static str,
    column: String,
    refused: &'static str,
}

/// One mapped column whose store holds only part of its type's values.
struct CheckedColumn {
    /// The column's position in the mapped batch, which is also its mapping's position.
    index: usize,
    /// The field a refusal names: the mapping's namespace and target column.
    field: FieldPath,
    column: String,
    domain: StorePrecision,
}

/// Every mapped column of one emitter whose store refuses some of its values, decided once from
/// the store's declaration and the columns' exact types.
pub(in crate::runtime) struct StoreValueChecks {
    label: &'static str,
    columns: Vec<CheckedColumn>,
}

impl StoreValueChecks {
    /// The checks `encodings` asks of the mapped `schema`, whose fields are named by their target
    /// columns in mapping order. A column whose store holds every value of its type, or whose type
    /// the registry already refused at creation, needs none.
    pub(in crate::runtime) fn decide(
        label: &'static str,
        namespace: &str,
        encodings: Option<&'static StoreEncodings>,
        schema: &arrow_schema::Schema,
    ) -> Self {
        let mut columns = Vec::new();
        let Some(encodings) = encodings else {
            return Self { label, columns };
        };
        for (index, field) in schema.fields().iter().enumerate() {
            let Some(position) = StoreScalar::innermost_of(field.data_type()) else {
                continue;
            };
            let Some(domain) = encodings.at(position).refused_values() else {
                continue;
            };
            columns.push(CheckedColumn {
                index,
                field: FieldPath::new(format!("{namespace}.{}", field.name())),
                column: field.name().clone(),
                domain,
            });
        }
        Self { label, columns }
    }

    /// Whether no column of this emitter needs a check.
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// The refusal of `row` of `batch`, for the first mapped column, in mapping order, that holds a
    /// value its store does not hold, or absence when the store holds every value of the row.
    pub(in crate::runtime) fn refusal(
        &self,
        batch: &arrow_array::RecordBatch,
        row: usize,
        execution_now: Timestamp,
    ) -> Option<RaisedMessageError<RejectedErrorClass>> {
        for checked in &self.columns {
            let column = batch.column(checked.index);
            if holds(column.as_ref(), row, checked.domain) {
                continue;
            }
            let refused = checked
                .domain
                .refused()
                .verified("a column is checked only for a domain that refuses some values");
            let reason = RefusedStoreValue {
                label: self.label,
                column: checked.column.clone(),
                refused,
            };
            let operation_index = u32::try_from(checked.index)
                .verified("a mapping holds far fewer columns than u32 counts");
            return Some(raised_message_error(
                execution_now,
                RejectedErrorClass::Validation,
                reason.to_string(),
                MessageErrorOperation::Values,
                Some(operation_index),
                [checked.field.clone()],
            ));
        }
        None
    }
}

/// Whether the value at `index` of `array`, and every value nested in it at any depth, lies in
/// `domain`. A null holds no value, so a store holds it as the null it writes.
///
/// The array's type is the mapped column's exact type, from which the column's check was decided,
/// so every list descends to the one primitive array `domain` describes.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the external Arrow array interface supplies the row's null test and its \
                  concrete array type"
    )
)]
fn holds(array: &dyn Array, index: usize, domain: StorePrecision) -> bool {
    if array.is_null(index) {
        return true;
    }
    let any = array.as_any();
    if let Some(list) = any.downcast_ref::<ListArray>() {
        let offsets = list.value_offsets();
        let next = index
            .checked_add(1)
            .verified("a list array holds one offset more than it holds rows");
        let start = usize::try_from(offsets[index]).verified("Arrow list offsets are non-negative");
        let end = usize::try_from(offsets[next]).verified("Arrow list offsets are non-negative");
        return holds_every(list.values().as_ref(), start..end, domain);
    }
    if let Some(list) = any.downcast_ref::<FixedSizeListArray>() {
        let width = usize::try_from(list.value_length())
            .verified("Arrow fixed-size list widths are non-negative");
        // Arrow's own offset of a row is an i32, which counts fewer elements than one batch can
        // hold.
        let start = index
            .checked_mul(width)
            .verified("a fixed-size list row starts inside its element array");
        let end = start
            .checked_add(width)
            .verified("a fixed-size list row ends inside its element array");
        return holds_every(list.values().as_ref(), start..end, domain);
    }
    match domain {
        StorePrecision::Exact
        | StorePrecision::DestinationDecimal
        | StorePrecision::DecimalDigits { .. }
        | StorePrecision::BoundedDestinationDecimal { .. } => true,
        StorePrecision::Finite => {
            if let Some(values) = any.downcast_ref::<Float64Array>() {
                return values.value(index).is_finite();
            }
            let values = any
                .downcast_ref::<Float32Array>()
                .verified("a finite-only domain is decided for an F32 or F64 column only");
            values.value(index).is_finite()
        }
        StorePrecision::NoNegativeZeroOrNaN => {
            let values = any
                .downcast_ref::<Float64Array>()
                .verified("a no-negative-zero-or-NaN domain is decided for an F64 column only");
            let value = values.value(index);
            !value.is_nan() && !(value == 0.0 && value.is_sign_negative())
        }
        StorePrecision::SignedSixtyFourBit => {
            let values = any
                .downcast_ref::<UInt64Array>()
                .verified("a signed 64-bit domain is decided for a U64 column only");
            i64::try_from(values.value(index)).is_ok()
        }
        StorePrecision::WholeMilliseconds => whole(any, index, NANOS_PER_MILLISECOND),
        StorePrecision::WholeMicroseconds => whole(any, index, NANOS_PER_MICROSECOND),
    }
}

/// Whether every element of `elements` in `range` lies in `domain`, as [`holds`] judges one.
fn holds_every(
    elements: &dyn Array,
    range: std::ops::Range<usize>,
    domain: StorePrecision,
) -> bool {
    for element in range {
        if !holds(elements, element, domain) {
            return false;
        }
    }
    true
}

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a millisecond is one million nanoseconds by definition"
    )
)]
const NANOS_PER_MILLISECOND: i64 = 1_000_000;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a microsecond is one thousand nanoseconds by definition"
    )
)]
const NANOS_PER_MICROSECOND: i64 = 1_000;

/// Whether the `DATETIME` at `index` falls on a whole `unit` of nanoseconds, before the Unix epoch
/// as after it.
fn whole(any: &dyn std::any::Any, index: usize, unit: i64) -> bool {
    let values = any
        .downcast_ref::<TimestampNanosecondArray>()
        .verified("a whole-unit domain is decided for a DATETIME column only");
    values.value(index).rem_euclid(unit) == 0
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
