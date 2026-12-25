//! Arrow conversion for the typed fields of a processor's named key.
//!
//! Layer: data plane.
//! - **Owns.** Key field normalization and reconstruction, including nested collection shapes.
//! - **Depends on.** The VM's typed columns, Arrow, and the shared scalar key representation.
//! - **Must not know.** Placement, persistence or the graph that constructs the key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns conversion of data-plane key columns")
)]

use arch_into::ArchInto as _;
use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, cast::AsArray as _};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, FieldRef};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::DecimalType;
use nervix_primitives::sync::StdArc;
use ordered_float::OrderedFloat;

use crate::runtime::{
    ReorderKeyPart, VmTypedArray,
    reorderer::{ReorderKeyColumnError, reorder_key_part},
};

pub(in crate::runtime) fn column_depth(data_type: &DataType) -> usize {
    match data_type {
        DataType::List(field) | DataType::FixedSizeList(field, _) => {
            column_depth(field.data_type())
                .checked_add(1)
                .assured("a nested Arrow type has fewer levels than addressable fields")
        }
        _ => 1,
    }
}

/// The projected width for a missing field. A null fixed list still occupies its child slots, and a
/// null decimal the whole width of its column's values.
pub(in crate::runtime) fn masked_key_bytes(data_type: &DataType) -> Option<u64> {
    if let Some(decimal) = DecimalType::of_arrow(data_type) {
        return Some(decimal.width().bytes().arch_into());
    }
    let DataType::FixedSizeList(element, width) = data_type else {
        return Some(8);
    };
    let width = u64::try_from(*width).ok()?;
    let children = masked_key_bytes(element.data_type())?.checked_mul(width)?;
    children.checked_add(8)
}

/// Counts the values this key field contributes to each projected array. A missing fixed-size
/// value still has masked child slots in the Arrow layout.
pub(in crate::runtime) fn count_key_part(
    counts: &mut [(u64, u64)],
    data_type: &DataType,
    part: &ReorderKeyPart,
) -> Option<()> {
    match part {
        ReorderKeyPart::Null => count_missing(counts, data_type, 1),
        ReorderKeyPart::List(values) => {
            let element = match data_type {
                DataType::List(element) | DataType::FixedSizeList(element, _) => element,
                _ => return None,
            };
            let (parent, child) = counts.split_first_mut()?;
            parent.0 = parent.0.checked_add(1)?;
            for value in values {
                count_key_part(child, element.data_type(), value)?;
            }
            Some(())
        }
        _ => {
            let (parent, _) = counts.split_first_mut()?;
            parent.0 = parent.0.checked_add(1)?;
            parent.1 = parent.1.checked_add(part.value_bytes())?;
            Some(())
        }
    }
}

/// Counts `rows` missing values of this field. A missing fixed-size list still occupies its masked
/// child slots.
pub(in crate::runtime) fn count_missing(
    counts: &mut [(u64, u64)],
    data_type: &DataType,
    rows: u64,
) -> Option<()> {
    let (parent, child) = counts.split_first_mut()?;
    parent.0 = parent.0.checked_add(rows)?;
    if let DataType::FixedSizeList(element, width) = data_type {
        let width = u64::try_from(*width).ok()?;
        count_missing(child, element.data_type(), rows.checked_mul(width)?)?;
    }
    Some(())
}

/// A row's key field. The compiler and the archive decoder both check the declared Arrow type
/// before supplying the column, so a collection always has a supported type at its leaves.
pub(in crate::runtime) fn named_key_part(array: &VmTypedArray, row: usize) -> ReorderKeyPart {
    if let VmTypedArray::Float32(values) = array {
        return if values.is_null(row) {
            ReorderKeyPart::Null
        } else {
            ReorderKeyPart::Float32(OrderedFloat(values.value(row)))
        };
    }
    let VmTypedArray::Generic(array) = array else {
        return reorder_key_part(array, row);
    };
    if array.is_null(row) {
        return ReorderKeyPart::Null;
    }
    let children = if let Some(list) = array.as_list_opt::<i32>() {
        list.value(row)
    } else {
        array
            .as_fixed_size_list_opt()
            .assured("the VM represents lists and fixed-size lists as generic arrays")
            .value(row)
    };
    let len = children.len();
    let typed = VmTypedArray::try_from_array_ref(children)
        .assured("every element type of a validated key column is supported by the VM");
    ReorderKeyPart::List(
        (0..len)
            .map(|index| named_key_part(&typed, index))
            .collect(),
    )
}

pub(in crate::runtime) fn named_key_column<'a>(
    data_type: &DataType,
    parts: impl Iterator<Item = &'a ReorderKeyPart> + Clone,
    rows: usize,
) -> error_stack::Result<ArrayRef, ReorderKeyColumnError> {
    match data_type {
        DataType::List(field) => collection_column(field, None, parts, rows),
        DataType::FixedSizeList(field, width) => {
            collection_column(field, Some(*width), parts, rows)
        }
        _ => ReorderKeyPart::typed_column(data_type, parts, rows),
    }
}

fn collection_column<'a>(
    field: &FieldRef,
    width: Option<i32>,
    parts: impl Iterator<Item = &'a ReorderKeyPart> + Clone,
    rows: usize,
) -> error_stack::Result<ArrayRef, ReorderKeyColumnError> {
    let mismatch = || Report::new(ReorderKeyColumnError::PartType);
    let too_large = || Report::new(ReorderKeyColumnError::ValuesTooLarge);
    let fixed = width
        .map(usize::try_from)
        .transpose()
        .map_err(|_| mismatch())?;
    let mut child_count = 0_usize;
    for part in parts.clone() {
        let count = match part {
            ReorderKeyPart::Null => fixed.unwrap_or(0),
            ReorderKeyPart::List(values) if fixed.is_none_or(|width| width == values.len()) => {
                values.len()
            }
            _ => return Err(mismatch()),
        };
        child_count = child_count.checked_add(count).ok_or_else(too_large)?;
    }
    if fixed.is_none() && i32::try_from(child_count).is_err() {
        return Err(too_large());
    }

    let mut nulls = NullBufferBuilder::new(rows);
    let mut offsets = Vec::new();
    if fixed.is_none() {
        offsets.reserve_exact(rows.checked_add(1).ok_or_else(too_large)?);
        offsets.push(0_i32);
    }
    let mut children = Vec::with_capacity(child_count);
    for part in parts {
        if let ReorderKeyPart::List(values) = part {
            nulls.append_non_null();
            children.extend(values);
        } else {
            nulls.append_null();
            children.extend(std::iter::repeat_n(
                &ReorderKeyPart::Null,
                fixed.unwrap_or(0),
            ));
        }
        if fixed.is_none() {
            offsets.push(i32::try_from(children.len()).assured("the list fits i32 offsets"));
        }
    }
    let children = named_key_column(field.data_type(), children.into_iter(), child_count)?;
    let nulls = nulls.finish();
    if let Some(width) = width {
        let list =
            FixedSizeListArray::try_new_with_length(field.clone(), width, children, nulls, rows)
                .change_context(ReorderKeyColumnError::PartType)?;
        Ok(StdArc::new(list))
    } else {
        let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
        let list = ListArray::try_new(field.clone(), offsets, children, nulls)
            .change_context(ReorderKeyColumnError::PartType)?;
        Ok(StdArc::new(list))
    }
}
