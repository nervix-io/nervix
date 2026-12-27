//! The columns of the state records inferencers publish.
//!
//! Layer: data plane.
//! - **Owns.** Building one Arrow column for each declared state field from bit-exact F32 values,
//!   and what such values and columns take.
//! - **Depends on.** Immutable native tensor views and typed state plans.
//! - **Must not know.** Models, Plexus, Row encoding, transport or mutable inference sessions.

use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array};

use super::{
    super::processor_state_inspection::memory::{add, slots},
    *,
};

fn overflow() -> Report<ProcessorStatePageError> {
    Report::new(ProcessorStatePageError::Admission)
}

/// The bytes the values of one record take: those of every field `plan` declares. A field's
/// fixed-size lists add no offsets and no validity.
pub(super) fn record_bytes(plan: &InferencerStatePlan) -> ReadResult<u64> {
    let mut bytes = 0;
    for binding in &plan.bindings {
        bytes = add(bytes, slots::<f32>(binding.elements)?)?;
    }
    Ok(bytes)
}

/// The bytes the column objects of `plan`'s records take beside their values: for every field one
/// values array and, for each of its axes, a fixed-size list with its item field.
pub(super) fn object_bytes(plan: &InferencerStatePlan) -> ReadResult<u64> {
    let mut bytes = 0;
    for binding in &plan.bindings {
        let axes = binding.schema.dimensions.len();
        let lists = add(
            slots::<FixedSizeListArray>(axes)?,
            slots::<arrow_schema::Field>(axes)?,
        )?;
        let names = slots::<u8>(axes.checked_mul("item".len()).ok_or_else(overflow)?)?;
        let arrays = add(
            slots::<Float32Array>(1)?,
            slots::<ArrayRef>(axes.checked_add(1).ok_or_else(overflow)?)?,
        )?;
        bytes = add(bytes, add(add(lists, names)?, arrays)?)?;
    }
    Ok(bytes)
}

/// Room for the values that `binding`'s field has in `records` records.
pub(super) fn field_values(
    binding: &InferencerStatePortPlan,
    records: usize,
) -> ReadResult<Vec<f32>> {
    let elements = records.checked_mul(binding.elements).ok_or_else(overflow)?;
    Ok(Vec::with_capacity(elements))
}

/// The values of field `index` in `generation`'s record, refusing a tensor of another shape
/// than the field's.
pub(super) fn field<'a>(
    generation: &'a InferencerGeneration,
    index: usize,
    binding: &InferencerStatePortPlan,
) -> ReadResult<&'a [f32]> {
    tensor_values(&generation.generation, index, binding)
}

/// The raw `f32` values of field `index` in `generation`, refusing a tensor of another shape
/// than `binding` declares.
pub(in crate::runtime) fn tensor_values<'a>(
    generation: &'a crate::runtime::inferencer::NativeGeneration,
    index: usize,
    binding: &InferencerStatePortPlan,
) -> ReadResult<&'a [f32]> {
    let (shape, tensor) = generation
        .tensor(index)
        .change_context(ProcessorStatePageError::Columns)?;
    let axes_match = shape.len() == binding.schema.dimensions.len()
        && shape
            .iter()
            .zip(&binding.schema.dimensions)
            .all(|(axis, dimension)| match dimension {
                InferencerTensorDimension::Fixed(size) => {
                    u64::try_from(*axis).is_ok_and(|axis| axis == u64::from(size.get()))
                }
                InferencerTensorDimension::Dynamic | InferencerTensorDimension::Batch => false,
            });
    if !axes_match || tensor.len() != binding.elements {
        return Err(Report::new(ProcessorStatePageError::Columns));
    }
    Ok(tensor)
}

/// `values` typed as `binding`'s field: `F32`, or a fixed-size list for each of its axes.
/// `ARRAY<F32, 2, 3>` is a list of 2 lists of 3 values, so the innermost axis wraps first.
pub(in crate::runtime) fn field_column(
    binding: &InferencerStatePortPlan,
    values: Float32Array,
) -> ReadResult<ArrayRef> {
    let mut column: ArrayRef = StdArc::new(values);
    for dimension in binding.schema.dimensions.iter().rev() {
        let InferencerTensorDimension::Fixed(size) = dimension else {
            return Err(Report::new(ProcessorStatePageError::Columns));
        };
        let size = i32::try_from(size.get()).change_context(ProcessorStatePageError::Columns)?;
        let item = StdArc::new(arrow_schema::Field::new(
            "item",
            column.data_type().clone(),
            false,
        ));
        column = StdArc::new(
            FixedSizeListArray::try_new(item, size, column, None)
                .change_context(ProcessorStatePageError::Columns)?,
        );
    }
    Ok(column)
}
