//! Checked element arithmetic over `DECIMAL` list child columns.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Fixed-run and segmented decimal list arithmetic (`list_add`, `list_sub`, `list_mul`,
//!   `list_div`, their `_scalar` forms, and `list_abs`), preserving list shape while giving each
//!   element the Decimal 03 result type and recording at most one row error per message.
//! - **Depends on.** `nervix-decimal` and the VM's decimal arithmetic kernels.
//! - **Must not know.** Registers, programs, spans' origin or scheduling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns decimal list arithmetic execution")
)]

use arrow_array::{
    Decimal128Array, Decimal256Array,
    types::{Decimal128Type, Decimal256Type, DecimalType as ArrowDecimal},
};
use nervix_decimal::{Addition, Division, Multiplication, Unscaled as UnscaledInteger};
use nervix_models::{DecimalDigits, DecimalType, DecimalWidth, i256};

use super::*;
use crate::decimal::DecimalOperand;

/// Whether a list leaf type is a `DECIMAL` of either storage width.
pub(super) fn is_decimal(data_type: &DataType) -> bool {
    DecimalType::of_arrow(data_type).is_some()
}

/// Elementwise `list_abs` over a decimal list. Every valid decimal fits symmetrically within its
/// declared precision, so `list_abs` never overflows a valid decimal value.
pub(super) fn absolute(shape: &Shape<'_>) -> error_stack::Result<TypedArray, RuntimeError> {
    let variable = !shape.is_fixed();
    if variable {
        Shape::require_vector_items(shape.item_count)?;
    }
    let data_type = shape.leaf.data_type().clone();
    let child: ArrayRef = match &data_type {
        DataType::Decimal128(_, _) => {
            let input = shape
                .leaf
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .verified("dispatch matched Decimal128");
            let values: Vec<i128> = input
                .values()
                .iter()
                .map(|&value| value.magnitude())
                .collect();
            let output =
                Decimal128Array::new(ScalarBuffer::from(values), None).with_data_type(data_type);
            StdArc::new(output)
        }
        DataType::Decimal256(_, _) => {
            let input = shape
                .leaf
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .verified("dispatch matched Decimal256");
            let values: Vec<i256> = input
                .values()
                .iter()
                .map(|&value| value.magnitude())
                .collect();
            let output =
                Decimal256Array::new(ScalarBuffer::from(values), None).with_data_type(data_type);
            StdArc::new(output)
        }
        actual => {
            return Err(Report::new(RuntimeError::CollectionNonNumericElement {
                operation: "list_abs",
                actual: actual.clone(),
            }));
        }
    };
    shape.wrap_with_leaf(child, shape.list.nulls().cloned(), variable)
}

/// Elementwise binary arithmetic (`list_add`, `list_sub`, `list_mul`, `list_div`) over two decimal
/// lists whose leaf decimal digits may differ.
pub(super) fn pair(
    operation: Arithmetic,
    left: &Shape<'_>,
    right: &Shape<'_>,
    errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    if left.list.len() != right.list.len() {
        return Err(Report::new(RuntimeError::CollectionLengthMismatch {
            operation: "list arithmetic",
            expected: left.list.len(),
            actual: right.list.len(),
        }));
    }
    if left.inner_widths != right.inner_widths {
        return Err(Report::new(RuntimeError::CollectionTypeMismatch {
            operation: "list arithmetic",
            expected: left.list.element_data_type().clone(),
            actual: right.list.element_data_type().clone(),
        }));
    }
    let variable = !left.is_fixed() || !right.is_fixed();
    if variable {
        Shape::require_vector_items(left.item_count)?;
    }
    let left_digits = decimal_digits(left.leaf.data_type())?;
    let right_digits = decimal_digits(right.leaf.data_type())?;
    let result_digits = result_digits(operation, left_digits, right_digits)?;
    let validity = Validity {
        base: NullBuffer::union(left.list.nulls(), right.list.nulls()),
        failed: None,
        rows: left.list.len(),
    };
    if left.is_fixed() && right.is_fixed() {
        let left_op = column_operand(&left.leaf)?;
        let right_op = column_operand(&right.leaf)?;
        return run_fixed(
            operation,
            left,
            left_op,
            right_op,
            result_digits,
            validity,
            variable,
            errors,
            span,
        );
    }
    run_segmented_pair(
        operation,
        left,
        right,
        left_digits,
        right_digits,
        result_digits,
        validity,
        variable,
        errors,
        span,
    )
}

/// Elementwise scalar arithmetic (`list_*_scalar`) over a decimal list and a decimal scalar or
/// column whose decimal digits may differ.
pub(super) fn scalar(
    operation: Arithmetic,
    left: &Shape<'_>,
    right: Operand<'_, dyn Array>,
    errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let variable = !left.is_fixed();
    if variable {
        Shape::require_vector_items(left.item_count)?;
    }
    let left_digits = decimal_digits(left.leaf.data_type())?;
    let right_digits = decimal_digits(right.array().data_type())?;
    let result_digits = result_digits(operation, left_digits, right_digits)?;
    let base = match right {
        Operand::Column(array) => {
            NullBuffer::union(left.list.nulls(), array.logical_nulls().as_ref())
        }
        Operand::Scalar(array) if array.is_null(0) => Some(NullBuffer::new_null(left.list.len())),
        Operand::Scalar(_) => left.list.nulls().cloned(),
    };
    let validity = Validity {
        base,
        failed: None,
        rows: left.list.len(),
    };
    if left.is_fixed()
        && let Operand::Scalar(scalar_array) = right
    {
        let left_op = column_operand(&left.leaf)?;
        let right_op = scalar_operand(scalar_array)?;
        return run_fixed(
            operation,
            left,
            left_op,
            right_op,
            result_digits,
            validity,
            variable,
            errors,
            span,
        );
    }
    run_segmented_scalar(
        operation,
        left,
        right,
        left_digits,
        right_digits,
        result_digits,
        validity,
        variable,
        errors,
        span,
    )
}

fn decimal_digits(data_type: &DataType) -> error_stack::Result<DecimalDigits, RuntimeError> {
    let Some(decimal) = DecimalType::of_arrow(data_type) else {
        return Err(Report::new(RuntimeError::CollectionNonNumericElement {
            operation: "list arithmetic",
            actual: data_type.clone(),
        }));
    };
    Ok(decimal.digits())
}

fn result_digits(
    operation: Arithmetic,
    left: DecimalDigits,
    right: DecimalDigits,
) -> error_stack::Result<DecimalDigits, RuntimeError> {
    operation.decimal_digits(left, right).map_err(|_| {
        Report::new(RuntimeError::InvalidBatch {
            message: "no DECIMAL holds the product of the two list operands".to_string(),
        })
    })
}

fn column_operand(array: &ArrayRef) -> error_stack::Result<DecimalOperand<'_>, RuntimeError> {
    match array.data_type() {
        DataType::Decimal128(_, _) => Ok(DecimalOperand::Narrow(Operand::Column(
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .verified("Decimal128 type has Decimal128Array backing"),
        ))),
        DataType::Decimal256(_, _) => Ok(DecimalOperand::Wide(Operand::Column(
            array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .verified("Decimal256 type has Decimal256Array backing"),
        ))),
        actual => Err(Report::new(RuntimeError::CollectionNonNumericElement {
            operation: "list arithmetic",
            actual: actual.clone(),
        })),
    }
}

fn scalar_operand(array: &dyn Array) -> error_stack::Result<DecimalOperand<'_>, RuntimeError> {
    match array.data_type() {
        DataType::Decimal128(_, _) => Ok(DecimalOperand::Narrow(Operand::Scalar(
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .verified("Decimal128 type has Decimal128Array backing"),
        ))),
        DataType::Decimal256(_, _) => Ok(DecimalOperand::Wide(Operand::Scalar(
            array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .verified("Decimal256 type has Decimal256Array backing"),
        ))),
        actual => Err(Report::new(RuntimeError::CollectionNonNumericElement {
            operation: "list arithmetic",
            actual: actual.clone(),
        })),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "fixed decimal list dispatch carries the checked operands, result digits, validity, \
              and row error collector without inventing a single-use parameter wrapper"
)]
fn run_fixed(
    operation: Arithmetic,
    shape: &Shape<'_>,
    left_op: DecimalOperand<'_>,
    right_op: DecimalOperand<'_>,
    result_digits: DecimalDigits,
    mut validity: Validity,
    variable: bool,
    errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let checked = operation
        .evaluate_decimals(left_op, right_op)
        .map_err(|_| {
            Report::new(RuntimeError::InvalidBatch {
                message: "no DECIMAL holds the product of the two list operands".to_string(),
            })
        })?;
    let mut failures = checked.failed.lanes().peekable();
    for row in 0..shape.list.len() {
        let range = shape.lanes(row);
        while failures.peek().is_some_and(|lane| *lane < range.start) {
            failures
                .next()
                .verified("peek identified a pending failed lane");
        }
        if validity.present(row)
            && let Some(&lane) = failures.peek()
            && lane < range.end
        {
            let reason = operation.decimal_failure(right_op.is_zero(lane));
            errors.push(row, SideError { reason, span });
            validity.fail(row);
        }
        while failures.peek().is_some_and(|lane| *lane < range.end) {
            failures
                .next()
                .verified("peek identified a pending failed lane");
        }
    }
    let data_type = DecimalType::from(result_digits).arrow_data_type();
    let child: ArrayRef = match checked.column {
        TypedArray::Decimal128(array) => StdArc::new(
            Decimal128Array::new(array.values().clone(), None).with_data_type(data_type),
        ),
        TypedArray::Decimal256(array) => StdArc::new(
            Decimal256Array::new(array.values().clone(), None).with_data_type(data_type),
        ),
        _ => None.verified("evaluate_decimals always yields a decimal column"),
    };
    shape.wrap_with_leaf(child, validity.finish(), variable)
}

/// Prepared decimal binary operation over unscaled `N` (`i128` or `i256`).
enum PreparedOp<N: UnscaledInteger> {
    Add(Addition<N>),
    Sub(Addition<N>),
    Mul(Multiplication<N>),
    Div(Division<N>),
}

impl<N: UnscaledInteger> PreparedOp<N> {
    fn new(
        operation: Arithmetic,
        left: DecimalDigits,
        right: DecimalDigits,
    ) -> error_stack::Result<Self, RuntimeError> {
        match operation {
            Arithmetic::Add => Ok(Self::Add(Addition::new(left, right))),
            Arithmetic::Sub => Ok(Self::Sub(Addition::new(left, right))),
            Arithmetic::Mul => {
                let Ok(mul) = Multiplication::new(left, right) else {
                    return Err(Report::new(RuntimeError::InvalidBatch {
                        message: "no DECIMAL holds the product of the two list operands"
                            .to_string(),
                    }));
                };
                Ok(Self::Mul(mul))
            }
            Arithmetic::Div => Ok(Self::Div(Division::new(left, right))),
            Arithmetic::Rem => Err(Report::new(RuntimeError::InvalidBatch {
                message: "list arithmetic has no remainder operation".to_string(),
            })),
        }
    }

    #[inline]
    fn apply(&self, left: N, right: N) -> Option<N> {
        match self {
            Self::Add(op) => op.sum(left, right),
            Self::Sub(op) => op.difference(left, right),
            Self::Mul(op) => op.product(left, right),
            Self::Div(op) => op.quotient(left, right),
        }
    }
}

/// Read-only view over a decimal leaf column in either storage width.
enum LeafView<'a> {
    Narrow(&'a [i128]),
    Wide(&'a [i256]),
}

impl<'a> LeafView<'a> {
    fn of(array: &'a dyn Array) -> error_stack::Result<Self, RuntimeError> {
        match array.data_type() {
            DataType::Decimal128(_, _) => Ok(Self::Narrow(
                array
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .verified("Decimal128 backing")
                    .values(),
            )),
            DataType::Decimal256(_, _) => Ok(Self::Wide(
                array
                    .as_any()
                    .downcast_ref::<Decimal256Array>()
                    .verified("Decimal256 backing")
                    .values(),
            )),
            actual => Err(Report::new(RuntimeError::CollectionNonNumericElement {
                operation: "list arithmetic",
                actual: actual.clone(),
            })),
        }
    }

    #[inline]
    fn wide(&self, index: usize) -> i256 {
        match self {
            Self::Narrow(values) => i256::from_i128(values[index]),
            Self::Wide(values) => values[index],
        }
    }

    #[inline]
    fn is_zero(&self, index: usize) -> bool {
        match self {
            Self::Narrow(values) => values[index] == 0,
            Self::Wide(values) => values[index] == i256::ZERO,
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "segmented decimal list pair shares shapes, digits, validity, and error collector"
)]
fn run_segmented_pair(
    operation: Arithmetic,
    left: &Shape<'_>,
    right: &Shape<'_>,
    left_digits: DecimalDigits,
    right_digits: DecimalDigits,
    result_digits: DecimalDigits,
    validity: Validity,
    variable: bool,
    errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let left_view = LeafView::of(left.leaf.as_ref())?;
    let right_view = LeafView::of(right.leaf.as_ref())?;
    if let (LeafView::Narrow(lv), LeafView::Narrow(rv)) = (&left_view, &right_view)
        && result_digits.width() == DecimalWidth::Bits128
    {
        let op = PreparedOp::<i128>::new(operation, left_digits, right_digits)?;
        return finish_segmented_pair::<Decimal128Type>(
            operation,
            left,
            right,
            result_digits,
            validity,
            variable,
            errors,
            span,
            |li, ri| op.apply(lv[li], rv[ri]),
            |ri| rv[ri] == 0,
        );
    }
    let op = PreparedOp::<i256>::new(operation, left_digits, right_digits)?;
    match result_digits.width() {
        DecimalWidth::Bits256 => finish_segmented_pair::<Decimal256Type>(
            operation,
            left,
            right,
            result_digits,
            validity,
            variable,
            errors,
            span,
            |li, ri| op.apply(left_view.wide(li), right_view.wide(ri)),
            |ri| right_view.is_zero(ri),
        ),
        DecimalWidth::Bits128 => finish_segmented_pair::<Decimal128Type>(
            operation,
            left,
            right,
            result_digits,
            validity,
            variable,
            errors,
            span,
            |li, ri| {
                op.apply(left_view.wide(li), right_view.wide(ri))
                    .and_then(i256::to_i128)
            },
            |ri| right_view.is_zero(ri),
        ),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "typed segmented pair loop keeps the lane closure monomorphized"
)]
fn finish_segmented_pair<R: ArrowDecimal>(
    operation: Arithmetic,
    left: &Shape<'_>,
    right: &Shape<'_>,
    result_digits: DecimalDigits,
    mut validity: Validity,
    variable: bool,
    errors: &mut RowErrors,
    span: Span,
    apply: impl Fn(usize, usize) -> Option<R::Native>,
    right_is_zero: impl Fn(usize) -> bool,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let mut values = vec![R::Native::default(); left.leaf.len()];
    for row in 0..left.list.len() {
        if !validity.present(row) {
            continue;
        }
        let left_count = left.list.value_range(row).len();
        let right_count = right.list.value_range(row).len();
        if left_count != right_count {
            validity.fail(row);
            errors.push(
                row,
                SideError {
                    reason: SideErrorReason::VectorLengthMismatch {
                        left: left_count,
                        right: right_count,
                    },
                    span,
                },
            );
            continue;
        }
        let range = left.lanes(row);
        let left_start = range.start;
        let right_start = right.lanes(row).start;
        for lane in range {
            let offset = lane
                .checked_sub(left_start)
                .verified("the lane lies in this row");
            let right_lane = right_start
                .checked_add(offset)
                .assured("matching list lengths keep the right lane in bounds");
            if let Some(value) = apply(lane, right_lane) {
                values[lane] = value;
            } else {
                validity.fail(row);
                errors.push(
                    row,
                    SideError {
                        reason: operation.decimal_failure(right_is_zero(right_lane)),
                        span,
                    },
                );
                break;
            }
        }
    }
    let data_type = DecimalType::from(result_digits).arrow_data_type();
    let child: ArrayRef = StdArc::new(
        PrimitiveArray::<R>::new(ScalarBuffer::from(values), None).with_data_type(data_type),
    );
    left.wrap_with_leaf(child, validity.finish(), variable)
}

#[expect(
    clippy::too_many_arguments,
    reason = "segmented decimal list scalar shares shape, operand, digits, validity, and error \
              collector"
)]
fn run_segmented_scalar(
    operation: Arithmetic,
    left: &Shape<'_>,
    right: Operand<'_, dyn Array>,
    left_digits: DecimalDigits,
    right_digits: DecimalDigits,
    result_digits: DecimalDigits,
    validity: Validity,
    variable: bool,
    errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let left_view = LeafView::of(left.leaf.as_ref())?;
    let right_view = LeafView::of(right.array())?;
    let right_index = |row: usize| match right {
        Operand::Column(_) => row,
        Operand::Scalar(_) => 0,
    };
    if let (LeafView::Narrow(lv), LeafView::Narrow(rv)) = (&left_view, &right_view)
        && result_digits.width() == DecimalWidth::Bits128
    {
        let op = PreparedOp::<i128>::new(operation, left_digits, right_digits)?;
        return finish_segmented_scalar::<Decimal128Type>(
            operation,
            left,
            result_digits,
            validity,
            variable,
            errors,
            span,
            |lane, row| op.apply(lv[lane], rv[right_index(row)]),
            |row| rv[right_index(row)] == 0,
        );
    }
    let op = PreparedOp::<i256>::new(operation, left_digits, right_digits)?;
    match result_digits.width() {
        DecimalWidth::Bits256 => finish_segmented_scalar::<Decimal256Type>(
            operation,
            left,
            result_digits,
            validity,
            variable,
            errors,
            span,
            |lane, row| op.apply(left_view.wide(lane), right_view.wide(right_index(row))),
            |row| right_view.is_zero(right_index(row)),
        ),
        DecimalWidth::Bits128 => finish_segmented_scalar::<Decimal128Type>(
            operation,
            left,
            result_digits,
            validity,
            variable,
            errors,
            span,
            |lane, row| {
                op.apply(left_view.wide(lane), right_view.wide(right_index(row)))
                    .and_then(i256::to_i128)
            },
            |row| right_view.is_zero(right_index(row)),
        ),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "typed segmented scalar loop keeps the lane closure monomorphized"
)]
fn finish_segmented_scalar<R: ArrowDecimal>(
    operation: Arithmetic,
    left: &Shape<'_>,
    result_digits: DecimalDigits,
    mut validity: Validity,
    variable: bool,
    errors: &mut RowErrors,
    span: Span,
    apply: impl Fn(usize, usize) -> Option<R::Native>,
    right_is_zero: impl Fn(usize) -> bool,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let mut values = vec![R::Native::default(); left.leaf.len()];
    for row in 0..left.list.len() {
        if !validity.present(row) {
            continue;
        }
        let range = left.lanes(row);
        for lane in range {
            if let Some(value) = apply(lane, row) {
                values[lane] = value;
            } else {
                validity.fail(row);
                errors.push(
                    row,
                    SideError {
                        reason: operation.decimal_failure(right_is_zero(row)),
                        span,
                    },
                );
                break;
            }
        }
    }
    let data_type = DecimalType::from(result_digits).arrow_data_type();
    let child: ArrayRef = StdArc::new(
        PrimitiveArray::<R>::new(ScalarBuffer::from(values), None).with_data_type(data_type),
    );
    left.wrap_with_leaf(child, validity.finish(), variable)
}
