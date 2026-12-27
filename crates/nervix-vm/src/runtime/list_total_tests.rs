//! Tests of the totals over one list, `sum` and `mean`, in every result type a call can choose.
//!
//! Layer: test harness.
//!
//! - **Owns.** The sums of every pair of integer element and result types against an exact
//!   reference, the floating-point sums across `F32` and `F64` against the exact sum of values
//!   whose totals a float holds exactly, and the `F32` mean against the `F64` mean.
//! - **Depends on.** The runtime's list kernels and Arrow list arrays.
//! - **Must not know.** Graphs, routes, compilation, or how a row's error reaches an error policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{
    ArrayRef, ListArray,
    types::{
        Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
        UInt32Type, UInt64Type,
    },
};

use super::*;
use crate::ErrorCode;

const SPAN: Span = Span { start: 0, end: 1 };

const INTEGERS: [DataType; 8] = [
    DataType::UInt8,
    DataType::Int8,
    DataType::UInt16,
    DataType::Int16,
    DataType::UInt32,
    DataType::Int32,
    DataType::UInt64,
    DataType::Int64,
];

/// The least and greatest value of an integer type, widened.
fn integer_range(data_type: &DataType) -> (i128, i128) {
    match data_type {
        DataType::UInt8 => (0, i128::from(u8::MAX)),
        DataType::Int8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        DataType::UInt16 => (0, i128::from(u16::MAX)),
        DataType::Int16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        DataType::UInt32 => (0, i128::from(u32::MAX)),
        DataType::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        DataType::UInt64 => (0, i128::from(u64::MAX)),
        DataType::Int64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
        other => panic!("{other:?} is not an integer type"),
    }
}

/// Lists of one integer element type, each row's values clamped into that type's range.
fn integer_lists(element: &DataType, rows: &[Option<Vec<i128>>]) -> ArrayRef {
    macro_rules! lists {
        ($Type:ty, $Native:ty) => {{
            let mut cells = Vec::with_capacity(rows.len());
            for row in rows {
                let Some(values) = row else {
                    cells.push(None);
                    continue;
                };
                let mut elements = Vec::with_capacity(values.len());
                for value in values {
                    elements.push(Some(
                        <$Native>::try_from(*value).assured("values are clamped into the type"),
                    ));
                }
                cells.push(Some(elements));
            }
            let lists: ArrayRef = StdArc::new(ListArray::from_iter_primitive::<$Type, _, _>(cells));
            lists
        }};
    }
    match element {
        DataType::UInt8 => lists!(UInt8Type, u8),
        DataType::Int8 => lists!(Int8Type, i8),
        DataType::UInt16 => lists!(UInt16Type, u16),
        DataType::Int16 => lists!(Int16Type, i16),
        DataType::UInt32 => lists!(UInt32Type, u32),
        DataType::Int32 => lists!(Int32Type, i32),
        DataType::UInt64 => lists!(UInt64Type, u64),
        DataType::Int64 => lists!(Int64Type, i64),
        other => panic!("{other:?} is not an integer type"),
    }
}

/// Each row of an integer result, widened.
fn integer_cells(output: &TypedArray) -> Vec<Option<i128>> {
    macro_rules! cells {
        ($array:expr) => {{
            let mut cells = Vec::with_capacity($array.len());
            for cell in $array.iter() {
                cells.push(cell.map(i128::from));
            }
            cells
        }};
    }
    match output {
        TypedArray::UInt8(array) => cells!(array),
        TypedArray::Int8(array) => cells!(array),
        TypedArray::UInt16(array) => cells!(array),
        TypedArray::Int16(array) => cells!(array),
        TypedArray::UInt32(array) => cells!(array),
        TypedArray::Int32(array) => cells!(array),
        TypedArray::UInt64(array) => cells!(array),
        TypedArray::Int64(array) => cells!(array),
        other => panic!("an integer sum yields an integer column, found {other:?}"),
    }
}

/// One generated integer row: a null list, or values near zero and near each end of the range.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedIntegerRow {
    null: bool,
    values: Vec<(bool, i16)>,
}

impl GeneratedIntegerRow {
    /// The row in `element`: each value is small, or a small distance from one end of the range.
    fn values(&self, element: &DataType) -> Option<Vec<i128>> {
        if self.null {
            return None;
        }
        let (least, greatest) = integer_range(element);
        let mut values = Vec::with_capacity(self.values.len());
        for (near_an_end, offset) in &self.values {
            let offset = i128::from(*offset);
            let value = match (near_an_end, offset < 0) {
                (false, _) => offset,
                (true, true) => least - offset,
                (true, false) => greatest - offset,
            };
            values.push(value.clamp(least, greatest));
        }
        Some(values)
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedIntegerTotals {
    element: u8,
    rows: Vec<GeneratedIntegerRow>,
}

#[test]
fn bolero_integer_list_sums_are_exact_and_checked_against_every_integer_result_type() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(2048)
        .with_type::<GeneratedIntegerTotals>()
        .for_each(|generated| {
            let element = &INTEGERS[usize::from(generated.element) % INTEGERS.len()];
            let mut rows = Vec::with_capacity(generated.rows.len());
            for row in &generated.rows {
                rows.push(row.values(element));
            }
            let lists = integer_lists(element, &rows);
            for result in &INTEGERS {
                let input = TypedArray::Generic(lists.clone());
                let mut errors = RowErrors::new(rows.len());
                let output = execute_list_sum(&input, result, &mut errors, SPAN)
                    .verified("every integer element type sums into every integer type");
                assert_eq!(output.data_type(), *result);
                let (least, greatest) = integer_range(result);
                for (row, (values, actual)) in rows.iter().zip(integer_cells(&output)).enumerate() {
                    let exact = match values {
                        Some(values) if !values.is_empty() => Some(values.iter().sum::<i128>()),
                        _ => None,
                    };
                    match exact {
                        Some(total) if (least..=greatest).contains(&total) => {
                            assert_eq!(
                                actual,
                                Some(total),
                                "{element:?} into {result:?} row {row}"
                            );
                            assert!(errors.row(row).is_empty());
                        }
                        Some(_) => {
                            assert_eq!(actual, None, "{element:?} into {result:?} row {row}");
                            assert_eq!(errors.row(row)[0].code(), ErrorCode::Overflow);
                        }
                        None => {
                            assert_eq!(actual, None);
                            assert!(errors.row(row).is_empty());
                        }
                    }
                }
            }
        });
}

/// One generated floating-point row: a null list, or integers scaled by one power of two, so every
/// sum of a row is an exact integer multiple of that power, held exactly by an `F64`.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedFloatRow {
    null: bool,
    values: Vec<i16>,
    scale: Scale,
}

/// The power of two a row's integers are scaled by: one an `F32` holds, one past an `F32`'s
/// precision, and one past an `F32`'s range.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum Scale {
    Quarter,
    Wide,
    Huge,
}

impl Scale {
    fn exponent(self) -> i32 {
        match self {
            Self::Quarter => -2,
            Self::Wide => 30,
            Self::Huge => 200,
        }
    }
}

impl GeneratedFloatRow {
    /// The row as `F64` values, or `None` for a null list. Every value and partial sum is exact:
    /// at most 2048 values of at most 2^15 units stay within an `F64`'s 53-bit precision.
    fn values(&self) -> Option<Vec<f64>> {
        if self.null {
            return None;
        }
        let unit = 2.0_f64.powi(self.scale.exponent());
        let mut values = Vec::with_capacity(self.values.len());
        for value in &self.values {
            values.push(f64::from(*value) * unit);
        }
        Some(values)
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedFloatTotals {
    rows: Vec<GeneratedFloatRow>,
}

/// Lists of `F64`, or of `F32` when every value is one an `F32` holds exactly.
fn float_lists(element: &DataType, rows: &[Option<Vec<f64>>]) -> ArrayRef {
    match element {
        DataType::Float64 => {
            let mut cells = Vec::with_capacity(rows.len());
            for row in rows {
                cells.push(
                    row.as_ref()
                        .map(|values| values.iter().copied().map(Some).collect::<Vec<_>>()),
                );
            }
            StdArc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(cells))
        }
        DataType::Float32 => {
            let mut cells = Vec::with_capacity(rows.len());
            for row in rows {
                let Some(values) = row else {
                    cells.push(None);
                    continue;
                };
                let mut elements = Vec::with_capacity(values.len());
                for value in values {
                    let narrowed: f32 = (*value).approx_into();
                    elements.push(Some(narrowed));
                }
                cells.push(Some(elements));
            }
            StdArc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(cells))
        }
        other => panic!("{other:?} is not a floating-point type"),
    }
}

/// Each row of a floating-point result, widened.
fn float_cells(output: &TypedArray) -> Vec<Option<f64>> {
    match output {
        TypedArray::Float64(array) => array.iter().collect(),
        TypedArray::Float32(array) => {
            let mut cells = Vec::with_capacity(array.len());
            for cell in array.iter() {
                cells.push(cell.map(f64::from));
            }
            cells
        }
        other => panic!("a floating-point total yields a float column, found {other:?}"),
    }
}

#[test]
fn bolero_float_list_sums_are_the_closest_value_of_their_result_type() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(2048)
        .with_type::<GeneratedFloatTotals>()
        .for_each(|generated| {
            let mut rows = Vec::with_capacity(generated.rows.len());
            for row in &generated.rows {
                rows.push(row.values());
            }
            for element in [DataType::Float32, DataType::Float64] {
                let lists = float_lists(&element, &rows);
                for result in [DataType::Float32, DataType::Float64] {
                    // An `F32` sum in `F32` adds in `F32` as it always has, so its partial sums
                    // round; every other pair adds exactly in `F64` here and rounds once.
                    if element == DataType::Float32 && result == DataType::Float32 {
                        continue;
                    }
                    let input = TypedArray::Generic(lists.clone());
                    let mut errors = RowErrors::new(rows.len());
                    let output = execute_list_sum(&input, &result, &mut errors, SPAN)
                        .verified("every floating-point element type sums into F32 and F64");
                    assert_eq!(output.data_type(), result);
                    for (row, (values, actual)) in rows.iter().zip(float_cells(&output)).enumerate()
                    {
                        let Some(values) = values.as_ref().filter(|values| !values.is_empty())
                        else {
                            assert_eq!(actual, None);
                            assert!(errors.row(row).is_empty());
                            continue;
                        };
                        let mut elements = Vec::with_capacity(values.len());
                        for value in values {
                            let element_value = if element == DataType::Float32 {
                                let narrowed: f32 = (*value).approx_into();
                                f64::from(narrowed)
                            } else {
                                *value
                            };
                            elements.push(element_value);
                        }
                        let exact: f64 = elements.iter().sum();
                        let expected = if result == DataType::Float32 {
                            let narrowed: f32 = exact.approx_into();
                            narrowed.is_finite().then(|| f64::from(narrowed))
                        } else {
                            exact.is_finite().then_some(exact)
                        };
                        match expected {
                            Some(expected) => {
                                assert_eq!(
                                    actual.map(f64::to_bits),
                                    Some(expected.to_bits()),
                                    "{element:?} into {result:?} row {row}"
                                );
                                assert!(errors.row(row).is_empty());
                            }
                            None => {
                                assert_eq!(actual, None, "{element:?} into {result:?} row {row}");
                                assert_eq!(errors.row(row)[0].code(), ErrorCode::InvalidArgument);
                            }
                        }
                    }
                }
            }
        });
}

#[test]
fn bolero_an_f32_mean_is_the_f64_mean_rounded_to_the_closest_f32() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(2048)
        .with_type::<GeneratedFloatTotals>()
        .for_each(|generated| {
            let mut rows = Vec::with_capacity(generated.rows.len());
            for row in &generated.rows {
                rows.push(row.values());
            }
            let lists = float_lists(&DataType::Float64, &rows);
            let input = TypedArray::Generic(lists);
            let mut wide_errors = RowErrors::new(rows.len());
            let wide = execute_list_mean(&input, &DataType::Float64, &mut wide_errors, SPAN)
                .verified("an F64 list has an F64 mean");
            let mut narrow_errors = RowErrors::new(rows.len());
            let narrow = execute_list_mean(&input, &DataType::Float32, &mut narrow_errors, SPAN)
                .verified("an F64 list has an F32 mean");
            assert_eq!(narrow.data_type(), DataType::Float32);
            for (row, (wide_mean, narrow_mean)) in float_cells(&wide)
                .into_iter()
                .zip(float_cells(&narrow))
                .enumerate()
            {
                let Some(wide_mean) = wide_mean else {
                    assert_eq!(narrow_mean, None);
                    assert_eq!(
                        narrow_errors.row(row).is_empty(),
                        wide_errors.row(row).is_empty()
                    );
                    continue;
                };
                let expected: f32 = wide_mean.approx_into();
                if expected.is_finite() {
                    assert_eq!(narrow_mean, Some(f64::from(expected)), "row {row}");
                    assert!(narrow_errors.row(row).is_empty());
                } else {
                    assert_eq!(narrow_mean, None, "row {row}");
                    assert_eq!(narrow_errors.row(row)[0].code(), ErrorCode::InvalidArgument);
                }
            }
        });
}

#[test]
fn an_integer_list_sum_fails_only_when_its_total_does_not_fit_the_chosen_type() {
    let rows = vec![
        Some(vec![100, 100, -100]),
        Some(vec![200, 100]),
        Some(Vec::new()),
        None,
    ];
    let lists = integer_lists(&DataType::Int16, &rows);
    let input = TypedArray::Generic(lists);
    let mut errors = RowErrors::new(rows.len());
    let narrow = execute_list_sum(&input, &DataType::Int8, &mut errors, SPAN)
        .verified("an I16 list sums into I8");
    assert_eq!(integer_cells(&narrow), [Some(100), None, None, None]);
    assert!(
        errors.row(0).is_empty(),
        "a partial sum outside I8 does not fail the row"
    );
    assert_eq!(errors.row(1)[0].code(), ErrorCode::Overflow);
    let mut errors = RowErrors::new(rows.len());
    let wide = execute_list_sum(&input, &DataType::UInt64, &mut errors, SPAN)
        .verified("an I16 list sums into U64");
    assert_eq!(integer_cells(&wide), [Some(100), Some(300), None, None]);
}

#[test]
fn a_total_refuses_a_result_type_its_elements_cannot_return() {
    let lists = integer_lists(&DataType::UInt8, &[Some(vec![1, 2])]);
    let input = TypedArray::Generic(lists);
    let mut errors = RowErrors::new(1);
    let refusal = execute_list_sum(&input, &DataType::Float64, &mut errors, SPAN)
        .expect_err("compilation refuses an integer sum into F64");
    assert!(matches!(
        refusal.current_context(),
        RuntimeError::CollectionResultType { .. }
    ));
}

fn decimal_list_power_of_ten(exponent: u8) -> bigdecimal::num_bigint::BigInt {
    bigdecimal::num_bigint::BigInt::from(10_u8).pow(u32::from(exponent))
}

fn decimal_list_fits(value: &bigdecimal::num_bigint::BigInt, precision: u8) -> bool {
    use bigdecimal::num_traits::Signed as _;
    value.abs() < decimal_list_power_of_ten(precision)
}

fn build_decimal_lists(
    ty: DecimalType,
    rows: &[Option<Vec<Option<bigdecimal::num_bigint::BigInt>>>],
) -> ArrayRef {
    use arrow_array::{Decimal128Array, Decimal256Array};
    use nervix_models::{DecimalWidth, i256};

    let mut lengths = Vec::with_capacity(rows.len());
    let mut nulls = Vec::with_capacity(rows.len());
    let mut flat = Vec::new();
    for row in rows {
        match row {
            Some(values) => {
                nulls.push(true);
                lengths.push(values.len());
                flat.extend(values.iter().cloned());
            }
            None => {
                nulls.push(false);
                lengths.push(0);
            }
        }
    }
    let data_type = ty.arrow_data_type();
    let child: ArrayRef = match ty.width() {
        DecimalWidth::Bits128 => {
            let cells = flat
                .iter()
                .map(|v| {
                    v.as_ref()
                        .map(|big| i128::try_from(big).assured("128-bit decimal fits i128"))
                })
                .collect::<Vec<_>>();
            StdArc::new(Decimal128Array::from(cells).with_data_type(data_type.clone()))
        }
        DecimalWidth::Bits256 => {
            let cells = flat
                .iter()
                .map(|v| {
                    v.as_ref().map(|big| {
                        let signed = big.to_signed_bytes_le();
                        let fill = if big.sign() == bigdecimal::num_bigint::Sign::Minus {
                            0xFF_u8
                        } else {
                            0x00_u8
                        };
                        let mut bytes = [fill; 32];
                        bytes[..signed.len()].copy_from_slice(&signed);
                        i256::from_le_bytes(bytes)
                    })
                })
                .collect::<Vec<_>>();
            StdArc::new(Decimal256Array::from(cells).with_data_type(data_type.clone()))
        }
    };
    let field = StdArc::new(Field::new("item", data_type, true));
    StdArc::new(ListArray::new(
        field,
        OffsetBuffer::from_lengths(lengths),
        child,
        Some(NullBuffer::from(nulls)),
    ))
}

fn decimal_column_bigints(output: &TypedArray) -> Vec<Option<bigdecimal::num_bigint::BigInt>> {
    use bigdecimal::num_bigint::BigInt;

    match output {
        TypedArray::Decimal128(array) => (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| BigInt::from(array.value(row))))
            .collect(),
        TypedArray::Decimal256(array) => (0..array.len())
            .map(|row| {
                (!array.is_null(row))
                    .then(|| BigInt::from_signed_bytes_le(&array.value(row).to_le_bytes()))
            })
            .collect(),
        other => panic!("expected decimal column, found {other:?}"),
    }
}

type GeneratedDecimalRow = Option<Vec<Option<(u8, i16)>>>;

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedDecimalListCase {
    wide: bool,
    precision_seed: u8,
    scale_seed: u8,
    sum_scale_extra: u8,
    sum_precision_seed: u8,
    avg_precision_seed: u8,
    avg_scale_seed: u8,
    rows: Vec<GeneratedDecimalRow>,
}

#[test]
fn bolero_decimal_list_totals_and_dot_match_a_big_integer_reference() {
    use bigdecimal::{num_bigint::BigInt, num_traits::Signed as _};

    bolero::check!()
        .with_iterations(256)
        .with_max_len(2048)
        .with_type::<GeneratedDecimalListCase>()
        .for_each(|case| {
            let precision = if case.wide {
                39 + (case.precision_seed % 38)
            } else {
                1 + (case.precision_seed % 38)
            };
            let scale = case.scale_seed % (precision + 1);
            let source = DecimalType::new(u64::from(precision), u64::from(scale))
                .assured("valid source decimal");
            let max_sum_extra = 76 - scale;
            let sum_scale = scale + (case.sum_scale_extra % (max_sum_extra + 1));
            let min_sum_prec = sum_scale.max(1);
            let sum_precision = min_sum_prec + (case.sum_precision_seed % (77 - min_sum_prec));
            let sum_target = DecimalType::new(u64::from(sum_precision), u64::from(sum_scale))
                .assured("valid sum decimal");
            let avg_precision = 1 + (case.avg_precision_seed % 76);
            let avg_scale = case.avg_scale_seed % (avg_precision + 1);
            let avg_target = DecimalType::new(u64::from(avg_precision), u64::from(avg_scale))
                .assured("valid avg decimal");

            let limit = decimal_list_power_of_ten(precision) - BigInt::from(1_u8);
            let rows: Vec<Option<Vec<Option<BigInt>>>> = case
                .rows
                .iter()
                .take(16)
                .map(|row| {
                    row.as_ref().map(|items| {
                        items
                            .iter()
                            .take(16)
                            .map(|item| {
                                item.map(|(mode, offset)| {
                                    let offset = BigInt::from(offset);
                                    let value = match mode % 3 {
                                        0 => offset,
                                        1 => -limit.clone() + offset.abs(),
                                        _ => limit.clone() - offset.abs(),
                                    };
                                    value.clamp(-limit.clone(), limit.clone())
                                })
                            })
                            .collect()
                    })
                })
                .collect();
            let lists = TypedArray::Generic(build_decimal_lists(source, &rows));

            let mut sum_errors = RowErrors::new(rows.len());
            let sums =
                execute_list_sum(&lists, &sum_target.arrow_data_type(), &mut sum_errors, SPAN)
                    .verified("decimal list sum runs");
            let actual_sums = decimal_column_bigints(&sums);

            let mut avg_errors = RowErrors::new(rows.len());
            let avgs =
                execute_list_mean(&lists, &avg_target.arrow_data_type(), &mut avg_errors, SPAN)
                    .verified("decimal list mean runs");
            let actual_avgs = decimal_column_bigints(&avgs);

            for (row_idx, row) in rows.iter().enumerate() {
                let Some(items) = row else {
                    assert_eq!(actual_sums[row_idx], None);
                    assert!(sum_errors.row(row_idx).is_empty());
                    assert_eq!(actual_avgs[row_idx], None);
                    assert!(avg_errors.row(row_idx).is_empty());
                    continue;
                };
                let mut total = BigInt::from(0_u8);
                let mut count = 0_u64;
                for value in items.iter().flatten() {
                    total += value;
                    count += 1;
                }
                if count == 0 {
                    assert_eq!(actual_sums[row_idx], None);
                    assert!(sum_errors.row(row_idx).is_empty());
                    assert_eq!(actual_avgs[row_idx], None);
                    assert!(avg_errors.row(row_idx).is_empty());
                    continue;
                }
                let scaled_sum = &total * decimal_list_power_of_ten(sum_scale - scale);
                if decimal_list_fits(&scaled_sum, sum_precision) {
                    assert_eq!(actual_sums[row_idx].as_ref(), Some(&scaled_sum));
                    assert!(sum_errors.row(row_idx).is_empty());
                } else {
                    assert_eq!(actual_sums[row_idx], None);
                    assert_eq!(sum_errors.row(row_idx)[0].code(), ErrorCode::Overflow);
                }
                let quotient = if avg_scale >= scale {
                    (&total * decimal_list_power_of_ten(avg_scale - scale)) / BigInt::from(count)
                } else {
                    &total / (BigInt::from(count) * decimal_list_power_of_ten(scale - avg_scale))
                };
                if decimal_list_fits(&quotient, avg_precision) {
                    assert_eq!(actual_avgs[row_idx].as_ref(), Some(&quotient));
                    assert!(avg_errors.row(row_idx).is_empty());
                } else {
                    assert_eq!(actual_avgs[row_idx], None);
                    assert_eq!(avg_errors.row(row_idx)[0].code(), ErrorCode::Overflow);
                }
            }

            // Also check dot(list, list) when the product scale fits the decimal limit.
            if let Ok(product_digits) =
                nervix_models::DecimalDigits::of_product(source.digits(), source.digits())
            {
                let mut dot_errors = RowErrors::new(rows.len());
                let dots = execute_list_dot(&lists, &lists, &mut dot_errors, SPAN)
                    .verified("decimal list dot runs");
                let actual_dots = decimal_column_bigints(&dots);
                for (row_idx, row) in rows.iter().enumerate() {
                    let Some(items) = row else {
                        assert_eq!(actual_dots[row_idx], None);
                        assert!(dot_errors.row(row_idx).is_empty());
                        continue;
                    };
                    if items.iter().any(Option::is_none) {
                        assert_eq!(actual_dots[row_idx], None);
                        assert!(dot_errors.row(row_idx).is_empty());
                        continue;
                    }
                    let mut total = BigInt::from(0_u8);
                    for value in items.iter().flatten() {
                        total += value * value;
                    }
                    if decimal_list_fits(&total, product_digits.precision()) {
                        assert_eq!(actual_dots[row_idx].as_ref(), Some(&total));
                        assert!(dot_errors.row(row_idx).is_empty());
                    } else {
                        assert_eq!(actual_dots[row_idx], None);
                        assert_eq!(dot_errors.row(row_idx)[0].code(), ErrorCode::Overflow);
                    }
                }
            }
        });
}
