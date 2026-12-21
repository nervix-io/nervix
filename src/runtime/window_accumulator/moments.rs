//! Mergeable centered moments for the averaging and dispersion statistics of a window.
//!
//! Layer: data plane.
//!
//! - **Owns.** The count, means and centered second moments of one or two arguments, how two row
//!   sets' moments combine, and the `AVG`, variance, standard deviation, covariance and correlation
//!   results derived from them.
//! - **Depends on.** The argument columns of admitted rows, the mergeable-aggregate contract, and
//!   the estimators the run statistics divide by.
//! - **Must not know.** Which rows a window retains, how retraction recomputes them, or when a
//!   window emits.
//!
//! Every moment is kept centered on its own mean. Combining two row sets adds their centered
//! moments and one non-negative correction for the distance between their means, so a variance is
//! never the small difference of two large sums of squares.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::Range;

use arrow_array::{Float32Array, Float64Array};
use nervix_simd_kernels::Estimator;

use super::{two_stacks::MergeableAggregate, *};

/// The moments of the present values of one numeric argument, each converted to the nearest F64.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::runtime) struct Moments {
    count: u64,
    mean: f64,
    /// `Σ (x − mean)²` over the contributing values.
    squares: f64,
}

/// The moments of two numeric arguments over the rows where both are present.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::runtime) struct CoMoments {
    count: u64,
    first_mean: f64,
    second_mean: f64,
    /// `Σ (first − first_mean)²` over the contributing rows.
    first_squares: f64,
    /// `Σ (second − second_mean)²` over the contributing rows.
    second_squares: f64,
    /// `Σ (first − first_mean)(second − second_mean)` over the contributing rows.
    cross_products: f64,
}

/// How two contributing row sets combine: their total count and the weight `na·nb/n` that scales
/// the correction for the distance between their means.
struct Combined {
    count: u64,
    older_count: f64,
    newer_count: f64,
    total: f64,
}

impl Combined {
    fn of(older: u64, newer: u64) -> Self {
        let count = older
            .checked_add(newer)
            .assured("a window cannot retain 2^64 rows in memory");
        let older_count: f64 = older.approx_into();
        let newer_count: f64 = newer.approx_into();
        let total: f64 = count.approx_into();
        Self {
            count,
            older_count,
            newer_count,
            total,
        }
    }

    /// The mean of the combined set, moved from the older mean toward the newer one.
    fn mean(&self, older_mean: f64, newer_mean: f64) -> f64 {
        older_mean + (newer_mean - older_mean) * self.newer_count / self.total
    }

    /// The correction a centered second moment gains when two sets whose means differ by
    /// `first_delta` and `second_delta` combine.
    fn correction(&self, first_delta: f64, second_delta: f64) -> f64 {
        first_delta * second_delta * self.older_count * self.newer_count / self.total
    }
}

impl MergeableAggregate for Moments {
    const EMPTY: Self = Self {
        count: 0,
        mean: 0.0,
        squares: 0.0,
    };

    fn merge(older: Self, newer: Self) -> Self {
        if newer.count == 0 {
            return older;
        }
        if older.count == 0 {
            return newer;
        }
        let combined = Combined::of(older.count, newer.count);
        let delta = newer.mean - older.mean;
        Self {
            count: combined.count,
            mean: combined.mean(older.mean, newer.mean),
            squares: older.squares + newer.squares + combined.correction(delta, delta),
        }
    }
}

impl MergeableAggregate for CoMoments {
    const EMPTY: Self = Self {
        count: 0,
        first_mean: 0.0,
        second_mean: 0.0,
        first_squares: 0.0,
        second_squares: 0.0,
        cross_products: 0.0,
    };

    fn merge(older: Self, newer: Self) -> Self {
        if newer.count == 0 {
            return older;
        }
        if older.count == 0 {
            return newer;
        }
        let combined = Combined::of(older.count, newer.count);
        let first_delta = newer.first_mean - older.first_mean;
        let second_delta = newer.second_mean - older.second_mean;
        Self {
            count: combined.count,
            first_mean: combined.mean(older.first_mean, newer.first_mean),
            second_mean: combined.mean(older.second_mean, newer.second_mean),
            first_squares: older.first_squares
                + newer.first_squares
                + combined.correction(first_delta, first_delta),
            second_squares: older.second_squares
                + newer.second_squares
                + combined.correction(second_delta, second_delta),
            cross_products: older.cross_products
                + newer.cross_products
                + combined.correction(first_delta, second_delta),
        }
    }
}

/// A statistic as a one-row array of `output_type`: null when undefined, an error when not
/// finite. `AVG` yields the `F32` or `F64` its call chose, the closest value of that type, and
/// every other statistic an `F64`.
fn float_statistic(
    function: WindowAggregateFunction,
    statistic: Option<f64>,
    output_type: &ArrowDataType,
) -> error_stack::Result<ArrayRef, WindowProcessorError> {
    if let Some(value) = statistic
        && !value.is_finite()
    {
        return Err(Report::new(WindowProcessorError::StatisticNotFinite {
            function,
        }));
    }
    let array: Option<ArrayRef> = match output_type {
        ArrowDataType::Float64 => Some(StdArc::new(Float64Array::from(vec![statistic]))),
        ArrowDataType::Float32 => {
            let narrowed: Option<f32> = statistic.map(|value| value.approx_into());
            if let Some(value) = narrowed
                && !value.is_finite()
            {
                return Err(Report::new(WindowProcessorError::StatisticOverflow {
                    function,
                    data_type: output_type.clone(),
                }));
            }
            Some(StdArc::new(Float32Array::from(vec![narrowed])))
        }
        _ => None,
    };
    Ok(array.verified("a statistic yields F64, and AVG the F32 or F64 its call chose"))
}

impl Moments {
    fn of_value(value: f64) -> Self {
        Self {
            count: 1,
            mean: value,
            squares: 0.0,
        }
    }

    pub(super) fn of_rows(column: &ArgumentColumn, rows: Range<usize>) -> Self {
        let run = column.number_run(rows).moments();
        Self {
            count: run.count,
            mean: run.mean,
            squares: run.squares,
        }
    }

    /// Rebuild every row suffix of a typed run in reverse order.
    pub(super) fn refold_run(
        column: &ArgumentColumn,
        rows: Range<usize>,
        mut newer: Self,
        front: &mut Vec<Self>,
    ) -> Self {
        column.number_run(rows).visit_reverse(|value| {
            let row = match value {
                Some(value) => Self::of_value(value),
                None => Self::EMPTY,
            };
            newer = Self::merge(row, newer);
            front.push(newer);
        });
        newer
    }

    fn mean(&self) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        Some(self.mean)
    }

    fn variance(&self, estimator: Estimator) -> Option<f64> {
        let divisor = estimator.divisor(self.count)?;
        Some(self.squares / divisor)
    }

    pub(super) fn evaluate(
        &self,
        function: WindowAggregateFunction,
        output_type: &ArrowDataType,
    ) -> error_stack::Result<ArrayRef, WindowProcessorError> {
        let statistic = match function {
            WindowAggregateFunction::Avg => Some(self.mean()),
            WindowAggregateFunction::VarPop => Some(self.variance(Estimator::Population)),
            WindowAggregateFunction::VarSamp => Some(self.variance(Estimator::Sample)),
            WindowAggregateFunction::StddevPop => {
                Some(self.variance(Estimator::Population).map(f64::sqrt))
            }
            WindowAggregateFunction::StddevSamp => {
                Some(self.variance(Estimator::Sample).map(f64::sqrt))
            }
            _ => None,
        };
        let statistic = statistic
            .verified("moments serve only AVG, VAR_POP, VAR_SAMP, STDDEV_POP and STDDEV_SAMP");
        float_statistic(function, statistic, output_type)
    }
}

impl CoMoments {
    fn of_values(first: f64, second: f64) -> Self {
        Self {
            count: 1,
            first_mean: first,
            second_mean: second,
            first_squares: 0.0,
            second_squares: 0.0,
            cross_products: 0.0,
        }
    }

    pub(super) fn of_rows(arguments: &WindowArguments<ArgumentColumn>, rows: Range<usize>) -> Self {
        let second = arguments
            .second()
            .verified("co-moments require a second argument");
        let run = arguments
            .first()
            .number_run(rows.clone())
            .co_moments(second.number_run(rows));
        Self {
            count: run.count,
            first_mean: run.first_mean,
            second_mean: run.second_mean,
            first_squares: run.first_squares,
            second_squares: run.second_squares,
            cross_products: run.cross_products,
        }
    }

    /// Rebuild one paired typed run's suffixes. Both columns are visited without a per-row type
    /// match; the temporary second-argument values are bounded by the surviving run's rows.
    pub(super) fn refold_run(
        arguments: &WindowArguments<ArgumentColumn>,
        rows: Range<usize>,
        mut newer: Self,
        front: &mut Vec<Self>,
    ) -> Self {
        let second = arguments
            .second()
            .verified("co-moments require a second argument");
        let mut second_values = Vec::with_capacity(rows.len());
        second
            .number_run(rows.clone())
            .visit_reverse(|value| second_values.push(value));
        let mut index = 0;
        arguments.first().number_run(rows).visit_reverse(|first| {
            let row = match (first, second_values[index]) {
                (Some(first), Some(second)) => Self::of_values(first, second),
                _ => Self::EMPTY,
            };
            index += 1;
            newer = Self::merge(row, newer);
            front.push(newer);
        });
        newer
    }

    fn is_finite(&self) -> bool {
        self.first_mean.is_finite()
            && self.second_mean.is_finite()
            && self.first_squares.is_finite()
            && self.second_squares.is_finite()
            && self.cross_products.is_finite()
    }

    fn covariance(&self, estimator: Estimator) -> Option<f64> {
        let divisor = estimator.divisor(self.count)?;
        Some(self.cross_products / divisor)
    }

    /// The Pearson correlation, undefined unless two rows contributed and both arguments vary.
    fn correlation(&self) -> Option<f64> {
        if self.count < 2 || self.first_squares <= 0.0 || self.second_squares <= 0.0 {
            return None;
        }
        let product = self.first_squares * self.second_squares;
        let denominator = if product.is_normal() {
            product.sqrt()
        } else {
            self.first_squares.sqrt() * self.second_squares.sqrt()
        };
        Some((self.cross_products / denominator).clamp(-1.0, 1.0))
    }

    pub(super) fn evaluate(
        &self,
        function: WindowAggregateFunction,
        output_type: &ArrowDataType,
    ) -> error_stack::Result<ArrayRef, WindowProcessorError> {
        if !self.is_finite() {
            return Err(Report::new(WindowProcessorError::StatisticNotFinite {
                function,
            }));
        }
        let statistic = match function {
            WindowAggregateFunction::CovarPop => Some(self.covariance(Estimator::Population)),
            WindowAggregateFunction::CovarSamp => Some(self.covariance(Estimator::Sample)),
            WindowAggregateFunction::Corr => Some(self.correlation()),
            _ => None,
        };
        let statistic = statistic.verified("co-moments serve only COVAR_POP, COVAR_SAMP and CORR");
        float_statistic(function, statistic, output_type)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use arrow_array::{
        cast::AsArray as _,
        types::{Float32Type, Float64Type},
    };

    use super::{super::two_stacks::TwoStacks, *};

    fn moments_of(values: &[f64]) -> Moments {
        let mut moments = Moments::EMPTY;
        for value in values {
            moments = Moments::merge(moments, Moments::of_value(*value));
        }
        moments
    }

    /// The exact population and sample variance of `values`, computed in integers. Every value is
    /// a multiple of the smallest unit in last place among them, so `Σk²` and `(Σk)²` are exact and
    /// only the final conversion rounds.
    struct ExactVariance {
        mean: f64,
        population: f64,
        sample: f64,
    }

    impl ExactVariance {
        fn of(values: &[f64]) -> Self {
            let decomposed = values
                .iter()
                .map(|value| decompose(*value))
                .collect::<Vec<_>>();
            let exponent = decomposed
                .iter()
                .map(|(_, exponent)| *exponent)
                .min()
                .expect("a reference needs at least one value");
            let units = decomposed
                .iter()
                .map(|(mantissa, value_exponent)| mantissa << (value_exponent - exponent))
                .collect::<Vec<i128>>();
            let count = i128::try_from(units.len()).expect("the test windows are small");
            let sum = units.iter().sum::<i128>();
            let squares = units.iter().map(|unit| unit * unit).sum::<i128>();
            let numerator = count
                .checked_mul(squares)
                .and_then(|scaled| scaled.checked_sub(sum * sum))
                .expect("the reference datasets fit 128-bit arithmetic");
            let scale = 2f64.powi(exponent);
            let numerator: f64 = numerator.approx_into();
            let count_f64: f64 = count.approx_into();
            let sum_f64: f64 = sum.approx_into();
            Self {
                mean: sum_f64 / count_f64 * scale,
                population: numerator / (count_f64 * count_f64) * scale * scale,
                sample: numerator / (count_f64 * (count_f64 - 1.0)) * scale * scale,
            }
        }
    }

    /// `value` as an integer mantissa and a binary exponent.
    fn decompose(value: f64) -> (i128, i32) {
        if value == 0.0 {
            return (0, 0);
        }
        let bits = value.to_bits();
        let sign = if bits >> 63 == 0 { 1 } else { -1 };
        let biased = i32::try_from((bits >> 52) & 0x7ff).expect("an 11-bit exponent fits");
        let fraction = i128::from(bits & ((1 << 52) - 1));
        assert!(
            biased > 0,
            "the reference datasets hold no subnormal values"
        );
        let mantissa = fraction | (1 << 52);
        let trailing = mantissa.trailing_zeros();
        let shift = i32::try_from(trailing).expect("a 53-bit mantissa has few trailing zeros");
        (sign * (mantissa >> trailing), biased - 1075 + shift)
    }

    fn relative_error(actual: f64, expected: f64) -> f64 {
        ((actual - expected) / expected).abs()
    }

    /// NIST StRD univariate datasets whose values differ only far past their leading digits, which
    /// is exactly where a variance computed from sums of squares loses every significant digit.
    fn nist_numerical_accuracy(first: f64, low: f64, high: f64) -> Vec<f64> {
        let mut values = vec![first];
        for _ in 0..500 {
            values.push(low);
            values.push(high);
        }
        values
    }

    #[test]
    fn moments_match_nist_certified_values_for_numerical_accuracy_datasets() {
        let num_acc_1 = moments_of(&[10_000_001.0, 10_000_003.0, 10_000_002.0]);
        assert_eq!(num_acc_1.mean(), Some(10_000_002.0));
        assert_eq!(num_acc_1.variance(Estimator::Sample), Some(1.0));

        // The bounds sit just below what the algorithm measures on each dataset: 15.5, 9.4 and 8.2
        // correct digits of deviation, and a variance within 1e-15, 6e-12 and 4e-11 of the exact
        // variance of the binary values. A variance taken as the difference of sums of squares keeps
        // almost none of those digits on the last two datasets.
        for (values, certified_mean, minimum_digits, exact_bound) in [
            (nist_numerical_accuracy(1.2, 1.1, 1.3), 1.2, 15.0, 1e-14),
            (
                nist_numerical_accuracy(1_000_000.2, 1_000_000.1, 1_000_000.3),
                1_000_000.2,
                9.0,
                1e-10,
            ),
            (
                nist_numerical_accuracy(10_000_000.2, 10_000_000.1, 10_000_000.3),
                10_000_000.2,
                8.0,
                5e-10,
            ),
        ] {
            let moments = moments_of(&values);
            let deviation = moments
                .variance(Estimator::Sample)
                .map(f64::sqrt)
                .expect("1001 values define a sample deviation");
            // Log relative error against the certified values, which describe the decimal data
            // rather than its nearest binary values, so the bound also absorbs input rounding.
            let deviation_digits = -relative_error(deviation, 0.1).log10();
            assert!(
                deviation_digits >= minimum_digits,
                "standard deviation {deviation} keeps only {deviation_digits} correct digits"
            );
            let mean = moments.mean().expect("the dataset is not empty");
            assert!(relative_error(mean, certified_mean) < 1e-14, "mean {mean}");

            // Against the exact variance of the binary values the only error left is the
            // algorithm's own.
            let exact = ExactVariance::of(&values);
            let variance = moments
                .variance(Estimator::Sample)
                .expect("the dataset has 1001 values");
            assert!(
                relative_error(variance, exact.sample) < exact_bound,
                "sample variance {variance} against exact {}",
                exact.sample
            );
        }
    }

    #[test]
    fn sliding_moments_track_exact_references_and_forget_evicted_outliers() {
        let mut rng = fastrand::Rng::with_seed(1_511);
        let values = (0..3_000)
            .map(|index| {
                if index % 97 == 0 {
                    let sign = if rng.bool() { 1.0 } else { -1.0 };
                    sign * 1e9
                } else {
                    f64::from(rng.i32(-1_024_000..1_024_000)) / 1_024.0
                }
            })
            .collect::<Vec<f64>>();
        let width = 40;
        let mut stacks = TwoStacks::<Moments>::new();
        let mut retained = std::collections::VecDeque::new();
        for value in &values {
            if retained.len() == width {
                let survivors = retained.iter().copied().collect::<Vec<f64>>();
                stacks.retract_oldest_runs(
                    1,
                    width,
                    || std::iter::once(1..width),
                    |run, mut newer, front| {
                        for position in run.rev() {
                            newer = Moments::merge(Moments::of_value(survivors[position]), newer);
                            front.push(newer);
                        }
                        newer
                    },
                );
                retained.pop_front();
            }
            retained.push_back(*value);
            stacks.admit(Moments::of_value(*value));
            if retained.len() < 2 {
                continue;
            }
            let window = retained.iter().copied().collect::<Vec<f64>>();
            let exact = ExactVariance::of(&window);
            let aggregate = stacks.aggregate();
            let variance = aggregate
                .variance(Estimator::Population)
                .expect("the window holds values");
            let sample = aggregate
                .variance(Estimator::Sample)
                .expect("the window holds two values");
            let mean = aggregate.mean().expect("the window holds values");
            // Measured at below 1e-15 across every window, outliers included.
            assert!(
                relative_error(variance, exact.population) < 1e-14,
                "population variance {variance} against exact {} over {window:?}",
                exact.population
            );
            assert!(relative_error(sample, exact.sample) < 1e-14);
            assert!((mean - exact.mean).abs() <= 1e-12 * exact.mean.abs().max(1.0));
        }
    }

    #[test]
    fn an_evicted_outlier_leaves_exact_statistics_behind() {
        let mut stacks = TwoStacks::<Moments>::new();
        let rows = [1e16, 1.0, 3.0];
        stacks.admit(Moments::of_value(rows[0]));
        stacks.admit(Moments::of_value(rows[1]));
        stacks.retract_oldest_runs(
            1,
            2,
            || std::iter::once(1..2),
            |run, mut newer, front| {
                for position in run.rev() {
                    newer = Moments::merge(Moments::of_value(rows[position]), newer);
                    front.push(newer);
                }
                newer
            },
        );
        stacks.admit(Moments::of_value(rows[2]));
        let aggregate = stacks.aggregate();
        assert_eq!(aggregate.mean(), Some(2.0));
        assert_eq!(aggregate.variance(Estimator::Population), Some(1.0));
        assert_eq!(aggregate.variance(Estimator::Sample), Some(2.0));
    }

    #[test]
    fn undefined_statistics_are_typed_nulls() {
        let one = moments_of(&[4.0]);
        assert_eq!(one.variance(Estimator::Population), Some(0.0));
        assert_eq!(one.variance(Estimator::Sample), None);
        assert_eq!(Moments::EMPTY.mean(), None);

        let constant = [(100.0, 1.0), (100.0, 2.0), (100.0, 3.0)].into_iter().fold(
            CoMoments::EMPTY,
            |moments, (first, second)| {
                CoMoments::merge(
                    moments,
                    CoMoments {
                        count: 1,
                        first_mean: first,
                        second_mean: second,
                        first_squares: 0.0,
                        second_squares: 0.0,
                        cross_products: 0.0,
                    },
                )
            },
        );
        assert_eq!(constant.covariance(Estimator::Population), Some(0.0));
        assert_eq!(constant.correlation(), None);
    }

    #[test]
    fn perfectly_linear_arguments_correlate_exactly() {
        let moments = [(2.0, 10.0), (8.0, 40.0), (5.0, 25.0)].into_iter().fold(
            CoMoments::EMPTY,
            |moments, (first, second)| {
                CoMoments::merge(
                    moments,
                    CoMoments {
                        count: 1,
                        first_mean: first,
                        second_mean: second,
                        first_squares: 0.0,
                        second_squares: 0.0,
                        cross_products: 0.0,
                    },
                )
            },
        );
        assert_eq!(moments.covariance(Estimator::Sample), Some(45.0));
        assert_eq!(moments.covariance(Estimator::Population), Some(30.0));
        assert_eq!(moments.correlation(), Some(1.0));
    }

    #[test]
    fn statistics_that_overflow_are_errors_rather_than_values() {
        let moments = moments_of(&[f64::MAX, -f64::MAX]);
        let error = moments
            .evaluate(WindowAggregateFunction::VarPop, &ArrowDataType::Float64)
            .expect_err("the spread of the extremes overflows");
        assert!(matches!(
            error.current_context(),
            WindowProcessorError::StatisticNotFinite {
                function: WindowAggregateFunction::VarPop
            }
        ));
    }

    #[test]
    fn an_f32_average_is_the_f64_average_rounded_to_the_closest_f32() {
        let moments = moments_of(&[1.0, 2.0, 4.0]);
        let wide = moments
            .evaluate(WindowAggregateFunction::Avg, &ArrowDataType::Float64)
            .verified("a small average is finite");
        let narrow = moments
            .evaluate(WindowAggregateFunction::Avg, &ArrowDataType::Float32)
            .verified("a small average fits F32");
        let wide = wide.as_primitive::<Float64Type>().value(0);
        let narrow = narrow.as_primitive::<Float32Type>().value(0);
        let expected: f32 = wide.approx_into();
        assert_eq!(narrow.to_bits(), expected.to_bits());
        assert_ne!(
            f64::from(narrow),
            wide,
            "7/3 needs more precision than an F32 has"
        );
        let empty = Moments::EMPTY
            .evaluate(WindowAggregateFunction::Avg, &ArrowDataType::Float32)
            .verified("an average of no value is null");
        assert_eq!(empty.data_type(), &ArrowDataType::Float32);
        assert!(empty.is_null(0));
    }

    #[test]
    fn an_f32_average_past_the_f32_range_fails_where_the_f64_one_answers() {
        let moments = moments_of(&[1e300, 3e300]);
        moments
            .evaluate(WindowAggregateFunction::Avg, &ArrowDataType::Float64)
            .verified("2e300 is a finite F64");
        let error = moments
            .evaluate(WindowAggregateFunction::Avg, &ArrowDataType::Float32)
            .expect_err("2e300 is past the F32 range");
        assert!(matches!(
            error.current_context(),
            WindowProcessorError::StatisticOverflow {
                function: WindowAggregateFunction::Avg,
                data_type: ArrowDataType::Float32,
            }
        ));
    }
}
