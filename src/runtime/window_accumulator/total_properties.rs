//! A reference for window totals through admission, stepping and snapshot restore.
//!
//! Layer: harness.
//! - **Owns.** Bounded operation sequences over one argument of every number type, two `SUM`
//!   calls with different result types sharing one structure, the exact total each returns or the
//!   overflow each reports, and an `F32` `AVG` against the `F64` average of the same rows.
//! - **Depends on.** The production window fixture and its Arrow output columns.
//! - **Must not know.** Placement, transport, publication or recovery scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "window total reference property")
)]

use std::collections::VecDeque;

use arrow_array::{
    Array, ArrayRef, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    cast::AsArray as _,
    types::{
        Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
        UInt32Type, UInt64Type,
    },
};
use arrow_schema::DataType as ArrowDataType;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_arbitrary::Entropy;
use nervix_models::ParseAsType;
use nervix_primitives::sync::StdArc;

use crate::runtime::{
    WindowProcessorState,
    test_fixtures::{OptionalTestField, TestWindow},
    window_processor::WindowProcessorError,
};

/// The most rows a case retains, so that every floating-point total of its values is exact in
/// `F64`: at most 2^7 values of at most 2^45 units sum to at most 2^52 units.
const MAX_RETAINED: usize = 128;

/// An integer type of a generated argument or total.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Integer {
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    U64,
    I64,
}

impl Integer {
    const ALL: [Self; 8] = [
        Self::U8,
        Self::I8,
        Self::U16,
        Self::I16,
        Self::U32,
        Self::I32,
        Self::U64,
        Self::I64,
    ];

    const fn declared(self) -> ParseAsType {
        match self {
            Self::U8 => ParseAsType::U8,
            Self::I8 => ParseAsType::I8,
            Self::U16 => ParseAsType::U16,
            Self::I16 => ParseAsType::I16,
            Self::U32 => ParseAsType::U32,
            Self::I32 => ParseAsType::I32,
            Self::U64 => ParseAsType::U64,
            Self::I64 => ParseAsType::I64,
        }
    }

    /// The least and greatest value of the type, widened.
    fn range(self) -> (i128, i128) {
        match self {
            Self::U8 => (0, i128::from(u8::MAX)),
            Self::I8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
            Self::U16 => (0, i128::from(u16::MAX)),
            Self::I16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
            Self::U32 => (0, i128::from(u32::MAX)),
            Self::I32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
            Self::U64 => (0, i128::from(u64::MAX)),
            Self::I64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
        }
    }

    /// A value of the type: small, or a small distance from one of its ends.
    fn generate(self, entropy: &mut Entropy<'_>) -> i128 {
        let (least, greatest) = self.range();
        let offset = i128::from(entropy.between(0..=300));
        let value = match entropy.byte() % 3 {
            0 => offset - 150,
            1 => least + offset,
            _ => greatest - offset,
        };
        value.clamp(least, greatest)
    }

    /// A column of generated values, each already within the type.
    fn column(self, values: &[Option<i128>]) -> ArrayRef {
        macro_rules! column {
            ($Array:ty, $Native:ty) => {{
                let mut cells = Vec::with_capacity(values.len());
                for value in values {
                    let cell = match value {
                        Some(value) => Some(
                            <$Native>::try_from(*value).assured("generated values lie in the type"),
                        ),
                        None => None,
                    };
                    cells.push(cell);
                }
                let column: ArrayRef = StdArc::new(<$Array>::from(cells));
                column
            }};
        }
        match self {
            Self::U8 => column!(UInt8Array, u8),
            Self::I8 => column!(Int8Array, i8),
            Self::U16 => column!(UInt16Array, u16),
            Self::I16 => column!(Int16Array, i16),
            Self::U32 => column!(UInt32Array, u32),
            Self::I32 => column!(Int32Array, i32),
            Self::U64 => column!(UInt64Array, u64),
            Self::I64 => column!(Int64Array, i64),
        }
    }

    /// The one row of an emitted total of this type, widened.
    fn cell(self, column: &ArrayRef) -> Option<i128> {
        if column.is_null(0) {
            return None;
        }
        let value = match self {
            Self::U8 => i128::from(column.as_primitive::<UInt8Type>().value(0)),
            Self::I8 => i128::from(column.as_primitive::<Int8Type>().value(0)),
            Self::U16 => i128::from(column.as_primitive::<UInt16Type>().value(0)),
            Self::I16 => i128::from(column.as_primitive::<Int16Type>().value(0)),
            Self::U32 => i128::from(column.as_primitive::<UInt32Type>().value(0)),
            Self::I32 => i128::from(column.as_primitive::<Int32Type>().value(0)),
            Self::U64 => i128::from(column.as_primitive::<UInt64Type>().value(0)),
            Self::I64 => i128::from(column.as_primitive::<Int64Type>().value(0)),
        };
        Some(value)
    }

    /// The total in this type, or `None` when it does not fit.
    fn total(self, exact: i128) -> Option<i128> {
        let (least, greatest) = self.range();
        (least..=greatest).contains(&exact).then_some(exact)
    }
}

/// A floating-point type of a generated argument or total.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Float {
    F32,
    F64,
}

impl Float {
    const ALL: [Self; 2] = [Self::F32, Self::F64];

    const fn declared(self) -> ParseAsType {
        match self {
            Self::F32 => ParseAsType::F32,
            Self::F64 => ParseAsType::F64,
        }
    }

    /// A value an argument of this type holds exactly: an `I16` scaled by `2^magnitude`, or by
    /// `2^(magnitude + 30)` so that totals need more precision than an `F32` has.
    fn generate(magnitude: i32, entropy: &mut Entropy<'_>) -> f64 {
        let units = i16::from_le_bytes([entropy.byte(), entropy.byte()]);
        let exponent = if entropy.flag() {
            magnitude
        } else {
            magnitude
                .checked_add(30)
                .assured("generated magnitudes are at most 200")
        };
        f64::from(units) * 2.0_f64.powi(exponent)
    }

    /// The scale of one case's values: at 80 a total of an argument's values passes the `F32`
    /// range, and an `F64` argument's values at 200 also put their average past it.
    fn magnitude(self, entropy: &mut Entropy<'_>) -> i32 {
        match self {
            Self::F32 => entropy.pick([0, 80]),
            Self::F64 => entropy.pick([0, 80, 200]),
        }
    }

    /// A column of generated values, each exact in the type.
    fn column(self, values: &[Option<f64>]) -> ArrayRef {
        match self {
            Self::F64 => StdArc::new(Float64Array::from(values.to_vec())),
            Self::F32 => {
                let mut cells = Vec::with_capacity(values.len());
                for value in values {
                    let cell = match value {
                        Some(value) => {
                            let narrowed: f32 = (*value).approx_into();
                            assert_eq!(f64::from(narrowed), *value, "the value is exact in F32");
                            Some(narrowed)
                        }
                        None => None,
                    };
                    cells.push(cell);
                }
                StdArc::new(Float32Array::from(cells))
            }
        }
    }

    /// The one row of an emitted total of this type, widened.
    fn cell(self, column: &ArrayRef) -> Option<f64> {
        if column.is_null(0) {
            return None;
        }
        let value = match self {
            Self::F32 => f64::from(column.as_primitive::<Float32Type>().value(0)),
            Self::F64 => column.as_primitive::<Float64Type>().value(0),
        };
        Some(value)
    }

    /// The closest value of this type to an exact total, or `None` when it is not finite there.
    fn total(self, exact: f64) -> Option<f64> {
        let closest = match self {
            Self::F32 => {
                let narrowed: f32 = exact.approx_into();
                f64::from(narrowed)
            }
            Self::F64 => exact,
        };
        closest.is_finite().then_some(closest)
    }
}

/// The argument type of one case and the result types of its two totals.
#[derive(Debug, Clone, Copy)]
enum Totals {
    Integers {
        argument: Integer,
        results: [Integer; 2],
    },
    Floats {
        argument: Float,
        magnitude: i32,
        results: [Float; 2],
    },
}

impl Totals {
    fn generate(entropy: &mut Entropy<'_>) -> Self {
        if entropy.flag() {
            let argument = entropy.pick(Float::ALL);
            let magnitude = argument.magnitude(entropy);
            return Self::Floats {
                argument,
                magnitude,
                results: [entropy.pick(Float::ALL), entropy.pick(Float::ALL)],
            };
        }
        Self::Integers {
            argument: entropy.pick(Integer::ALL),
            results: [entropy.pick(Integer::ALL), entropy.pick(Integer::ALL)],
        }
    }

    fn argument(self) -> ParseAsType {
        match self {
            Self::Integers { argument, .. } => argument.declared(),
            Self::Floats { argument, .. } => argument.declared(),
        }
    }

    fn result(self, index: usize) -> ParseAsType {
        match self {
            Self::Integers { results, .. } => results[index].declared(),
            Self::Floats { results, .. } => results[index].declared(),
        }
    }
}

/// One retained row's value, exact.
#[derive(Debug, Clone, Copy)]
enum Retained {
    Integer(Option<i128>),
    Float(Option<f64>),
}

/// The windows of one case, which admit, step and restore the same rows in lockstep.
struct TotalOracle {
    totals: Totals,
    /// Two `SUM` calls, in the case's two result types.
    sums: TestWindow,
    /// An `F32` and an `F64` `AVG`.
    averages: TestWindow,
    /// The `F64` `AVG` alone, which answers even where the `F32` one cannot.
    reference: TestWindow,
    retained: VecDeque<Retained>,
}

fn optional_field(name: &'static str, ty: ParseAsType) -> OptionalTestField {
    OptionalTestField {
        name,
        ty,
        optional: true,
    }
}

impl TotalOracle {
    fn new(totals: Totals) -> Self {
        let input = [optional_field("value", totals.argument())];
        let sums = TestWindow::new(
            "SET first_total = SUM(input.value), second_total = SUM(input.value)",
            &input,
            &[
                optional_field("first_total", totals.result(0)),
                optional_field("second_total", totals.result(1)),
            ],
        );
        assert_eq!(
            sums.compiled.route.demands.len(),
            1,
            "totals of one argument share one structure whatever result type each chooses"
        );
        let averages = TestWindow::new(
            "SET narrow_average = AVG(input.value), wide_average = AVG(input.value)",
            &input,
            &[
                optional_field("narrow_average", ParseAsType::F32),
                optional_field("wide_average", ParseAsType::F64),
            ],
        );
        assert_eq!(
            averages.compiled.route.demands.len(),
            1,
            "averages of one argument share one structure whatever result type each chooses"
        );
        let reference = TestWindow::new(
            "SET wide_average = AVG(input.value)",
            &input,
            &[optional_field("wide_average", ParseAsType::F64)],
        );
        Self {
            totals,
            sums,
            averages,
            reference,
            retained: VecDeque::new(),
        }
    }

    fn windows(&mut self) -> [&mut TestWindow; 3] {
        [&mut self.sums, &mut self.averages, &mut self.reference]
    }

    async fn admit(&mut self, entropy: &mut Entropy<'_>) {
        let room = MAX_RETAINED
            .checked_sub(self.retained.len())
            .verified("admission never retains more than MAX_RETAINED rows");
        let count = entropy
            .count(7)
            .checked_add(1)
            .assured("at most eight rows")
            .min(room);
        if count == 0 {
            return;
        }
        let mut timestamps = Vec::with_capacity(count);
        let column = match self.totals {
            Totals::Integers { argument, .. } => {
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    let value =
                        (!entropy.byte().is_multiple_of(5)).then(|| argument.generate(entropy));
                    values.push(value);
                    self.retained.push_back(Retained::Integer(value));
                }
                argument.column(&values)
            }
            Totals::Floats {
                argument,
                magnitude,
                ..
            } => {
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    let value = (!entropy.byte().is_multiple_of(5))
                        .then(|| Float::generate(magnitude, entropy));
                    values.push(value);
                    self.retained.push_back(Retained::Float(value));
                }
                argument.column(&values)
            }
        };
        for _ in 0..count {
            let timestamp =
                i64::try_from(entropy.between(0..=7)).assured("generated timestamps are small");
            timestamps.push(timestamp);
        }
        for window in self.windows() {
            let refused = window.admit(vec![column.clone()], &timestamps).await;
            assert!(
                refused.is_empty(),
                "every generated row is admitted: {refused:?}"
            );
        }
    }

    fn step(&mut self, entropy: &mut Entropy<'_>) {
        let removed = entropy.count(self.retained.len());
        for window in self.windows() {
            window.step(removed, 8);
        }
        drop(self.retained.drain(..removed));
    }

    fn restore(&mut self) {
        for window in self.windows() {
            let saved = window
                .state
                .to_snapshot(
                    crate::runtime::WindowCopy::Final,
                    crate::runtime::WindowSavePace::Interval,
                )
                .assured("the window holds valid argument columns");
            window.state =
                WindowProcessorState::from_snapshot(&window.plan, &window.input_schema, &saved)
                    .assured("the unchanged plan restores its complete snapshot");
        }
    }

    async fn verify(&self) {
        assert_eq!(self.sums.state.entries.len(), self.retained.len());
        if self.retained.is_empty() {
            return;
        }
        let emitted = self.sums.emit().await;
        match self.totals {
            Totals::Integers { results, .. } => self.verify_integers(results, emitted),
            Totals::Floats { results, .. } => self.verify_floats(results, emitted),
        }
        self.verify_averages().await;
    }

    /// The `F32` average is the `F64` average of the same rows rounded to the closest `F32`, and
    /// fails exactly where that rounding is not finite.
    async fn verify_averages(&self) {
        let reference = self.reference.emitted().await;
        let wide = Float::F64.cell(reference.batch().column(0));
        let emitted = self.averages.emit().await;
        let Some(wide) = wide else {
            let batch = emitted.assured("averages of no value are null");
            assert_eq!(Float::F32.cell(batch.batch().column(0)), None);
            assert_eq!(Float::F64.cell(batch.batch().column(1)), None);
            return;
        };
        let Some(narrow) = Float::F32.total(wide) else {
            let Err(error) = emitted else {
                panic!("an average past the F32 range must fail the F32 result");
            };
            assert!(
                matches!(
                    error.current_context(),
                    WindowProcessorError::StatisticOverflow {
                        data_type: ArrowDataType::Float32,
                        ..
                    }
                ),
                "an F32 average past its range reports the overflow: {error:?}"
            );
            return;
        };
        let batch = emitted.assured("an average within the F32 range emits");
        let actual_narrow = Float::F32.cell(batch.batch().column(0));
        let actual_wide = Float::F64.cell(batch.batch().column(1));
        assert_eq!(actual_narrow.map(f64::to_bits), Some(narrow.to_bits()));
        assert_eq!(actual_wide.map(f64::to_bits), Some(wide.to_bits()));
    }

    fn verify_integers(
        &self,
        results: [Integer; 2],
        emitted: error_stack::Result<crate::runtime::RuntimeRecordBatch, WindowProcessorError>,
    ) {
        let mut exact = None;
        for retained in &self.retained {
            if let Retained::Integer(Some(value)) = retained {
                let sum = exact.unwrap_or(0_i128);
                exact = Some(
                    sum.checked_add(*value)
                        .assured("128 values of 64 bits fit i128"),
                );
            }
        }
        let Some(exact) = exact else {
            let batch = emitted.assured("totals of no value are null");
            for (index, result) in results.iter().enumerate() {
                assert_eq!(result.cell(batch.batch().column(index)), None);
            }
            return;
        };
        let mut overflowing = Vec::new();
        for result in results {
            if result.total(exact).is_none() {
                overflowing.push(result.declared().arrow_data_type());
            }
        }
        if overflowing.is_empty() {
            let batch = emitted.assured("every total fits its result type");
            for (index, result) in results.iter().enumerate() {
                assert_eq!(
                    result.cell(batch.batch().column(index)),
                    Some(exact),
                    "{:?} total into {result:?}",
                    self.totals
                );
            }
            return;
        }
        Self::assert_overflow(emitted, &overflowing);
    }

    fn verify_floats(
        &self,
        results: [Float; 2],
        emitted: error_stack::Result<crate::runtime::RuntimeRecordBatch, WindowProcessorError>,
    ) {
        let mut exact = None;
        for retained in &self.retained {
            if let Retained::Float(Some(value)) = retained {
                let sum = exact.unwrap_or(0.0_f64);
                exact = Some(sum + *value);
            }
        }
        let Some(exact) = exact else {
            let batch = emitted.assured("totals of no value are null");
            for (index, result) in results.iter().enumerate() {
                assert_eq!(result.cell(batch.batch().column(index)), None);
            }
            return;
        };
        let mut overflowing = Vec::new();
        for result in results {
            if result.total(exact).is_none() {
                overflowing.push(result.declared().arrow_data_type());
            }
        }
        if overflowing.is_empty() {
            let batch = emitted.assured("every total is finite in its result type");
            for (index, result) in results.iter().enumerate() {
                let expected = result.total(exact).verified("checked finite above");
                let actual = result.cell(batch.batch().column(index));
                assert_eq!(
                    actual.map(f64::to_bits),
                    Some(expected.to_bits()),
                    "{:?} total into {result:?}",
                    self.totals
                );
            }
            return;
        }
        Self::assert_overflow(emitted, &overflowing);
    }

    fn assert_overflow(
        emitted: error_stack::Result<crate::runtime::RuntimeRecordBatch, WindowProcessorError>,
        overflowing: &[ArrowDataType],
    ) {
        let Err(error) = emitted else {
            panic!("a total that does not fit {overflowing:?} must fail the result");
        };
        let WindowProcessorError::SumOverflow { data_type } = error.current_context() else {
            panic!("a total that does not fit reports SumOverflow, found {error:?}");
        };
        assert!(
            overflowing.contains(data_type),
            "{data_type:?} is one of the result types the total does not fit: {overflowing:?}"
        );
    }

    async fn check(mut self, entropy: &mut Entropy<'_>) {
        self.admit(entropy).await;
        self.verify().await;
        let operations = entropy
            .count(31)
            .checked_add(1)
            .assured("a case has at most 32 operations");
        for _ in 0..operations {
            nervix_primitives::task::consume_budget().await;
            match entropy.byte() % 3 {
                0 => self.admit(entropy).await,
                1 => self.step(entropy),
                _ => self.restore(),
            }
            self.verify().await;
        }
    }
}

#[test]
fn bolero_window_totals_and_averages_match_a_reference_in_every_result_type() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .assured("a property runtime opens");
            let mut entropy = Entropy::new(bytes);
            let totals = Totals::generate(&mut entropy);
            runtime.block_on(TotalOracle::new(totals).check(&mut entropy));
        });
}

fn decimal_bigint_power_of_ten(exponent: u8) -> bigdecimal::num_bigint::BigInt {
    bigdecimal::num_bigint::BigInt::from(10_u8).pow(u32::from(exponent))
}

fn decimal_bigint_fits(value: &bigdecimal::num_bigint::BigInt, precision: u8) -> bool {
    use bigdecimal::num_traits::Signed as _;
    value.abs() < decimal_bigint_power_of_ten(precision)
}

fn decimal_column_from_bigints(
    ty: nervix_models::DecimalType,
    values: &[Option<bigdecimal::num_bigint::BigInt>],
) -> ArrayRef {
    use arrow_array::{Decimal128Array, Decimal256Array};
    use nervix_models::{DecimalWidth, i256};

    let data_type = ty.arrow_data_type();
    match ty.width() {
        DecimalWidth::Bits128 => {
            let cells = values
                .iter()
                .map(|value| {
                    value.as_ref().map(|big| {
                        i128::try_from(big).assured("generated 128-bit decimal fits i128")
                    })
                })
                .collect::<Vec<_>>();
            StdArc::new(Decimal128Array::from(cells).with_data_type(data_type))
        }
        DecimalWidth::Bits256 => {
            let cells = values
                .iter()
                .map(|value| {
                    value.as_ref().map(|big| {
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
            StdArc::new(Decimal256Array::from(cells).with_data_type(data_type))
        }
    }
}

fn decimal_cell_to_bigint(
    ty: nervix_models::DecimalType,
    column: &ArrayRef,
) -> Option<bigdecimal::num_bigint::BigInt> {
    use arrow_array::types::{Decimal128Type, Decimal256Type};
    use nervix_models::DecimalWidth;

    if column.is_null(0) {
        return None;
    }
    Some(match ty.width() {
        DecimalWidth::Bits128 => {
            bigdecimal::num_bigint::BigInt::from(column.as_primitive::<Decimal128Type>().value(0))
        }
        DecimalWidth::Bits256 => bigdecimal::num_bigint::BigInt::from_signed_bytes_le(
            &column
                .as_primitive::<Decimal256Type>()
                .value(0)
                .to_le_bytes(),
        ),
    })
}

fn generate_decimal_unscaled(
    precision: u8,
    entropy: &mut Entropy<'_>,
) -> bigdecimal::num_bigint::BigInt {
    use bigdecimal::num_bigint::BigInt;

    let limit = decimal_bigint_power_of_ten(precision) - BigInt::from(1_u8);
    let offset = BigInt::from(entropy.between(0..=300));
    let raw = match entropy.byte() % 3 {
        0 => offset - BigInt::from(150_i32),
        1 => -limit.clone() + offset,
        _ => limit.clone() - offset,
    };
    raw.clamp(-limit.clone(), limit)
}

fn build_decimal_total_window(
    source: nervix_models::DecimalType,
    sum_target: nervix_models::DecimalType,
    avg_target: nervix_models::DecimalType,
) -> TestWindow {
    TestWindow::new(
        "SET total = SUM(input.value), average = AVG(input.value)",
        &[OptionalTestField {
            name: "value",
            ty: ParseAsType::Decimal(source),
            optional: true,
        }],
        &[
            OptionalTestField {
                name: "total",
                ty: ParseAsType::Decimal(sum_target),
                optional: true,
            },
            OptionalTestField {
                name: "average",
                ty: ParseAsType::Decimal(avg_target),
                optional: true,
            },
        ],
    )
}

struct ExpectedDecimalTotals {
    sum: Option<Option<bigdecimal::num_bigint::BigInt>>,
    avg: Option<Option<bigdecimal::num_bigint::BigInt>>,
}

fn expected_decimal_sum_and_avg(
    source: nervix_models::DecimalType,
    sum_target: nervix_models::DecimalType,
    avg_target: nervix_models::DecimalType,
    retained: &VecDeque<Option<bigdecimal::num_bigint::BigInt>>,
) -> ExpectedDecimalTotals {
    use bigdecimal::num_bigint::BigInt;

    let mut total = BigInt::from(0_u8);
    let mut count = 0_u64;
    for value in retained.iter().flatten() {
        total += value;
        count = count
            .checked_add(1)
            .assured("retained count stays below u64::MAX");
    }
    if count == 0 {
        return ExpectedDecimalTotals {
            sum: Some(None),
            avg: Some(None),
        };
    }
    let scale_gain = sum_target
        .scale()
        .checked_sub(source.scale())
        .assured("SUM target scale is at least source scale");
    let scaled_sum = &total * decimal_bigint_power_of_ten(scale_gain);
    let expected_sum =
        decimal_bigint_fits(&scaled_sum, sum_target.precision()).then_some(Some(scaled_sum));
    let expected_avg = {
        let quotient = if avg_target.scale() >= source.scale() {
            let diff = avg_target.scale() - source.scale();
            (&total * decimal_bigint_power_of_ten(diff)) / BigInt::from(count)
        } else {
            let diff = source.scale() - avg_target.scale();
            &total / (BigInt::from(count) * decimal_bigint_power_of_ten(diff))
        };
        decimal_bigint_fits(&quotient, avg_target.precision()).then_some(Some(quotient))
    };
    ExpectedDecimalTotals {
        sum: expected_sum,
        avg: expected_avg,
    }
}

async fn verify_decimal_window(
    window: &TestWindow,
    source: nervix_models::DecimalType,
    sum_target: nervix_models::DecimalType,
    avg_target: nervix_models::DecimalType,
    retained: &VecDeque<Option<bigdecimal::num_bigint::BigInt>>,
) {
    if retained.is_empty() {
        return;
    }
    let expected = expected_decimal_sum_and_avg(source, sum_target, avg_target, retained);
    let emitted = window.emit().await;
    match (expected.sum, expected.avg) {
        (Some(sum_val), Some(avg_val)) => {
            let batch = emitted.assured("both decimal SUM and AVG fit their targets");
            assert_eq!(
                decimal_cell_to_bigint(sum_target, batch.batch().column(0)),
                sum_val
            );
            assert_eq!(
                decimal_cell_to_bigint(avg_target, batch.batch().column(1)),
                avg_val
            );
        }
        (None, _) | (_, None) => {
            let Err(error) = emitted else {
                panic!("overflowing decimal SUM or AVG must fail emission");
            };
            assert!(
                matches!(
                    error.current_context(),
                    WindowProcessorError::SumOverflow { .. }
                        | WindowProcessorError::StatisticOverflow { .. }
                ),
                "unexpected decimal emission error: {error:?}"
            );
        }
    }
}

#[test]
fn bolero_decimal_window_totals_and_averages_match_a_big_integer_reference() {
    use nervix_models::DecimalType;

    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .assured("a property runtime opens");
            let mut entropy = Entropy::new(bytes);
            let source_precision = if entropy.flag() {
                u8::try_from(entropy.between(1..=38)).assured("128-bit precision fits u8")
            } else {
                u8::try_from(entropy.between(39..=76)).assured("256-bit precision fits u8")
            };
            let source_scale = u8::try_from(entropy.between(0..=u64::from(source_precision)))
                .assured("scale fits u8");
            let source = DecimalType::new(u64::from(source_precision), u64::from(source_scale))
                .assured("generated source decimal type is valid");
            let sum_scale = u8::try_from(entropy.between(u64::from(source_scale)..=76))
                .assured("sum scale fits u8");
            let sum_precision = u8::try_from(entropy.between(u64::from(sum_scale.max(1))..=76))
                .assured("sum precision fits u8");
            let sum_target = DecimalType::new(u64::from(sum_precision), u64::from(sum_scale))
                .assured("generated sum decimal type is valid");
            let avg_precision =
                u8::try_from(entropy.between(1..=76)).assured("avg precision fits u8");
            let avg_scale = u8::try_from(entropy.between(0..=u64::from(avg_precision)))
                .assured("avg scale fits u8");
            let avg_target = DecimalType::new(u64::from(avg_precision), u64::from(avg_scale))
                .assured("generated avg decimal type is valid");

            let mut window = build_decimal_total_window(source, sum_target, avg_target);
            assert_eq!(
                window.plan.demands().len(),
                1,
                "SUM and decimal AVG of one argument share one DecimalSum structure"
            );
            runtime.block_on(async {
                let mut retained = VecDeque::new();
                let ops = entropy
                    .count(20)
                    .checked_add(1)
                    .assured("bounded operation count");
                for _ in 0..ops {
                    nervix_primitives::task::consume_budget().await;
                    match entropy.byte() % 3 {
                        0 if retained.len() < 64 => {
                            let room = 64 - retained.len();
                            let count = entropy.count(room.min(8)).max(1);
                            let mut batch = Vec::with_capacity(count);
                            let mut timestamps = Vec::with_capacity(count);
                            for _ in 0..count {
                                let value = (!entropy.flag()).then(|| {
                                    generate_decimal_unscaled(source_precision, &mut entropy)
                                });
                                batch.push(value.clone());
                                retained.push_back(value);
                                timestamps.push(
                                    i64::try_from(entropy.between(0..=7))
                                        .assured("generated timestamps are small"),
                                );
                            }
                            let col = decimal_column_from_bigints(source, &batch);
                            let refused = window.admit(vec![col], &timestamps).await;
                            assert!(
                                refused.is_empty(),
                                "every decimal row is admitted: {refused:?}"
                            );
                        }
                        1 if !retained.is_empty() => {
                            let step = entropy.count(retained.len()).max(1);
                            window.step(step, 8);
                            drop(retained.drain(..step));
                        }
                        _ => {
                            let saved = window
                                .state
                                .to_snapshot(
                                    crate::runtime::WindowCopy::Final,
                                    crate::runtime::WindowSavePace::Interval,
                                )
                                .assured("window snapshot builds");
                            window.state = WindowProcessorState::from_snapshot(
                                &window.plan,
                                &window.input_schema,
                                &saved,
                            )
                            .assured("window restores snapshot");
                        }
                    }
                    verify_decimal_window(&window, source, sum_target, avg_target, &retained).await;
                }
                // Grouping independence: admitting every surviving row in one single batch yields
                // the exact same SUM and AVG as the multi-batch + stepping + restore sequence.
                if !retained.is_empty() {
                    let all: Vec<_> = retained.iter().cloned().collect();
                    let timestamps = vec![0_i64; all.len()];
                    let mut single = build_decimal_total_window(source, sum_target, avg_target);
                    let col = decimal_column_from_bigints(source, &all);
                    let refused = single.admit(vec![col], &timestamps).await;
                    assert!(refused.is_empty(), "single batch rows admit cleanly");
                    verify_decimal_window(&single, source, sum_target, avg_target, &retained).await;
                }
            });
        });
}
