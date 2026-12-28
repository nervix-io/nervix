use arrow_array::{Float64Array, Int64Array, TimestampNanosecondArray};
use nervix_models::{ParseAsType, Timestamp};
use nonzero_ext::nonzero;
use ordered_float::OrderedFloat;

use super::*;
use crate::{
    runtime_ack::AckSet,
    runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeValue},
};

fn field(name: &'static str, ty: ParseAsType) -> OptionalTestField {
    OptionalTestField {
        name,
        ty,
        optional: false,
    }
}

fn optional(name: &'static str, ty: ParseAsType) -> OptionalTestField {
    OptionalTestField {
        name,
        ty,
        optional: true,
    }
}

fn at(nanos: i64) -> Timestamp {
    Timestamp::from_unix_nanos(nanos)
}

#[test]
fn window_aggregates_answer_the_selected_output_rows_by_identity() {
    let invocation = WindowAggregateInvocation {
        demand_id: 0,
        function: WindowAggregateFunction::Sum,
        percentile: None,
        result_type: Some(ArrowDataType::Int64),
    };
    let function = FunctionName::WindowAggregate(invocation.clone());
    let aggregate: ArrayRef = StdArc::new(Int64Array::from(vec![10, 20, 30]));
    let mut results = BTreeMap::new();
    results.insert(invocation, aggregate);
    let injector = WindowAggregateResults { results };
    let span: nervix_vm::program::Span = (0..0).into();

    let every_row = injector
        .inject_with_context(
            &function,
            &[],
            &nervix_vm::RowSelection::All(3),
            span,
            at(0),
            nervix_vm::RowErrorMask::none(3),
        )
        .expect("every output row is answered");
    assert_eq!(
        every_row.output,
        VmTypedArray::Int64(Int64Array::from(vec![10, 20, 30]))
    );

    let selected = injector
        .inject_with_context(
            &function,
            &[],
            &nervix_vm::RowSelection::Selected(vec![2, 0]),
            span,
            at(0),
            nervix_vm::RowErrorMask::none(2),
        )
        .expect("the selected output rows are answered");
    assert_eq!(
        selected.output,
        VmTypedArray::Int64(Int64Array::from(vec![30, 10])),
        "each selected row reads its own aggregate value"
    );

    let beyond = injector.inject_with_context(
        &function,
        &[],
        &nervix_vm::RowSelection::Selected(vec![3]),
        span,
        at(0),
        nervix_vm::RowErrorMask::none(1),
    );
    assert!(
        matches!(beyond, Err(error) if matches!(error.current_context(), nervix_vm::RuntimeError::InvalidBatch { .. })),
        "a row past the evaluated output rows is refused"
    );
    let short = injector.inject_with_context(
        &function,
        &[],
        &nervix_vm::RowSelection::All(2),
        span,
        at(0),
        nervix_vm::RowErrorMask::none(2),
    );
    assert!(
        matches!(short, Err(error) if matches!(error.current_context(), nervix_vm::RuntimeError::InvalidBatch { .. })),
        "a batch of another size than the evaluated output rows is refused"
    );
}

fn int64(values: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
    StdArc::new(Int64Array::from_iter(values))
}

fn float64(values: impl IntoIterator<Item = Option<f64>>) -> ArrayRef {
    StdArc::new(Float64Array::from_iter(values))
}

fn booleans(values: impl IntoIterator<Item = Option<bool>>) -> ArrayRef {
    StdArc::new(BooleanArray::from_iter(values))
}

fn strings(values: impl IntoIterator<Item = Option<&'static str>>) -> ArrayRef {
    StdArc::new(StringArray::from_iter(values))
}

fn f64_value(value: f64) -> Option<RuntimeValue> {
    Some(RuntimeValue::F64(OrderedFloat(value)))
}

#[test]
fn bolero_window_results_match_a_sliding_pair_with_failed_calculations() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(32)
        .for_each(|bytes: &[u8]| {
            let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .assured("a property runtime opens");
            let mut entropy = nervix_arbitrary::Entropy::new(bytes);
            let rows = [Some(-5), Some(5), Some(15), None, None]
                .into_iter()
                .chain((0..entropy.count(27)).map(|_| {
                    entropy.pick([None, Some(-10), Some(-5), Some(0), Some(5), Some(10)])
                }));
            runtime.block_on(check_sliding_pair_results(rows));
        });
}

async fn check_sliding_pair_results(rows: impl Iterator<Item = Option<i64>>) {
    let mut window = TestWindow::with_message_width(
        "SET ratio = 100 / SUM::<I64>(input.value)",
        &[optional("value", ParseAsType::I64)],
        &[optional("ratio", ParseAsType::I64)],
        Some(nonzero!(2_u64)),
    );
    let mut previous = None;
    for (position, value) in rows.enumerate() {
        nervix_primitives::task::consume_budget().await;
        let time = i64::try_from(position).assured("a case has at most 32 rows");
        let refusals = window.admit(vec![int64([value])], &[time]).await;
        assert!(refusals.is_empty(), "the arguments are valid: {refusals:?}");
        if let Some(prior) = previous {
            let divisor = [prior, value].into_iter().flatten().reduce(|left, right| {
                left.checked_add(right)
                    .assured("the generated readings are small")
            });
            let result = window.emit().await;
            if divisor == Some(0) {
                let error = result.expect_err("zero division must fail even for optional output");
                assert!(matches!(
                    error.current_context(),
                    WindowProcessorError::AggregateExprRow {
                        field,
                        reason: nervix_vm::SideErrorReason::DivisionByZero(_),
                    } if field == "ratio"
                ));
            } else {
                let result = result.expect("a valid division or a null sum produces a row");
                let expected = divisor
                    .and_then(|divisor| 100_i64.checked_div(divisor))
                    .map(RuntimeValue::I64);
                assert_eq!(batch_value(&result, "ratio"), expected);
            }
            advance_window(&mut window.state, Some(1), None, at(time));
        }
        let kept = window
            .state
            .entries
            .front()
            .expect("one row stays in the window");
        assert_eq!(window.state.entries.len(), 1);
        assert_eq!(
            row_value(&kept.record, "value"),
            value.map(RuntimeValue::I64)
        );
        previous = Some(value);
    }
}

#[nervix_primitives::test]
async fn sketches_merge_panes_expire_rows_and_restore_from_snapshot() {
    let mut window = TestWindow::new(
        "SET distinct_values = APPROX_COUNT_DISTINCT(input.value, 10), median_value = \
         APPROX_QUANTILE(input.value, 50, 128), frequent_values = APPROX_TOP_K(input.value, 2, 16)",
        &[optional("value", ParseAsType::I64)],
        &[
            field("distinct_values", ParseAsType::I64),
            optional("median_value", ParseAsType::F64),
            field(
                "frequent_values",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::I64),
                },
            ),
        ],
    );
    let refused = window
        .admit(
            vec![int64([Some(10), Some(10), Some(20), None])],
            &[0, 0, 1_000_000_000, 1_000_000_000],
        )
        .await;
    assert!(refused.is_empty(), "{refused:?}");
    let result = window.emitted().await;
    assert_eq!(
        batch_value(&result, "distinct_values"),
        Some(RuntimeValue::I64(2))
    );
    assert_eq!(batch_value(&result, "median_value"), f64_value(10.0));
    assert_eq!(
        batch_value(&result, "frequent_values"),
        Some(RuntimeValue::Vec(vec![
            RuntimeValue::I64(10),
            RuntimeValue::I64(20),
        ]))
    );

    let snapshot = window
        .state
        .to_snapshot(WindowCopy::Final, WindowSavePace::Interval)
        .assured("the admitted test window has valid snapshot state");
    window.state =
        WindowProcessorState::from_snapshot(&window.plan, window.input_schema.as_ref(), &snapshot)
            .assured("the snapshot came from the same validated window plan");
    let restored = window.emitted().await;
    assert_eq!(
        batch_value(&restored, "distinct_values"),
        Some(RuntimeValue::I64(2))
    );
    assert_eq!(
        batch_value(&restored, "frequent_values"),
        batch_value(&result, "frequent_values")
    );

    window.step(2, 1_000_000_000);
    let after_step = window.emitted().await;
    assert_eq!(
        batch_value(&after_step, "distinct_values"),
        Some(RuntimeValue::I64(1))
    );
    assert_eq!(batch_value(&after_step, "median_value"), f64_value(20.0));
    assert_eq!(
        batch_value(&after_step, "frequent_values"),
        Some(RuntimeValue::Vec(vec![RuntimeValue::I64(20)]))
    );

    window.step(1, 1_000_000_000);
    let null_only = window.emitted().await;
    assert_eq!(
        batch_value(&null_only, "distinct_values"),
        Some(RuntimeValue::I64(0))
    );
    assert_eq!(batch_value(&null_only, "median_value"), None);
    assert_eq!(
        batch_value(&null_only, "frequent_values"),
        Some(RuntimeValue::Vec(vec![]))
    );
}

#[nervix_primitives::test]
async fn sketch_window_rejects_pane_and_byte_budget_overruns_before_admission() {
    let mut window = TestWindow::new(
        "SET distinct_values = APPROX_COUNT_DISTINCT(input.value, 10)",
        &[field("value", ParseAsType::I64)],
        &[field("distinct_values", ParseAsType::I64)],
    );
    window.plan.max_state_bytes = NonZeroU64::new(1024);
    let refused = window.admit(vec![int64([Some(1)])], &[0]).await;
    assert!(
        refused
            .iter()
            .any(|reason| reason.contains("MAX STATE SIZE")),
        "{refused:?}"
    );
    assert!(window.state.entries.is_empty());

    window.plan.max_state_bytes = NonZeroU64::new(1_048_576);
    let refused = window
        .admit(
            vec![int64([Some(1), Some(2), Some(3), Some(4), Some(5)])],
            &[
                0,
                1_000_000_000,
                2_000_000_000,
                3_000_000_000,
                4_000_000_000,
            ],
        )
        .await;
    assert!(
        refused.iter().any(|reason| reason.contains("pane limit")),
        "{refused:?}"
    );
    assert!(window.state.entries.is_empty());
}

#[nervix_primitives::test]
async fn each_top_k_demand_charges_its_own_large_string_keys() {
    let input = &[field("value", ParseAsType::String)];
    let output = &[field(
        "frequent_values",
        ParseAsType::Vec {
            element: Box::new(ParseAsType::String),
        },
    )];
    let value = "x".repeat(40_000);
    let one_column: ArrayRef = StdArc::new(StringArray::from(vec![Some(value.as_str())]));
    let mut one = TestWindow::new(
        "SET frequent_values = APPROX_TOP_K(input.value, 1, 16)",
        input,
        output,
    );
    one.plan.max_state_bytes = NonZeroU64::new(200_000);
    assert!(one.admit(vec![one_column], &[0]).await.is_empty());

    let two_columns: ArrayRef = StdArc::new(StringArray::from(vec![Some(value.as_str())]));
    let mut two = TestWindow::new(
        "SET frequent_values = APPROX_TOP_K(input.value, 1, 16), other_values = \
         APPROX_TOP_K(input.value, 2, 16)",
        input,
        &[
            field(
                "frequent_values",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::String),
                },
            ),
            field(
                "other_values",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::String),
                },
            ),
        ],
    );
    two.plan.max_state_bytes = NonZeroU64::new(200_000);
    let refused = two.admit(vec![two_columns], &[0]).await;
    assert!(
        refused
            .iter()
            .any(|reason| reason.contains("MAX STATE SIZE")),
        "{refused:?}"
    );
    assert!(two.state.entries.is_empty());
}

#[nervix_primitives::test]
async fn sketch_snapshot_restores_at_the_admitted_state_limit() {
    let mut window = TestWindow::new(
        "SET distinct_values = APPROX_COUNT_DISTINCT(input.value, 10)",
        &[field("value", ParseAsType::I64)],
        &[field("distinct_values", ParseAsType::I64)],
    );
    let values = (0..100_i64).map(Some).collect::<Vec<_>>();
    let timestamps = vec![0_i64; values.len()];
    assert!(
        window
            .admit(vec![int64(values)], &timestamps)
            .await
            .is_empty()
    );
    let arguments = &window
        .state
        .entries
        .front()
        .verified("the test admitted one hundred rows")
        .row
        .arguments;
    let mut tight_plan = window.plan.clone();
    tight_plan.max_state_bytes = NonZeroU64::new(1);
    let error = window
        .state
        .check_admission(&tight_plan, Some(arguments), &[])
        .expect_err("one byte cannot hold a populated sketch window");
    let required = match error.current_context() {
        WindowProcessorError::StateBudgetExceeded { required, .. } => Some(*required),
        _ => None,
    }
    .verified("one byte fails only the populated window's byte allowance");
    tight_plan.max_state_bytes = NonZeroU64::new(
        u64::try_from(required).assured("one hundred test rows require fewer than 2^64 bytes"),
    );
    let snapshot = window
        .state
        .to_snapshot(WindowCopy::Final, WindowSavePace::Interval)
        .assured("the admitted test window has valid snapshot state");
    let restored =
        WindowProcessorState::from_snapshot(&tight_plan, window.input_schema.as_ref(), &snapshot)
            .assured("the admitted window fits its allowance after snapshot restore");
    assert_eq!(restored.entries.len(), window.state.entries.len());
}

#[nervix_primitives::test]
async fn quantile_sketch_refuses_non_finite_rows_without_exposing_values() {
    let mut window = TestWindow::new(
        "SET median_value = APPROX_QUANTILE(input.value, 50, 128)",
        &[field("value", ParseAsType::F64)],
        &[field("median_value", ParseAsType::F64)],
    );
    let refused = window
        .admit(
            vec![float64([Some(f64::NAN), Some(f64::INFINITY)])],
            &[0, 1],
        )
        .await;
    assert_eq!(refused.len(), 2);
    assert!(
        refused
            .iter()
            .all(|reason| reason.contains("finite floating-point arguments"))
    );
    assert!(
        refused
            .iter()
            .all(|reason| !reason.contains("NaN") && !reason.contains("inf"))
    );
    assert!(window.state.entries.is_empty());
}

#[nervix_primitives::test]
async fn statistics_follow_sliding_admission_and_retraction() {
    let mut window = TestWindow::new(
        "SET healthy_samples = COUNT_IF(input.healthy), all_healthy = BOOL_AND(input.healthy), \
         any_healthy = BOOL_OR(input.healthy), mean_value = AVG(input.value), value_var_samp = \
         VAR_SAMP(input.value), value_var_pop = VAR_POP(input.value), value_stddev_samp = \
         STDDEV_SAMP(input.value), load_covar_pop = COVAR_POP(input.value, input.load), \
         load_covar_samp = COVAR_SAMP(input.value, input.load), load_corr = CORR(input.value, \
         input.load), lowest_sensor = ARG_MIN(input.sensor, input.value), highest_sensor = \
         ARG_MAX(input.sensor, input.value)",
        &[
            field("sensor", ParseAsType::String),
            field("value", ParseAsType::I64),
            field("load", ParseAsType::F64),
            field("healthy", ParseAsType::Bool),
        ],
        &[
            field("healthy_samples", ParseAsType::I64),
            field("all_healthy", ParseAsType::Bool),
            field("any_healthy", ParseAsType::Bool),
            field("mean_value", ParseAsType::F64),
            optional("value_var_samp", ParseAsType::F64),
            field("value_var_pop", ParseAsType::F64),
            optional("value_stddev_samp", ParseAsType::F64),
            field("load_covar_pop", ParseAsType::F64),
            optional("load_covar_samp", ParseAsType::F64),
            optional("load_corr", ParseAsType::F64),
            field("lowest_sensor", ParseAsType::String),
            field("highest_sensor", ParseAsType::String),
        ],
    );
    let rows = [
        ("north", 2, 10.0, true),
        ("south", 8, 40.0, true),
        ("east", 5, 25.0, false),
        ("west", 8, 40.0, true),
        ("center", 5, 25.0, true),
        ("top", 2, 10.0, true),
    ];
    struct Expected {
        healthy_samples: i64,
        all_healthy: bool,
        mean: f64,
        var_samp: f64,
        var_pop: f64,
        covar_pop: f64,
        covar_samp: f64,
        lowest: &'static str,
        highest: &'static str,
    }
    let windows = [
        Expected {
            healthy_samples: 2,
            all_healthy: false,
            mean: 5.0,
            var_samp: 9.0,
            var_pop: 6.0,
            covar_pop: 30.0,
            covar_samp: 45.0,
            lowest: "north",
            highest: "south",
        },
        Expected {
            healthy_samples: 2,
            all_healthy: false,
            mean: 7.0,
            var_samp: 3.0,
            var_pop: 2.0,
            covar_pop: 10.0,
            covar_samp: 15.0,
            lowest: "east",
            highest: "south",
        },
        Expected {
            healthy_samples: 2,
            all_healthy: false,
            mean: 6.0,
            var_samp: 3.0,
            var_pop: 2.0,
            covar_pop: 10.0,
            covar_samp: 15.0,
            lowest: "east",
            highest: "west",
        },
        Expected {
            healthy_samples: 3,
            all_healthy: true,
            mean: 5.0,
            var_samp: 9.0,
            var_pop: 6.0,
            covar_pop: 30.0,
            covar_samp: 45.0,
            lowest: "top",
            highest: "west",
        },
    ];
    let mut emitted = 0;
    for (index, (sensor, value, load, healthy)) in rows.into_iter().enumerate() {
        let timestamp = i64::try_from(index).expect("few test rows");
        let refused = window
            .admit(
                vec![
                    strings([Some(sensor)]),
                    int64([Some(value)]),
                    float64([Some(load)]),
                    booleans([Some(healthy)]),
                ],
                &[timestamp],
            )
            .await;
        assert!(refused.is_empty());
        if window.state.entries.len() < 3 {
            continue;
        }
        let expected = &windows[emitted];
        let record = window.emitted().await;
        assert_eq!(
            batch_value(&record, "healthy_samples"),
            Some(RuntimeValue::I64(expected.healthy_samples))
        );
        assert_eq!(
            batch_value(&record, "all_healthy"),
            Some(RuntimeValue::Bool(expected.all_healthy))
        );
        assert_eq!(
            batch_value(&record, "any_healthy"),
            Some(RuntimeValue::Bool(true))
        );
        assert_eq!(batch_value(&record, "mean_value"), f64_value(expected.mean));
        assert_eq!(
            batch_value(&record, "value_var_samp"),
            f64_value(expected.var_samp)
        );
        assert_eq!(
            batch_value(&record, "value_var_pop"),
            f64_value(expected.var_pop)
        );
        assert_eq!(
            batch_value(&record, "value_stddev_samp"),
            f64_value(expected.var_samp.sqrt())
        );
        assert_eq!(
            batch_value(&record, "load_covar_pop"),
            f64_value(expected.covar_pop)
        );
        assert_eq!(
            batch_value(&record, "load_covar_samp"),
            f64_value(expected.covar_samp)
        );
        assert_eq!(batch_value(&record, "load_corr"), f64_value(1.0));
        assert_eq!(
            batch_value(&record, "lowest_sensor"),
            Some(RuntimeValue::String(expected.lowest.to_string()))
        );
        assert_eq!(
            batch_value(&record, "highest_sensor"),
            Some(RuntimeValue::String(expected.highest.to_string()))
        );
        emitted += 1;
        window.step(1, timestamp);
    }
    assert_eq!(emitted, windows.len());
}

#[nervix_primitives::test]
async fn null_arguments_contribute_nothing_and_undefined_results_are_typed_nulls() {
    let set = "SET samples = COUNT(input.value), total = SUM(input.value), mean_value = \
               AVG(input.value), lowest = MIN(input.value), first_value = FIRST(input.value), \
               value_var_samp = VAR_SAMP(input.value), healthy_samples = COUNT_IF(input.healthy), \
               all_healthy = BOOL_AND(input.healthy), lowest_label = ARG_MIN(input.label, \
               input.value), correlation = CORR(input.value, input.value)";
    let input = [
        optional("value", ParseAsType::I64),
        optional("healthy", ParseAsType::Bool),
        optional("label", ParseAsType::String),
    ];
    let output = [
        field("samples", ParseAsType::I64),
        optional("total", ParseAsType::I64),
        optional("mean_value", ParseAsType::F64),
        optional("lowest", ParseAsType::I64),
        optional("first_value", ParseAsType::I64),
        optional("value_var_samp", ParseAsType::F64),
        field("healthy_samples", ParseAsType::I64),
        optional("all_healthy", ParseAsType::Bool),
        optional("lowest_label", ParseAsType::String),
        optional("correlation", ParseAsType::F64),
    ];

    let mut sparse = TestWindow::new(set, &input, &output);
    sparse
        .admit(
            vec![
                int64([None, Some(4), Some(10)]),
                booleans([None, Some(true), Some(false)]),
                strings([Some("missing"), None, Some("ten")]),
            ],
            &[1, 2, 3],
        )
        .await;
    let record = sparse.emitted().await;
    assert_eq!(batch_value(&record, "samples"), Some(RuntimeValue::I64(3)));
    assert_eq!(batch_value(&record, "total"), Some(RuntimeValue::I64(14)));
    assert_eq!(batch_value(&record, "mean_value"), f64_value(7.0));
    assert_eq!(batch_value(&record, "lowest"), Some(RuntimeValue::I64(4)));
    assert_eq!(
        batch_value(&record, "first_value"),
        Some(RuntimeValue::I64(4))
    );
    assert_eq!(batch_value(&record, "value_var_samp"), f64_value(18.0));
    assert_eq!(
        batch_value(&record, "healthy_samples"),
        Some(RuntimeValue::I64(1))
    );
    assert_eq!(
        batch_value(&record, "all_healthy"),
        Some(RuntimeValue::Bool(false))
    );
    assert_eq!(
        batch_value(&record, "lowest_label"),
        Some(RuntimeValue::String("ten".to_string()))
    );
    assert_eq!(batch_value(&record, "correlation"), f64_value(1.0));

    let mut empty = TestWindow::new(set, &input, &output);
    empty
        .admit(
            vec![
                int64([None, None]),
                booleans([None, None]),
                strings([None, Some("orphan")]),
            ],
            &[1, 2],
        )
        .await;
    let record = empty.emitted().await;
    assert_eq!(batch_value(&record, "samples"), Some(RuntimeValue::I64(2)));
    assert_eq!(
        batch_value(&record, "healthy_samples"),
        Some(RuntimeValue::I64(0))
    );
    for field in [
        "total",
        "mean_value",
        "lowest",
        "first_value",
        "value_var_samp",
        "all_healthy",
        "lowest_label",
        "correlation",
    ] {
        assert_eq!(batch_value(&record, field), None, "{field} should be null");
    }
}

#[nervix_primitives::test]
async fn rows_with_non_finite_statistic_arguments_are_refused_before_admission() {
    let mut window = TestWindow::new(
        "SET mean_reading = AVG(input.reading), highest = MAX(input.reading), samples = \
         COUNT(input.reading)",
        &[field("reading", ParseAsType::F64)],
        &[
            field("mean_reading", ParseAsType::F64),
            field("highest", ParseAsType::F64),
            field("samples", ParseAsType::I64),
        ],
    );
    let refused = window
        .admit(
            vec![float64([
                Some(1.0),
                Some(f64::NAN),
                Some(3.0),
                Some(f64::INFINITY),
            ])],
            &[1, 2, 3, 4],
        )
        .await;
    assert_eq!(
        refused,
        vec![
            "AVG requires finite floating-point arguments".to_string(),
            "AVG requires finite floating-point arguments".to_string(),
        ]
    );
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "mean_reading"), f64_value(2.0));
    assert_eq!(batch_value(&record, "highest"), f64_value(3.0));
    assert_eq!(batch_value(&record, "samples"), Some(RuntimeValue::I64(2)));
}

#[nervix_primitives::test]
async fn argument_evaluation_failures_refuse_only_their_rows_in_one_vm_execution() {
    let mut window = TestWindow::new(
        "SET adjusted_total = SUM(120 / input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("adjusted_total", ParseAsType::I64)],
    );
    WINDOW_ARGUMENT_VM_EXECUTIONS.with(|executions| executions.set(0));
    let refused = window
        .admit(vec![int64([Some(10), Some(0), Some(30)])], &[1, 2, 3])
        .await;
    assert_eq!(
        WINDOW_ARGUMENT_VM_EXECUTIONS.with(std::cell::Cell::get),
        1,
        "all input rows must share one aggregate-argument VM execution"
    );
    assert_eq!(refused.len(), 1);
    assert!(
        refused[0].contains("division_by_zero"),
        "the failed row should carry the division_by_zero side error, got {refused:?}"
    );
    assert_eq!(window.state.entries.len(), 2);
    let record = window.emitted().await;
    assert_eq!(
        batch_value(&record, "adjusted_total"),
        Some(RuntimeValue::I64(16))
    );
}

#[nervix_primitives::test]
async fn integer_sums_are_exact_through_retraction_and_report_overflow_of_their_type() {
    let mut window = TestWindow::new(
        "SET total = SUM(input.value)",
        &[field("value", ParseAsType::I64)],
        &[field("total", ParseAsType::I64)],
    );
    window
        .admit(vec![int64([Some(i64::MAX), Some(1)])], &[1, 2])
        .await;
    let overflow = window
        .emit()
        .await
        .expect_err("MAX + 1 does not fit an I64 sum");
    assert!(matches!(
        overflow.current_context(),
        WindowProcessorError::SumOverflow { .. }
    ));
    window.step(1, 3);
    window.admit(vec![int64([Some(-1)])], &[3]).await;
    let record = window.emitted().await;
    assert_eq!(
        batch_value(&record, "total"),
        Some(RuntimeValue::I64(0)),
        "a sum that returns to zero is zero, not an empty window"
    );
}

#[nervix_primitives::test]
async fn float_sums_forget_an_evicted_outlier_exactly() {
    let mut window = TestWindow::new(
        "SET total = SUM(input.reading), mean_reading = AVG(input.reading), spread = \
         VAR_POP(input.reading)",
        &[field("reading", ParseAsType::F64)],
        &[
            field("total", ParseAsType::F64),
            field("mean_reading", ParseAsType::F64),
            field("spread", ParseAsType::F64),
        ],
    );
    window
        .admit(vec![float64([Some(1e16), Some(1.0)])], &[1, 2])
        .await;
    window.step(1, 2);
    window.admit(vec![float64([Some(3.0)])], &[3]).await;
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "total"), f64_value(4.0));
    assert_eq!(batch_value(&record, "mean_reading"), f64_value(2.0));
    assert_eq!(batch_value(&record, "spread"), f64_value(1.0));
}

#[nervix_primitives::test]
async fn extremes_prefer_the_earliest_row_and_order_arrival_by_watermark() {
    let mut window = TestWindow::new(
        "SET lowest_label = ARG_MIN(input.label, input.value), highest_label = \
         ARG_MAX(input.label, input.value), lowest = MIN(input.value), first_label = \
         FIRST(input.label), last_label = LAST(input.label)",
        &[
            field("label", ParseAsType::String),
            field("value", ParseAsType::I64),
        ],
        &[
            field("lowest_label", ParseAsType::String),
            field("highest_label", ParseAsType::String),
            field("lowest", ParseAsType::I64),
            field("first_label", ParseAsType::String),
            field("last_label", ParseAsType::String),
        ],
    );
    window
        .admit(
            vec![
                strings([Some("a"), Some("b"), Some("c"), Some("d")]),
                int64([Some(5), Some(1), Some(9), Some(1)]),
            ],
            &[30, 10, 20, 40],
        )
        .await;
    let string = |value: &str| Some(RuntimeValue::String(value.to_string()));
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "lowest_label"), string("b"));
    assert_eq!(batch_value(&record, "highest_label"), string("c"));
    assert_eq!(batch_value(&record, "lowest"), Some(RuntimeValue::I64(1)));
    assert_eq!(batch_value(&record, "first_label"), string("b"));
    assert_eq!(batch_value(&record, "last_label"), string("d"));

    window.step(2, 40);
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "lowest_label"), string("d"));
    assert_eq!(batch_value(&record, "highest_label"), string("c"));
    assert_eq!(batch_value(&record, "first_label"), string("c"));
}

#[nervix_primitives::test]
async fn admission_runs_end_at_the_row_that_fills_the_window() {
    let mut window = TestWindow::new(
        "SET samples = COUNT(input.value)",
        &[field("value", ParseAsType::I64)],
        &[field("samples", ParseAsType::I64)],
    );
    window
        .admit(vec![int64([Some(1), Some(2)])], &[1_000, 2_000])
        .await;
    let pending = |timestamps: &[i64]| {
        let values = int64(timestamps.iter().map(|_| Some(0)));
        let schema = window.input_schema.arrow_schema();
        let batch = RecordBatch::try_new(StdArc::clone(&schema), vec![values])
            .expect("the pending rows match the input schema");
        let carrier = Arc::new(
            RuntimeRecordBatch::from_record_batch(schema, batch)
                .expect("the pending rows form a relay batch"),
        );
        timestamps
            .iter()
            .enumerate()
            .map(|(row, timestamp)| WindowAdmission {
                message: RelayMessage {
                    key: None,
                    record: RuntimeRow::new(
                        carrier.clone(),
                        row,
                        RuntimeRecordMetadata::from_ingested_at_watermarks(
                            at(*timestamp),
                            at(*timestamp),
                        ),
                    )
                    .expect("every pending row is inside its batch"),
                    acks: AckSet::empty(),
                },
                row,
            })
            .collect::<VecDeque<_>>()
    };
    let three = pending(&[3_000, 4_000, 5_000]);
    assert_eq!(window.state.admission_run_len(&three, Some(3), None), 1);
    assert_eq!(window.state.admission_run_len(&three, Some(10), None), 3);
    assert_eq!(
        window
            .state
            .admission_run_len(&three, None, Some(Duration::from_nanos(3_500))),
        3,
        "the row at 5_000 is the first one 3_500 or more after the window's first row at 1_000"
    );
    assert_eq!(
        window
            .state
            .admission_run_len(&three, None, Some(Duration::from_nanos(2_500))),
        2,
        "the row at 4_000 is the first one 2_500 or more after the window's first row at 1_000"
    );
    let early = pending(&[500, 600]);
    assert_eq!(
        window
            .state
            .admission_run_len(&early, None, Some(Duration::from_nanos(1_000))),
        2
    );
}

#[nervix_primitives::test]
async fn a_window_confirms_each_row_as_it_takes_it_in_and_keeps_the_row_as_state() {
    let mut window = TestWindow::new(
        "SET total = SUM(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[optional("total", ParseAsType::I64)],
    );
    let tracker = Arc::new(AckRootTracker::default());
    let (first, first_outcome) = AckSet::tracked_root(Arc::clone(&tracker));
    let (second, second_outcome) = AckSet::tracked_root(Arc::clone(&tracker));
    let refused = window
        .admit_acknowledged(
            vec![int64([Some(1), Some(2)])],
            &[1, 2],
            vec![first, second],
        )
        .await;
    assert!(refused.is_empty(), "{refused:?}");
    assert_eq!(
        first_outcome.wait().await,
        AckOutcome::Ack,
        "the window confirms a row as it takes it in"
    );
    assert_eq!(second_outcome.wait().await, AckOutcome::Ack);
    assert_eq!(
        tracker.outstanding(),
        0,
        "a retained row holds no acknowledgement, so nothing waits for the window to step"
    );
    assert_eq!(
        window.state.entries.len(),
        2,
        "the confirmed rows stay in the window"
    );
    assert_eq!(
        batch_value(&window.emitted().await, "total"),
        Some(RuntimeValue::I64(3)),
        "the window computes over the rows it confirmed"
    );

    // Stepping past a row, or ending the branch, answers nothing: the rows were answered.
    advance_window(&mut window.state, Some(1), None, at(3));
    assert_eq!(window.state.entries.len(), 1);
    window.state = WindowProcessorState::new(&window.plan, 1);
    assert_eq!(tracker.outstanding(), 0);
}

#[nervix_primitives::test]
async fn a_window_result_starts_its_own_root_that_the_domain_counts_until_it_resolves() {
    let tracker = Arc::new(AckRootTracker::default());
    let roots = NewRowRoots::new(Arc::clone(&tracker), None);
    let result = roots.start(WorkOrigin::Accepted);
    assert_eq!(
        tracker.outstanding(),
        1,
        "a result in motion is counted, so a drain waits for it"
    );
    result.no_ack("a downstream failure");
    assert_eq!(
        tracker.outstanding(),
        0,
        "a failed result is counted no longer and reaches no row the window confirmed"
    );
    let delivered = roots.start(WorkOrigin::Accepted);
    delivered.ack_success();
    assert_eq!(tracker.outstanding(), 0);
}

#[nervix_primitives::test]
async fn restored_windows_answer_every_aggregate_as_before_they_were_published() {
    let set = "SET count = COUNT(input.latency), total = SUM(input.latency), first_latency = \
               FIRST(input.latency), highest = MAX(input.latency), mean_latency = \
               AVG(input.latency), healthy = BOOL_AND(input.healthy), p0 = \
               PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '2s')";
    let input = [
        field("latency", ParseAsType::I64),
        field("healthy", ParseAsType::Bool),
    ];
    let output = [
        field("count", ParseAsType::I64),
        field("total", ParseAsType::I64),
        field("first_latency", ParseAsType::I64),
        field("highest", ParseAsType::I64),
        field("mean_latency", ParseAsType::F64),
        field("healthy", ParseAsType::Bool),
        field("p0", ParseAsType::F64),
    ];
    let mut window = TestWindow::new(set, &input, &output);
    window
        .admit(
            vec![
                int64([Some(10), Some(30), Some(90)]),
                booleans([Some(true), Some(false), Some(true)]),
            ],
            &[10, 20, 30],
        )
        .await;
    window.step(1, 30);
    window
        .admit(vec![int64([Some(50)]), booleans([Some(true)])], &[40])
        .await;
    let before = window.emitted().await;

    let snapshot = window
        .state
        .to_snapshot(WindowCopy::Final, WindowSavePace::Interval)
        .expect("the window should publish");
    let restored =
        WindowProcessorState::from_snapshot(&window.plan, window.input_schema.as_ref(), &snapshot)
            .expect("the published window should restore");
    assert_eq!(restored.entries.len(), 3);
    assert_eq!(restored.next_sequence, window.state.next_sequence);
    assert_eq!(
        restored.next_timeout_deadline(),
        window.state.next_timeout_deadline(),
        "the histogram's delayed removal survives publication"
    );
    window.state = restored;
    let after = window.emitted().await;
    for field in [
        "count",
        "total",
        "first_latency",
        "highest",
        "mean_latency",
        "healthy",
        "p0",
    ] {
        assert_eq!(
            batch_value(&after, field),
            batch_value(&before, field),
            "{field} should survive restoring the published window"
        );
    }
    assert_eq!(batch_value(&after, "p0"), f64_value(15.0));
}

#[nervix_primitives::test]
async fn window_aggregate_evaluator_computes_vm_expression_percentile_and_array() {
    let mut window = TestWindow::new(
        "SET count = COUNT(input.latency), adjusted_count = COUNT(input.latency) + 2, p50 = \
         PERCENTILE_LINEAR_HISTOGRAM(input.latency, 50, 10, 0, 100, '2s'), latencies = \
         [PERCENTILE_LINEAR_HISTOGRAM(input.latency, 50, 10, 0, 100, '2s'), \
         PERCENTILE_LINEAR_HISTOGRAM(input.latency, 100, 10, 0, 100, '2s')], observed_at = now()",
        &[field("latency", ParseAsType::F64)],
        &[
            field("count", ParseAsType::I64),
            field("adjusted_count", ParseAsType::I64),
            field("p50", ParseAsType::F64),
            field(
                "latencies",
                ParseAsType::Array {
                    element: Box::new(ParseAsType::F64),
                    len: nonzero!(2u32),
                },
            ),
            field("observed_at", ParseAsType::Datetime),
        ],
    );
    window
        .admit(
            vec![float64([Some(10.0), Some(20.0), Some(30.0)])],
            &[1, 2, 3],
        )
        .await;
    let record = window.emitted().await;

    assert_eq!(batch_value(&record, "count"), Some(RuntimeValue::I64(3)));
    assert_eq!(
        batch_value(&record, "adjusted_count"),
        Some(RuntimeValue::I64(5))
    );
    assert_eq!(batch_value(&record, "p50"), f64_value(25.0));
    assert_eq!(
        batch_value(&record, "latencies"),
        Some(RuntimeValue::Array(vec![
            RuntimeValue::F64(OrderedFloat(25.0)),
            RuntimeValue::F64(OrderedFloat(35.0)),
        ]))
    );
    assert_eq!(
        batch_value(&record, "observed_at"),
        Some(RuntimeValue::Datetime(at(42).as_datetime().fixed_offset()))
    );
}

#[nervix_primitives::test]
async fn window_linear_histogram_percentiles_share_accumulator_by_config() {
    let mut window = TestWindow::new(
        "SET p50 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 50, 10, 0, 100, '2s'), p90 = \
         PERCENTILE_LINEAR_HISTOGRAM(input.latency, 90, 10, 0, 100, '2s'), p50_other_range = \
         PERCENTILE_LINEAR_HISTOGRAM(input.latency, 50, 10, 0, 200, '2s')",
        &[field("latency", ParseAsType::I64)],
        &[
            field("p50", ParseAsType::F64),
            field("p90", ParseAsType::F64),
            field("p50_other_range", ParseAsType::F64),
        ],
    );
    assert_eq!(
        window.state.accumulators.len(),
        2,
        "same input and histogram config should share one accumulator"
    );
    window
        .admit(vec![int64([Some(10), Some(20), Some(30)])], &[1, 2, 3])
        .await;
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "p50"), f64_value(25.0));
    assert_eq!(batch_value(&record, "p90"), f64_value(35.0));
    assert_eq!(batch_value(&record, "p50_other_range"), f64_value(30.0));
}

#[nervix_primitives::test]
async fn window_advance_removes_step_messages() {
    let mut window = TestWindow::new(
        "SET count = COUNT(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("count", ParseAsType::I64)],
    );
    window
        .admit(vec![int64((0..5).map(Some))], &[1, 2, 3, 4, 5])
        .await;

    advance_window(&mut window.state, Some(2), None, at(5));

    assert_eq!(window.state.entries.len(), 3);
    assert_eq!(
        window.state.entries.front().map(|entry| entry.row.sequence),
        Some(2)
    );
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "count"), Some(RuntimeValue::I64(3)));
}

#[nervix_primitives::test]
async fn window_advance_steps_by_duration_after_messages() {
    let mut window = TestWindow::new(
        "SET count = COUNT(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("count", ParseAsType::I64)],
    );
    window
        .admit(vec![int64((0..5).map(Some))], &[0, 10, 20, 30, 40])
        .await;

    advance_window(
        &mut window.state,
        Some(1),
        Some(Duration::from_nanos(15)),
        at(40),
    );

    assert_eq!(
        window
            .state
            .entries
            .front()
            .map(|entry| entry.row.timestamp),
        Some(at(30)),
        "one message steps past 0, then the duration steps past everything before 10 + 15"
    );
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "count"), Some(RuntimeValue::I64(2)));
}

#[nervix_primitives::test]
async fn linear_histogram_zero_delay_removes_step_values_immediately() {
    let mut window = TestWindow::new(
        "SET p0 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '0ms')",
        &[field("latency", ParseAsType::I64)],
        &[field("p0", ParseAsType::F64)],
    );
    window
        .admit(vec![int64([Some(10), Some(90)])], &[0, 1_000_000_000])
        .await;
    advance_window(&mut window.state, Some(1), None, at(1_000_000_000));
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "p0"), f64_value(95.0));
}

#[nervix_primitives::test]
async fn linear_histogram_delay_retains_removed_step_values_until_expired() {
    let mut window = TestWindow::new(
        "SET p0 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '2s')",
        &[field("latency", ParseAsType::I64)],
        &[field("p0", ParseAsType::F64)],
    );
    window
        .admit(vec![int64([Some(10), Some(90)])], &[0, 1_000_000_000])
        .await;
    advance_window(&mut window.state, Some(1), None, at(1_000_000_000));
    let retained = window.emitted().await;
    assert_eq!(batch_value(&retained, "p0"), f64_value(15.0));

    let published = window
        .state
        .to_snapshot(WindowCopy::Final, WindowSavePace::Interval)
        .assured("the admitted histogram has valid snapshot state");
    let executor = Executor::default();
    let sealed =
        super::super::window_state::encode_window_processor_snapshot(&published, 7, &executor)
            .await
            .assured("the histogram state fits a bounded snapshot section");
    let arguments = WindowArgumentColumns::snapshot_schema(&window.plan);
    let restored = super::super::window_state::decode_window_processor_snapshot(
        &sealed,
        &executor,
        super::super::window_state::WindowSnapshotSchemas {
            input: &window.input_schema.arrow_schema(),
            arguments: &arguments,
        },
        window.state.incarnation,
    )
    .await
    .assured("the same histogram plan opens its sealed state")
    .assured("the saved branch lifetime matches the active one");
    window.state =
        WindowProcessorState::from_snapshot(&window.plan, window.input_schema.as_ref(), &restored)
            .assured("the sealed histogram restores its retained and delayed values");
    let after_restore = window.emitted().await;
    assert_eq!(batch_value(&after_restore, "p0"), f64_value(15.0));

    window
        .admit(vec![int64([Some(90)])], &[2_000_000_000])
        .await;
    let still_retained = window.emitted().await;
    assert_eq!(batch_value(&still_retained, "p0"), f64_value(15.0));

    window
        .admit(vec![int64([Some(90)])], &[4_000_000_000])
        .await;
    let expired = window.emitted().await;
    assert_eq!(batch_value(&expired, "p0"), f64_value(95.0));
}

#[nervix_primitives::test]
async fn linear_histogram_delay_exposes_timeout_deadline_without_new_messages() {
    let mut window = TestWindow::new(
        "SET p0 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '2s')",
        &[field("latency", ParseAsType::I64)],
        &[field("p0", ParseAsType::F64)],
    );
    window
        .admit(vec![int64([Some(10), Some(90)])], &[0, 1_000_000_000])
        .await;
    advance_window(&mut window.state, Some(1), None, at(1_000_000_000));
    assert_eq!(
        window.state.next_timeout_deadline(),
        Some(at(3_000_000_000))
    );

    assert!(!window.state.purge_timeouts(at(2_999_999_999)));
    assert!(window.state.purge_timeouts(at(3_000_000_000)));
    assert_eq!(window.state.next_timeout_deadline(), None);

    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "p0"), f64_value(95.0));
}

#[nervix_primitives::test]
async fn window_aggregate_state_updates_first_last_min_max_and_sum() {
    let mut window = TestWindow::new(
        "SET first_latency = FIRST(input.latency), last_latency = LAST(input.latency), \
         min_latency = MIN(input.latency), max_latency = MAX(input.latency), total_latency = \
         SUM(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[
            field("first_latency", ParseAsType::I64),
            field("last_latency", ParseAsType::I64),
            field("min_latency", ParseAsType::I64),
            field("max_latency", ParseAsType::I64),
            field("total_latency", ParseAsType::I64),
        ],
    );
    assert_eq!(
        window.state.accumulators.len(),
        3,
        "FIRST/LAST and MIN/MAX should each share one physical structure"
    );
    window
        .admit(vec![int64([Some(30), Some(10), Some(20)])], &[1, 2, 3])
        .await;
    let record = window.emitted().await;
    assert_eq!(
        batch_value(&record, "first_latency"),
        Some(RuntimeValue::I64(30))
    );
    assert_eq!(
        batch_value(&record, "last_latency"),
        Some(RuntimeValue::I64(20))
    );
    assert_eq!(
        batch_value(&record, "min_latency"),
        Some(RuntimeValue::I64(10))
    );
    assert_eq!(
        batch_value(&record, "max_latency"),
        Some(RuntimeValue::I64(30))
    );
    assert_eq!(
        batch_value(&record, "total_latency"),
        Some(RuntimeValue::I64(60))
    );

    advance_window(&mut window.state, Some(1), None, at(3));
    let record = window.emitted().await;
    assert_eq!(
        batch_value(&record, "first_latency"),
        Some(RuntimeValue::I64(10))
    );
    assert_eq!(
        batch_value(&record, "last_latency"),
        Some(RuntimeValue::I64(20))
    );
    assert_eq!(
        batch_value(&record, "min_latency"),
        Some(RuntimeValue::I64(10))
    );
    assert_eq!(
        batch_value(&record, "max_latency"),
        Some(RuntimeValue::I64(20))
    );
    assert_eq!(
        batch_value(&record, "total_latency"),
        Some(RuntimeValue::I64(30))
    );
}

#[nervix_primitives::test]
async fn accepted_work_window_keeps_rows_and_accumulators_while_waiting() {
    let executor = single_worker_executor();
    let mut window = TestWindow::with_settings(
        "SET total_latency = SUM(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("total_latency", ParseAsType::I64)],
        None,
        offloaded_vm_settings(),
    );
    window.executor = executor.clone();
    let refused = accepted_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        window.admit(
            vec![int64((0..1025).map(|_| Some(1)))],
            &(1..=1025).collect::<Vec<_>>(),
        ),
    )
    .await;
    assert!(refused.is_empty());
    assert_eq!(window.state.entries.len(), 1025);
    let output = accepted_zero_charge_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        window.emit(),
    )
    .await
    .assured("the window emits after worker room frees");
    assert_eq!(
        batch_value(&output, "total_latency"),
        Some(RuntimeValue::I64(1025))
    );
    assert_eq!(window.state.entries.len(), 1025);
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    // The node's total also counts the emitted batch this test still holds.
    let total_before_waiting = executor.snapshot().data.total_bytes;
    let mut waiting = Box::pin(window.admit(vec![int64([Some(100)])], &[1026]));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    assert_eq!(
        window.state.entries.len(),
        1025,
        "abandoning a wait does not partially admit rows"
    );
    assert_eq!(
        executor.snapshot().data.total_bytes,
        total_before_waiting,
        "abandoning a wait gives back everything it took"
    );
    filled.release().await;
}

#[nervix_primitives::test]
async fn accepted_work_window_emission_keeps_rows_and_accumulators_while_waiting() {
    let executor = single_worker_executor();
    let mut window = TestWindow::with_settings(
        "SET total_latency = SUM(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("total_latency", ParseAsType::I64)],
        None,
        offloaded_vm_settings(),
    );
    window.executor = executor.clone();
    assert!(
        window
            .admit(vec![int64([Some(10), Some(20)])], &[1, 2])
            .await
            .is_empty()
    );
    let output = accepted_zero_charge_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        window.emit(),
    )
    .await
    .assured("the retained window emits after room frees");
    assert_eq!(
        batch_value(&output, "total_latency"),
        Some(RuntimeValue::I64(30))
    );
    assert_eq!(window.state.entries.len(), 2);
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    // The node's total also counts the emitted batch this test still holds.
    let total_before_waiting = executor.snapshot().data.total_bytes;
    let mut waiting = Box::pin(window.emit());
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    assert_eq!(window.state.entries.len(), 2);
    assert_eq!(
        executor.snapshot().data.total_bytes,
        total_before_waiting,
        "abandoning a wait gives back everything it took"
    );
    filled.release().await;
}

#[nervix_primitives::test]
async fn identical_event_times_share_one_window_until_domain_completion() {
    let mut window = TestWindow::new(
        "SET total = SUM(input.value), samples = COUNT(input.value)",
        &[field("value", ParseAsType::I64)],
        &[
            field("total", ParseAsType::I64),
            field("samples", ParseAsType::I64),
        ],
    );
    let refused = window
        .admit(vec![int64([Some(100), Some(200)])], &[0, 0])
        .await;
    assert!(refused.is_empty(), "{refused:?}");

    let width = Duration::from_millis(30);
    assert_eq!(
        window_next_deadline(&window.state, Some(width)),
        Some(at(30_000_000))
    );
    assert!(!window_width_met(
        &window.state,
        None,
        Some(width),
        at(29_999_999)
    ));
    assert!(window_width_met(
        &window.state,
        None,
        Some(width),
        at(30_000_000)
    ));

    let emitted_at = at(90_000_000);
    assert!(window_width_met(
        &window.state,
        None,
        Some(width),
        emitted_at
    ));
    let record = window.emitted().await;
    assert_eq!(batch_value(&record, "total"), Some(RuntimeValue::I64(300)));
    assert_eq!(batch_value(&record, "samples"), Some(RuntimeValue::I64(2)));
    let metadata = window_output_metadata(&window.state, emitted_at)
        .assured("the test admitted two rows with supported timestamps");
    assert_eq!(metadata.ingested_at_low_watermark(), at(0));
    assert_eq!(metadata.ingested_at_high_watermark(), emitted_at);

    advance_window(&mut window.state, None, Some(width), emitted_at);
    assert!(window.state.entries.is_empty());
}

#[nervix_primitives::test]
async fn combined_window_completes_at_either_width_boundary() {
    let mut window = TestWindow::new(
        "SET total = SUM(input.value), samples = COUNT(input.value)",
        &[field("value", ParseAsType::I64)],
        &[
            field("total", ParseAsType::I64),
            field("samples", ParseAsType::I64),
        ],
    );
    let width = Duration::from_secs(3);
    window.admit(vec![int64([Some(1), Some(2)])], &[0, 0]).await;
    assert_eq!(
        window_next_deadline(&window.state, Some(width)),
        Some(at(3_000_000_000))
    );
    assert!(!window_width_met(
        &window.state,
        Some(3),
        Some(width),
        at(2_999_999_999)
    ));
    assert!(window_width_met(
        &window.state,
        Some(3),
        Some(width),
        at(3_000_000_000)
    ));
    let timed = window.emitted().await;
    assert_eq!(batch_value(&timed, "total"), Some(RuntimeValue::I64(3)));
    assert_eq!(batch_value(&timed, "samples"), Some(RuntimeValue::I64(2)));
    advance_window(&mut window.state, Some(3), Some(width), at(3_000_000_000));
    assert!(window.state.entries.is_empty());

    window
        .admit(
            vec![int64([Some(1), Some(2), Some(3)])],
            &[4_000_000_000; 3],
        )
        .await;
    assert_eq!(
        window_next_deadline(&window.state, Some(width)),
        Some(at(7_000_000_000))
    );
    assert!(window_width_met(
        &window.state,
        Some(3),
        Some(width),
        at(4_000_000_000)
    ));
    let counted = window.emitted().await;
    assert_eq!(batch_value(&counted, "total"), Some(RuntimeValue::I64(6)));
    assert_eq!(batch_value(&counted, "samples"), Some(RuntimeValue::I64(3)));
}

#[test]
fn window_message_timestamp_uses_low_watermark() {
    let message = RelayMessage {
        key: None,
        record: crate::runtime_schema::test_runtime_row([]).with_metadata(
            RuntimeRecordMetadata::from_ingested_at_watermarks(at(10), at(20)),
        ),
        acks: AckSet::empty(),
    };

    assert_eq!(message_timestamp(&message), at(10));
}

#[nervix_primitives::test]
async fn window_output_metadata_uses_window_low_and_emit_high_watermark() {
    let mut window = TestWindow::new(
        "SET count = COUNT(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("count", ParseAsType::I64)],
    );
    window
        .admit(vec![int64([Some(1), Some(2), Some(3)])], &[30, 10, 20])
        .await;

    let metadata = window_output_metadata(&window.state, at(40))
        .expect("non-empty window should emit metadata");

    assert_eq!(metadata.ingested_at_low_watermark(), at(10));
    assert_eq!(metadata.ingested_at_high_watermark(), at(40));
}

/// The message a failed operation reports to the processor that called it.
fn failure<T, C: error_stack::Context>(result: error_stack::Result<T, C>) -> String {
    let Err(error) = result else {
        panic!("the operation must fail");
    };
    error.current_context().to_string()
}

#[nervix_primitives::test]
async fn restoring_a_window_rejects_snapshots_that_disagree_with_its_plan() {
    let mut window = TestWindow::new(
        "SET count = COUNT(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("count", ParseAsType::I64)],
    );
    window
        .admit(vec![int64([Some(10), Some(20)])], &[1, 2])
        .await;
    let snapshot = window
        .state
        .to_snapshot(WindowCopy::Final, WindowSavePace::Interval)
        .expect("the window should publish");
    let wider = TestWindow::new(
        "SET count = COUNT(input.latency), total = SUM(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[
            field("count", ParseAsType::I64),
            field("total", ParseAsType::I64),
        ],
    );
    assert_eq!(
        failure(WindowProcessorState::from_snapshot(
            &wider.plan,
            window.input_schema.as_ref(),
            &snapshot
        )),
        "window snapshot accumulator count 1 does not match aggregate demand count 2"
    );

    let mut gapped = snapshot.clone();
    gapped.entries[1].sequence = 5;
    assert_eq!(
        failure(WindowProcessorState::from_snapshot(
            &window.plan,
            window.input_schema.as_ref(),
            &gapped
        )),
        "window snapshot row sequence 5 does not follow sequence 0"
    );

    let wrong_input_schema = test_optional_schema(&[field("other", ParseAsType::I64)]);
    assert_eq!(
        failure(WindowProcessorState::from_snapshot(
            &window.plan,
            wrong_input_schema.as_ref(),
            &snapshot
        )),
        "window snapshot input columns do not match the compiled input schema"
    );
}

#[nervix_primitives::test]
async fn window_aggregate_reports_uninitialized_outputs_and_null_required_results() {
    let window = TestWindow::new(
        "SET count = COUNT(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[
            field("count", ParseAsType::I64),
            field("extra", ParseAsType::I64),
        ],
    );
    assert_eq!(
        failure(window.emit().await),
        "window aggregate did not initialize required output field 'extra'"
    );

    let empty = TestWindow::new(
        "SET first_latency = FIRST(input.latency)",
        &[field("latency", ParseAsType::I64)],
        &[field("first_latency", ParseAsType::I64)],
    );
    assert_eq!(
        failure(empty.emit().await),
        "window aggregate VM produced null 'first_latency' output"
    );
}

#[test]
fn window_aggregate_compilation_reports_missing_schemas_and_targets() {
    let input = named::<RelayName>("latencies");
    let output = named::<RelayName>("summaries");
    let input_schema = test_schema(&[("latency", ParseAsType::I64)]);
    let aggregate = window_aggregate(
        "SET count = COUNT(input.latency)",
        &arrow_schema::Schema::empty(),
    );

    let output_only =
        HashMap::from_iter([(output.clone(), test_schema(&[("count", ParseAsType::I64)]))]);
    assert_eq!(
        failure(CompiledWindowAggregateProgram::compile(
            &aggregate,
            std::slice::from_ref(&input),
            &output,
            &output_only,
            None,
            nervix_vm::CompileOptions::default(),
        )),
        "window aggregate input relay 'latencies' has no runtime schema"
    );

    let unrelated_output = HashMap::from_iter([
        (input.clone(), input_schema.clone()),
        (output.clone(), test_schema(&[("total", ParseAsType::I64)])),
    ]);
    let Err(missing_field) = CompiledWindowAggregateProgram::compile(
        &aggregate,
        std::slice::from_ref(&input),
        &output,
        &unrelated_output,
        None,
        nervix_vm::CompileOptions::default(),
    ) else {
        panic!("an assignment to an undeclared field must not compile");
    };
    assert!(
        format!("{missing_field:#}")
            .contains("window aggregate output schema is missing field 'count'"),
        "{missing_field:#}"
    );

    let array = window_aggregate(
        "SET count = [COUNT(input.latency), COUNT(input.latency)]",
        &arrow_schema::Schema::empty(),
    );
    let scalar_output = HashMap::from_iter([
        (input.clone(), input_schema),
        (output.clone(), test_schema(&[("count", ParseAsType::I64)])),
    ]);
    let Err(array_target) = CompiledWindowAggregateProgram::compile(
        &array,
        std::slice::from_ref(&input),
        &output,
        &scalar_output,
        None,
        nervix_vm::CompileOptions::default(),
    ) else {
        panic!("an array cannot be assigned to a scalar field");
    };
    assert!(
        format!("{array_target:#}")
            .contains("window aggregate array cannot be assigned to Int64 field 'count'"),
        "{array_target:#}"
    );
}

#[nervix_primitives::test]
async fn datetime_extremes_keep_their_timezone() {
    let mut window = TestWindow::new(
        "SET latest = MAX(input.observed_at)",
        &[field("observed_at", ParseAsType::Datetime)],
        &[field("latest", ParseAsType::Datetime)],
    );
    let observed: ArrayRef = StdArc::new(
        TimestampNanosecondArray::from(vec![Some(5), Some(9), Some(7)]).with_timezone("+00:00"),
    );
    window.admit(vec![observed], &[1, 2, 3]).await;
    let record = window.emitted().await;
    assert_eq!(
        batch_value(&record, "latest"),
        Some(RuntimeValue::Datetime(at(9).as_datetime().fixed_offset()))
    );
}
