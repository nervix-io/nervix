//! Tests for lowering Models into the VM's program vocabulary.
//!
//! Layer: test harness.
//!
//! - **Owns.** The lowering of each route kind, scope policy, inheritance, conversion, list shape
//!   and builtin call, the declared types conversions take from their assignments, and the
//!   message of every frontend error.
//! - **Depends on.** The VM frontend, the Plexus expression and construction parsers, and Arrow
//!   schemas.
//! - **Must not know.** Compilation, execution, or registers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use arrow_schema::Field;
use nervix_models::InheritedField;

use super::*;
use crate::cast::ConversionKind;

fn field(name: &str) -> FieldName {
    FieldName::parse(name).assured("test field names use the language name alphabet")
}

pub(super) fn expression(source: &str) -> ModelExpression {
    nervix_plexus::parse_expression(source).assured("test expressions are valid Plexus")
}

pub(super) fn construction(source: &str) -> RouteConstruction {
    nervix_plexus::parse_route_construction(source)
        .assured("test route constructions are valid Plexus")
}

pub(super) fn nullable_schema(fields: &[(&str, DataType)]) -> Schema {
    Schema::new(
        fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect::<Vec<_>>(),
    )
}

fn assignment(scope: AssignmentTargetScope, target: &str, value: &str) -> Assignment {
    Assignment {
        target: AssignmentTarget {
            scope,
            field: field(target),
        },
        value: expression(value),
    }
}

pub(super) fn assert_frontend_error<T: std::fmt::Debug>(
    result: FrontendResult<T>,
    expected: FrontendErrorKind,
) {
    let error = result.expect_err("the invalid construction must be rejected");
    assert_eq!(&error.current_context().kind, &expected);
}

#[test]
fn unknown_transforming_set_target_carries_the_typed_field() {
    let missing = field("missing");
    let construction = RouteConstruction {
        assignments: vec![Assignment {
            target: AssignmentTarget::bare(missing.clone()),
            value: ModelExpression::Literal(ModelLiteral::I64(1)),
        }],
        ..RouteConstruction::default()
    };

    let error = lower_transforming_route(&construction, &Schema::empty(), &Schema::empty())
        .expect_err("an unknown output field must be rejected");

    assert_eq!(
        error.current_context(),
        &FrontendError {
            span: operation_span(0),
            kind: FrontendErrorKind::UnknownOutputSetTarget { field: missing },
        }
    );
}

#[test]
fn frontend_failure_span_identifies_the_failing_operation() {
    let missing = field("missing");
    let output = nullable_schema(&[("value", DataType::Int64)]);
    let construction = RouteConstruction {
        assignments: vec![
            assignment(AssignmentTargetScope::Bare, "value", "1"),
            Assignment {
                target: AssignmentTarget::bare(missing.clone()),
                value: ModelExpression::Literal(ModelLiteral::I64(2)),
            },
        ],
        ..RouteConstruction::default()
    };

    let error = lower_transforming_route(&construction, &Schema::empty(), &output)
        .expect_err("the second assignment targets an unknown output field");

    assert_eq!(
        error.current_context(),
        &FrontendError {
            span: operation_span(1),
            kind: FrontendErrorKind::UnknownOutputSetTarget { field: missing },
        }
    );
}

#[test]
fn inheritance_type_mismatch_carries_both_arrow_contracts() {
    let input = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
    let output = Schema::new(vec![Field::new("value", DataType::Utf8, true)]);
    let construction = RouteConstruction {
        inherit: Some(Inheritance::All),
        ..RouteConstruction::default()
    };

    let error = lower_transforming_route(&construction, &input, &output)
        .expect_err("different field contracts must not be inherited");

    assert_eq!(
        error.current_context(),
        &FrontendError {
            span: operation_span(0),
            kind: FrontendErrorKind::IncompatibleInheritedField {
                field: "value".to_string(),
                expected_type: DataType::Utf8,
                expected_nullable: true,
                found_type: DataType::Int64,
                found_nullable: false,
            },
        }
    );
}

#[test]
fn route_contract_failures_have_semantic_contexts() {
    let branch_target = RouteConstruction {
        assignments: vec![assignment(AssignmentTargetScope::Branch, "value", "1")],
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_transforming_route(&branch_target, &Schema::empty(), &Schema::empty()),
        FrontendErrorKind::BranchTargetOutsideParametrization,
    );

    let inherited = construction("INHERIT ALL");
    assert_frontend_error(
        lower_set_only_route(&inherited, &Schema::empty()),
        FrontendErrorKind::InheritInSetOnlyRoute,
    );
    assert_frontend_error(
        lower_generated_route(&inherited, &Schema::empty(), &Schema::empty()),
        FrontendErrorKind::InheritInGeneratedRoute,
    );

    let invoked = construction("INVOKE write_header(\"name\", \"value\")");
    assert_frontend_error(
        lower_set_only_route(&invoked, &Schema::empty()),
        FrontendErrorKind::InvokeInSetOnlyRoute,
    );
    assert_frontend_error(
        lower_generated_route(&invoked, &Schema::empty(), &Schema::empty()),
        FrontendErrorKind::InvokeInGeneratedRoute,
    );

    let invalid_set_target = RouteConstruction {
        assignments: vec![assignment(AssignmentTargetScope::Message, "value", "1")],
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_set_only_route(&invalid_set_target, &Schema::empty()),
        FrontendErrorKind::InvalidSetOnlySetTarget {
            expected: AssignmentTargetSet::BareOrOutput,
            found: AssignmentTargetScope::Message,
        },
    );

    let invalid_generated_target = RouteConstruction {
        assignments: vec![assignment(AssignmentTargetScope::Branch, "value", "1")],
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_generated_route(
            &invalid_generated_target,
            &Schema::empty(),
            &Schema::empty(),
        ),
        FrontendErrorKind::InvalidGeneratedSetTarget {
            expected: AssignmentTargetSet::BareOrOutput,
            found: AssignmentTargetScope::Branch,
        },
    );

    let missing = field("missing");
    let unknown_target = RouteConstruction {
        assignments: vec![Assignment {
            target: AssignmentTarget::bare(missing.clone()),
            value: ModelExpression::Literal(ModelLiteral::I64(1)),
        }],
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_set_only_route(&unknown_target, &Schema::empty()),
        FrontendErrorKind::UnknownOutputSetTarget {
            field: missing.clone(),
        },
    );
    assert_frontend_error(
        lower_generated_route(&unknown_target, &Schema::empty(), &Schema::empty()),
        FrontendErrorKind::UnknownOutputSetTarget { field: missing },
    );
}

#[test]
fn branch_reference_failures_have_semantic_contexts() {
    let branch = nullable_schema(&[("target", DataType::Int64), ("later", DataType::Int64)]);
    let output = nullable_schema(&[("value", DataType::Int64)]);
    let input = nullable_schema(&[("value", DataType::Int64)]);

    assert_frontend_error(
        lower_parametrization(
            &[assignment(AssignmentTargetScope::Output, "target", "1")],
            &branch,
            &output,
            &input,
        ),
        FrontendErrorKind::InvalidParametrizationTarget {
            expected: AssignmentTargetSet::BareOrBranch,
            found: AssignmentTargetScope::Output,
        },
    );
    assert_frontend_error(
        lower_parametrization(
            &[assignment(AssignmentTargetScope::Bare, "missing", "1")],
            &branch,
            &output,
            &input,
        ),
        FrontendErrorKind::UnknownParametrizationTarget {
            field: field("missing"),
        },
    );
    assert_frontend_error(
        lower_parametrization(
            &[assignment(
                AssignmentTargetScope::Bare,
                "target",
                "branch.missing",
            )],
            &branch,
            &output,
            &input,
        ),
        FrontendErrorKind::UnknownBranchField {
            field: field("missing"),
        },
    );
    assert_frontend_error(
        lower_parametrization(
            &[assignment(
                AssignmentTargetScope::Bare,
                "target",
                "branch.later",
            )],
            &branch,
            &output,
            &input,
        ),
        FrontendErrorKind::UninitializedBranchField {
            field: field("later"),
        },
    );
    assert_frontend_error(
        lower_parametrization(
            &[assignment(
                AssignmentTargetScope::Bare,
                "target",
                "input.missing",
            )],
            &branch,
            &output,
            &input,
        ),
        FrontendErrorKind::UnknownInputField {
            field: field("missing"),
        },
    );
    assert_frontend_error(
        lower_parametrization(
            &[assignment(
                AssignmentTargetScope::Bare,
                "target",
                "left.value",
            )],
            &branch,
            &output,
            &input,
        ),
        FrontendErrorKind::ScopeUnavailableDuringParametrization {
            found: FieldScope::Left,
        },
    );
}

#[test]
fn generated_and_set_only_references_have_semantic_contexts() {
    let output = nullable_schema(&[("target", DataType::Int64), ("source", DataType::Int64)]);
    let generated = nullable_schema(&[("base", DataType::Int64)]);

    let generated_cases = [
        (
            "missing",
            FrontendErrorKind::UnknownGeneratedField {
                field: field("missing"),
            },
        ),
        (
            "output.missing",
            FrontendErrorKind::UnknownOutputField {
                field: field("missing"),
            },
        ),
        (
            "output.source",
            FrontendErrorKind::UninitializedOutputField {
                field: field("source"),
            },
        ),
        (
            "message.source",
            FrontendErrorKind::MessageUnavailableInGeneratedRoute,
        ),
        (
            "input.source",
            FrontendErrorKind::InputUnavailableInGeneratedRoute,
        ),
    ];
    for (value, expected) in generated_cases {
        let route = RouteConstruction {
            assignments: vec![assignment(AssignmentTargetScope::Bare, "target", value)],
            ..RouteConstruction::default()
        };
        assert_frontend_error(lower_generated_route(&route, &output, &generated), expected);
    }

    let finalized_unknown = RouteConstruction {
        where_clause: Some(expression("missing = 1")),
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_generated_route(&finalized_unknown, &output, &generated),
        FrontendErrorKind::UnknownOutputField {
            field: field("missing"),
        },
    );

    let set_only_cases = [
        (
            "missing",
            FrontendErrorKind::UnknownOutputField {
                field: field("missing"),
            },
        ),
        (
            "output.source",
            FrontendErrorKind::UninitializedOutputField {
                field: field("source"),
            },
        ),
        (
            "message.source",
            FrontendErrorKind::MessageUnavailableInSetOnlyRoute,
        ),
        (
            "input.source",
            FrontendErrorKind::InputUnavailableInSetOnlyRoute,
        ),
    ];
    for (value, expected) in set_only_cases {
        let route = RouteConstruction {
            assignments: vec![assignment(AssignmentTargetScope::Bare, "target", value)],
            ..RouteConstruction::default()
        };
        assert_frontend_error(lower_set_only_route(&route, &output), expected);
    }

    assert_frontend_error(
        lower_finalized_output_filter(&expression("message.source = 1"), &output),
        FrontendErrorKind::MessageUnavailableAfterSetOnlyFinalization,
    );
    assert_frontend_error(
        lower_finalized_output_filter(&expression("input.source = 1"), &output),
        FrontendErrorKind::InputUnavailableAfterSetOnlyFinalization,
    );

    let unavailable_bare_read = RouteConstruction {
        where_clause: Some(expression("source = 1")),
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_route_construction(
            &unavailable_bare_read,
            SemanticScopePolicy::write_only("output"),
        ),
        FrontendErrorKind::BareFieldReadUnavailable,
    );

    let unavailable_bare_target = RouteConstruction {
        assignments: vec![assignment(AssignmentTargetScope::Bare, "target", "1")],
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_route_construction(
            &unavailable_bare_target,
            SemanticScopePolicy::read_only("output"),
        ),
        FrontendErrorKind::BareSetTargetUnavailable,
    );
}

#[test]
fn inheritance_failures_have_semantic_contexts() {
    let value_schema = nullable_schema(&[("value", DataType::Int64)]);
    let missing = field("missing");
    let excluded = RouteConstruction {
        inherit: Some(Inheritance::AllExcept(vec![missing.clone()])),
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_transforming_route(&excluded, &value_schema, &value_schema),
        FrontendErrorKind::UnknownInheritanceExclusion {
            field: missing.clone(),
        },
    );

    let named_missing = RouteConstruction {
        inherit: Some(Inheritance::Fields(vec![InheritedField {
            field: missing,
            leak_sensitive: false,
        }])),
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_transforming_route(&named_missing, &Schema::empty(), &Schema::empty()),
        FrontendErrorKind::UnknownInheritedInputField {
            field: "missing".to_string(),
        },
    );

    let all = RouteConstruction {
        inherit: Some(Inheritance::All),
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_transforming_route(&all, &value_schema, &Schema::empty()),
        FrontendErrorKind::MissingInheritedOutputField {
            field: "value".to_string(),
        },
    );

    let invalid_name = nullable_schema(&[("not valid", DataType::Int64)]);
    assert_frontend_error(
        lower_transforming_route(&all, &invalid_name, &invalid_name),
        FrontendErrorKind::InvalidInheritedFieldName {
            field: "not valid".to_string(),
        },
    );

    let leaked = RouteConstruction {
        inherit: Some(Inheritance::Fields(vec![InheritedField {
            field: field("value"),
            leak_sensitive: true,
        }])),
        ..RouteConstruction::default()
    };
    lower_transforming_route(&leaked, &value_schema, &value_schema)
        .expect("explicit sensitive inheritance must lower");
}

#[test]
fn transforming_reference_failures_have_semantic_contexts() {
    let target = nullable_schema(&[("target", DataType::Int64)]);
    let source = nullable_schema(&[("source", DataType::Int64)]);
    let target_and_source =
        nullable_schema(&[("target", DataType::Int64), ("source", DataType::Int64)]);

    let route = |value| RouteConstruction {
        assignments: vec![assignment(AssignmentTargetScope::Bare, "target", value)],
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_transforming_route(&route("missing"), &Schema::empty(), &target),
        FrontendErrorKind::UninitializedWorkingMessageField {
            field: field("missing"),
        },
    );
    assert_frontend_error(
        lower_transforming_route(&route("source"), &source, &target),
        FrontendErrorKind::WorkingMessageFieldNotOutput {
            field: field("source"),
        },
    );

    let incompatible_output =
        nullable_schema(&[("target", DataType::Int64), ("source", DataType::Utf8)]);
    assert_frontend_error(
        lower_transforming_route(&route("source"), &source, &incompatible_output),
        FrontendErrorKind::IncompatibleWorkingMessageFallback {
            field: field("source"),
            expected_type: DataType::Utf8,
            expected_nullable: true,
            found_type: DataType::Int64,
            found_nullable: true,
        },
    );
    assert_frontend_error(
        lower_transforming_route(
            &route("output.source"),
            &Schema::empty(),
            &target_and_source,
        ),
        FrontendErrorKind::UninitializedOutputField {
            field: field("source"),
        },
    );

    let finalized_unknown = RouteConstruction {
        where_clause: Some(expression("missing = 1")),
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_transforming_route(&finalized_unknown, &Schema::empty(), &target),
        FrontendErrorKind::UnknownOutputField {
            field: field("missing"),
        },
    );
}

#[test]
fn expression_shape_failures_have_semantic_contexts() {
    let unexpanded = RouteConstruction {
        inherit: Some(Inheritance::All),
        ..RouteConstruction::default()
    };
    assert_frontend_error(
        lower_route_construction(
            &unexpanded,
            SemanticScopePolicy::read_write("input", "output"),
        ),
        FrontendErrorKind::UnexpandedInheritance,
    );
}

#[test]
fn lowers_a_conversion_to_a_list_type_to_the_list_type_a_schema_field_declares() {
    for (source, on_failure) in [
        (
            "CAST::<ARRAY<F32, 64, 2>>(input.readings)",
            CastFailure::Error,
        ),
        (
            "TRY_CAST::<VEC<VEC<I32>>>(input.readings)",
            CastFailure::Null,
        ),
    ] {
        let parsed = expression(source);
        let target = match &parsed {
            ModelExpression::Conversion {
                target: Some(target),
                ..
            } => target,
            other => panic!("`{source}` parses to a conversion, found {other:?}"),
        };
        let lowered = lower_expression(&parsed, SemanticScopePolicy::read_only("input"))
            .assured("the conversion reads an input field");
        let Expr::Cast {
            expr: operand,
            data_type,
            kind: ConversionKind::Cast,
            on_failure: lowered_failure,
        } = &lowered.inner
        else {
            panic!("`{source}` lowers to a cast, found {lowered:?}");
        };
        assert_eq!(*data_type, target.arrow_data_type(), "{source}");
        assert_eq!(*lowered_failure, on_failure, "{source}");
        assert_eq!(input_field(operand), "readings");
    }
}

#[test]
fn lowers_a_tolerant_conversion_to_a_cast_that_yields_null_for_a_failure() {
    let lowered = lower_expression(
        &expression("CAST::<U8>(TRY_PARSE::<I64>(input.raw))"),
        SemanticScopePolicy::read_only("input"),
    )
    .assured("the conversion reads an input field");
    let Expr::Cast {
        expr: operand,
        data_type: DataType::UInt8,
        kind: ConversionKind::Cast,
        on_failure: CastFailure::Error,
    } = &lowered.inner
    else {
        panic!("CAST reports its failures, found {lowered:?}");
    };
    let Expr::Cast {
        data_type: DataType::Int64,
        kind: ConversionKind::Parse,
        on_failure: CastFailure::Null,
        ..
    } = &operand.inner
    else {
        panic!("TRY_PARSE yields null on a failed read, found {operand:?}");
    };
}

fn lowered_call(source: &str) -> (FunctionName, Vec<SpannedExpr>) {
    let lowered = lower_expression(&expression(source), SemanticScopePolicy::read_only("input"))
        .assured("the test call has valid literal arguments");
    let Expr::Call { function, args } = lowered.inner else {
        panic!("`{source}` lowers to a call");
    };
    (function, args)
}

fn input_field(expr: &SpannedExpr) -> &str {
    let Expr::FieldRef(FieldRef { relay, field }) = &expr.inner else {
        panic!("expected an input field reference, found {expr:?}");
    };
    assert_eq!(relay, "input");
    field
}

#[test]
fn datetime_calls_keep_only_their_row_valued_arguments() {
    let (function, args) = lowered_call("DATE_BIN('Minute', 15, input.occurred_at, origin)");
    let width = DateBinWidth::new(
        NonZeroU64::new(15).assured("fifteen is positive"),
        FixedTimeUnit::Minute,
    )
    .assured("fifteen minutes is shorter than i64::MAX nanoseconds");
    assert_eq!(
        function,
        FunctionName::Datetime(DatetimeFunction::DateBin(width))
    );
    assert_eq!(
        args.iter().map(input_field).collect::<Vec<_>>(),
        ["occurred_at", "origin"]
    );

    let calls = [
        (
            "date_part('iso_day_of_week', input.occurred_at)",
            DatetimeFunction::DatePart {
                part: DatePart::IsoDayOfWeek,
                zone: Zone::UTC,
            },
            vec!["occurred_at"],
        ),
        (
            "date_trunc('week', input.occurred_at)",
            DatetimeFunction::DateTrunc {
                unit: DatetimeUnit::Fixed(FixedTimeUnit::Week),
                zone: Zone::UTC,
            },
            vec!["occurred_at"],
        ),
        (
            "date_add('millisecond', input.delay, input.occurred_at)",
            DatetimeFunction::DateAdd {
                unit: DatetimeUnit::Fixed(FixedTimeUnit::Millisecond),
                zone: Zone::UTC,
            },
            vec!["delay", "occurred_at"],
        ),
        (
            "date_diff('second', input.started_at, input.occurred_at)",
            DatetimeFunction::DateDiff {
                unit: DatetimeUnit::Fixed(FixedTimeUnit::Second),
                zone: Zone::UTC,
            },
            vec!["started_at", "occurred_at"],
        ),
        (
            "to_unix('microsecond', input.occurred_at)",
            DatetimeFunction::ToUnix(FixedTimeUnit::Microsecond),
            vec!["occurred_at"],
        ),
        (
            "from_unix('nanosecond', input.epoch)",
            DatetimeFunction::FromUnix(FixedTimeUnit::Nanosecond),
            vec!["epoch"],
        ),
    ];
    for (source, expected, fields) in calls {
        let (function, args) = lowered_call(source);
        assert_eq!(function, FunctionName::Datetime(expected), "{source}");
        assert_eq!(args.iter().map(input_field).collect::<Vec<_>>(), fields);
    }

    let (function, args) = lowered_call("date_bin('minute', 15, input.occurred_at, now())");
    assert!(matches!(function, FunctionName::Datetime(_)));
    assert!(matches!(
        args[1].inner,
        Expr::Call {
            function: FunctionName::Now,
            ..
        }
    ));
}

#[test]
fn datetime_literal_argument_failures_have_semantic_contexts() {
    let past_widest_weeks = NonZeroU64::new(15_251).assured("15,251 is positive");
    let failures = [
        (
            "date_trunc('fortnight', input.occurred_at)",
            FrontendErrorKind::UnknownTimeUnit {
                function: DatetimeFunctionName::DateTrunc,
                unit: "fortnight".to_string(),
            },
        ),
        (
            "date_part('weekday', input.occurred_at)",
            FrontendErrorKind::UnknownDatePart {
                part: "weekday".to_string(),
            },
        ),
        (
            "date_add(input.unit, 1, input.occurred_at)",
            FrontendErrorKind::NonLiteralDatetimeArgument {
                function: DatetimeFunctionName::DateAdd,
                argument: DatetimeLiteral::TimeUnit,
            },
        ),
        (
            "date_part(input.part, input.occurred_at)",
            FrontendErrorKind::NonLiteralDatetimeArgument {
                function: DatetimeFunctionName::DatePart,
                argument: DatetimeLiteral::DatePart,
            },
        ),
        (
            "date_bin('minute', input.width, input.occurred_at, input.origin)",
            FrontendErrorKind::NonLiteralDatetimeArgument {
                function: DatetimeFunctionName::DateBin,
                argument: DatetimeLiteral::Width,
            },
        ),
        (
            "date_bin('minute', 0, input.occurred_at, input.origin)",
            FrontendErrorKind::NonPositiveDateBinWidth { width: 0 },
        ),
        (
            "date_bin('minute', -5, input.occurred_at, input.origin)",
            FrontendErrorKind::NonPositiveDateBinWidth { width: -5 },
        ),
        (
            "date_bin('week', 15251, input.occurred_at, input.origin)",
            FrontendErrorKind::DateBinWidthOutOfRange {
                count: past_widest_weeks,
                unit: FixedTimeUnit::Week,
            },
        ),
        (
            "from_unix(input.count)",
            FrontendErrorKind::DatetimeArity {
                function: DatetimeFunctionName::FromUnix,
                expected: ArgumentCount { fewest: 2, most: 2 },
                found: 1,
            },
        ),
        (
            "date_diff('second', input.started_at)",
            FrontendErrorKind::DatetimeArity {
                function: DatetimeFunctionName::DateDiff,
                expected: ArgumentCount { fewest: 3, most: 4 },
                found: 2,
            },
        ),
    ];
    for (source, kind) in failures {
        assert_frontend_error(
            lower_expression(&expression(source), SemanticScopePolicy::read_only("input")),
            kind,
        );
    }
}

#[test]
fn datetime_literal_argument_failures_name_what_the_call_accepts() {
    let messages = [
        (
            FrontendErrorKind::UnknownTimeUnit {
                function: DatetimeFunctionName::DateTrunc,
                unit: "fortnight".to_string(),
            },
            "function 'date_trunc' does not accept time unit 'fortnight'; expected one of \
             nanosecond, microsecond, millisecond, second, minute, hour, day, week, month, \
             quarter, year",
        ),
        (
            FrontendErrorKind::UnknownDatePart {
                part: "weekday".to_string(),
            },
            "function 'date_part' does not accept date part 'weekday'; expected one of year, \
             quarter, month, day, hour, minute, second, millisecond, microsecond, nanosecond, \
             day_of_week, day_of_year, iso_year, iso_week, iso_day_of_week",
        ),
        (
            FrontendErrorKind::NonLiteralDatetimeArgument {
                function: DatetimeFunctionName::DateBin,
                argument: DatetimeLiteral::Width,
            },
            "function 'date_bin' requires its width to be an integer literal",
        ),
        (
            FrontendErrorKind::DateBinWidthOutOfRange {
                count: NonZeroU64::new(15_251).assured("15,251 is positive"),
                unit: FixedTimeUnit::Week,
            },
            "function 'date_bin' width of 15251 weeks is longer than 9223372036854775807 \
             nanoseconds",
        ),
    ];
    for (kind, message) in messages {
        assert_eq!(kind.to_string(), message);
    }
}

#[test]
fn state_table_scope_policy_lowers_three_scopes_and_rejects_disallowed_ones() {
    let expr = expression("partition = 3 AND branch.tenant = 'acme' AND state.txn_id = 21234");
    let lowered = lower_expression(&expr, SemanticScopePolicy::state_table(true))
        .expect("parametrized state table condition must lower");
    let mut refs = Vec::new();
    fn collect(expr: &SpannedExpr, out: &mut Vec<(String, String)>) {
        match &expr.inner {
            Expr::FieldRef(field) => out.push((field.relay.clone(), field.field.clone())),
            Expr::Binary { left, right, .. } => {
                collect(left, out);
                collect(right, out);
            }
            _ => {}
        }
    }
    collect(&lowered, &mut refs);
    assert_eq!(
        refs,
        vec![
            ("partition".to_string(), "partition".to_string()),
            ("branch".to_string(), "tenant".to_string()),
            ("state".to_string(), "txn_id".to_string()),
        ]
    );

    let unparam_ok = lower_expression(
        &expression("state.txn_id = 21234"),
        SemanticScopePolicy::state_table(false),
    )
    .expect("unparametrized state table allows state scope");
    let mut unparam_refs = Vec::new();
    collect(&unparam_ok, &mut unparam_refs);
    assert_eq!(
        unparam_refs,
        vec![("state".to_string(), "txn_id".to_string())]
    );

    assert_frontend_error(
        lower_expression(
            &expression("partition = 0"),
            SemanticScopePolicy::state_table(false),
        ),
        FrontendErrorKind::UnparametrizedStateTableScope { found: "partition" },
    );
    assert_frontend_error(
        lower_expression(
            &expression("branch.tenant = 'acme'"),
            SemanticScopePolicy::state_table(false),
        ),
        FrontendErrorKind::UnparametrizedStateTableScope { found: "branch" },
    );
    assert_frontend_error(
        lower_expression(
            &expression("txn_id = 1"),
            SemanticScopePolicy::state_table(true),
        ),
        FrontendErrorKind::BareFieldUnavailableInStateTable {
            field: FieldName::parse("txn_id").assured("valid field name"),
            parametrized: true,
        },
    );
    assert_frontend_error(
        lower_expression(
            &expression("input.txn_id = 1"),
            SemanticScopePolicy::state_table(true),
        ),
        FrontendErrorKind::ScopeUnavailableInStateTable {
            found: FieldScope::Input,
            parametrized: true,
        },
    );
    assert_frontend_error(
        lower_expression(
            &expression("state.txn_id = 1"),
            SemanticScopePolicy::read_only("input"),
        ),
        FrontendErrorKind::StateScopeOutsideStateTable,
    );
}

/// A correlator's `left` and `right` tables read the key their records wait under in a scope of its
/// own, beside a `state` column of the same name.
#[test]
fn state_table_scope_policy_lowers_the_correlation_key_scope_apart_from_state() {
    let lowered = lower_expression(
        &expression("correlation_key.order_id = state.order_id"),
        SemanticScopePolicy::state_table(true),
    )
    .expect("a correlation key condition must lower");
    let Expr::Binary { left, right, .. } = &lowered.inner else {
        panic!("the condition lowers to a comparison: {lowered:?}");
    };
    let field_of = |expr: &SpannedExpr| match &expr.inner {
        Expr::FieldRef(field) => (field.relay.clone(), field.field.clone()),
        other => panic!("each side reads a field: {other:?}"),
    };
    assert_eq!(
        field_of(left),
        ("correlation_key".to_string(), "order_id".to_string())
    );
    assert_eq!(
        field_of(right),
        ("state".to_string(), "order_id".to_string())
    );
}

/// A reorderer's `pending` table reads its rows' ordering key in a scope of its own, beside a
/// `state` column of the same name, and no other expression reads that scope.
#[test]
fn state_table_scope_policy_lowers_the_ordering_key_scope_apart_from_state() {
    let lowered = lower_expression(
        &expression("ordering_key.sequence < 3 AND state.sequence > 1"),
        SemanticScopePolicy::state_table(false),
    )
    .expect("an ordering key condition must lower");
    let Expr::Binary { left, right, .. } = &lowered.inner else {
        panic!("the condition lowers to a conjunction: {lowered:?}");
    };
    let field_of = |expr: &SpannedExpr| match &expr.inner {
        Expr::Binary { left, .. } => match &left.inner {
            Expr::FieldRef(field) => (field.relay.clone(), field.field.clone()),
            other => panic!("a comparison reads a field: {other:?}"),
        },
        other => panic!("each side compares a field: {other:?}"),
    };
    assert_eq!(
        field_of(left),
        ("ordering_key".to_string(), "sequence".to_string())
    );
    assert_eq!(
        field_of(right),
        ("state".to_string(), "sequence".to_string())
    );
    assert_frontend_error(
        lower_expression(
            &expression("ordering_key.sequence = 1"),
            SemanticScopePolicy::read_only("input"),
        ),
        FrontendErrorKind::KeyScopeOutsideStateTable {
            scope: "ordering_key",
        },
    );
    assert_frontend_error(
        lower_expression(
            &expression("correlation_key.order_id = 1"),
            SemanticScopePolicy::read_only("left"),
        ),
        FrontendErrorKind::KeyScopeOutsideStateTable {
            scope: "correlation_key",
        },
    );
}
