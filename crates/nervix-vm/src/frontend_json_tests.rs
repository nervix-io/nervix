//! Tests for settling the type a JSON value read reads.
//!
//! Layer: test harness.
//!
//! - **Owns.** The type a `JSON_VALUE` or `TRY_JSON_VALUE` read takes from its written argument or
//!   from the declared assignment it is the whole value or a whole result arm of, the refusal of a
//!   read whose type is neither, and the refusal of a declared type no JSON value holds exactly as
//!   the same written type is refused.
//! - **Depends on.** The VM frontend and the Plexus expression and route-construction parsers.
//! - **Must not know.** Compilation, execution, or how a document is read.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DecimalType, Expression as ModelExpression, ParseAsType, RouteConstruction};
use nervix_primitives::sync::{Arc, StdArc};

use super::{
    DeclaredResult, FrontendErrorKind, FrontendResult, SemanticScopePolicy, lower_assignment_value,
    lower_expression, lower_transforming_route,
};
use crate::{
    json::{JsonOperation, JsonOutput, JsonTarget, JsonTargetDefect},
    program::{Expr, SpannedExpr},
};

fn expression(source: &str) -> ModelExpression {
    nervix_plexus::parse_expression(source).assured("test expressions are valid Plexus")
}

fn construction(source: &str) -> RouteConstruction {
    nervix_plexus::parse_route_construction(source)
        .assured("test route constructions are valid Plexus")
}

fn nullable_schema(fields: Vec<(&str, DataType)>) -> Schema {
    let fields = fields
        .into_iter()
        .map(|(name, data_type)| Field::new(name, data_type, true))
        .collect::<Vec<_>>();
    Schema::new(fields)
}

/// The type a lowered JSON value read reads.
fn read_target(value: &SpannedExpr) -> &JsonTarget {
    let Expr::Json { extraction, .. } = &value.inner else {
        panic!("the value is a JSON value read, found {value:?}");
    };
    let JsonOutput::Value { target, .. } = &extraction.output else {
        panic!("the read yields the value it finds, found {extraction:?}");
    };
    target
}

fn decimal(precision: u64, scale: u64) -> ParseAsType {
    ParseAsType::Decimal(
        DecimalType::new(precision, scale)
            .assured("every test digit pair is within DECIMAL's bounds"),
    )
}

fn assert_refused<T: std::fmt::Debug>(result: FrontendResult<T>, expected: FrontendErrorKind) {
    let error = result.expect_err("the read must be refused");
    assert_eq!(&error.current_context().kind, &expected);
}

#[test]
fn a_route_read_takes_its_field_type_unless_it_writes_one() {
    let input = nullable_schema(vec![("doc", DataType::Utf8)]);
    let tags = DataType::List(StdArc::new(Field::new("item", DataType::Utf8, false)));
    let output = nullable_schema(vec![
        ("doc", DataType::Utf8),
        ("count", DataType::Int64),
        ("tags", tags),
        ("level", DataType::UInt8),
    ]);
    let route = lower_transforming_route(
        &construction(
            "SET count = JSON_VALUE(input.doc, '$.count'), tags = TRY_JSON_VALUE(input.doc, \
             '$.tags'), level = JSON_VALUE::<U8>(input.doc, '$.level')",
        ),
        &input,
        &output,
    )
    .assured("each read is the whole value of a declared assignment or writes its type");
    let [(_, count), (_, tags), (_, level)] = route.inner.set.as_slice() else {
        panic!(
            "the route lowers three assignments, found {:?}",
            route.inner.set
        );
    };
    assert_eq!(read_target(count), &JsonTarget::Int64);
    assert_eq!(
        read_target(tags),
        &JsonTarget::Vec(Arc::new(JsonTarget::String))
    );
    assert_eq!(read_target(level), &JsonTarget::UInt8);
}

#[test]
fn whole_result_arms_take_the_declared_type() {
    let value = expression(
        "CASE input.kind
            WHEN 'strict' THEN JSON_VALUE(input.doc, '$.n')
            WHEN 'tolerant' THEN IF input.good THEN TRY_JSON_VALUE(input.doc, '$.n') ELSE \
         TRY_JSON_VALUE(input.doc, '$.m') END
            ELSE JSON_VALUE::<I64>(input.doc, '$.m')
        END",
    );
    let lowered = lower_assignment_value(
        &value,
        SemanticScopePolicy::read_only("input"),
        DeclaredResult::Type(&DataType::UInt16),
    )
    .assured("every read is a whole selected arm or writes its type");
    let Expr::Case {
        branches,
        else_result,
        ..
    } = &lowered.inner
    else {
        panic!("the assignment is a CASE, found {lowered:?}");
    };
    let Expr::Case {
        branches: inner_branches,
        else_result: inner_else,
        ..
    } = &branches[1].result.inner
    else {
        panic!("the second branch is an IF, found {:?}", branches[1].result);
    };
    assert_eq!(read_target(&branches[0].result), &JsonTarget::UInt16);
    assert_eq!(read_target(&inner_branches[0].result), &JsonTarget::UInt16);
    assert_eq!(
        read_target(inner_else.as_deref().assured("the IF writes ELSE")),
        &JsonTarget::UInt16
    );
    assert_eq!(
        read_target(else_result.as_deref().assured("the CASE writes ELSE")),
        &JsonTarget::Int64,
        "a written type is read, whatever the assignment declares"
    );
}

#[test]
fn only_a_whole_assignment_value_or_result_arm_can_omit_its_type() {
    let scope = SemanticScopePolicy::read_only("input");
    for (source, operation) in [
        (
            "abs(JSON_VALUE(input.doc, '$.n'))",
            JsonOperation::JsonValue,
        ),
        ("JSON_VALUE(input.doc, '$.n') + 1", JsonOperation::JsonValue),
        (
            "coalesce(TRY_JSON_VALUE(input.doc, '$.n'), 0)",
            JsonOperation::TryJsonValue,
        ),
        (
            "CAST::<I64>(JSON_VALUE(input.doc, '$.n'))",
            JsonOperation::JsonValue,
        ),
        (
            "[TRY_JSON_VALUE(input.doc, '$.n')]",
            JsonOperation::TryJsonValue,
        ),
        (
            "1 IN (JSON_VALUE(input.doc, '$.n'))",
            JsonOperation::JsonValue,
        ),
        (
            "IF JSON_VALUE(input.doc, '$.b') THEN 1 ELSE 0 END",
            JsonOperation::JsonValue,
        ),
        (
            "CASE input.n WHEN TRY_JSON_VALUE(input.doc, '$.n') THEN 1 ELSE 0 END",
            JsonOperation::TryJsonValue,
        ),
    ] {
        assert_refused(
            lower_assignment_value(
                &expression(source),
                scope,
                DeclaredResult::Type(&DataType::Int64),
            ),
            FrontendErrorKind::MissingJsonTarget { operation },
        );
    }
    assert_refused(
        lower_expression(&expression("TRY_JSON_VALUE(input.doc, '$.n')"), scope),
        FrontendErrorKind::MissingJsonTarget {
            operation: JsonOperation::TryJsonValue,
        },
    );
}

#[test]
fn a_declared_type_no_json_value_holds_is_refused_as_the_written_type_is() {
    let scope = SemanticScopePolicy::read_only("input");
    let datetime = DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into()));
    let datetimes = DataType::List(StdArc::new(Field::new("item", datetime.clone(), false)));
    for (declared, written, defect) in [
        (
            datetime,
            "DATETIME",
            JsonTargetDefect::NoJsonValue(ParseAsType::Datetime),
        ),
        (
            datetimes,
            "VEC<DATETIME>",
            JsonTargetDefect::NoJsonValue(ParseAsType::Datetime),
        ),
        (
            DataType::Binary,
            "BYTES",
            JsonTargetDefect::NoJsonValue(ParseAsType::Bytes),
        ),
        (
            DataType::Duration(TimeUnit::Nanosecond),
            "DURATION",
            JsonTargetDefect::NoJsonDuration,
        ),
    ] {
        let expected = FrontendErrorKind::UnreadableJsonTarget {
            operation: JsonOperation::JsonValue,
            defect,
        };
        assert_refused(
            lower_assignment_value(
                &expression("JSON_VALUE(input.doc, '$.t')"),
                scope,
                DeclaredResult::Type(&declared),
            ),
            expected.clone(),
        );
        assert_refused(
            lower_expression(
                &expression(&format!("JSON_VALUE::<{written}>(input.doc, '$.t')")),
                scope,
            ),
            expected,
        );
    }
}

#[test]
fn a_decimal_result_can_be_inferred_or_written() {
    let scope = SemanticScopePolicy::read_only("input");
    let assigned = lower_assignment_value(
        &expression("JSON_VALUE(input.doc, '$.price')"),
        scope,
        DeclaredResult::Type(&DataType::Decimal128(10, 2)),
    )
    .assured("JSON_VALUE takes an assigned decimal type");
    assert_eq!(
        read_target(&assigned).data_type(),
        decimal(10, 2).arrow_data_type()
    );

    let written = lower_expression(
        &expression("TRY_JSON_VALUE::<VEC<DECIMAL<40, 4>>>(input.doc, '$.amounts')"),
        scope,
    )
    .assured("TRY_JSON_VALUE takes a written decimal list type");
    let expected = DataType::List(StdArc::new(Field::new(
        "item",
        decimal(40, 4).arrow_data_type(),
        false,
    )));
    assert_eq!(read_target(&written).data_type(), expected);
}

#[test]
fn a_declared_type_that_represents_no_schema_type_is_refused() {
    assert_refused(
        lower_assignment_value(
            &expression("TRY_JSON_VALUE(input.doc, '$.t')"),
            SemanticScopePolicy::read_only("input"),
            DeclaredResult::Type(&DataType::Date32),
        ),
        FrontendErrorKind::UndeclaredJsonTarget {
            operation: JsonOperation::TryJsonValue,
        },
    );
}
