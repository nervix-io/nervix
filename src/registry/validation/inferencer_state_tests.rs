//! Named inferencer state declarations through the production registry validator.
//!
//! Layer: test harness.
//! - **Owns.** Admission of a complete declaration, and every typed refusal of a state schema,
//!   its `INITIALIZE` and `SAVE` records, the `INPUTS` bindings that read a field and the ports
//!   that carry it.
//! - **Depends on.** Plexus statements lowered into typed Models and pure registry validation.
//! - **Must not know.** ONNX models, runtime execution, storage or scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "inferencer state registry admission checks")
)]

use meticulous::ResultExt as _;
use nervix_models::{CreateSchema, Model, ParseAsType, SchemaField};

use super::*;
use crate::registry::test_fixtures::inferencer_from_plexus;

fn named<N: std::str::FromStr>(text: &str) -> N
where
    N::Err: std::fmt::Debug,
{
    text.parse().assured("the test names a valid identifier")
}

fn field(name: &str, ty: ParseAsType, optional: bool) -> SchemaField {
    SchemaField {
        name: named(name),
        ty,
        optional,
        sensitive: false,
    }
}

fn array(element: ParseAsType, len: u32) -> ParseAsType {
    ParseAsType::Array {
        element: Box::new(element),
        len: std::num::NonZeroU32::new(len).assured("a fixture length is positive"),
    }
}

/// The schemas a fixture inferencer may name for its state.
fn models() -> ModelIndex {
    let schema = |name: &str, fields: Vec<SchemaField>| {
        Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named(name),
            fields,
        })
    };
    [
        schema(
            "paired_state",
            vec![
                field("total", array(ParseAsType::F32, 2), false),
                field("count", ParseAsType::F32, false),
            ],
        ),
        schema(
            "running_state",
            vec![field("total", array(ParseAsType::F32, 2), false)],
        ),
        schema(
            "optional_state",
            vec![field("total", array(ParseAsType::F32, 2), true)],
        ),
        schema(
            "integer_state",
            vec![field("total", array(ParseAsType::I64, 2), false)],
        ),
    ]
    .into_iter()
    .collect()
}

/// A paired-state inferencer whose INPUTS add `inputs`, whose state clause is `state` and whose
/// OUTPUT SCHEMA adds `outputs` to its routed score.
fn statement(inputs: &str, state: &str, outputs: &str) -> String {
    format!(
        "CREATE INFERENCER running FROM features USING RESOURCE inference VERSION 1 FILE \
         'models/paired_running_sum.onnx' WORKING MEMORY RELEASED INPUTS {{ 'features' DENSE \
         TENSOR<F32>[2] = input.vector{inputs} }} {state} OUTPUT SCHEMA {{ 'score' DENSE \
         TENSOR<F32>[1]{outputs} }} UNPARAMETRIZED TO scored SET score = score FLUSH IMMEDIATE;"
    )
}

const READS: &str = ", 'carry_total' DENSE TENSOR<F32>[2] = state.total, 'carry-count' DENSE \
                     TENSOR<F32>[] = state.count";
const INITIALIZE: &str = "INITIALIZE { total = [CAST::<F32>(1), CAST::<F32>(10)], count = ZEROS }";
const SAVE: &str =
    "SAVE { total = 'next_total' DENSE TENSOR<F32>[2], count = 'next-count' DENSE TENSOR<F32>[] }";

fn paired(initialize: &str, save: &str) -> String {
    format!("STATE SCHEMA paired_state {initialize} {save}")
}

fn validate(text: &str) -> error_stack::Result<(), RegistryError> {
    ensure_inferencer_state(
        &named("inference"),
        &named("running"),
        &models(),
        &inferencer_from_plexus(text),
    )
}

/// The refusal validating `text` reports beneath its owning inferencer.
#[track_caller]
fn refusal(text: &str) -> InferencerStateValidationError {
    let report = validate(text).expect_err("the declaration is refused");
    let message = format!("{report:?}");
    let Some(error) = report.downcast_ref::<InferencerStateValidationError>() else {
        panic!("the refusal names its state rule: {message}");
    };
    error.clone()
}

#[test]
fn a_complete_paired_declaration_is_admitted() {
    validate(&statement(READS, &paired(INITIALIZE, SAVE), ""))
        .assured("every field is initialized, saved and read once at its exact type");
}

#[test]
fn a_stateless_inferencer_reads_no_state() {
    assert!(matches!(
        refusal(&statement(", 'carry_total' DENSE TENSOR<F32>[2] = state.total", "", "")),
        InferencerStateValidationError::ReadWithoutState { field } if field.as_str() == "total"
    ));
    validate(&statement("", "", "")).assured("a stateless inferencer has no state to validate");
}

#[test]
fn the_state_schema_must_exist_and_hold_required_f32_fields() {
    let missing = validate(&statement(
        ", 'state_in' DENSE TENSOR<F32>[2] = state.total",
        "STATE SCHEMA missing_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE \
         TENSOR<F32>[2] }",
        "",
    ))
    .expect_err("a missing schema is refused");
    assert!(
        matches!(
            missing.current_context(),
            RegistryError::MissingReference { reference, .. } if reference == "missing_state"
        ),
        "{missing:?}"
    );
    for (schema, expected) in [
        ("optional_state", "cannot be OPTIONAL"),
        ("integer_state", "must be F32 or a fixed-size ARRAY of F32"),
    ] {
        let error = refusal(&statement(
            ", 'state_in' DENSE TENSOR<F32>[2] = state.total",
            &format!(
                "STATE SCHEMA {schema} INITIALIZE {{ total = ZEROS }} SAVE {{ total = 'state_out' \
                 DENSE TENSOR<F32>[2] }}"
            ),
            "",
        ));
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[test]
fn initialize_and_save_set_every_field_exactly_once() {
    for (initialize, save, expected) in [
        (
            "INITIALIZE { total = ZEROS }",
            SAVE,
            "INITIALIZE does not set state field 'count'",
        ),
        (
            "INITIALIZE { total = ZEROS, count = ZEROS, total = ZEROS }",
            SAVE,
            "INITIALIZE sets state field 'total' more than once",
        ),
        (
            "INITIALIZE { total = ZEROS, count = ZEROS, other = ZEROS }",
            SAVE,
            "INITIALIZE sets 'other', which STATE SCHEMA 'paired_state' does not declare",
        ),
        (
            INITIALIZE,
            "SAVE { total = 'next_total' DENSE TENSOR<F32>[2] }",
            "SAVE does not set state field 'count'",
        ),
        (
            INITIALIZE,
            "SAVE { total = 'next_total' DENSE TENSOR<F32>[2], count = 'next-count' DENSE \
             TENSOR<F32>[], count = 'again' DENSE TENSOR<F32>[] }",
            "SAVE sets state field 'count' more than once",
        ),
        (
            INITIALIZE,
            "SAVE { total = 'next_total' DENSE TENSOR<F32>[2], count = 'next-count' DENSE \
             TENSOR<F32>[], other = 'other' DENSE TENSOR<F32>[] }",
            "SAVE sets 'other', which STATE SCHEMA 'paired_state' does not declare",
        ),
        // The record of fields is judged before the ports, so a repeated entry that repeats its
        // port too, or an unknown field saved from a routed port, names the field.
        (
            INITIALIZE,
            "SAVE { total = 'next_total' DENSE TENSOR<F32>[2], count = 'next-count' DENSE \
             TENSOR<F32>[], count = 'next-count' DENSE TENSOR<F32>[] }",
            "SAVE sets state field 'count' more than once",
        ),
        (
            INITIALIZE,
            "SAVE { total = 'next_total' DENSE TENSOR<F32>[2], count = 'next-count' DENSE \
             TENSOR<F32>[], other = 'score' DENSE TENSOR<F32>[1] }",
            "SAVE sets 'other', which STATE SCHEMA 'paired_state' does not declare",
        ),
    ] {
        let error = refusal(&statement(READS, &paired(initialize, save), ""));
        assert_eq!(error.to_string(), expected);
    }
}

#[test]
fn every_field_is_read_whole_by_exactly_one_input_of_its_exact_type() {
    for (inputs, expected) in [
        (
            ", 'carry_total' DENSE TENSOR<F32>[2] = state.total",
            "no model input reads state field 'count'".to_string(),
        ),
        (
            ", 'carry_total' DENSE TENSOR<F32>[2] = state.total, 'carry-count' DENSE \
             TENSOR<F32>[] = state.count, 'again' DENSE TENSOR<F32>[] = state.count",
            "more than one model input reads state field 'count'".to_string(),
        ),
        (
            ", 'carry_total' DENSE TENSOR<F32>[2] = state.total, 'carry-count' DENSE \
             TENSOR<F32>[] = state.other",
            "INPUTS reads state.other, which STATE SCHEMA 'paired_state' does not declare"
                .to_string(),
        ),
        (
            ", 'carry_total' DENSE TENSOR<F32>[3] = state.total, 'carry-count' DENSE \
             TENSOR<F32>[] = state.count",
            "INPUTS declares 'carry_total' as DENSE TENSOR<F32>[3], but state field 'total' is \
             DENSE TENSOR<F32>[2]"
                .to_string(),
        ),
        (
            ", 'carry_total' DENSE TENSOR<F32>[2] = state.total, 'carry-count' DENSE \
             TENSOR<F32>[1] = state.count",
            "INPUTS declares 'carry-count' as DENSE TENSOR<F32>[1], but state field 'count' is \
             DENSE TENSOR<F32>[]"
                .to_string(),
        ),
    ] {
        let error = refusal(&statement(inputs, &paired(INITIALIZE, SAVE), ""));
        assert_eq!(error.to_string(), expected);
    }
}

#[test]
fn a_state_field_inside_an_input_expression_is_refused() {
    let declared = paired(INITIALIZE, SAVE);
    for (inputs, state) in [
        (
            ", 'carry_total' DENSE TENSOR<F32>[2] = state.total, 'carry-count' DENSE \
             TENSOR<F32>[] = abs(state.count)",
            declared.as_str(),
        ),
        (
            ", 'carry_total' DENSE TENSOR<F32>[2] = state.total, 'carry-count' DENSE \
             TENSOR<F32>[] = CAST::<F32>(state.count)",
            declared.as_str(),
        ),
        (", 'carry-count' DENSE TENSOR<F32>[] = abs(state.count)", ""),
    ] {
        let error = refusal(&statement(inputs, state, ""));
        assert_eq!(
            error.to_string(),
            "INPUTS 'carry-count' reads state.count inside an expression; a model input reads a \
             state field whole, as state.count"
        );
    }
}

#[test]
fn a_saved_output_has_its_field_type_and_appears_in_no_other_clause() {
    let error = refusal(&statement(
        READS,
        &paired(
            INITIALIZE,
            "SAVE { total = 'next_total' DENSE TENSOR<F32>[2, 1], count = 'next-count' DENSE \
             TENSOR<F32>[] }",
        ),
        "",
    ));
    assert_eq!(
        error.to_string(),
        "SAVE declares 'next_total' as DENSE TENSOR<F32>[2, 1], but state field 'total' is DENSE \
         TENSOR<F32>[2]"
    );
    for outputs in [
        ", 'next_total' DENSE TENSOR<F32>[2]",
        ", 'carry_total' DENSE TENSOR<F32>[2]",
    ] {
        assert!(matches!(
            refusal(&statement(READS, &paired(INITIALIZE, SAVE), outputs)),
            InferencerStateValidationError::DuplicatePort
        ));
    }
}

#[test]
fn an_initial_value_is_a_deterministic_constant_of_the_exact_field_type() {
    for (total, expected) in [
        (
            "input.vector",
            "INITIALIZE must be constant and read no fields",
        ),
        (
            "[CAST::<F32>(length(uuid_v4())), CAST::<F32>(0)]",
            "INITIALIZE must be deterministic and side-effect-free",
        ),
        ("[CAST::<F32>(1)]", "INITIALIZE gives state field 'total'"),
        (
            "[CAST::<F64>(1.0), CAST::<F64>(2.0)]",
            "INITIALIZE gives state field 'total'",
        ),
        (
            "[CAST::<F32>(1), NULL]",
            "INITIALIZE gives state field 'total'",
        ),
    ] {
        let error = refusal(&statement(
            READS,
            &paired(
                &format!("INITIALIZE {{ total = {total}, count = ZEROS }}"),
                SAVE,
            ),
            "",
        ));
        assert!(error.to_string().starts_with(expected), "{total}: {error}");
    }
    for initialize in [
        "INITIALIZE { total = [CAST::<F32>(-0.0), CAST::<F32>(1)], count = CAST::<F32>(1) }",
        "INITIALIZE { total = [-0.0, 1.0], count = 1.0 }",
    ] {
        validate(&statement(READS, &paired(initialize, SAVE), ""))
            .assured("constants of each field's exact type are admitted");
    }
}
