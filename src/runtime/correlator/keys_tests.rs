//! How each side of a correlator computes the keys of the records that arrive on it.

use nervix_models::ParseAsType;

use super::*;
use crate::{
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The `order_key` of these tests: an order and a payment of one tenant pair when they name one
/// order, whatever case each side writes its reference in.
fn order_key() -> crate::registry::CorrelationKeyPlan {
    test_correlation_key_plan(
        "INHERIT tenant SET order_id = lower(left.order_id)",
        "INHERIT tenant SET order_id = lower(right.order_ref), order_id = concat(output.order_id, \
         CAST::<STRING>(right.amount / right.units))",
        &[
            OptionalTestField {
                name: "tenant",
                ty: ParseAsType::String,
                optional: false,
            },
            OptionalTestField {
                name: "order_id",
                ty: ParseAsType::String,
                optional: false,
            },
        ],
    )
}

fn compiled_order_key() -> CompiledCorrelatorKeyPrograms {
    compile_correlator_key_programs(
        &named("settle"),
        &order_key(),
        &test_schema(&[
            ("tenant", ParseAsType::String),
            ("order_id", ParseAsType::String),
        ]),
        &test_schema(&[
            ("tenant", ParseAsType::String),
            ("order_ref", ParseAsType::String),
            ("amount", ParseAsType::I64),
            ("units", ParseAsType::I64),
        ]),
        None,
        offloaded_vm_settings(),
    )
    .expect("both sides of the key compile")
}

/// One batch of payments, each `(tenant, order_ref, amount, units)`.
fn payments(rows: &[(&str, &str, i64, i64)]) -> RelayRecordBatch {
    let records = rows
        .iter()
        .map(|(tenant, order_ref, amount, units)| {
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String((*tenant).to_owned()),
                ),
                (
                    "order_ref".to_string(),
                    RuntimeValue::String((*order_ref).to_owned()),
                ),
                ("amount".to_string(), RuntimeValue::I64(*amount)),
                ("units".to_string(), RuntimeValue::I64(*units)),
            ])
        })
        .collect::<Vec<_>>();
    let messages = records
        .into_iter()
        .map(|record| RelayMessage {
            key: None,
            record,
            acks: AckSet::empty(),
        })
        .collect::<Vec<_>>();
    let schema = test_schema(&[
        ("tenant", ParseAsType::String),
        ("order_ref", ParseAsType::String),
        ("amount", ParseAsType::I64),
        ("units", ParseAsType::I64),
    ]);
    RelayRecordBatch::from_messages(schema, messages).expect("the payments form one batch")
}

#[nervix_primitives::test]
async fn a_side_gives_every_record_of_a_batch_its_key_in_one_program_run() {
    let programs = compiled_order_key();
    let rows = (0..1025)
        .map(|row| {
            if row % 2 == 0 {
                ("north", "AbC", 10, 2)
            } else {
                ("south", "XyZ", 9, 3)
            }
        })
        .collect::<Vec<_>>();
    let batch = payments(&rows);
    let executor = single_worker_executor();
    CORRELATOR_KEY_VM_EXECUTIONS.with(|executions| executions.set(0));

    let ArrivingKeys { keys, failed } = accepted_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        correlator_arriving_keys(
            ProgramRun {
                executor: &executor,
                now: Timestamp::from_unix_nanos(1_000_000_000),
                ack_timing: &SharedRemoteAckTiming::default(),
            },
            &programs.right,
            CorrelatorSide::Right,
            &batch,
            &HashMap::default(),
        ),
    )
    .await
    .expect("the keys are computed");

    assert_eq!(
        CORRELATOR_KEY_VM_EXECUTIONS.with(std::cell::Cell::get),
        1,
        "every record of the batch shares one key program run"
    );
    assert!(failed.is_empty());
    assert_eq!(keys.len(), 1025);
    let expected = |tenant: &str, order: &str| {
        CorrelationKeyValue::new(vec![
            ReorderKeyPart::Utf8(tenant.to_owned()),
            ReorderKeyPart::Utf8(order.to_owned()),
        ])
    };
    assert_eq!(keys[0], Some(expected("north", "abc5")));
    assert_eq!(keys[1], Some(expected("south", "xyz3")));
}

#[nervix_primitives::test]
async fn a_record_whose_key_cannot_be_computed_gets_none_and_names_its_side_assignment_and_fields()
{
    let programs = compiled_order_key();
    let batch = payments(&[
        ("north", "AbC", 10, 2),
        ("north", "AbC", 10, 0),
        ("south", "XyZ", 9, 3),
    ]);
    let executor = single_worker_executor();
    let now = Timestamp::from_unix_nanos(1_000_000_000);

    let ArrivingKeys { keys, failed } = accepted_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        correlator_arriving_keys(
            ProgramRun {
                executor: &executor,
                now,
                ack_timing: &SharedRemoteAckTiming::default(),
            },
            &programs.right,
            CorrelatorSide::Right,
            &batch,
            &HashMap::default(),
        ),
    )
    .await
    .expect("the keys are computed");

    assert!(
        keys[0].is_some() && keys[2].is_some(),
        "the other records keep their keys"
    );
    assert_eq!(
        keys[1], None,
        "a record that divides by zero units has no key"
    );
    let [failure] = failed.as_slice() else {
        panic!("exactly the one record fails: {}", failed.len());
    };
    assert_eq!(failure.row, 1);
    let error = &failure.error;
    assert_eq!(
        (error.class, error.operation, error.operation_index),
        (
            MessageErrorClass::EVALUATION,
            MessageErrorOperation::Correlate,
            Some(1)
        ),
        "the second written assignment of the right side fails"
    );
    assert_eq!(
        error
            .fields
            .iter()
            .map(FieldPath::as_str)
            .collect::<Vec<_>>(),
        ["output.order_id", "right.amount", "right.units"],
        "the error names the fields that assignment reads through the side's own scope"
    );
    assert!(
        error
            .message
            .starts_with("correlator 'settle' CORRELATE BY RIGHT side error division_by_zero"),
        "{}",
        error.message
    );
}

#[test]
fn a_side_that_reads_an_unknown_field_fails_to_compile_naming_its_side() {
    let key = test_correlation_key_plan(
        "INHERIT tenant",
        "SET tenant = right.missing",
        &[OptionalTestField {
            name: "tenant",
            ty: ParseAsType::String,
            optional: false,
        }],
    );
    let schema = test_schema(&[("tenant", ParseAsType::String)]);
    let error = compile_correlator_key_programs(
        &named("settle"),
        &key,
        &schema,
        &schema,
        None,
        nervix_vm::VmSettings::default(),
    )
    .expect_err("the right side reads a field its record lacks");
    assert_eq!(
        error.current_context().to_string(),
        "correlator 'settle' CORRELATE BY RIGHT program is invalid"
    );
}
