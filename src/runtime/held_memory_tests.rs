//! Owner tests of what each holder of a batch reports to the node's held memory.
//!
//! Layer: test harness.
//! - **Owns.** For each holder, that what it reports equals what it holds, and that the report
//!   returns to zero when it lets go.
//! - **Depends on.** The holders' own types, the executor's held memory and runtime fixtures.
//! - **Must not know.** How a scenario or a command shows the figures.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the holders of the node's held memory")
)]

use std::num::NonZeroU32;

use nervix_execution::HeldMemory;
use nervix_models::{DecimalType, DecimalValue, HeldMemoryHolder, ParseAsType};
use ordered_float::OrderedFloat;

use super::{relay_held_messages::RelayHeldMessages, test_fixtures::test_schema};
use crate::runtime_schema::RuntimeValue;

/// What `memory` shows for `holder` and in total.
fn figures(memory: &HeldMemory, holder: HeldMemoryHolder) -> (u64, u64) {
    let report = memory.report();
    let line = report
        .bytes_of(holder)
        .expect("a report lists every kind of holder");
    (line, report.total_bytes)
}

fn datetime(text: &str) -> RuntimeValue {
    RuntimeValue::Datetime(
        chrono::DateTime::parse_from_rfc3339(text).expect("the test datetime parses"),
    )
}

#[test]
fn an_open_builder_reports_the_bytes_its_finished_batch_carries() {
    // A decimal column holds 16 bytes a value up to 38 digits and 32 above.
    let price = DecimalType::new(10, 2).expect("ten digits are within the bounds");
    let notional = DecimalType::new(40, 4).expect("forty digits are within the bounds");
    let decimal = |text: &str, ty: DecimalType| {
        let value = DecimalValue::read(text, ty.digits()).expect("the text is a value of its type");
        RuntimeValue::Decimal(Box::new(value))
    };
    // Every column type a runtime schema has but `BYTES`, whose values only a codec appends.
    let schema = test_schema(&[
        ("u8", ParseAsType::U8),
        ("i8", ParseAsType::I8),
        ("i16", ParseAsType::I16),
        ("u16", ParseAsType::U16),
        ("u32", ParseAsType::U32),
        ("i64", ParseAsType::I64),
        ("u64", ParseAsType::U64),
        ("took", ParseAsType::Duration),
        ("flag", ParseAsType::Bool),
        ("text", ParseAsType::String),
        ("at", ParseAsType::Datetime),
        ("ratio", ParseAsType::F32),
        ("score", ParseAsType::F64),
        ("price", ParseAsType::Decimal(price)),
        ("notional", ParseAsType::Decimal(notional)),
        (
            "triple",
            ParseAsType::Array {
                element: Box::new(ParseAsType::I32),
                len: NonZeroU32::new(3).expect("three is positive"),
            },
        ),
        (
            "words",
            ParseAsType::Vec {
                element: Box::new(ParseAsType::String),
            },
        ),
    ]);
    let mut builder = schema.batch_builder(4);
    for row in 0..5_u8 {
        for value in [
            RuntimeValue::U8(row),
            RuntimeValue::I8(i8::try_from(row).expect("a row index below 128 fits i8")),
            RuntimeValue::I16(i16::from(row)),
            RuntimeValue::U16(u16::from(row)),
            RuntimeValue::U32(u32::from(row)),
            RuntimeValue::I64(i64::from(row)),
            RuntimeValue::U64(u64::from(row)),
            RuntimeValue::Duration(nervix_models::DurationValue::from_nanoseconds(i64::from(
                row,
            ))),
            RuntimeValue::Bool(row % 2 == 0),
            RuntimeValue::String("x".repeat(usize::from(row) * 7)),
            datetime("2026-12-07T10:00:00+00:00"),
            RuntimeValue::F32(OrderedFloat(f32::from(row))),
            RuntimeValue::F64(OrderedFloat(f64::from(row))),
            decimal("-19.99", price),
            decimal("19.9999", notional),
            RuntimeValue::Array(vec![
                RuntimeValue::I32(1),
                RuntimeValue::I32(2),
                RuntimeValue::I32(3),
            ]),
            RuntimeValue::Vec(
                (0..row)
                    .map(|word| RuntimeValue::String(format!("word-{word}")))
                    .collect(),
            ),
        ] {
            builder
                .append(Some(&value))
                .expect("the value has its column's type");
        }
        builder.finish_row().expect("every column has a value");
    }
    let held = builder.held_bytes();
    let batch = builder.finish().expect("five whole rows form a batch");
    assert_eq!(
        held,
        batch.held_bytes(),
        "the builder reports what its batch carries"
    );
    assert!(held > 0);
}

#[test]
fn a_relay_hold_counts_its_batch_until_the_relay_lets_go() {
    let memory = HeldMemory::new();
    let messages = nervix_primitives::sync::Arc::new(RelayHeldMessages::new(&memory));
    let hold = RelayHeldMessages::admit_local(&messages, 3, 4096).expect("the relay is active");
    let shared = nervix_primitives::sync::Arc::clone(&hold);
    assert_eq!(
        figures(&memory, HeldMemoryHolder::Relays),
        (4096, 0),
        "the relay's line counts the batch; its buffers reach the total through their claim"
    );
    drop(hold);
    assert_eq!(
        figures(&memory, HeldMemoryHolder::Relays),
        (4096, 0),
        "a reader's queue still holds the relay's share"
    );
    drop(shared);
    assert_eq!(figures(&memory, HeldMemoryHolder::Relays), (0, 0));
}

/// A one-row relay batch carrying a 512-byte text, made the way a program's output is.
fn one_row_batch() -> super::RelayRecordBatch {
    let schema = test_schema(&[("text", ParseAsType::String)]);
    let record = crate::runtime_schema::test_runtime_row([(
        "text".to_string(),
        RuntimeValue::String("x".repeat(512)),
    )]);
    super::RelayRecordBatch::unparametrized_for_test(schema, record)
}

#[test]
fn a_collector_counts_what_it_collects_until_it_flushes() {
    let memory = HeldMemory::new();
    let line = memory.line(HeldMemoryHolder::Buffers);
    let clock = super::test_fixtures::test_domain_clock(&super::test_fixtures::domain("held"));
    let snapshot = clock
        .snapshot()
        .expect("the fixture installs a running unpaced clock");
    let mut collector = super::branch_buffering::RuntimeInputCollector::new(
        super::branch_buffering::RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        },
        &line,
    );
    let first = one_row_batch();
    let second = one_row_batch();
    let carried = first
        .held_bytes()
        .checked_add(second.held_bytes())
        .expect("two small batches fit");
    collector.push(first, &clock, &snapshot);
    collector.push(second, &clock, &snapshot);
    assert_eq!(figures(&memory, HeldMemoryHolder::Buffers).0, carried);
    let taken = collector.take_pending();
    assert_eq!(taken.len(), 2);
    assert_eq!(
        figures(&memory, HeldMemoryHolder::Buffers),
        (0, 0),
        "a flush lets the batches go from the collector's line"
    );
}

#[test]
fn a_buffer_claims_new_output_and_counts_it_until_it_lets_go() {
    let executor = nervix_execution::Executor::default();
    let line = super::held_batches::HeldBatchLine::of(&executor, HeldMemoryHolder::Buffers);
    let mut buffer = line.buffer();
    let mut batch = one_row_batch();
    buffer.take(&mut batch);
    let carried = batch.held_bytes();
    let (held, total) = figures(executor.held_memory(), HeldMemoryHolder::Buffers);
    assert_eq!(held, carried, "the line counts what the batch carries");
    assert!(
        total >= carried,
        "the batch's buffers count in the total once claimed: {total} < {carried}"
    );
    // A second buffer of the same batch counts it in the line again and nothing more in total.
    let mut copy = batch.clone();
    let mut second = line.buffer();
    second.take(&mut copy);
    assert_eq!(
        figures(executor.held_memory(), HeldMemoryHolder::Buffers),
        (carried * 2, total)
    );
    buffer.release_all();
    drop(second);
    assert_eq!(
        figures(executor.held_memory(), HeldMemoryHolder::Buffers).0,
        0
    );
    drop(batch);
    drop(copy);
    assert_eq!(
        figures(executor.held_memory(), HeldMemoryHolder::Buffers),
        (0, 0),
        "freed buffers leave the total"
    );
}

#[test]
fn a_batch_waiting_for_a_relay_counts_until_the_wait_ends() {
    let executor = nervix_execution::Executor::default();
    let messages = RelayHeldMessages::new(executor.held_memory());
    let batch = one_row_batch();
    let carried = batch.held_bytes();
    let waiting = messages.wait_for_room(&batch);
    let (line, total) = figures(executor.held_memory(), HeldMemoryHolder::WaitingForRoom);
    assert_eq!(line, carried);
    assert!(
        total >= carried,
        "a waiting batch's buffers count in the total"
    );
    drop(waiting);
    assert_eq!(
        figures(executor.held_memory(), HeldMemoryHolder::WaitingForRoom).0,
        0
    );
    drop(batch);
    assert_eq!(executor.held_memory().report().total_bytes, 0);
}
