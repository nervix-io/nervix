//! Layer: test harness.
//! - **Owns.** That one evaluation of a `SET` list takes as many records as gather little memory in
//!   the fields it reads, that a chunk whose new values are too large together is divided until they
//!   fit, that only a record the list fails on by itself has no new row, and that a new row keeps
//!   the record's metadata and other fields and counts in the node's total.
//! - **Depends on.** A relay's unit with real records, the compiled list and an executor whose bulk
//!   memory a test can outgrow.
//! - **Must not know.** Which records a statement selects or which task stores the new ones.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_interconnect::RuntimeState;
use nervix_models::{
    ChangeState, DomainName, ModelKind, ModelName, ParseAsType, SchemaField, SchemaFingerprint,
    StateRowChange, Statement, Unit,
};
use nervix_vm::VmSettings;
use ubyte::ByteUnit;

use super::*;
use crate::{
    runtime::{
        Runtime, RuntimeStatePlacement, UdfExecutor,
        materialized_state::MaterializedRelayStateOriginator,
        state_row_update::StateRowColumns,
        test_fixtures::{install_unpaced_test_domain, named, row_value, string_branch_key},
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The fields of a record: its quota and a note of any length.
const FIELDS: usize = 2;

fn field(name: &str, ty: ParseAsType) -> SchemaField {
    SchemaField {
        name: named(name),
        ty,
        optional: false,
        sensitive: false,
    }
}

/// The `SET` list `text` of an update of the records.
fn update(text: &str) -> RecordUpdate {
    let source = format!("UPDATE RELAY profiles MATERIALIZED STATE record SET {text};");
    let statement = nervix_plexus::server_statement::parse_server_statement(&source)
        .assured("the test's list is one the grammar takes");
    let Statement::ChangeState(ChangeState {
        change: StateRowChange::Update(assignments),
        ..
    }) = statement
    else {
        panic!("an UPDATE ... STATE updates rows: {statement:?}");
    };
    let assignments = CompiledStateRowUpdate::compile(
        &assignments,
        StateRowColumns {
            branch: Some(&[field("tenant", ParseAsType::String)]),
            own: &[
                field("quota", ParseAsType::I64),
                field("note", ParseAsType::String),
            ],
            derived: &[
                field("ingested_at_low_watermark", ParseAsType::Datetime),
                field("ingested_at_high_watermark", ParseAsType::Datetime),
            ],
        },
        &UdfExecutor::default(),
        VmSettings::default(),
    )
    .assured("the records take the test's list");
    RecordUpdate {
        assignments,
        now: Timestamp::from_unix_nanos(1_000),
    }
}

/// A relay's unit that keeps one record for each tenant.
struct Records {
    _runtime: Runtime,
    state: MaterializedRelayStateOriginator,
    tenants: Vec<String>,
}

impl Records {
    /// Keeps a record with each quota and note of `records`, taken in one nanosecond after another.
    async fn of(records: impl IntoIterator<Item = (i64, String)>) -> Self {
        let runtime = Runtime::default();
        let domain = DomainName::parse("payments").assured("the test domain is valid");
        install_unpaced_test_domain(&runtime, &domain);
        let mut rows = Vec::new();
        for (at, (quota, note)) in (1..).zip(records) {
            let row = test_runtime_row([
                ("quota".to_string(), RuntimeValue::I64(quota)),
                ("note".to_string(), RuntimeValue::String(note)),
            ]);
            rows.push(row.with_ingested_at_watermarks(Timestamp::from_unix_nanos(at)));
        }
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain,
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([9; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::parse("profiles").assured("the test relay name is valid"),
            unit: Unit::SINGLE,
            branch_key: None,
        };
        let mut state = runtime
            .replicated_materialized_stream_state(
                placement,
                rows[0].arrow_schema(),
                None,
                Vec::new(),
                None,
            )
            .originator
            .take()
            .assured("an unplaced test relay holds its authoritative assignment");
        let mut tenants = Vec::new();
        for row in rows {
            let tenant = format!("tenant-{}", tenants.len());
            let key = string_branch_key("tenant", &tenant);
            runtime
                .apply_materialized_stream_records(&mut state, &key, [row])
                .await
                .assured("the test relay's assignment stays authoritative");
            tenants.push(tenant);
        }
        Self {
            _runtime: runtime,
            state,
            tenants,
        }
    }

    /// The records as a statement finds them.
    fn found(&self) -> Vec<FoundRecord> {
        let mut found = Vec::new();
        for (position, tenant) in self.tenants.iter().enumerate() {
            let record = self
                .state
                .read()
                .published_record(&string_branch_key("tenant", tenant))
                .assured("the unit keeps a record of each tenant");
            found.push(FoundRecord { position, record });
        }
        found
    }
}

/// The quota and the length of the note of each new row, or nothing for a record without one.
fn shapes(rows: &[Option<RuntimeRow>]) -> Vec<Option<(i64, usize)>> {
    let mut shapes = Vec::new();
    for row in rows {
        let Some(row) = row else {
            shapes.push(None);
            continue;
        };
        let (Some(RuntimeValue::I64(quota)), Some(RuntimeValue::String(note))) =
            (row_value(row, "quota"), row_value(row, "note"))
        else {
            panic!("a record has a quota and a note");
        };
        shapes.push(Some((quota, note.len())));
    }
    shapes
}

fn note(bytes: usize) -> String {
    "n".repeat(bytes)
}

/// An executor whose bulk memory holds one mebibyte.
fn one_mebibyte_of_bulk() -> Executor {
    Executor::new(ExecutionConfig {
        data: nervix_execution::DataLimits {
            data: ubyte::ByteUnit::Byte((ByteUnit::Mebibyte(1)).as_u64() / 2),
            completion_extra: ubyte::ByteUnit::Byte((ByteUnit::Mebibyte(1)).as_u64().div_ceil(2)),
            ..nervix_execution::ExecutionConfig::default().data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(1),
            snapshot_section_bytes: ByteUnit::Kibibyte(256),
            snapshot_record_bytes: ByteUnit::Kibibyte(64),
            snapshot_header_bytes: ByteUnit::Kibibyte(16),
            bulk_chunk_bytes: ByteUnit::Kibibyte(16),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("two sections, a header and a chunk fit one mebibyte")
}

/// Records are gathered before the list runs over them, so a chunk takes only as many as fit one
/// cooperative unit in the fields the list reads. A record alone is read where it is stored.
#[nervix_primitives::test]
async fn a_chunk_takes_as_many_records_as_gather_one_unit_of_bytes() {
    const NOTE: usize = 30 * 1024;
    let executor = Executor::default();
    let records = Records::of([
        (1, note(NOTE)),
        (2, note(NOTE)),
        (3, note(NOTE)),
        (4, note(4 * NOTE)),
        (5, note(1)),
    ])
    .await;
    let found = records.found();
    let first_of = async |text: &str, records: &[FoundRecord]| {
        let rows = update(text)
            .compute_first(&executor, FIELDS, records)
            .await
            .ok()
            .assured("the test's executor stays open");
        shapes(&rows)
    };

    let appended = "note = concat(state.note, '!')";
    assert_eq!(
        first_of(appended, &found).await,
        [Some((1, NOTE + 1)), Some((2, NOTE + 1))],
        "a third note would pass the unit"
    );
    assert_eq!(
        first_of(appended, &found[2..]).await,
        [Some((3, NOTE + 1))],
        "the next note passes it by itself"
    );
    assert_eq!(
        first_of(appended, &found[3..]).await,
        [Some((4, 4 * NOTE + 1))],
        "a record larger than the unit is a chunk of its own"
    );
    assert_eq!(
        first_of("quota = state.quota * 10", &found).await,
        [
            Some((10, NOTE)),
            Some((20, NOTE)),
            Some((30, NOTE)),
            Some((40, 4 * NOTE)),
            Some((50, 1)),
        ],
        "a list that reads no note takes every record at once"
    );
}

/// However little they gather, a chunk has at most as many records as a condition judges together.
#[nervix_primitives::test]
async fn a_chunk_has_at_most_as_many_records_as_a_condition_judges_together() {
    let records = Records::of([(1, note(1))]).await;
    let mut found = Vec::new();
    for _ in 0..STATE_TABLE_FILTER_CHUNK_ROWS + 3 {
        found.append(&mut records.found());
    }

    let rows = update("quota = state.quota + 1")
        .compute_first(&Executor::default(), FIELDS, &found)
        .await
        .ok()
        .assured("the test's executor stays open");
    assert_eq!(rows.len(), STATE_TABLE_FILTER_CHUNK_ROWS);
}

/// A list can make short records long. A chunk whose new values never fit the memory for them is
/// divided, and a record whose own values are larger than all of it takes all of it.
#[nervix_primitives::test]
async fn a_chunk_whose_new_values_are_too_large_together_is_divided() {
    const NOTE: usize = 10 * 1024;
    let executor = one_mebibyte_of_bulk();
    let records = Records::of((1..=4).map(|quota| (quota, note(NOTE)))).await;
    let found = records.found();
    let first_of = async |text: &str| {
        let rows = update(text)
            .compute_first(&executor, FIELDS, &found)
            .await
            .ok()
            .assured("the test's executor stays open");
        shapes(&rows)
    };

    assert_eq!(
        first_of("note = repeat(state.note, 40)").await,
        [Some((1, 40 * NOTE)), Some((2, 40 * NOTE))],
        "four notes of 400 KiB pass one mebibyte, and two do not"
    );
    assert_eq!(
        first_of("note = repeat(state.note, 200)").await,
        [Some((1, 200 * NOTE))],
        "a note of 2,000 KiB is computed alone, and never refused"
    );
}

/// The records around one the list fails on are computed with it in one evaluation.
#[nervix_primitives::test]
async fn only_the_record_the_list_fails_on_has_no_new_row() {
    let records = Records::of([(5, note(1)), (0, note(2)), (10, note(3))]).await;

    let rows = update("quota = 100 / state.quota")
        .compute_first(&Executor::default(), FIELDS, &records.found())
        .await
        .ok()
        .assured("the test's executor stays open");
    assert_eq!(shapes(&rows), [Some((20, 1)), None, Some((10, 3))]);
}

/// The new row takes the place of the record it was computed from: it was taken in when that one
/// was, and only the fields the list names are new. These count in the node's total for as long as
/// the row exists, and the others count where the record they are shared with was taken in.
#[nervix_primitives::test]
async fn a_new_row_keeps_the_metadata_and_counts_its_new_values() {
    const NOTE: usize = 32 * 1024;
    let executor = Executor::default();
    let records = Records::of([(1, note(NOTE)), (2, note(NOTE))]).await;
    let found = records.found();
    let held = || executor.held_memory().report().total_bytes;
    let before = held();

    let rows = update("note = upper(state.note)")
        .compute_first(&executor, FIELDS, &found[..1])
        .await
        .ok()
        .assured("the test's executor stays open");
    let [Some(corrected)] = rows.as_slice() else {
        panic!("the list computes the record: {rows:?}");
    };
    let stored = found[0].record.row();
    assert_eq!(
        corrected.metadata().ingested_at_low_watermark(),
        stored.metadata().ingested_at_low_watermark()
    );
    assert_eq!(
        corrected.metadata().ingested_at_high_watermark(),
        stored.metadata().ingested_at_high_watermark()
    );
    assert_eq!(row_value(corrected, "quota"), row_value(stored, "quota"));
    assert_eq!(
        row_value(corrected, "note"),
        Some(RuntimeValue::String("N".repeat(NOTE)))
    );
    assert_eq!(
        row_value(stored, "note"),
        Some(RuntimeValue::String(note(NOTE)))
    );
    let counted = held() - before;
    let new_note = u64::try_from(NOTE).assured("a test note's length fits u64");
    assert!(
        (new_note..2 * new_note).contains(&counted),
        "a new note of {new_note} bytes counts {counted}"
    );

    drop(rows);
    assert_eq!(held(), before);
}
