//! Same-host cost of reading a materialized relay's table near the session reply bound while its
//! owner keeps applying records, and of a read under a condition.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The overlap measurement of record applications and owner-side pages, and the time of
//!   a page under a condition.
//! - **Depends on.** The production materialized owner, the page reader with its fixtures, and
//!   monotonic instants.
//! - **Must not know.** Sessions, the interconnect or publication backend internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::ops::Bound;

use arrow_array::{cast::AsArray as _, types::TimestampNanosecondType};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ModelKind, ParseAsType, SchemaField, SessionBounds, StateInspectionSettings, StateTableRef,
    Timestamp,
};
use nervix_primitives::{
    sync::{
        StdArc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use super::{
    StateTablePage, StateTableRead, StateTableSeek,
    fixtures::{
        RecordedRelay, TableNode, column, executor_for_whole_pages, layout, tenant, text_columns,
        text_record, text_schema,
    },
};
use crate::{
    runtime::{CompiledSchema, Runtime, processor_state_inspection::held_row_bytes, test_schema},
    runtime_schema::{RuntimeRow, RuntimeValue, test_runtime_row},
};

/// Branches of the relay, each with one record. At the default row bound a page returns them all.
const BRANCHES: usize = 1024;
/// The payload of each record: 1024 records of 63 KiB come to 63 MiB, just under the session's
/// 64 MiB transfer bound, which bounds an inspection reply.
const PAYLOAD_BYTES: usize = 63 * 1024;
/// Record applications measured in each sample.
const UPDATES: usize = 4096;
/// Pages read under one condition in each sample.
const READS: usize = 64;
/// Samples of each configuration.
const SAMPLES: usize = 5;

/// Runs `measurement` with the measured work on the calling thread and spawned readers on workers,
/// so that no reader's polling takes the measured thread.
fn beside_readers(measurement: impl Future<Output = ()>) {
    nervix_primitives::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .assured("the measurement runtime starts")
        .block_on(measurement);
}

/// The names of the relay's branches, in the order of their keys.
fn tenants() -> Vec<String> {
    let mut tenants = Vec::with_capacity(BRANCHES);
    for number in 0..BRANCHES {
        tenants.push(format!("tenant-{number:04}"));
    }
    tenants
}

/// A relay that keeps `record(n)` in its branch number n, on a node whose pages hold every record.
async fn recorded(schema: &CompiledSchema, record: impl Fn(i64) -> RuntimeRow) -> RecordedRelay {
    let tenants = tenants();
    let node = TableNode::of_tenants(
        Runtime::with_executor(executor_for_whole_pages()),
        ModelKind::Relay,
        "profiles",
        tenants.iter().map(String::as_str),
    );
    let mut relay = RecordedRelay::of(node, schema);
    for (number, tenant) in (0..).zip(&tenants) {
        nervix_primitives::task::consume_budget().await;
        relay.record(Some(tenant), record(number)).await;
    }
    relay
}

/// The first page of `table` within the default bounds of a session.
fn first_page<'a>(
    node: &'a TableNode,
    table: &'a StateTableRef,
    columns: &[SchemaField],
) -> StateTableRead<'a> {
    let mut read = node.read(table, &layout(columns));
    read.bounds.rows = StateInspectionSettings::default().max_rows.value().get();
    read.bounds.bytes = SessionBounds::default().transfer_bytes().get();
    read
}

/// How many rows `page` holds.
fn page_rows(page: &StateTablePage) -> usize {
    page.runs.iter().map(|run| run.rows).sum()
}

/// When the latest record of `page`, which shows [`text_columns`], was ingested.
fn latest_record(page: &StateTablePage) -> Timestamp {
    let mut latest = None;
    for batch in &page.batches {
        let ingested = batch.column(2).as_primitive::<TimestampNanosecondType>();
        latest = latest.max(ingested.values().iter().max().copied());
    }
    Timestamp::from_unix_nanos(latest.assured("the page holds a record of every branch"))
}

/// A relay's owner, whose table a reader reads while its records change.
struct ReadRelay {
    node: TableNode,
    table: StateTableRef,
}

impl ReadRelay {
    /// Reads the first page as the owner of the relay does.
    async fn page(&self) -> StateTablePage {
        let read = first_page(&self.node, &self.table, &text_columns());
        self.node
            .page(self.node.runtime.inspection_executor(), &read)
            .await
    }
}

/// What a reader read beside one sample.
#[derive(Default)]
struct PagesRead {
    pages: u64,
    rows: usize,
}

#[test]
#[ignore = "same-host materialized inspection cost beside the owner's record application"]
fn state_inspection_cost_materialized_relay() {
    beside_readers(measure());
}

async fn measure() {
    // Every application replaces a branch's record with a new view of one payload, as the owner
    // keeps the batch a record arrived in, so the measurement times the application and not a copy
    // of the payload.
    let base = text_record("p".repeat(PAYLOAD_BYTES), 0);
    let record = |at: i64| {
        base.clone()
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(at))
    };
    let RecordedRelay {
        node,
        table,
        mut records,
        ..
    } = recorded(&text_schema(), record).await;
    let runtime = node.runtime.clone();
    let relay = StdArc::new(ReadRelay { node, table });
    let mut keys = Vec::with_capacity(BRANCHES);
    for name in tenants() {
        keys.push(Some(tenant(&name)));
    }
    let mut at = i64::try_from(BRANCHES).assured("a fixed count fits i64");

    let transfer_bound = SessionBounds::default().transfer_bytes().get();
    let page_bytes = u64::try_from(BRANCHES)
        .assured("a fixed count fits u64")
        .checked_mul(held_row_bytes(&base))
        .assured("the measured records fit in memory");
    assert!(
        page_bytes <= transfer_bound && page_bytes >= transfer_bound / 10 * 9,
        "the page holds {page_bytes} bytes, within a tenth of the {transfer_bound}-byte transfer \
         bound"
    );
    // A page the reader holds keeps the records it read however far the owner moves on.
    let held = relay.page().await;
    assert_eq!(
        page_rows(&held),
        BRANCHES,
        "the page returns the record of every branch at the default row bound"
    );

    // Each sample measures both configurations back to back, so a change in the host's load
    // between samples reaches both alike.
    for sample in 0..SAMPLES {
        for inspected in [false, true] {
            let stop = StdArc::new(AtomicBool::new(false));
            let reader = inspected.then(|| {
                nervix_primitives::task::spawn({
                    let relay = relay.clone();
                    let stop = stop.clone();
                    async move {
                        let mut read = PagesRead::default();
                        while !stop.load(Ordering::SeqCst) {
                            nervix_primitives::task::consume_budget().await;
                            let page = std::hint::black_box(relay.page().await);
                            read.rows += page_rows(&page);
                            read.pages += 1;
                        }
                        read
                    }
                })
            });
            let mut timings = Vec::with_capacity(UPDATES);
            let whole = Instant::now();
            for update in 0..UPDATES {
                let started = Instant::now();
                runtime
                    .apply_materialized_stream_records(
                        &mut records.state,
                        &keys[update % keys.len()],
                        [record(at)],
                    )
                    .await
                    .assured("the owner applies every measured record");
                at += 1;
                timings.push(started.elapsed().as_nanos());
            }
            let elapsed = whole.elapsed();
            stop.store(true, Ordering::SeqCst);
            let read = match reader {
                Some(reader) => reader.await.assured("the reader ends with its pages"),
                None => PagesRead::default(),
            };
            timings.sort_unstable();
            println!(
                "state-inspection-materialized inspected={inspected} sample={sample} \
                 updates={UPDATES} ns_per_update={} p50_ns={} p99_ns={} pages={} page_rows={} \
                 page_bytes={page_bytes} transfer_bound={transfer_bound}",
                elapsed.as_nanos() / u128::try_from(UPDATES).assured("a fixed count fits u128"),
                timings[timings.len() / 2],
                timings[timings.len() * 99 / 100],
                read.pages,
                read.rows,
            );
            if inspected {
                assert!(
                    read.pages > 0,
                    "the reader read pages while the owner applied records"
                );
            }
        }
    }
    assert!(
        latest_record(&relay.page().await) > latest_record(&held),
        "the owner applied records past the page the reader held, without waiting for it"
    );
}

/// A condition, and where the coordinator of a read finds the branches it can select.
struct MeasuredCondition {
    label: &'static str,
    condition: &'static str,
    seek: StateTableSeek,
    matched: usize,
}

#[test]
#[ignore = "same-host filtered materialized state inspection cost per examined row"]
fn state_inspection_cost_materialized_relay_filtered() {
    beside_readers(measure_filtered());
}

async fn measure_filtered() {
    let schema = test_schema(&[
        ("latency", ParseAsType::I64),
        ("payload", ParseAsType::String),
    ]);
    let [payload, low, high] = text_columns();
    let columns = [column("latency", ParseAsType::I64), payload, low, high];
    let text = "p".repeat(PAYLOAD_BYTES);
    let relay = recorded(&schema, |number| {
        test_runtime_row([
            ("latency".to_owned(), RuntimeValue::I64(number)),
            ("payload".to_owned(), RuntimeValue::String(text.clone())),
        ])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(number))
    })
    .await;
    let named = |tenant: &str| RuntimeValue::String(tenant.to_owned());
    let everywhere = StateTableSeek {
        fixed: Vec::new(),
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
    };
    let conditions = [
        MeasuredCondition {
            label: "state_column",
            condition: "state.latency >= 900",
            seek: everywhere.clone(),
            matched: 124,
        },
        MeasuredCondition {
            label: "branch_key",
            condition: "branch.tenant = 'tenant-0512'",
            seek: StateTableSeek {
                fixed: vec![named("tenant-0512")],
                ..everywhere.clone()
            },
            matched: 1,
        },
        MeasuredCondition {
            label: "combined_three_scopes",
            condition: "partition = 0 AND branch.tenant >= 'tenant-0800' AND state.latency > 900",
            seek: StateTableSeek {
                lower: Bound::Included(named("tenant-0800")),
                ..everywhere
            },
            matched: 123,
        },
    ];
    let executor = relay.node.runtime.inspection_executor();
    for measured in conditions {
        let mut read = first_page(&relay.node, &relay.table, &columns);
        read.seek = measured.seek;
        // A page that names every branch it finds tells how many its keys lead it to.
        read.names_every_branch = true;
        let examined = relay.node.page(executor, &read).await.runs.len();
        read.names_every_branch = false;
        read.condition = Some(relay.node.condition(measured.condition, &columns));
        for sample in 0..SAMPLES {
            let mut timings = Vec::with_capacity(READS);
            let whole = Instant::now();
            for _ in 0..READS {
                let started = Instant::now();
                let page = std::hint::black_box(relay.node.page(executor, &read).await);
                timings.push(started.elapsed().as_nanos());
                assert_eq!(page_rows(&page), measured.matched);
            }
            let elapsed = whole.elapsed();
            timings.sort_unstable();
            let all_examined = READS
                .checked_mul(examined)
                .assured("the examined rows of a sample are counted in memory");
            println!(
                "state-inspection-materialized-filtered filter={} sample={sample} reads={READS} \
                 examined_per_read={examined} matched_per_read={} ns_per_examined_row={} \
                 p50_read_ns={} p99_read_ns={}",
                measured.label,
                measured.matched,
                elapsed.as_nanos() / u128::try_from(all_examined).assured("a count fits u128"),
                timings[timings.len() / 2],
                timings[timings.len() * 99 / 100]
            );
        }
    }
}
