//! Same-host cost of inspecting a retained window near the session reply bound while its branch
//! task keeps publishing it.
//!
//! Layer: test harness.
//! - **Owns.** The overlap measurement of window publications and published-generation pages.
//! - **Depends on.** The production window publication, the bounded page builder and monotonic
//!   instants.
//! - **Must not know.** Sessions, the interconnect or publication backend internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_execution::{ExecutionOverrides, ExecutionSettings, Executor};
use nervix_models::{SessionBounds, StateInspectionSettings, StateTableRef};
use nervix_primitives::{
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

use super::{fixtures::LatencyWindows, *};
use crate::runtime::{
    WindowCopy, WindowSavePace,
    state_table_read::{StateTablePage, StateTableRead, fixtures::layout},
};

/// Retained rows, each with its own input record. At the default row bound a page returns all.
const ROWS: u64 = 1024;
/// The payload of each retained input: 1024 rows of 63 KiB come to 63 MiB, just under the
/// session's 64 MiB transfer bound, which bounds an inspection reply.
const PAYLOAD_BYTES: usize = 63 * 1024;
/// Publications measured in each sample.
const PUBLICATIONS: usize = 512;
/// Samples of each configuration.
const SAMPLES: usize = 5;
/// The node whose executor the measurement uses. Its bulk class, a thirty-second of 8 GiB,
/// holds the gathered columns, selection views and run records for a page at the transfer bound.
const NODE_MEMORY_BYTES: u64 = 8 * 1024 * 1024 * 1024;

#[test]
#[ignore = "same-host window inspection cost beside the branch task's publications"]
fn state_inspection_cost_window() {
    // The measured owner runs on the calling thread and the spawned reader on a worker, so the
    // reader's polling never takes the measured thread.
    let runtime = nervix_primitives::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .assured("the measurement runtime starts");
    runtime.block_on(measure());
}

/// A window processor without branches, and the reads its owner answers.
struct MeasuredWindow {
    windows: LatencyWindows,
    table: StateTableRef,
}

impl MeasuredWindow {
    fn new(executor: Executor) -> Self {
        let windows = LatencyWindows::unparametrized(Runtime::with_executor(executor));
        let table = windows.node.section(ProcessorStateSection::Rows);
        Self { windows, table }
    }

    /// The first page of the retained rows within the default bounds of a session.
    fn first_page(&self) -> StateTableRead<'_> {
        let columns = LatencyWindows::row_columns();
        let mut read = self.windows.node.read(&self.table, &layout(&columns));
        read.bounds.rows = StateInspectionSettings::default().max_rows.value().get();
        read.bounds.bytes = SessionBounds::default().transfer_bytes().get();
        read
    }

    /// Reads that page as the owner of the window does.
    async fn page(&self) -> StateTablePage {
        let executor = self.windows.node.runtime.inspection_executor();
        self.windows.node.page(executor, &self.first_page()).await
    }
}

async fn measure() {
    let config = ExecutionSettings::resolve(
        ExecutionOverrides::default(),
        None,
        std::num::NonZeroU64::new(NODE_MEMORY_BYTES),
    )
    .assured("the declared defaults resolve for an 8 GiB node")
    .config();
    let executor = Executor::new(config).assured("the resolved budgets hold their operations");
    let measured = StdArc::new(MeasuredWindow::new(executor));
    let windows = &measured.windows;
    let window = windows.window(None, 0..ROWS, PAYLOAD_BYTES);
    // A page measures each row as the owner does: its input and argument payload and 16 bytes.
    let mut page_bytes = 0_u64;
    for entry in &window.entries {
        page_bytes += held_row_bytes(&entry.record) + held_row_bytes(&entry.arguments) + 16;
    }
    let state = windows.state(None);
    let live = windows.live(&window);
    let publish = || {
        state
            .replace_state(&live, WindowCopy::Final, WindowSavePace::Interval)
            .assured("the branch task publishes its window");
    };
    publish();

    // A page the reader holds keeps the window it read however often the task publishes again.
    let held = measured.page().await;
    let held_revision = state.generations.load().revision;
    let returned = held.runs.iter().map(|run| run.rows).sum::<usize>();
    assert_eq!(
        u64::try_from(returned).assured("a bounded row count fits u64"),
        ROWS,
        "the page returns every retained row at the default row bound"
    );
    let bytes = SessionBounds::default().transfer_bytes().get();
    assert!(
        page_bytes <= bytes && page_bytes >= bytes / 10 * 9,
        "the page holds {page_bytes} bytes, within a tenth of the {bytes}-byte transfer bound"
    );
    let state_charge = windows.charge(&window);

    // Each sample measures both configurations back to back, so a change in the host's load
    // between samples reaches both alike.
    for sample in 0..SAMPLES {
        for inspected in [false, true] {
            let stop = StdArc::new(AtomicBool::new(false));
            let reader = inspected.then(|| {
                nervix_primitives::task::spawn({
                    let measured = measured.clone();
                    let stop = stop.clone();
                    async move {
                        let mut pages = 0_u64;
                        while !stop.load(Ordering::SeqCst) {
                            nervix_primitives::task::consume_budget().await;
                            std::hint::black_box(measured.page().await);
                            pages += 1;
                        }
                        pages
                    }
                })
            });
            let mut timings = Vec::with_capacity(PUBLICATIONS);
            let whole = Instant::now();
            for _ in 0..PUBLICATIONS {
                let started = Instant::now();
                publish();
                timings.push(started.elapsed().as_nanos());
                nervix_primitives::task::consume_budget().await;
            }
            let elapsed = whole.elapsed();
            stop.store(true, Ordering::SeqCst);
            let pages = match reader {
                Some(reader) => reader.await.assured("the reader ends with its pages"),
                None => 0,
            };
            timings.sort_unstable();
            println!(
                "state-inspection-window inspected={inspected} sample={sample} \
                 publications={PUBLICATIONS} ns_per_publication={} p50_ns={} p99_ns={} \
                 pages={pages} page_rows={returned} page_bytes={page_bytes} \
                 state_charge={state_charge} transfer_bound={bytes}",
                elapsed.as_nanos()
                    / u128::try_from(PUBLICATIONS).assured("a fixed count fits u128"),
                timings[timings.len() / 2],
                timings[timings.len() * 99 / 100],
            );
            if inspected {
                assert!(pages > 0, "the reader paged while the task published");
            }
        }
    }
    assert!(
        state.generations.load().revision > held_revision,
        "the task published past the window the reader held, without waiting for it"
    );
}
