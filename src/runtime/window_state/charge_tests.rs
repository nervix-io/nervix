//! What a node reads of a window that limits its state, beside what the window itself counts.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** That the figure read from a published window is the one its admission compares with
//!   `MAX STATE SIZE`, while the window takes rows in and steps over them, and once it is reopened
//!   from its save.
//! - **Depends on.** The published window state, the window checkpoint's codec and the node's
//!   reading of state memory.
//! - **Must not know.** Which processor task runs a window, how a report words the figure, placement
//!   decisions or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU64;

use arrow_array::{ArrayRef, Float64Array, StringArray};
use meticulous::ResultExt as _;
use nervix_models::{ModelKind, ModelName, NodeRef, NodeUnitRef, ParseAsType, Unit};

use super::*;
use crate::runtime::{
    BranchKey, OptionalTestField, Runtime, RuntimeState, TestWindow, domain, named,
    state_memory::StateCopies, string_branch_key,
};

/// The branch lifetime the window belongs to.
const INCARNATION: u64 = 1;
const SECOND: i64 = 1_000_000_000;

fn field(name: &'static str, ty: ParseAsType) -> OptionalTestField {
    OptionalTestField {
        name,
        ty,
        optional: false,
    }
}

/// One branch's window of long texts and a sketch, limited to 1 MiB.
fn window() -> TestWindow {
    let mut window = TestWindow::new(
        "SET median = APPROX_QUANTILE(input.value, 50, 128), body = LAST(input.body)",
        &[
            field("value", ParseAsType::F64),
            field("body", ParseAsType::String),
        ],
        &[
            field("median", ParseAsType::F64),
            field("body", ParseAsType::String),
        ],
    );
    window.key = string_branch_key("tenant", "acme");
    window
}

/// Admit one batch with a row at each of `seconds`.
async fn admit(window: &mut TestWindow, seconds: &[i64]) {
    let bodies = seconds.iter().map(|_| "b".repeat(8 * 1024));
    let columns: Vec<ArrayRef> = vec![
        StdArc::new(Float64Array::from(vec![1.0; seconds.len()])),
        StdArc::new(StringArray::from_iter_values(bodies)),
    ];
    let timestamps: Vec<_> = seconds.iter().map(|second| second * SECOND).collect();
    let refused = window.admit(columns, &timestamps).await;
    assert_eq!(refused, Vec::<String>::new());
}

/// The state that the branch `key` of the only window on `runtime` publishes, starting from
/// `saved`.
fn published(
    runtime: &Runtime,
    key: Option<BranchKey>,
    saved: Option<PersistedRuntimeStateEntry>,
) -> ReplicatedWindowProcessorState {
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::WindowProcessor {
            schema: nervix_models::SchemaFingerprint::from_digest([5; 32]),
        },
        kind: ModelKind::WindowProcessor,
        identifier: named("windows"),
        unit: Unit::SINGLE,
        branch_key: key,
    };
    ReplicatedWindowProcessorState::counted(placement, saved, runtime)
}

fn publish(published: &ReplicatedWindowProcessorState, window: &TestWindow) {
    published
        .replace_state(&window.state, WindowCopy::Final, WindowSavePace::Interval)
        .assured("a bounded window publishes");
}

/// What `runtime` reads of its only window.
fn read(runtime: &Runtime) -> StateCopies {
    let node = NodeRef::new(ModelKind::WindowProcessor, named::<ModelName>("windows"));
    runtime
        .inner
        .state_memory
        .read()
        .of_domain(&domain("default"))
        .and_then(|units| units.get(&NodeUnitRef::new(node, Unit::SINGLE)))
        .assured("the window is registered with its node")
        .copies()
}

/// What `runtime` reads of its only window, checked to be the smallest limit that the rows of
/// `state` fit in.
fn figure(runtime: &Runtime, plan: &WindowAccumulatorPlan, state: &WindowProcessorState) -> u64 {
    let StateCopies {
        copies,
        bytes,
        fullest_bytes,
    } = read(runtime);
    assert_eq!((copies, bytes), (1, fullest_bytes));
    let limited_to = |limit: u64| {
        let mut plan = plan.clone();
        plan.max_state_bytes = Some(NonZeroU64::new(limit).assured("a window counts some bytes"));
        state.check_admission(&plan, None, &[])
    };
    if let Err(refusal) = limited_to(fullest_bytes) {
        panic!("a window that reads as {fullest_bytes} bytes takes more: {refusal:?}");
    }
    let below = fullest_bytes
        .checked_sub(1)
        .assured("a window counts some bytes");
    assert!(
        limited_to(below).is_err(),
        "a window that reads as {fullest_bytes} bytes takes less"
    );
    fullest_bytes
}

/// An operator compares the figure with the limit to see how much more a window takes. Long texts
/// count for several times their bytes, so a figure of what the window keeps would still show room
/// when the window refuses a row.
#[nervix_primitives::test]
async fn a_limited_window_reads_as_its_admission_counts_it() {
    let runtime = Runtime::new();
    let mut window = window();
    let published = published(&runtime, window.key.clone(), None);
    assert_eq!(
        read(&runtime),
        StateCopies {
            copies: 1,
            bytes: 0,
            fullest_bytes: 0
        },
        "the window has published nothing"
    );
    publish(&published, &window);
    let empty = figure(&runtime, &window.plan, &window.state);

    admit(&mut window, &[0, 0, 1]).await;
    publish(&published, &window);
    let first = figure(&runtime, &window.plan, &window.state);
    assert!(first > empty);

    admit(&mut window, &[1, 2]).await;
    publish(&published, &window);
    let full = figure(&runtime, &window.plan, &window.state);
    assert!(full > first);
    let texts = 5 * 8 * 1024;
    assert!(
        full > 2 * texts,
        "{full} bytes counted for {texts} bytes of text"
    );

    // One row of the first batch stays, and with it all that the batch counts for.
    window.step(2, 2 * SECOND);
    publish(&published, &window);
    let stepped = figure(&runtime, &window.plan, &window.state);
    assert!(stepped < full);

    window.step(3, 3 * SECOND);
    publish(&published, &window);
    assert_eq!(figure(&runtime, &window.plan, &window.state), empty);
}

/// A restarted node reopens a window from its save, whose rows arrive in other batches than those
/// the window took them in from.
#[nervix_primitives::test]
async fn a_reopened_window_reads_as_its_admission_counts_it() {
    let mut window = window();
    admit(&mut window, &[0, 1]).await;
    admit(&mut window, &[2]).await;
    let saved = window
        .state
        .to_snapshot(WindowCopy::Final, WindowSavePace::Interval)
        .assured("a bounded window publishes");
    let payload = encode_window_processor_snapshot(&saved, 3, &window.executor)
        .await
        .assured("a bounded window encodes");

    let restarted = Runtime::new();
    let entry = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 3,
        payload,
    };
    let published = published(&restarted, window.key.clone(), Some(entry));
    let restored = published
        .restore_state(
            &window.plan,
            &window.input_schema,
            INCARNATION,
            restarted.executor(),
        )
        .await
        .assured("the window fits its limit when it is reopened");
    assert_eq!(restored.state.entries.len(), 3);
    figure(&restarted, &window.plan, &restored.state);
}
