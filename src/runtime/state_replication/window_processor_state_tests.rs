//! The replicated state of a window processor branch: its periodic save, the publications a
//! snapshot reads beside, and the lifetime a restored copy must match.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** That the snapshot task persists what the branch task publishes for it, that a later
//!   publication proceeds while an earlier one is read, and that a recreated branch starts empty
//!   instead of restoring the previous lifetime's copy.
//! - **Depends on.** The runtime's window processor state, its snapshot task and its state store.
//! - **Must not know.** Placement decisions, the interconnect or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use fjall::Database;
use nervix_models::{ModelKind, ParseAsType};
use nervix_primitives::{
    sync::{mpsc, watch},
    time::timeout,
};
use tempfile::tempdir;

use super::{tests::unchanged_schema_fingerprint, *};

#[nervix_primitives::test]
async fn window_processor_snapshot_task_persists_published_state_on_interval() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_millis(10))
        .expect("runtime should open persisted state");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::WindowProcessor {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::WindowProcessor,
        identifier: named("latency_window"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let state = runtime
        .replicated_window_processor_state(placement.clone())
        .expect("window processor state should initialize");
    let (shutdown_tx, _) = watch::channel(false);
    let (snapshot_request_tx, mut snapshot_requests) = mpsc::channel(1);
    let task = runtime
        .spawn_published_branch_state_snapshot_task(
            &shutdown_tx,
            PublishedBranchState::WindowProcessor(state.clone()),
            Some(snapshot_request_tx),
            (),
            &UnitSaves::default(),
        )
        .expect("persisted runtime should spawn a snapshot task");
    let live_state = WindowProcessorState::new(
        &window_plan(
            "SET count = COUNT(input.latency)",
            ParseAsType::I64,
            &[("count", ParseAsType::I64)],
        ),
        1,
    );
    let snapshot_state = state.clone();
    let snapshot_branch = placement.branch_key.clone();
    let snapshot_owner = nervix_primitives::task::spawn(async move {
        let response = timeout(Duration::from_secs(1), snapshot_requests.recv())
            .await
            .expect("snapshot task should ask the branch task to publish")
            .expect("snapshot request channel should remain open");
        let published = snapshot_state
            .replace_state(&live_state, WindowCopy::Final, WindowSavePace::Interval)
            .change_context(ProcessorLiveStateError {
                branch: BranchScope::from(&snapshot_branch),
            });
        response
            .send(published)
            .expect("the snapshot task waits for the publication it asked for");
    });

    state.generations.mark_live_dirty();
    let expected_lsm = 1;

    wait_for_persisted_runtime_state_lsm(&runtime, &placement, expected_lsm).await;
    snapshot_owner
        .await
        .expect("snapshot owner should stop cleanly");
    assert_eq!(state.generations.last_persisted_lsm(), expected_lsm);
    assert!(!state.generations.is_live_dirty());

    shutdown_tx.send_replace(true);
    task.await.expect("snapshot task should stop cleanly");
}

/// The snapshot task, replicas and ownership handoff read the window a branch published for as
/// long as encoding it takes. The branch keeps publishing meanwhile, and the window they read stays
/// the generation they loaded.
#[test]
fn a_window_state_publication_proceeds_while_a_snapshot_reads_the_previous_one() {
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::WindowProcessor {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::WindowProcessor,
        identifier: named("latency_window"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let state = ReplicatedWindowProcessorState::new(placement, None);
    let live_state = WindowProcessorState::new(
        &window_plan(
            "SET count = COUNT(input.latency)",
            ParseAsType::I64,
            &[("count", ParseAsType::I64)],
        ),
        1,
    );
    state
        .replace_state(&live_state, WindowCopy::Final, WindowSavePace::Interval)
        .expect("the first window state should publish");
    let snapshot_read = state.generations.load();

    state
        .replace_state(&live_state, WindowCopy::Final, WindowSavePace::Interval)
        .expect("a later window state should publish while the first one is read");

    let latest = state.generations.load();
    assert_eq!(snapshot_read.revision, 1);
    assert!(snapshot_read.value.is_some());
    assert_eq!(latest.revision, 2);
    assert!(
        !nervix_primitives::sync::StdArc::ptr_eq(&snapshot_read, &latest),
        "publishing replaced the window a snapshot was reading in place"
    );
}

#[nervix_primitives::test]
async fn a_recreated_window_branch_refuses_the_previous_lifetime_checkpoint() {
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::WindowProcessor {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::WindowProcessor,
        identifier: named("latency_window"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let plan = window_plan(
        "SET count = COUNT(input.latency)",
        ParseAsType::I64,
        &[("count", ParseAsType::I64)],
    );
    let input_schema = test_schema(&[("latency", ParseAsType::I64)]);
    let state = ReplicatedWindowProcessorState::new(placement, None);
    state
        .replace_state(
            &WindowProcessorState::new(&plan, 7),
            WindowCopy::Final,
            WindowSavePace::Interval,
        )
        .expect("the first lifetime should publish");

    let resumed = state
        .restore_state(&plan, &input_schema, 7, &Executor::default())
        .await
        .expect("the matching lifetime should restore");
    assert_eq!(resumed.state.incarnation, 7);
    assert!(!state.generations.is_live_dirty());

    let recreated = state
        .restore_state(&plan, &input_schema, 8, &Executor::default())
        .await
        .expect("a new lifetime should start empty");
    assert_eq!(recreated.state.incarnation, 8);
    assert!(recreated.state.entries.is_empty());
    assert!(state.generations.is_live_dirty());
}
