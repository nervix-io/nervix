//! Layer: test harness.
//! Owns: snapshot-task persistence regressions when the node's staging area is full.
//! May depend on: runtime state replication fixtures in the parent test module.
//! Must not know: edge protocols or production scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A relay is saved once more as its domain stops, whatever room the staging area has. Giving that
/// save up would lose rows whose senders were told they are kept, and the stop would hold back
/// every other change of its node if the save waited for room.
#[nervix_primitives::test]
async fn a_stop_saves_its_relays_last_rows_while_the_staging_area_is_full() {
    use meticulous::{OptionExt as _, ResultExt as _};

    let dir = tempdir().assured("the state directory opens");
    let db = Database::builder(dir.path())
        .open()
        .assured("the state database opens");
    let runtime = Runtime::with_staging_area(1, Some(db));
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::MaterializedRelay {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Relay,
        identifier: named("latest_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let schema = test_schema(&[("status", ParseAsType::String)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        placement.clone(),
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let mut state = assignment
        .originator
        .take()
        .assured("a relay without an assignment originates locally");
    let writer = runtime
        .spawn_materialized_stream_snapshot_task(assignment.persistence)
        .assured("a runtime with a database saves its relays");
    let record = test_runtime_row([(
        "status".to_string(),
        RuntimeValue::String("ready".to_string()),
    )]);
    runtime
        .apply_materialized_stream_records(&mut state, &None, [record])
        .await
        .assured("the relay takes the row");
    let _held = runtime
        .snapshot_staging()
        .stage(1)
        .await
        .assured("an empty staging area has room for one file");

    writer.write_last();
    let stopped = runtime
        .inner
        .state_snapshot_tasks
        .wait_for_domain(&placement.domain);
    timeout(Duration::from_secs(20), stopped)
        .await
        .expect("the last save waits for no room another file holds");
    let stored = runtime
        .inner
        .state_store
        .as_ref()
        .assured("the runtime was given a database")
        .latest_snapshot(&placement)
        .assured("the stored checkpoint reads")
        .assured("the last save stored the relay's newest row");
    assert_eq!(stored.lsm, 1);
}
