//! What a node copies for a planned move while another file fills its staging area.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** One materialized relay on a node without staging room, and the copy of it that a
//!   planned move takes.
//! - **Depends on.** The production capture, the relay's state, and the state store and staging area
//!   of one node's runtime.
//! - **Must not know.** How the leader of a move drives its steps on the other nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use fjall::Database;
use nervix_models::{ParseAsType, ScheduledDomain, Unit};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    registry::ExecutionRevision,
    runtime::{
        DomainRoutingSnapshot,
        test_fixtures::{
            domain, install_test_domain_revision, named, publish_state_identity,
            scheduled_statement, test_schema,
        },
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long the capture has. It needs far less, unless it waits for the room the other file holds.
const PATIENCE: Duration = Duration::from_secs(20);

/// A planned move takes the newest row of a relay along, whatever room the staging area has. The
/// move holds the relay's producers back until it ends, so a capture that waited for room would
/// hold the domain's records for as long as another operation keeps its files, and one that was
/// refused would keep the relay where it is.
#[nervix_primitives::test]
async fn a_move_takes_its_relays_newest_row_along_while_the_staging_area_is_full() {
    let directory = tempfile::tempdir().assured("the state directory opens");
    let database = Database::builder(directory.path())
        .open()
        .assured("the state database opens");
    let runtime = Runtime::with_staging_area(1, Some(database));
    let domain = domain("default");
    let relay = NodeRef::new(ModelKind::Relay, named::<ModelName>("latest_orders"));
    let schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_statement("CREATE SCHEMA orders (status STRING);"),
            scheduled_statement(
                "CREATE RELAY latest_orders SCHEMA orders UNPARAMETRIZED WITH MATERIALIZED STATE \
                 LAST BY TIMESTAMP;",
            ),
        ],
        Vec::new(),
    );
    install_test_domain_revision(
        &runtime,
        &domain,
        ExecutionRevision::from_scheduled(&schedule)
            .assured("the fixture schedules a complete domain revision"),
        DomainRoutingSnapshot::default(),
    );
    publish_state_identity(&runtime, &domain, relay.kind, relay.identifier.clone());
    let placement = runtime
        .owner_state_placement_for_unit(
            &domain,
            RuntimeStateKind::MaterializedRelay,
            relay.kind,
            relay.identifier.clone(),
            Unit::SINGLE,
            None,
        )
        .assured("the published schedule places the relay's state");
    let mut rows = runtime
        .replicated_materialized_stream_state(
            placement.clone(),
            test_schema(&[("status", ParseAsType::String)]).arrow_schema(),
            None,
            Vec::new(),
            None,
        )
        .originator
        .assured("a relay without an owner is this node's own");
    let row = test_runtime_row([(
        "status".to_string(),
        RuntimeValue::String("ready".to_string()),
    )]);
    runtime
        .apply_materialized_stream_records(&mut rows, &None, [row])
        .await
        .assured("the relay takes the row");
    let _other = runtime
        .snapshot_staging()
        .stage(1)
        .await
        .assured("an empty staging area has room for one file");

    let coordination = CoordinationIdentity::new(named("node-1"), 11, 1);
    let capture = runtime.capture_frozen_ownership_handoff_state(
        &coordination,
        &domain,
        &relay,
        Unit::SINGLE,
    );
    let captured = timeout(PATIENCE, capture)
        .await
        .expect("a capture waits for no room another file holds")
        .expect("a capture is not refused for room another file holds");

    let [copy] = captured.as_slice() else {
        panic!("the relay has one state, not {captured:?}");
    };
    assert_eq!(copy.placement, placement.to_remote());
    assert_eq!(copy.snapshot.lsm, 1);
    let stored = runtime
        .stored_runtime_state_snapshot(&placement)
        .assured("the state store reads the copy")
        .assured("the next owner fetches the copy from this node's store");
    assert_eq!(stored.revision(), copy.snapshot.revision());
}

#[nervix_primitives::test]
async fn a_full_owner_counts_its_capture_until_the_handoff_copy_is_stored() {
    use std::io::Read as _;

    use nervix_execution::DataKind;
    use nervix_primitives::time::timeout;

    use crate::runtime_schema::{RuntimeValue, test_runtime_row};

    let directory = tempfile::tempdir().assured("the state directory opens");
    let database = fjall::Database::builder(directory.path())
        .open()
        .assured("the state database opens");
    let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3600))
        .assured("the runtime has a state store");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: crate::runtime::domain("default"),
        state: nervix_interconnect::RuntimeState::MaterializedRelay {
            schema: nervix_models::SchemaFingerprint::from_digest([1; 32]),
        },
        kind: ModelKind::Relay,
        identifier: crate::runtime::named("profiles"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let row = test_runtime_row([(
        "payload".to_string(),
        RuntimeValue::String("a".repeat(96 * 1024)),
    )]);
    let mut owner = runtime
        .replicated_materialized_stream_state(
            placement.clone(),
            row.arrow_schema(),
            None,
            Vec::new(),
            None,
        )
        .originator
        .assured("the state has a local owner");
    owner
        .update_last_by_timestamp(&None, row)
        .assured("the owner publishes a record");

    let executor = runtime.executor();
    let data = executor.data_limits().data.as_u64();
    let held = executor
        .try_reserve(
            DataKind::Source,
            executor.data_memory().available_bytes(DataKind::Source),
        )
        .assured("the rest of Data is held by the test");
    let quiesce = executor
        .try_reserve(
            DataKind::Quiesce,
            executor.data_limits().quiesce_extra.as_u64(),
        )
        .assured("the test also holds the Quiesce Extra");
    let before = executor.data_memory().total_bytes;
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .assured("the owner has a store");
    let state = runtime
        .inner
        .replicated_materialized_stream_states
        .get(&placement)
        .map(|entry| ReplicatedMaterializedRelayState::read(entry.value()))
        .assured("the owner is registered");
    let mut capture = std::pin::pin!(runtime.store_frozen_materialized_state(&placement, &state));
    timeout(Duration::from_secs(30), async {
        loop {
            assert!(futures_util::poll!(capture.as_mut()).is_pending());
            if executor.data_memory().waiting_of(DataKind::Quiesce) == 1 {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .assured("the save reaches Quiesce admission after preparing its staging file");
    assert!(
        executor.data_memory().total_bytes > before,
        "the frozen generation is counted while the encoder waits"
    );
    assert!(
        store
            .selected_copy(&placement)
            .assured("the store reads")
            .is_none()
    );

    drop(quiesce);
    let described = timeout(Duration::from_secs(30), capture)
        .await
        .assured("the capture can finish while Data remains full")
        .assured("the capture selects a checkpoint");
    assert_eq!(executor.data_memory().total_bytes, data);
    assert!(described.length > 64 * 1024);
    let mut reader = store
        .checkpoint_reader(&placement)
        .assured("the store reads")
        .assured("the captured checkpoint is present");
    let mut payload = Vec::new();
    reader
        .read_to_end(&mut payload)
        .assured("all stored pieces read");
    assert_eq!(
        u64::try_from(payload.len()).assured("the fixture fits u64"),
        described.length
    );
    assert_eq!(blake3::hash(&payload).as_bytes(), &described.digest);
    drop(held);
}
