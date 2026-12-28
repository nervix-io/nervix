//! Installing a copy another node transferred, under full memory classes.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The order in which the install of a transferred materialized relay snapshot takes
//!   its memory classes, beside work that holds one of them and needs another, and the charges it
//!   ends with; and that a unit starting from a transferred copy reads exactly the copy its charge
//!   covers.
//! - **Depends on.** The runtime's install entry and takeover read, its state store, its
//!   executor's memory classes and the sealed container's encoder.
//! - **Must not know.** How the snapshot travelled, placement decisions or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use arrow_schema::Schema as ArrowSchema;
use fjall::Database;
use nervix_execution::{CapacityWaits, Executor, MemoryClass};
use nervix_models::ModelKind;
use nervix_primitives::{sync::StdArc, time::timeout};

use super::{tests::unchanged_schema_fingerprint, *};
use crate::{
    runtime::{
        MaterializedGeneration, MaterializedGenerationRecord, RuntimeEnvironment, RuntimeSettings,
        RuntimeState, named, string_branch_key,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long the test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(30);

/// How many records the transferred snapshot carries, each of its own branch.
const RECORDS: u32 = 4;

/// The container a node transfers a materialized relay's state in, with the schema of its rows.
async fn transferred_container(executor: &Executor) -> (StdArc<ArrowSchema>, Vec<u8>) {
    let mut records = Vec::new();
    for index in 0..RECORDS {
        records.push(MaterializedGenerationRecord {
            _identity: None,
            branch: string_branch_key("tenant", &format!("tenant-{index}")),
            row: test_runtime_row([("index".to_string(), RuntimeValue::I64(i64::from(index)))]),
            standing: Default::default(),
        });
    }
    let schema = records[0].row.arrow_schema();
    let container = MaterializedGeneration::new(7, 3, 5, schema.clone(), records)
        .encode_resident_container(executor)
        .await
        .assured("a bounded generation encodes");
    (schema, container.as_ref().to_vec())
}

/// A runtime on `executor` whose state store lives in `directory`.
fn stored_runtime(executor: Executor, directory: &tempfile::TempDir) -> Runtime {
    let database = Database::builder(directory.path())
        .open()
        .assured("the state database opens");
    let environment = RuntimeEnvironment {
        db: Some(database),
        ..RuntimeEnvironment::transient(executor)
    };
    let settings = RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
        .assured("the runtime settings declare no validation");
    Runtime::with_environment(environment, settings).assured("the runtime opens its state store")
}

/// Keeps `payload` as the snapshot `runtime` received for the placement it returns: a transfer
/// leaves the copy as the placement's stored checkpoint and records its revision.
fn received(runtime: &Runtime, payload: Vec<u8>) -> RuntimeStatePlacement {
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: crate::runtime::domain("default"),
        state: RuntimeState::MaterializedRelay {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Relay,
        identifier: named("latest_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    runtime
        .inner
        .state_store
        .as_ref()
        .assured("the runtime has a state store")
        .persist_latest_snapshot(&placement, 7, &payload)
        .assured("the transferred copy is stored");
    runtime.inner.passive_runtime_state_snapshots.insert(
        placement.clone(),
        CheckpointMetadata {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 7,
            length: u64::try_from(payload.len()).assured("a test payload length fits u64"),
            digest: *blake3::hash(&payload).as_bytes(),
        },
    );
    placement
}

/// The install of a transferred snapshot waits for its state-read room while it holds nothing of
/// the bulk class. An operation that holds the state-read class and needs the whole bulk class
/// therefore gets it, ends, and gives the install the room it waits for. Holding bulk room
/// meanwhile, the install would keep that operation from ending, and the operation the install.
#[nervix_primitives::test]
async fn an_install_and_an_operation_that_holds_state_read_room_and_needs_bulk_both_end() {
    let executor = Executor::default();
    let waits = CapacityWaits::new();
    let directory = tempfile::tempdir().assured("the test can create a state directory");
    let runtime = stored_runtime(executor.reporting_waits_to(&waits), &directory);
    let (schema, payload) = transferred_container(&executor).await;
    let placement = received(&runtime, payload);
    let state_read = executor.memory(MemoryClass::StateRead).capacity_bytes;
    let bulk = executor.budget_capacity(nervix_execution::DataKind::Transfer);
    let held = executor
        .try_reserve(MemoryClass::StateRead, state_read)
        .assured("the operation holds the state-read class");
    let install = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let placement = placement.clone();
        async move {
            runtime
                .prepare_materialized_stream_restore(&placement, &schema)
                .await
        }
    });
    timeout(PROGRESS, waits.began())
        .await
        .assured("the install waits for state-read room");

    let whole_bulk_class = timeout(
        PROGRESS,
        executor.reserve(nervix_execution::DataKind::Transfer, bulk),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the operation gets the bulk class while the install waits for state-read room, which \
             holds {} bytes of it",
            executor.reserved(nervix_execution::DataKind::Transfer)
        )
    })
    .assured("the executor grants its whole bulk class");
    drop(whole_bulk_class);
    drop(held);
    timeout(PROGRESS, install)
        .await
        .assured("the install ends once the operation gave back its room")
        .assured("the install task joins")
        .assured("the transferred snapshot installs");

    let prepared = runtime
        .inner
        .restored_materialized_stream_states
        .get(&placement)
        .assured("the install leaves the state it built for the placement that publishes it")
        .clone();
    assert_eq!(
        ReplicatedMaterializedRelayState::read(&prepared)
            .records()
            .len(),
        usize::try_from(RECORDS).assured("a small record count addresses"),
        "every transferred record is restored"
    );
    assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
    let report = runtime.held_memory_report();
    let state_bytes = report
        .bytes_of(nervix_models::HeldMemoryHolder::State)
        .assured("the restored rows have a line in the node's memory report");
    assert!(state_bytes > 0);
    assert_eq!(
        report.total_bytes, state_bytes,
        "the install keeps its rows and returns its temporary charges"
    );
    drop(prepared);
    drop(runtime);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

/// A unit starting from a copy a transfer left reads exactly the copy its charge covers. When a
/// newer copy replaces the one it described while its charge waits for room, it gives the charge
/// back and takes one of the newer copy's exact length before it reads that copy.
#[nervix_primitives::test]
async fn a_takeover_charges_the_exact_length_of_the_copy_it_reads() {
    let executor = Executor::default();
    let waits = CapacityWaits::new();
    let directory = tempfile::tempdir().assured("the test can create a state directory");
    let runtime = stored_runtime(executor.reporting_waits_to(&waits), &directory);
    // Both copies are larger than one chunk, so the store keeps them in pieces.
    let first = vec![1_u8; 70 * 1024];
    let newer = vec![2_u8; 150 * 1024];
    let placement = received(&runtime, first);
    let kind = nervix_execution::DataKind::Quiesce;
    let held = executor
        .try_reserve(kind, executor.budget_capacity(kind))
        .assured("the test fills Data");
    let takeover = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let placement = placement.clone();
        async move { runtime.read_transferred_copy(&placement).await }
    });
    timeout(PROGRESS, waits.began())
        .await
        .assured("the takeover waits for restore metadata room");

    // A newer copy replaces the described one while the charge waits.
    runtime
        .inner
        .state_store
        .as_ref()
        .assured("the runtime has a state store")
        .persist_latest_snapshot(&placement, 8, &newer)
        .assured("the newer copy is stored");
    drop(held);
    let resumed = timeout(PROGRESS, takeover)
        .await
        .assured("the takeover ends once room frees")
        .assured("the takeover joins")
        .assured("the takeover reads its copy")
        .assured("a transfer left a copy");

    assert_eq!(resumed.entry.lsm, 8, "the takeover reads the newer copy");
    assert!(
        resumed.entry.payload == newer,
        "the takeover reads the newer copy's bytes"
    );
    assert_eq!(
        executor.data_memory().total_bytes,
        u64::try_from(newer.len()).assured("a test payload length fits u64"),
        "the charge covers exactly the copy the takeover read"
    );
}
