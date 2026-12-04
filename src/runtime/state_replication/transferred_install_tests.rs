//! Installing a materialized relay snapshot another node transferred, under full memory classes.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The order in which the install of a transferred snapshot takes its memory classes,
//!   beside work that holds one of them and needs another, and the charges it ends with.
//! - **Depends on.** The runtime's install entry, its executor's memory classes and the sealed
//!   container's encoder.
//! - **Must not know.** How the snapshot travelled, placement decisions or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use arrow_schema::Schema as ArrowSchema;
use nervix_execution::{CapacityWaits, Executor, MemoryClass};
use nervix_models::ModelKind;
use nervix_primitives::{sync::StdArc, time::timeout};

use super::{tests::unchanged_schema_fingerprint, *};
use crate::{
    runtime::{
        MaterializedGeneration, MaterializedGenerationRecord, RuntimeState, named,
        string_branch_key,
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
            branch: string_branch_key("tenant", &format!("tenant-{index}")),
            row: test_runtime_row([("index".to_string(), RuntimeValue::I64(i64::from(index)))]),
        });
    }
    let schema = records[0].row.arrow_schema();
    let container = MaterializedGeneration::new(7, 3, 5, schema.clone(), records)
        .encode_resident_container(executor)
        .await
        .assured("a bounded generation encodes");
    (schema, container.bytes.to_vec())
}

/// Keeps `payload` as the snapshot `runtime` received for the placement it returns.
fn received(runtime: &Runtime, payload: Vec<u8>) -> RuntimeStatePlacement {
    let placement = RuntimeStatePlacement {
        domain: crate::runtime::domain("default"),
        state: RuntimeState::MaterializedRelay {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Relay,
        identifier: named("latest_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    runtime.inner.passive_runtime_state_snapshots.insert(
        placement.clone(),
        PersistedRuntimeStateEntry { lsm: 7, payload },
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
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let (schema, payload) = transferred_container(&executor).await;
    let placement = received(&runtime, payload);
    let state_read = executor.memory(MemoryClass::StateRead).capacity_bytes;
    let bulk = executor.memory(MemoryClass::Bulk).capacity_bytes;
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

    let whole_bulk_class = timeout(PROGRESS, executor.reserve(MemoryClass::Bulk, bulk))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the operation gets the bulk class while the install waits for state-read room, \
                 which holds {} bytes of it",
                executor.memory(MemoryClass::Bulk).reserved_bytes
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
    for class in [MemoryClass::StateRead, MemoryClass::Bulk] {
        assert_eq!(
            executor.memory(class).reserved_bytes,
            0,
            "the install gave back its whole {class:?} charge"
        );
    }
}
