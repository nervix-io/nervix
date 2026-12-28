//! Controlled reservation-lifetime regressions for the snapshot probe's actual memory owner.
//!
//! Layer: test harness.
//! - **Owns.** Fixed receive room across earlier and later reservation releases.
//! - **Depends on.** The shared probe helper and the real executor's memory admission.
//! - **Must not know.** Scenario scheduling, checkpoint representations or server maps.

use meticulous::ResultExt as _;
use nervix_execution::{AdmissionError, DataKind, Executor};

use crate::snapshot_receive_memory::try_hold_snapshot_receive_memory;

const ROOM: u64 = 4096;

#[nervix_primitives::test]
async fn a_prior_charge_must_finish_before_the_probe_can_hold_its_fixed_share() {
    let executor = Executor::default();
    let data = executor.data_limits().data.as_u64();
    let capacity = executor.data_limits().transfer_extra.as_u64();
    let filled = executor
        .try_reserve(DataKind::Source, data)
        .assured("the probe fills Data");
    let prior = executor
        .try_reserve(nervix_execution::DataKind::Transfer, 8192)
        .assured("the fixture's prior request fits the budget");
    let refusal = match try_hold_snapshot_receive_memory(&executor, ROOM) {
        Err(refusal) => refusal,
        Ok(held) => {
            drop(prior);
            let free = capacity
                - executor
                    .data_memory()
                    .extra_used(nervix_execution::DataExtra::Transfer);
            panic!(
                "the probe held {} bytes rather than its {}-byte fixed share; releasing the prior \
                 charge opened {free} bytes of room instead of {ROOM}",
                held.bytes(),
                capacity - ROOM
            );
        }
    };
    assert!(matches!(
        refusal.current_context(),
        AdmissionError::BudgetExhausted { .. }
    ));
    assert_eq!(
        executor.reserved(nervix_execution::DataKind::Transfer),
        data + 8192
    );
    drop(prior);
    let held = try_hold_snapshot_receive_memory(&executor, ROOM)
        .assured("releasing the prior request admits the whole fixed share");
    assert_eq!(held.bytes(), capacity - ROOM);
    assert_eq!(
        executor.reserved(nervix_execution::DataKind::Transfer),
        data + capacity - ROOM
    );
    drop(held);
    drop(filled);
    assert_eq!(executor.reserved(nervix_execution::DataKind::Transfer), 0);
}

#[nervix_primitives::test]
async fn releasing_another_request_never_increases_the_probes_free_room() {
    let executor = Executor::default();
    let data = executor.data_limits().data.as_u64();
    let capacity = executor.data_limits().transfer_extra.as_u64();
    let filled = executor
        .try_reserve(DataKind::Source, data)
        .assured("the probe fills Data");
    let held = try_hold_snapshot_receive_memory(&executor, ROOM)
        .assured("an idle executor admits the probe's hold");
    let request = executor
        .try_reserve(nervix_execution::DataKind::Transfer, ROOM)
        .assured("one request can occupy the remaining room");
    assert_eq!(
        executor.reserved(nervix_execution::DataKind::Transfer),
        data + capacity
    );
    drop(request);
    assert_eq!(
        executor.reserved(nervix_execution::DataKind::Transfer),
        data + capacity - ROOM
    );
    let Err(refusal) = executor.try_reserve(nervix_execution::DataKind::Transfer, ROOM + 1) else {
        panic!("the fixed hold must refuse a larger request after the other release");
    };
    assert!(matches!(
        refusal.current_context(),
        AdmissionError::BudgetExhausted { .. }
    ));
    drop(held);
    drop(filled);
    assert_eq!(executor.reserved(nervix_execution::DataKind::Transfer), 0);
}
