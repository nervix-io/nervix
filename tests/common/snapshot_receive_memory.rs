//! The memory reservation held by the public snapshot receive probe.
//!
//! Layer: test harness.
//! - **Owns.** The probe's reservation against the Transfer Extra while it holds Data full.
//! - **Depends on.** The executor's nonblocking admission and owned reservations.
//! - **Must not know.** Snapshot encoding, node lifecycle or transport scheduling.

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::{AdmissionError, DataKind, Executor, Reservation};

pub(crate) fn try_hold_snapshot_receive_memory(
    executor: &Executor,
    room: u64,
) -> Result<Reservation, Report<AdmissionError>> {
    let held = executor
        .data_limits()
        .transfer_extra
        .as_u64()
        .checked_sub(room)
        .assured("the probe's allowance fits the Transfer Extra");
    executor.try_reserve(DataKind::Transfer, held)
}
