//! C access to the independently retained report of a statement that changed a state table.
//!
//! Layer: edges.
//! - **Owns.** The C handle of a state change report and its indexed borrowed reads.
//! - **Depends on.** The shared host report and checked C ABI helpers.
//! - **Must not know.** Command text, or how a change runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects state change reports to C")
)]

use nervix_client_host::{
    Failure, FailureKind, Outcome, PartitionChangeOutcome, StateChangeCancellation,
    StateChangeFailure, StateChangeOperation, StateChangeReport,
};

use crate::abi;

/// # Safety
/// The outcome is live and out is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_state_change(
    outcome: *const Outcome,
    out: *mut *mut StateChangeReport,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let report = abi::handle(outcome, "outcome")?
                .state_change()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command changed no state table",
                    )
                })?;
            abi::write(out, abi::into_handle(report));
            Ok(())
        })())
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_entity(
    report: *const StateChangeReport,
    kind: *mut *const u8,
    kind_len: *mut usize,
    name: *mut *const u8,
    name_len: *mut usize,
) {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let report = unsafe { abi::accessor(report) };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(kind, kind_len, report.entity_kind().as_bytes());
            abi::write_bytes(name, name_len, report.entity().as_bytes());
        }
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_table(
    report: *const StateChangeReport,
    name: *mut *const u8,
    name_len: *mut usize,
) {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle and writable out-parameters.
        unsafe {
            abi::write_bytes(name, name_len, abi::accessor(report).table().as_bytes());
        }
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_operation(
    report: *const StateChangeReport,
) -> StateChangeOperation {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.operation()
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_partition_count(
    report: *const StateChangeReport,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.partitions().len()
    })
}

/// Writes a partition's number and whether it has one: a graph node that runs as one unit has none,
/// and its number is written as zero.
///
/// # Safety
/// Non-null out-parameters are writable.
unsafe fn write_partition(number: Option<u32>, numbered: *mut bool, partition: *mut u32) {
    // SAFETY: the caller guarantees writable out-parameters when non-null.
    unsafe {
        abi::write(numbered, number.is_some());
        abi::write(partition, number.unwrap_or(0));
    }
}

/// # Safety
/// The report is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_partition(
    report: *const StateChangeReport,
    index: usize,
    numbered: *mut bool,
    partition: *mut u32,
    branches_examined: *mut u64,
    branches_changed: *mut u64,
    rows_changed: *mut u64,
    rows_in_flight: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(change) = (unsafe { abi::accessor(report) }).partitions().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            write_partition(change.partition(), numbered, partition);
            abi::write(branches_examined, change.branches_examined());
            abi::write(branches_changed, change.branches_changed());
            abi::write(rows_changed, change.rows_changed());
            abi::write(rows_in_flight, change.rows_in_flight());
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_partition_outcome(
    report: *const StateChangeReport,
    index: usize,
    outcome: *mut PartitionChangeOutcome,
    cancellation: *mut StateChangeCancellation,
    failure: *mut StateChangeFailure,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(change) = (unsafe { abi::accessor(report) }).partitions().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(outcome, change.outcome());
            if let Some(cause) = change.cancellation() {
                abi::write(cancellation, cause);
            }
            if let Some(reason) = change.failure() {
                abi::write(failure, reason);
            }
        }
        true
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_failed_branch_count(
    report: *const StateChangeReport,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.failed_branches().len()
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_failed_branch(
    report: *const StateChangeReport,
    index: usize,
    numbered: *mut bool,
    partition: *mut u32,
    failure: *mut StateChangeFailure,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let failed_branches = unsafe { abi::accessor(report) }.failed_branches();
        let Some(failed) = failed_branches.get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            write_partition(failed.partition(), numbered, partition);
            abi::write(failure, failed.failure());
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_failed_branch_fingerprint(
    report: *const StateChangeReport,
    index: usize,
    fingerprint: *mut *const u8,
    fingerprint_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let failed_branches = unsafe { abi::accessor(report) }.failed_branches();
        let Some(failed) = failed_branches.get(index) else {
            return false;
        };
        let Some(branch) = failed.branch() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(fingerprint, fingerprint_len, branch);
        }
        true
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_failed_branches_not_shown(
    report: *const StateChangeReport,
) -> u64 {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.failed_branches_not_shown()
    })
}

/// # Safety
/// The caller transfers the live handle, or passes null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_state_change_report_free(report: *mut StateChangeReport) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers the handle.
        unsafe {
            abi::release(report);
        }
    })
}
