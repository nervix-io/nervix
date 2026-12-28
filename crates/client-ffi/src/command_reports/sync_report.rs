//! C access to the independently retained report of a `SYNC`.
//!
//! Layer: edges.
//! - **Owns.** The C handle of a sync report and its indexed borrowed reads.
//! - **Depends on.** The shared host report and checked C ABI helpers.
//! - **Must not know.** Command text, or how a partition is saved or copied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a sync report to C")
)]

use nervix_client_host::{
    Failure, FailureKind, InspectionUnitKind, Outcome, OwnershipStateComponent, PartitionSync,
    PartitionSyncOutcome, SyncEnding, SyncFailure, SyncLevel, SyncReport, SyncWait, SyncWaitKind,
};

use crate::abi;

/// # Safety
/// The outcome is live and out is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_sync_report(
    outcome: *const Outcome,
    out: *mut *mut SyncReport,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let report = abi::handle(outcome, "outcome")?
                .sync_report()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command reported no ended sync",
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
pub unsafe extern "C" fn nx_sync_report_domain(
    report: *const SyncReport,
    domain: *mut *const u8,
    domain_len: *mut usize,
) {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle and writable out-parameters.
        unsafe {
            abi::write_bytes(
                domain,
                domain_len,
                abi::accessor(report).domain().as_bytes(),
            );
        }
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_level(report: *const SyncReport) -> SyncLevel {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.level()
    })
}

/// # Safety
/// The report is live and a non-null out-parameter is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_level_replicas(
    report: *const SyncReport,
    replicas: *mut u32,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(count) = (unsafe { abi::accessor(report) }).level_replicas() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable out-parameter when non-null.
        unsafe {
            abi::write(replicas, count);
        }
        true
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_ending(report: *const SyncReport) -> SyncEnding {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.ending()
    })
}

/// # Safety
/// The report is live and a non-null out-parameter is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_cancel_after(
    report: *const SyncReport,
    nanos: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(after) = (unsafe { abi::accessor(report) }).cancel_after() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable out-parameter when non-null.
        unsafe {
            abi::write(nanos, nervix_client_host::nanos(after));
        }
        true
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_count(report: *const SyncReport) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.partitions().len()
    })
}

/// The partition a host addresses, or nothing when the report lists fewer.
///
/// # Safety
/// The report is a live handle that outlives `'a`.
unsafe fn partition<'a>(report: *const SyncReport, index: usize) -> Option<&'a PartitionSync> {
    // SAFETY: the caller guarantees a live handle.
    unsafe { abi::accessor(report) }.partitions().get(index)
}

/// What the partition a host addresses was waiting for, or nothing when it was not cancelled or the
/// report lists fewer partitions.
///
/// # Safety
/// The report is a live handle that outlives `'a`.
unsafe fn waiting_for<'a>(report: *const SyncReport, index: usize) -> Option<&'a SyncWait> {
    // SAFETY: the caller guarantees a live handle.
    let partition = unsafe { partition(report, index) }?;
    partition.waiting_for()
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition(
    report: *const SyncReport,
    index: usize,
    entity_kind: *mut *const u8,
    entity_kind_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    outcome: *mut PartitionSyncOutcome,
    confirmed: *mut u32,
    asked: *mut u32,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(partition) = (unsafe { partition(report, index) }) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(
                entity_kind,
                entity_kind_len,
                partition.entity_kind().as_bytes(),
            );
            abi::write_bytes(entity, entity_len, partition.entity().as_bytes());
            abi::write(outcome, partition.outcome());
            abi::write(confirmed, partition.confirmed);
            abi::write(asked, partition.asked);
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_unit(
    report: *const SyncReport,
    index: usize,
    kind: *mut InspectionUnitKind,
    number: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(partition) = (unsafe { partition(report, index) }) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(kind, partition.unit_kind());
            if let Some(index) = partition.unit_index() {
                abi::write(number, index);
            }
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_owner(
    report: *const SyncReport,
    index: usize,
    owner: *mut *const u8,
    owner_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(partition) = (unsafe { partition(report, index) }) else {
            return false;
        };
        let Some(name) = partition.owner() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(owner, owner_len, name.as_bytes());
        }
        true
    })
}

/// # Safety
/// The report is live and a non-null out-parameter is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_failure(
    report: *const SyncReport,
    index: usize,
    failure: *mut SyncFailure,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(partition) = (unsafe { partition(report, index) }) else {
            return false;
        };
        let Some(reason) = partition.failure() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable out-parameter when non-null.
        unsafe {
            abi::write(failure, reason);
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_wait(
    report: *const SyncReport,
    index: usize,
    kind: *mut SyncWaitKind,
    states: *mut usize,
    nodes: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(wait) = (unsafe { waiting_for(report, index) }) else {
            return false;
        };
        let state_count = match wait.states() {
            Some(states) => states.len(),
            None => 0,
        };
        let node_count = match wait.nodes() {
            Some(nodes) => nodes.len(),
            None => 0,
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(kind, wait.kind());
            abi::write(states, state_count);
            abi::write(nodes, node_count);
        }
        true
    })
}

/// # Safety
/// The report is live and a non-null out-parameter is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_wait_assigned(
    report: *const SyncReport,
    index: usize,
    assigned: *mut u32,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(wait) = (unsafe { waiting_for(report, index) }) else {
            return false;
        };
        let Some(servers) = wait.assigned() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable out-parameter when non-null.
        unsafe {
            abi::write(assigned, servers);
        }
        true
    })
}

/// # Safety
/// The report is live and a non-null out-parameter is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_wait_state(
    report: *const SyncReport,
    index: usize,
    state_index: usize,
    state: *mut OwnershipStateComponent,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(wait) = (unsafe { waiting_for(report, index) }) else {
            return false;
        };
        let Some(states) = wait.states() else {
            return false;
        };
        let Some(waited) = states.get(state_index) else {
            return false;
        };
        // SAFETY: the caller guarantees a writable out-parameter when non-null.
        unsafe {
            abi::write(state, *waited);
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_partition_wait_node(
    report: *const SyncReport,
    index: usize,
    node_index: usize,
    name: *mut *const u8,
    name_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(wait) = (unsafe { waiting_for(report, index) }) else {
            return false;
        };
        let Some(nodes) = wait.nodes() else {
            return false;
        };
        let Some(node) = nodes.get(node_index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(name, name_len, node.as_str().as_bytes());
        }
        true
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_unsaved_count(report: *const SyncReport) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.unsaved().len()
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_unsaved(
    report: *const SyncReport,
    index: usize,
    entity_kind: *mut *const u8,
    entity_kind_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    states: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(unsaved) = (unsafe { abi::accessor(report) }).unsaved().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(
                entity_kind,
                entity_kind_len,
                unsaved.entity_kind().as_bytes(),
            );
            abi::write_bytes(entity, entity_len, unsaved.entity().as_bytes());
            abi::write(states, unsaved.states().len());
        }
        true
    })
}

/// # Safety
/// The report is live and a non-null out-parameter is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_unsaved_state(
    report: *const SyncReport,
    index: usize,
    state_index: usize,
    state: *mut OwnershipStateComponent,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(unsaved) = (unsafe { abi::accessor(report) }).unsaved().get(index) else {
            return false;
        };
        let Some(kept) = unsaved.states().get(state_index) else {
            return false;
        };
        // SAFETY: the caller guarantees a writable out-parameter when non-null.
        unsafe {
            abi::write(state, *kept);
        }
        true
    })
}

/// # Safety
/// The caller transfers the live handle, or passes null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_sync_report_free(report: *mut SyncReport) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers the handle.
        unsafe {
            abi::release(report);
        }
    })
}
