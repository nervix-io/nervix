//! C access to the independently retained reports of a command.
//!
//! Layer: edges.
//! - **Owns.** The C handles of a drop report and a stop report, and their indexed borrowed reads. The
//!   module below this one owns a sync report's.
//! - **Depends on.** The shared host reports and checked C ABI helpers.
//! - **Must not know.** Command text, or how a report was collected.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects command reports to C")
)]

mod sync_report;

use nervix_client_host::{
    DiscardedWorkKind, DropReport, Failure, FailureKind, Outcome, StopCutKind, StopCutReason,
    StopEnding, StopReport,
};
pub use sync_report::*;

use crate::abi;

/// # Safety
/// The outcome is live and out is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_drop_report(
    outcome: *const Outcome,
    out: *mut *mut DropReport,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let report = abi::handle(outcome, "outcome")?
                .drop_report()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command reported no dropped entity",
                    )
                })?;
            abi::write(out, abi::into_handle(report));
            Ok(())
        })())
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_drop_report_entity_count(report: *const DropReport) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.entities().len()
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_drop_report_entity(
    report: *const DropReport,
    index: usize,
    kind: *mut *const u8,
    kind_len: *mut usize,
    name: *mut *const u8,
    name_len: *mut usize,
    discarded: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(entity) = (unsafe { abi::accessor(report) }).entities().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(kind, kind_len, entity.kind().as_bytes());
            abi::write_bytes(name, name_len, entity.name().as_bytes());
            abi::write(discarded, entity.discarded().len());
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_drop_report_discarded(
    report: *const DropReport,
    entity: usize,
    index: usize,
    kind: *mut DiscardedWorkKind,
    items: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(entity) = (unsafe { abi::accessor(report) }).entities().get(entity) else {
            return false;
        };
        let Some(work) = entity.discarded().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(kind, work.kind);
            abi::write(items, work.items);
        }
        true
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_drop_report_unreported_count(report: *const DropReport) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.unreported().len()
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_drop_report_unreported_node(
    report: *const DropReport,
    index: usize,
    name: *mut *const u8,
    name_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = (unsafe { abi::accessor(report) }).unreported().get(index) else {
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
/// The caller transfers the live handle, or passes null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_drop_report_free(report: *mut DropReport) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers the handle.
        unsafe {
            abi::release(report);
        }
    })
}

/// # Safety
/// The outcome is live and out is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_stop_report(
    outcome: *const Outcome,
    out: *mut *mut StopReport,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let report = abi::handle(outcome, "outcome")?
                .stop_report()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command reported no ended stop",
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
pub unsafe extern "C" fn nx_stop_report_domain(
    report: *const StopReport,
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
pub unsafe extern "C" fn nx_stop_report_ending(report: *const StopReport) -> StopEnding {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.ending()
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_stop_report_enforcing_request(
    report: *const StopReport,
    reference: *mut *const u8,
    reference_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(request) = (unsafe { abi::accessor(report) }).enforcing_request() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(reference, reference_len, request.as_str().as_bytes());
        }
        true
    })
}

/// # Safety
/// The report is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_stop_report_node_count(report: *const StopReport) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(report) }.nodes().len()
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_stop_report_node(
    report: *const StopReport,
    index: usize,
    name: *mut *const u8,
    name_len: *mut usize,
    reported: *mut bool,
    cuts: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = (unsafe { abi::accessor(report) }).nodes().get(index) else {
            return false;
        };
        let (reports, count) = match node.cuts() {
            Some(cuts) => (true, cuts.len()),
            None => (false, 0),
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(name, name_len, node.node().as_bytes());
            abi::write(reported, reports);
            abi::write(cuts, count);
        }
        true
    })
}

/// # Safety
/// The report is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_stop_report_cut(
    report: *const StopReport,
    node: usize,
    index: usize,
    entity_kind: *mut *const u8,
    entity_kind_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    kind: *mut StopCutKind,
    reason: *mut StopCutReason,
    items: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = (unsafe { abi::accessor(report) }).nodes().get(node) else {
            return false;
        };
        let Some(cuts) = node.cuts() else {
            return false;
        };
        let Some(cut) = cuts.get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(entity_kind, entity_kind_len, cut.entity_kind().as_bytes());
            abi::write_bytes(entity, entity_len, cut.entity().as_bytes());
            abi::write(kind, cut.kind);
            abi::write(reason, cut.reason);
            abi::write(items, cut.items);
        }
        true
    })
}

/// # Safety
/// The caller transfers the live handle, or passes null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_stop_report_free(report: *mut StopReport) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers the handle.
        unsafe {
            abi::release(report);
        }
    })
}
