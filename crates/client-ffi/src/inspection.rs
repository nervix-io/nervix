//! `nx_inspection`: a retained typed state inspection.
//!
//! Layer: edges.
//! - **Owns.** Inspection handles, complete counts, schemas and borrowed verified Row frame bytes.
//! - **Depends on.** The shared inspection handle and C ABI helpers.
//! - **Must not know.** Command rendering, state storage, owner selection or row encoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the boundary declared above")
)]

use nervix_client_host::{
    Failure, FailureKind, Inspection, InspectionBranchFailureReason, InspectionColumnScope,
    Outcome, Schema,
};

use crate::abi;

/// Which scope a flat state-table column belongs to (`nx_inspection_column_scope`).
#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NxInspectionColumnScope {
    Partition = 1,
    Branch = 2,
    State = 3,
    OrderingKey = 4,
    CorrelationKey = 5,
}

impl From<InspectionColumnScope> for NxInspectionColumnScope {
    fn from(scope: InspectionColumnScope) -> Self {
        match scope {
            InspectionColumnScope::Partition => Self::Partition,
            InspectionColumnScope::Branch => Self::Branch,
            InspectionColumnScope::State => Self::State,
            InspectionColumnScope::OrderingKey => Self::OrderingKey,
            InspectionColumnScope::CorrelationKey => Self::CorrelationKey,
        }
    }
}

/// Why one branch's guest state-table scan failed (`nx_inspection_branch_failure_reason`).
#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NxInspectionBranchFailureReason {
    ModuleCompilation = 1,
    Instantiation = 2,
    Initialization = 3,
    StateRestore = 4,
    Trap = 5,
    LimitExceeded = 6,
    InvalidReply = 7,
    GuestRefused = 8,
    Deadline = 9,
}

impl From<InspectionBranchFailureReason> for NxInspectionBranchFailureReason {
    fn from(reason: InspectionBranchFailureReason) -> Self {
        match reason {
            InspectionBranchFailureReason::ModuleCompilation => Self::ModuleCompilation,
            InspectionBranchFailureReason::Instantiation => Self::Instantiation,
            InspectionBranchFailureReason::Initialization => Self::Initialization,
            InspectionBranchFailureReason::StateRestore => Self::StateRestore,
            InspectionBranchFailureReason::Trap => Self::Trap,
            InspectionBranchFailureReason::LimitExceeded => Self::LimitExceeded,
            InspectionBranchFailureReason::InvalidReply => Self::InvalidReply,
            InspectionBranchFailureReason::GuestRefused => Self::GuestRefused,
            InspectionBranchFailureReason::Deadline => Self::Deadline,
        }
    }
}

/// # Safety
/// `outcome` is live; `out` is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_inspection(
    outcome: *const Outcome,
    out: *mut *mut Inspection,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let state = abi::handle(outcome, "outcome")?
                .state_inspection()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command did not inspect state",
                    )
                })?;
            abi::write(out, abi::into_handle(state));
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live; non-null out-parameters are writable. Bytes borrow this handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_json(
    inspection: *const Inspection,
    data: *mut *const u8,
    len: *mut usize,
) {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle and writable out-parameters.
        unsafe {
            abi::write_bytes(data, len, abi::accessor(inspection).json().as_bytes());
        }
    })
}

/// # Safety
/// `inspection` is live; non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_counts(
    inspection: *const Inspection,
    branches: *mut u64,
    rows: *mut u64,
    bytes: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(counts) = (unsafe { abi::accessor(inspection) }).counts() else {
            return false;
        };
        // SAFETY: the caller guarantees writable non-null out-parameters.
        unsafe {
            abi::write(branches, counts.branches);
            abi::write(rows, counts.rows);
            abi::write(bytes, counts.bytes);
        }
        true
    })
}

/// # Safety
/// `inspection` is live; non-null outputs are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_state_memory(
    inspection: *const Inspection,
    private_bytes: *mut u64,
    shared_input_bytes: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(memory) = (unsafe { abi::accessor(inspection) })
            .counts()
            .and_then(|counts| counts.resident_memory)
        else {
            return false;
        };
        // SAFETY: the caller guarantees writable non-null out-parameters.
        unsafe {
            abi::write(private_bytes, memory.private_bytes);
            abi::write(shared_input_bytes, memory.shared_input_bytes);
        }
        true
    })
}

/// # Safety
/// `inspection` is live; `out` is writable. The returned schema is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_schema(
    inspection: *const Inspection,
    unit: usize,
    section: usize,
    out: *mut *mut Schema,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let schema = abi::handle(inspection, "inspection")?.schema(unit, section)?;
            abi::write(out, abi::into_handle(schema));
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live; `data` and `len` are writable. Bytes borrow this handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_row_frame(
    inspection: *const Inspection,
    unit: usize,
    section: usize,
    frame: usize,
    data: *mut *const u8,
    len: *mut usize,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(data, "data")?;
            abi::require_out(len, "len")?;
            let frame = abi::handle(inspection, "inspection")?.frame(unit, section, frame)?;
            abi::write_bytes(data, len, frame.bytes());
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live; non-null out-parameters are writable. Bytes borrow this handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_rejection_detail(
    inspection: *const Inspection,
    data: *mut *const u8,
    len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(detail) = (unsafe { abi::accessor(inspection) }).rejection_detail() else {
            return false;
        };
        // SAFETY: the caller guarantees writable non-null out-parameters.
        unsafe {
            abi::write_bytes(data, len, detail.as_bytes());
        }
        true
    })
}

/// # Safety
/// `inspection` is live; non-null out-parameters are writable. Bytes borrow this handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_continuation(
    inspection: *const Inspection,
    data: *mut *const u8,
    len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(token) = (unsafe { abi::accessor(inspection) }).continuation() else {
            return false;
        };
        // SAFETY: the caller guarantees writable non-null out-parameters.
        unsafe {
            abi::write_bytes(data, len, token.as_bytes());
        }
        true
    })
}

/// # Safety
/// `inspection` is live; non-null out-parameters are writable. Name bytes borrow this handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_table(
    inspection: *const Inspection,
    name: *mut *const u8,
    name_len: *mut usize,
    rows: *mut u64,
    column_count: *mut usize,
    frame_count: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(table) = (unsafe { abi::accessor(inspection) }).table() else {
            return false;
        };
        // SAFETY: the caller guarantees writable non-null out-parameters.
        unsafe {
            abi::write_bytes(name, name_len, table.table.as_str().as_bytes());
            abi::write(rows, table.rows);
            abi::write(column_count, table.columns.len());
            abi::write(frame_count, table.frames.len());
        }
        true
    })
}

/// # Safety
/// `inspection` is live; non-null out-parameters are writable. Name bytes borrow this handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_table_column(
    inspection: *const Inspection,
    index: usize,
    scope: *mut NxInspectionColumnScope,
    name: *mut *const u8,
    name_len: *mut usize,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(scope, "scope")?;
            abi::require_out(name, "name")?;
            abi::require_out(name_len, "name_len")?;
            let inspection = abi::handle(inspection, "inspection")?;
            let table = inspection.table().ok_or_else(|| {
                Failure::new(
                    FailureKind::InvalidArgument,
                    "the inspection is not a flat state table",
                )
            })?;
            let column = table.columns.get(index).ok_or_else(|| {
                Failure::new(
                    FailureKind::InvalidArgument,
                    "the state table has no column at that index",
                )
            })?;
            abi::write(scope, NxInspectionColumnScope::from(column.scope));
            abi::write_bytes(name, name_len, column.field.name.as_str().as_bytes());
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live; `out` is writable. The returned schema is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_table_schema(
    inspection: *const Inspection,
    out: *mut *mut Schema,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let schema = abi::handle(inspection, "inspection")?.table_schema()?;
            abi::write(out, abi::into_handle(schema));
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live; `data` and `len` are writable. Bytes borrow this handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_table_row_frame(
    inspection: *const Inspection,
    frame: usize,
    data: *mut *const u8,
    len: *mut usize,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(data, "data")?;
            abi::require_out(len, "len")?;
            let frame = abi::handle(inspection, "inspection")?.table_frame(frame)?;
            abi::write_bytes(data, len, frame.bytes());
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live. Returns 0 when not a flat state table or when no branch failed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_table_branch_failure_count(
    inspection: *const Inspection,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        (unsafe { abi::accessor(inspection) })
            .table_branch_failures()
            .len()
    })
}

/// # Safety
/// `inspection` is live; non-null out-parameters are writable. Fingerprint and detail bytes borrow
/// this handle (`NULL` and length `0` when absent).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_table_branch_failure(
    inspection: *const Inspection,
    index: usize,
    fingerprint: *mut *const u8,
    fingerprint_len: *mut usize,
    reason: *mut NxInspectionBranchFailureReason,
    detail: *mut *const u8,
    detail_len: *mut usize,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(fingerprint, "fingerprint")?;
            abi::require_out(fingerprint_len, "fingerprint_len")?;
            abi::require_out(reason, "reason")?;
            abi::require_out(detail, "detail")?;
            abi::require_out(detail_len, "detail_len")?;
            let inspection = abi::handle(inspection, "inspection")?;
            let table = inspection.table().ok_or_else(|| {
                Failure::new(
                    FailureKind::InvalidArgument,
                    "the inspection is not a flat state table",
                )
            })?;
            let failure = table.branch_failures.get(index).ok_or_else(|| {
                Failure::new(
                    FailureKind::InvalidArgument,
                    "the state table has no branch failure at that index",
                )
            })?;
            match &failure.branch_fingerprint {
                Some(fp) => abi::write_bytes(fingerprint, fingerprint_len, fp.fingerprint()),
                None => {
                    abi::write(fingerprint, std::ptr::null());
                    abi::write(fingerprint_len, 0);
                }
            }
            abi::write(
                reason,
                NxInspectionBranchFailureReason::from(failure.reason),
            );
            match &failure.detail {
                Some(text) => abi::write_bytes(detail, detail_len, text.as_bytes()),
                None => {
                    abi::write(detail, std::ptr::null());
                    abi::write(detail_len, 0);
                }
            }
            Ok(())
        })())
    })
}

/// # Safety
/// A non-null handle was returned by this library and has not been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_inspection_free(inspection: *mut Inspection) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers its one independently owned handle.
        unsafe {
            abi::release(inspection);
        }
    })
}
