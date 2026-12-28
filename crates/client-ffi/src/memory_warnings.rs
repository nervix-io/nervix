//! C access to the independently retained warnings about the memory a change is planned to need.
//!
//! Layer: edges.
//! - **Owns.** The C handle of memory warnings and its indexed borrowed reads.
//! - **Depends on.** The shared host view and checked C ABI helpers.
//! - **Must not know.** Command text, or how a figure is calculated.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects memory warnings to C")
)]

use nervix_client_host::{
    Failure, FailureKind, MemoryRoomBound, MemoryWarnings, NodeShortfall, Outcome, PlanBasis,
    PlannedMemory,
};

use crate::abi;

/// # Safety
/// The outcome is live and out is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_memory_warnings(
    outcome: *const Outcome,
    out: *mut *mut MemoryWarnings,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let warnings = abi::handle(outcome, "outcome")?
                .memory_warnings()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command raised no memory warning",
                    )
                })?;
            abi::write(out, abi::into_handle(warnings));
            Ok(())
        })())
    })
}

/// Writes a planned figure: its bytes, and whether it can be more.
///
/// # Safety
/// Non-null out-parameters are writable.
unsafe fn write_planned(planned: PlannedMemory, bytes: *mut u64, at_least: *mut bool) {
    // SAFETY: the caller guarantees writable out-parameters when non-null.
    unsafe {
        abi::write(bytes, planned.bytes());
        abi::write(at_least, planned.at_least());
    }
}

/// # Safety
/// The warnings are a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_shortfall_count(
    warnings: *const MemoryWarnings,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(warnings) }.shortfalls().len()
    })
}

/// # Safety
/// The warnings are live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_shortfall(
    warnings: *const MemoryWarnings,
    index: usize,
    server: *mut *const u8,
    server_len: *mut usize,
    planned_bytes: *mut u64,
    planned_at_least: *mut bool,
    short_by_bytes: *mut u64,
    short_by_at_least: *mut bool,
    nodes: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(shortfall) = (unsafe { abi::accessor(warnings) }).shortfalls().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(server, server_len, shortfall.server().as_bytes());
            write_planned(shortfall.planned(), planned_bytes, planned_at_least);
            write_planned(shortfall.short_by(), short_by_bytes, short_by_at_least);
            abi::write(nodes, shortfall.nodes().len());
        }
        true
    })
}

/// # Safety
/// The warnings are live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_shortfall_room(
    warnings: *const MemoryWarnings,
    index: usize,
    bytes: *mut u64,
    bound: *mut MemoryRoomBound,
    complete: *mut bool,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(shortfall) = (unsafe { abi::accessor(warnings) }).shortfalls().get(index) else {
            return false;
        };
        let room = shortfall.room();
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(bytes, room.bytes());
            abi::write(bound, room.bound());
            abi::write(complete, room.is_complete());
        }
        true
    })
}

/// # Safety
/// The warnings are live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_shortfall_control_group(
    warnings: *const MemoryWarnings,
    index: usize,
    path: *mut *const u8,
    path_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(shortfall) = (unsafe { abi::accessor(warnings) }).shortfalls().get(index) else {
            return false;
        };
        let Some(group) = shortfall.room().control_group() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(path, path_len, group.as_bytes());
        }
        true
    })
}

/// The graph node at `index` of what the change adds to the server at `shortfall`.
fn node_at(warnings: &MemoryWarnings, shortfall: usize, index: usize) -> Option<&NodeShortfall> {
    warnings.shortfalls().get(shortfall)?.nodes().get(index)
}

/// # Safety
/// The warnings are live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_shortfall_node(
    warnings: *const MemoryWarnings,
    shortfall: usize,
    index: usize,
    entity_kind: *mut *const u8,
    entity_kind_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    units: *mut u64,
    planned_bytes: *mut u64,
    planned_at_least: *mut bool,
    basis: *mut PlanBasis,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = node_at(unsafe { abi::accessor(warnings) }, shortfall, index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(entity_kind, entity_kind_len, node.entity_kind().as_bytes());
            abi::write_bytes(entity, entity_len, node.entity().as_bytes());
            abi::write(units, node.units());
            write_planned(node.planned(), planned_bytes, planned_at_least);
            abi::write(basis, node.basis());
        }
        true
    })
}

/// # Safety
/// The warnings are live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_shortfall_node_elsewhere(
    warnings: *const MemoryWarnings,
    shortfall: usize,
    index: usize,
    server: *mut *const u8,
    server_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = node_at(unsafe { abi::accessor(warnings) }, shortfall, index) else {
            return false;
        };
        let Some(elsewhere) = node.elsewhere() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(server, server_len, elsewhere.as_bytes());
        }
        true
    })
}

/// # Safety
/// The warnings are a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_awaiting_count(
    warnings: *const MemoryWarnings,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(warnings) }.awaiting().len()
    })
}

/// # Safety
/// The warnings are live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_awaiting(
    warnings: *const MemoryWarnings,
    index: usize,
    entity_kind: *mut *const u8,
    entity_kind_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    planned_bytes: *mut u64,
    planned_at_least: *mut bool,
    basis: *mut PlanBasis,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(awaiting) = (unsafe { abi::accessor(warnings) }).awaiting().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(
                entity_kind,
                entity_kind_len,
                awaiting.entity_kind().as_bytes(),
            );
            abi::write_bytes(entity, entity_len, awaiting.entity().as_bytes());
            write_planned(awaiting.planned(), planned_bytes, planned_at_least);
            abi::write(basis, awaiting.basis());
        }
        true
    })
}

/// # Safety
/// The warnings are a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_crowded_count(
    warnings: *const MemoryWarnings,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(warnings) }.crowded().len()
    })
}

/// # Safety
/// The warnings are live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_crowded(
    warnings: *const MemoryWarnings,
    index: usize,
    parametrizer: *mut *const u8,
    parametrizer_len: *mut usize,
    partitions: *mut u32,
    max_branches: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(crowded) = (unsafe { abi::accessor(warnings) }).crowded().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(
                parametrizer,
                parametrizer_len,
                crowded.parametrizer().as_bytes(),
            );
            abi::write(partitions, crowded.partitions());
            abi::write(max_branches, crowded.max_branches());
        }
        true
    })
}

/// # Safety
/// The caller transfers the live handle, or passes null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_memory_warnings_free(warnings: *mut MemoryWarnings) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers the handle.
        unsafe {
            abi::release(warnings);
        }
    })
}
