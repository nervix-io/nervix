//! C access to what a cluster status says of the node that answered it and the cluster schedule.
//!
//! Layer: edges.
//! - **Owns.** The C handle of a cluster status and its borrowed reads, including its
//!   under-replicated stateful units.
//! - **Depends on.** The shared host status and checked C ABI helpers.
//! - **Must not know.** Command text, how a node loads its graphs, or how the scheduler places
//!   units.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster statuses to C")
)]

use nervix_client_host::{ClusterStatus, Failure, FailureKind, InspectionUnitKind, Outcome};

use crate::abi;

/// Which execution-unit shape an under-replicated unit has (`nx_unit_kind`).
#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NxUnitKind {
    Single = 1,
    Partition = 2,
    Instance = 3,
}

impl From<InspectionUnitKind> for NxUnitKind {
    fn from(kind: InspectionUnitKind) -> Self {
        match kind {
            InspectionUnitKind::Single => Self::Single,
            InspectionUnitKind::Partition => Self::Partition,
            InspectionUnitKind::Instance => Self::Instance,
        }
    }
}

/// # Safety
/// The outcome is live and out is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_cluster_status(
    outcome: *const Outcome,
    out: *mut *mut ClusterStatus,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let status = abi::handle(outcome, "outcome")?
                .cluster_status()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command did not read the cluster status",
                    )
                })?;
            abi::write(out, abi::into_handle(status));
            Ok(())
        })())
    })
}

/// # Safety
/// The status is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_cluster_status_node(
    status: *const ClusterStatus,
    data: *mut *const u8,
    len: *mut usize,
) {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle and writable out-parameters.
        unsafe {
            abi::write_bytes(data, len, abi::accessor(status).node().as_bytes());
        }
    })
}

/// # Safety
/// The status is live and a non-null out-parameter is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_cluster_status_loaded_revision(
    status: *const ClusterStatus,
    revision: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(loaded) = (unsafe { abi::accessor(status) }).loaded_revision() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable out-parameter when non-null.
        unsafe {
            abi::write(revision, loaded);
        }
        true
    })
}

/// # Safety
/// The status is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_cluster_status_refused_graphs(
    status: *const ClusterStatus,
    revision: *mut u64,
    domain: *mut *const u8,
    domain_len: *mut usize,
    reason: *mut *const u8,
    reason_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(refused) = (unsafe { abi::accessor(status) }).refused_graphs() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(revision, refused.revision);
            abi::write_bytes(domain, domain_len, refused.domain.as_str().as_bytes());
            abi::write_bytes(reason, reason_len, refused.reason.as_bytes());
        }
        true
    })
}

/// # Safety
/// The status is live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_cluster_status_under_replicated_unit_count(
    status: *const ClusterStatus,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(status) }
            .under_replicated_units()
            .len()
    })
}

/// # Safety
/// The status is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_cluster_status_under_replicated_unit(
    status: *const ClusterStatus,
    index: usize,
    domain: *mut *const u8,
    domain_len: *mut usize,
    entity_kind: *mut *const u8,
    entity_kind_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    unit_kind: *mut NxUnitKind,
    has_unit_index: *mut bool,
    unit_index: *mut u64,
    replicas: *mut u32,
    requested_replicas: *mut u32,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(unit) = (unsafe { abi::accessor(status) })
            .under_replicated_units()
            .get(index)
        else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(domain, domain_len, unit.domain().as_bytes());
            abi::write_bytes(entity_kind, entity_kind_len, unit.entity_kind().as_bytes());
            abi::write_bytes(entity, entity_len, unit.entity().as_bytes());
            abi::write(unit_kind, NxUnitKind::from(unit.unit_kind()));
            let index_value = unit.unit_index();
            abi::write(has_unit_index, index_value.is_some());
            abi::write(unit_index, index_value.unwrap_or(0));
            abi::write(replicas, unit.replicas());
            abi::write(requested_replicas, unit.requested_replicas());
        }
        true
    })
}

/// # Safety
/// The status is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_cluster_status_json(
    status: *const ClusterStatus,
    data: *mut *const u8,
    len: *mut usize,
) {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle and writable out-parameters.
        unsafe {
            abi::write_bytes(data, len, abi::accessor(status).json().as_bytes());
        }
    })
}

/// # Safety
/// The caller transfers the live handle, or passes null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_cluster_status_free(status: *mut ClusterStatus) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers ownership exactly once.
        unsafe { abi::release(status) }
    })
}
