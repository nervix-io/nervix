//! C access to what a cluster status says of the node that answered it.
//!
//! Layer: edges.
//! - **Owns.** The C handle of a cluster status and its borrowed reads.
//! - **Depends on.** The shared host status and checked C ABI helpers.
//! - **Must not know.** Command text, or how a node loads its graphs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster statuses to C")
)]

use nervix_client_host::{ClusterStatus, Failure, FailureKind, Outcome};

use crate::abi;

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
