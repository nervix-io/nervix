//! C access to an independently retained cluster user inspection.
//!
//! Layer: edges.
//! - **Owns.** User inspection handles, exact borrowed UTF-8 slices, directory entry iteration,
//!   exact label iteration and typed refusal accessors.
//! - **Depends on.** The shared host user inspection and checked C ABI helpers.
//! - **Must not know.** Display parsing, password credentials, registry state or execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns C cluster user inspection handles")
)]

use nervix_client_host::{
    Failure, FailureKind, Outcome, UserAccessStatus, UserInspection, UserInspectionKind,
    UserInspectionRefusal,
};

use crate::abi;

/// # Safety
/// `outcome` is live and `out` is writable. The result is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_user_inspection(
    outcome: *const Outcome,
    out: *mut *mut UserInspection,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let inspection = abi::handle(outcome, "outcome")?
                .user_inspection()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command did not inspect cluster users",
                    )
                })?;
            abi::write(out, abi::into_handle(inspection));
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` transfers its independently owned live handle, or is null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_free(inspection: *mut UserInspection) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers this handle's ownership.
        unsafe {
            abi::release(inspection);
        }
    })
}

/// # Safety
/// `inspection` is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_kind_of(
    inspection: *const UserInspection,
) -> UserInspectionKind {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees the handle's lifetime.
        unsafe { abi::accessor(inspection).kind() }
    })
}

/// # Safety
/// `inspection` is live and `data`/`len` are writable. Bytes borrow `inspection`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_json(
    inspection: *const UserInspection,
    data: *mut *const u8,
    len: *mut usize,
) {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle and writable output pointers.
        unsafe {
            abi::write_bytes(data, len, abi::accessor(inspection).json().as_bytes());
        }
    })
}

/// # Safety
/// `inspection` is live and `out` is writable when non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_revision(
    inspection: *const UserInspection,
    out: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees the handle's lifetime.
        let Some(revision) = (unsafe { abi::accessor(inspection) }).revision() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable output pointer.
        unsafe {
            abi::write(out, revision);
        }
        true
    })
}

macro_rules! optional_text {
    ($name:ident, $getter:ident) => {
        /// # Safety
        /// `inspection` is live and non-null output pointers are writable. Bytes borrow `inspection`.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(
            inspection: *const UserInspection,
            data: *mut *const u8,
            len: *mut usize,
        ) -> bool {
            abi::guarded_value(None, || {
                // SAFETY: the caller guarantees the handle's lifetime.
                let Some(value) = (unsafe { abi::accessor(inspection) }).$getter() else {
                    return false;
                };
                // SAFETY: the caller guarantees writable output pointers.
                unsafe {
                    abi::write_bytes(data, len, value.as_bytes());
                }
                true
            })
        }
    };
}

optional_text!(nx_user_inspection_current_user, current_user);
optional_text!(nx_user_inspection_name, name);
optional_text!(nx_user_inspection_declaration, declaration);
optional_text!(nx_user_inspection_next_after, next_after);
optional_text!(nx_user_inspection_refusal_detail, refusal_detail);

/// # Safety
/// `inspection` is live and `out` is writable when non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_status(
    inspection: *const UserInspection,
    out: *mut UserAccessStatus,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees the handle's lifetime.
        let Some(status) = (unsafe { abi::accessor(inspection) }).status() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable output pointer.
        unsafe {
            abi::write(out, status);
        }
        true
    })
}

/// # Safety
/// `inspection` is live and `out` is writable when non-null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_refusal_of(
    inspection: *const UserInspection,
    out: *mut UserInspectionRefusal,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees the handle's lifetime.
        let Some(refusal) = (unsafe { abi::accessor(inspection) }).refusal() else {
            return false;
        };
        // SAFETY: the caller guarantees a writable output pointer.
        unsafe {
            abi::write(out, refusal);
        }
        true
    })
}

/// # Safety
/// `inspection` is live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_user_count(inspection: *const UserInspection) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees the handle's lifetime.
        unsafe { abi::accessor(inspection).user_count() }
    })
}

/// # Safety
/// `inspection` is live and non-null output pointers are writable. Bytes borrow `inspection`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_user_at(
    inspection: *const UserInspection,
    index: usize,
    name: *mut *const u8,
    name_len: *mut usize,
    status: *mut UserAccessStatus,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            let (entry_name, entry_status) =
                abi::handle(inspection, "inspection")?.user_entry(index)?;
            abi::write_bytes(name, name_len, entry_name.as_bytes());
            if !status.is_null() {
                abi::write(status, entry_status);
            }
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_label_count(
    inspection: *const UserInspection,
) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees the handle's lifetime.
        unsafe { abi::accessor(inspection).label_count() }
    })
}

/// # Safety
/// `inspection` is live and non-null output pointers are writable. Bytes borrow `inspection`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_label_at(
    inspection: *const UserInspection,
    index: usize,
    key: *mut *const u8,
    key_len: *mut usize,
    value: *mut *const u8,
    value_len: *mut usize,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            let (entry_key, entry_value) =
                abi::handle(inspection, "inspection")?.label_entry(index)?;
            abi::write_bytes(key, key_len, entry_key.as_bytes());
            abi::write_bytes(value, value_len, entry_value.as_bytes());
            Ok(())
        })())
    })
}

/// # Safety
/// `inspection` is live and non-null output pointers are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_user_inspection_policy(
    inspection: *const UserInspection,
    revision: *mut u64,
    count: *mut u64,
    key_bytes: *mut u64,
    value_bytes: *mut u64,
    bytes: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees the handle's lifetime.
        let Some(policy) = (unsafe { abi::accessor(inspection) }).policy() else {
            return false;
        };
        // SAFETY: non-null output pointers are writable by contract.
        unsafe {
            if !revision.is_null() {
                abi::write(revision, policy.revision.get());
            }
            if !count.is_null() {
                abi::write(count, policy.limits.count);
            }
            if !key_bytes.is_null() {
                abi::write(key_bytes, policy.limits.key_bytes);
            }
            if !value_bytes.is_null() {
                abi::write(value_bytes, policy.limits.value_bytes);
            }
            if !bytes.is_null() {
                abi::write(bytes, policy.limits.bytes);
            }
        }
        true
    })
}
