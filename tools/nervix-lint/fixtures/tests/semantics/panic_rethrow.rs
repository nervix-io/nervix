//! A client boundary may catch a panic but not carry it further by re-raising it.
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        client,
        reason = "a binding's entry turns a panic into the host's fatal client error"
    )
)]
pub fn enter(work: impl FnOnce() -> u32) -> u32 {
    match catch_unwind(AssertUnwindSafe(work)) {
        Ok(value) => value,
        Err(payload) => resume_unwind(payload),
    }
}
