//! A boundary names one of its kinds and a meaningful reason.
#[cfg_attr(nervix_lint, nervix::panic_boundary(server, reason = ""))]
pub fn enter(work: impl FnOnce() -> u32) -> Option<u32> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).ok()
}
