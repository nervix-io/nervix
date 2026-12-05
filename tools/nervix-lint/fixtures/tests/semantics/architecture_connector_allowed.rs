//! Source-contract compiler fixture for the composition root and its tests.

#![cfg_attr(nervix_lint, nervix::layer(data_plane, reason = "composes the connector from a validated plan"))]

pub fn connect() -> callee::Plan {
    callee::plan()
}

#[cfg_attr(nervix_lint, nervix::layer(harness, reason = "asserts the connector plan's contents"))]
pub mod tests {
    pub use callee::Plan;
}

#[cfg_attr(nervix_lint, nervix::layer(decisions, reason = "decides a vocabulary count"))]
pub mod vocabulary {
    pub fn count() -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::MIN
    }
}
