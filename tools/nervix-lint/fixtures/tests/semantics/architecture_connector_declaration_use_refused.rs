//! Source-contract compiler fixture verifying connector declarations, vocabulary and language refuse driver crates.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "driver-free declarations cannot depend on connector implementations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(declaration, reason = "declares connector names without drivers")
)]

use callee::Plan as DriverPlan;

pub fn in_declarations() -> DriverPlan {
    callee::plan()
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "Models cannot depend on connector implementations")
)]
pub mod vocabulary {
    pub fn in_vocabulary() -> callee::Plan {
        callee::plan()
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "parser cannot depend on connector implementations")
)]
pub mod language {
    pub fn in_language() -> callee::Plan {
        callee::plan()
    }
}
