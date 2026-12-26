//! Source-contract compiler fixture verifying every inner layer may consume connector declarations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "reuses connector declarations in Models")
)]

pub fn model_key() -> &'static str {
    callee::Key::TIMEOUT.name
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "reuses connector declarations in the parser")
)]
pub mod parser {
    pub fn key() -> callee::Key {
        callee::Key::TIMEOUT
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "reuses connector declarations in validation")
)]
pub mod decisions {
    pub fn read(entries: &[callee::Entry]) -> Option<&str> {
        callee::Reader::new(entries).optional(&callee::Key::TIMEOUT)
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "reuses connector declarations in the console")
)]
pub mod console {
    pub fn label() -> &'static str {
        callee::Key::TIMEOUT.name
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "reuses shared declaration types across declaration modules"
    )
)]
pub mod shared_declarations {
    pub const TIMEOUT: callee::Key = callee::Key::TIMEOUT;
}
