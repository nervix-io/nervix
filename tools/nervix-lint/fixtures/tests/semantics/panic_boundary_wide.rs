//! A boundary is declared on the exact function that observes a panic, never a whole module.
#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(client, reason = "every binding entry in this module")
)]
pub mod entries {}
