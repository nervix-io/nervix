//! Tests of the representations every binding exchanges with the host session runtime: batches
//! through the Arrow C data interface, field descriptions through the typed field list, and the
//! reports of a command through their views.
//!
//! Layer: test harness.
//! - **Owns.** Generators of bounded host columns and field descriptions, and the complete
//!   equality of what the runtime exports and takes back, or shows a host.
//! - **Depends on.** The runtime's batches, builders, schemas, field lists and report views, Arrow's
//!   C data interface, and the vocabulary's test generators.
//! - **Must not know.** Any binding or host language, sessions, or what a server does with a
//!   batch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

mod arrow;
mod command_reports;
mod domain_memory;
mod fields;
mod inspection;
mod memory_warnings;
mod state_change;
