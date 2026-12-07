//! Pulsar topic connector entities and partition inspection.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The `PULSAR TOPIC` ingestor and emitter, their shared driver client builder, and
//!   the transport operations for subscription removal and partition inspection. The two entities
//!   prepare their clients locally from their plans and contact the broker on resume.
//! - **Depends on.** The connector contract's plans and host handles, vocabulary values and the
//!   Pulsar driver stack.
//! - **Must not know.** Graph routing, registry state, placement or other connector engines.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(implementation, reason = "owns a concrete connector and its driver")
)]

pub mod topic;
pub use topic::*;
