//! Amazon SQS queue ingestor and emitter implementations.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The concrete queue connectors and the public entry point for checking SQS client
//!   configuration before the host stores it.
//! - **Depends on.** The connector contract, vocabulary values and the AWS SQS SDK.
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

pub mod queue;
pub use queue::*;
