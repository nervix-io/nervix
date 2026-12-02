//! MQTT topic ingestor and emitter implementations of the shared connector contract.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The topic connectors, their typed startup plans and the MQTT transport each drives.
//! - **Depends on.** The ingestor and emitter contracts, the services their host handles supply,
//!   the typed MQTT vocabulary and the MQTT driver.
//! - **Must not know.** Graph routing, host task scheduling, registry state, placement or other
//!   connector engines.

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
