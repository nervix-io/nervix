//! MySQL table emitter and its pooled client.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Network-free MySQL client validation, driver-pool configuration and minimum
//!   maintenance work, what is wrong with the TLS files the driver refused, and the table emitter's
//!   SQL, parameter binding and per-record outcomes.
//! - **Depends on.** Connector plans and host services, vocabulary values, the node's bounded
//!   executor, Arrow arrays and the MySQL driver stack.
//! - **Must not know.** Graph routing, registry state, placement, the host's pool registry or
//!   other connector engines.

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

pub mod table;
pub use table::*;

mod offline_config;
pub use offline_config::validate_client_configuration;
