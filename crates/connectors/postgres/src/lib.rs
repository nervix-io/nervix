//! Postgres table emitter and its SQLx pooled client.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The driver's pool configuration and connection policy, what is wrong with the TLS
//!   files the driver refused, plus the table emitter's statement preparation, row bindings, insert
//!   outcomes and typed driver errors.
//! - **Depends on.** The connector contract, the validated table plan and client options, the
//!   node's bounded executor and SQLx. The emitter receives a pool lease through its host handle.
//! - **Must not know.** Graph routing, registry state, placement, pool sharing across emitters,
//!   or the host's flush and retry policy.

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
