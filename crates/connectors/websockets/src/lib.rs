//! WebsocketsConnectionIngestor connector entities.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The public connection connector implementation surface and its network-free client
//!   configuration check.
//! - **Depends on.** The connector contract, vocabulary values and its own driver stack.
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

pub mod connection;
pub use connection::*;

mod offline_config;
pub use offline_config::validate_client_configuration;
