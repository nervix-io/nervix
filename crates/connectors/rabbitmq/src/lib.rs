//! The RabbitMQ connector: the `RABBITMQ QUEUE` ingestor and emitter, and the `RABBITMQ EXCHANGE`
//! emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The three entities with the plan each opens from, the one way a connection of either
//!   direction reaches its broker, the one reading of the broker's answers, the emitters' one
//!   publisher, and the network-free check of a client's configuration.
//! - **Depends on.** The connector contract, vocabulary values, the node's DNS resolver, the
//!   primitives boundary, the recovery classes, `error-stack`, and its driver stack: `lapin` with
//!   its `async-rs` runtime, Rustls's PEM and alert types, `socket2`, `url` and `futures-util`'s
//!   streams.
//! - **Must not know.** Configuration Models or Plexus, graph routing, registry state, placement,
//!   the host's retry policy, how a host shows or measures a wait, or another connector
//!   implementation.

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

pub mod exchange;
pub mod queue;
pub use exchange::*;
pub use queue::*;

mod address;
mod answer;
mod channel_closure;
mod connection;
mod offline_config;
mod publisher;
#[cfg(test)]
mod stand_in_broker;
pub use connection::RabbitMqConnectError;
pub use offline_config::validate_client_configuration;

/// What a lookup calls a queue, before its name.
const QUEUE_ENTITY: &str = "RabbitMQ queue";
/// What a lookup calls an exchange, before its name.
const EXCHANGE_ENTITY: &str = "RabbitMQ exchange";
