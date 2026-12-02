//! The Redis connector: the `REDIS PUBSUB` ingestor and emitter, and the command pool the emitter
//! publishes through.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The two Pub/Sub entities with the plan each opens from, the pooled client of a Redis
//!   `CLIENT`, which the host opens and leases to the emitters, the one way a connection of either
//!   direction reaches its server, and the network-free check of a client's configuration.
//! - **Depends on.** The connector contract, vocabulary values, the node's DNS resolver and bounded
//!   executor, the primitives boundary, the recovery classes, `error-stack`, `futures-util`,
//!   Tokio's I/O traits, and its driver stack: `redis` with its `combine` decoder, `bb8` and
//!   `tokio-rustls`.
//! - **Must not know.** Models or Plexus, graph routing, registry state, placement, the host's
//!   registry of shared clients, how a host shows or measures a wait, or another connector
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

mod connection;
pub mod pubsub;
pub use connection::{RedisAttemptError, RedisClientError};
pub use pubsub::*;

mod offline_config;
pub use offline_config::validate_client_configuration;
