//! The NATS connector: the `NATS SUBJECT` ingestor and emitter of Core NATS, and the `NATS STREAM`
//! ingestor and emitter of JetStream.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The four entities with the plan each opens from, the one builder of the connection
//!   options every entity's client connects with, the one way the two ingestors connect and the one
//!   way the two emitters connect, the one reading of the refusals a server answers a client with,
//!   by the outcomes each entity declares, and the network-free check of a client's configuration.
//! - **Depends on.** The connector contract, vocabulary values, the node's bounded executor, the
//!   cryptography boundary, the primitives boundary, the recovery classes, `error-stack`, and its
//!   driver stack: the maintained `async-nats` fork, `nkeys-codec`, `futures-util`'s sinks and
//!   streams, and `zeroize`.
//! - **Must not know.** Configuration Models or Plexus, graph routing, registry state, placement,
//!   how the host schedules its retries, how a host shows or measures a wait, or another connector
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

pub mod stream;
pub mod subject;
pub use stream::*;
pub use subject::*;

mod answer;
mod client;

mod offline_config;
pub use offline_config::validate_client_configuration;
