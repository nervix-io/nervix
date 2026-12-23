//! The MongoDB connector: the `MONGODB COLLECTION` emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The collection entity with the plan it opens from, the node's shared MongoDB client
//!   that a `MONGODB` client's emitters write through, the network-free check of a client's
//!   configuration, the private identity file a client's TLS files become and what is wrong with
//!   those files once the driver refused it, the BSON document each mapped row becomes, and what
//!   MongoDB's answer to a write means for each document in it.
//! - **Depends on.** The connector contract, vocabulary values, the node's bounded executor, the
//!   primitives boundary, `async-trait`, `error-stack`, `meticulous`, `thiserror`, `strum`,
//!   `tracing`, Arrow's arrays and data types, `chrono`, `tempfile`, and its driver stack: `mongodb`
//!   with its BSON types and `futures-util`'s one poll.
//! - **Must not know.** Models or Plexus, graph routing, registry state, placement, how a name is
//!   looked up, the cadence the host publishes on or the retry policy it applies, how a host shows
//!   or measures a wait, or another connector implementation.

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

pub mod collection;
pub use collection::*;

mod offline_config;
mod tls_files;
mod tls_identity;
pub use offline_config::validate_client_configuration;
