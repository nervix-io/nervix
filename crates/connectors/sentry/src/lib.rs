//! The Sentry connector: the `SENTRY EVENT` emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The event entity with the plan it opens from, the network-free check of a client's
//!   `dsn`, the HTTP client its envelopes are sent through, each event's envelope, and what
//!   Sentry's answer to an envelope means for the event in it.
//! - **Depends on.** The connector contract, vocabulary values, the node's DNS resolver and outward
//!   TLS policy, the primitives boundary, `async-trait`, `error-stack`, `thiserror`, and its driver
//!   stack: `reqwest`, `sentry-types`, `serde_json`, `url` and `uuid`.
//! - **Must not know.** Models or Plexus, graph routing, registry state, placement, the cadence the
//!   host publishes on or the retry policy it applies, or another connector implementation.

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

pub mod event;
pub use event::*;
