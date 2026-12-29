//! The Prometheus connector: the `PROMETHEUS QUERY` ingestor and `PROMETHEUS EXPOSITION` emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The query ingestor entity with its HTTP client and sample parsing, and the
//!   exposition emitter entity with its bounded series table, lock-free snapshot publication, and
//!   endpoint `PrometheusExpositionRegistry` collector registration.
//! - **Depends on.** The connector contract, vocabulary values, Arrow arrays, the node's DNS
//!   resolver, the primitives boundary, `async-trait`, `error-stack`, `meticulous`, `thiserror`,
//!   and its driver stack: `prometheus`, `reqwest`, `url`, `serde` and `serde_json`.
//! - **Must not know.** Models or Plexus, graph routing, registry state, placement, the domain
//!   clock or the cadence the host polls on, HTTP endpoint routing, or another connector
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

pub mod exposition;
pub mod query;
pub use exposition::*;
pub use query::*;
