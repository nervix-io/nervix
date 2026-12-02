//! The Prometheus connector: the `PROMETHEUS QUERY` ingestor.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The query entity with the plan it opens from, the HTTP client its queries are sent
//!   through, each poll's query, and what the API's answer becomes: samples, or the typed failure
//!   of the poll or of one sample.
//! - **Depends on.** The connector contract, vocabulary values, the node's DNS resolver, the
//!   primitives boundary, `async-trait`, `error-stack`, `meticulous`, `thiserror`, and its driver
//!   stack: `reqwest`, `url`, `serde` and `serde_json`.
//! - **Must not know.** Models or Plexus, graph routing, registry state, placement, the domain
//!   clock or the cadence the host polls on, or another connector implementation.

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

pub mod query;
pub use query::*;
