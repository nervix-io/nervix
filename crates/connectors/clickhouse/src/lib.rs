//! The ClickHouse connector: the `CLICKHOUSE TABLE` emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The table entity with the plan it opens from, the client its inserts travel
//!   through, the `JSONEachRow` body each insert carries, and what ClickHouse's answer to an insert
//!   means for its rows.
//! - **Depends on.** The connector contract, vocabulary values, the node's DNS resolver and outward
//!   TLS policy, the shared columnar JSON writer, the primitives boundary, `async-trait`,
//!   `error-stack`, `thiserror`, and its driver stack: the `clickhouse` driver, `hyper-util`,
//!   `hyper-rustls` and `bytes`.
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

pub mod table;
pub use table::*;
