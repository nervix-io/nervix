//! The Iceberg connector: the `ICEBERG TABLE` emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The table entity with the plan it opens from, the network-free check of a storage or
//!   catalog client's file I/O properties, the REST catalog and object-store clients one table is
//!   loaded and committed through, the local staging files its rows wait in for a commit, the
//!   commits that append them to the table as Parquet data files, and the acknowledgements it
//!   retains until a commit succeeds.
//! - **Depends on.** The connector contract, vocabulary values, the node's DNS resolver and bounded
//!   executor, the primitives boundary, `async-trait`, `error-stack`, `meticulous`, `thiserror`,
//!   `tracing`, and its driver stack: the `iceberg` and `iceberg-catalog-rest` crates, OpenDAL with
//!   its Reqwest transport, Reqwest, Rustls, Arrow, Parquet, `tempfile`, `url` and `uuid`.
//! - **Must not know.** Configuration Models or Plexus, graph routing, registry state, placement,
//!   when the host commits or the retry policy it applies, or another connector implementation.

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
