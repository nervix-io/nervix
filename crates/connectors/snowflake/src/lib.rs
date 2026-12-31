//! The Snowflake connector: the `SNOWFLAKE TABLE` emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The table entity with the plan it opens from, the access token or key-pair signing
//!   credential its requests carry, the Snowflake SQL API as far as this connector speaks it, the
//!   statements it sends, and what an answer means for the rows of a write.
//! - **Depends on.** The connector contract, vocabulary values, `nervix-crypto` for AWS-LC-backed
//!   key-pair signing, the node's DNS resolver, outward TLS policy and bounded executor, Arrow,
//!   the primitives boundary, `async-trait`, `error-stack`, `thiserror`, `tracing`, `reqwest` for
//!   HTTP, `serde_json` for JSON, `url` for addresses and `sqlparser` for SQL.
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

mod access_token;
mod attempt_time;
mod client;
mod held_bytes;
mod key_pair;
mod sql_api;
mod statement;
mod table;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_account;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_allocations;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_catalog;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod test_engine;

pub use self::{
    client::validate_client_configuration,
    table::{SnowflakeTableEmitter, SnowflakeTableEmitterConfig},
};
