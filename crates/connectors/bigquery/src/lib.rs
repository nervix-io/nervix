//! The BigQuery connector: the `BIGQUERY TABLE` emitter and the sign-in its clients share.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading a BigQuery client's configuration and mounted OAuth access-token file,
//!   exchanging the identity of the node's machine for a service account's token and renewing it,
//!   verifying an operator-provisioned table's schema over BigQuery REST `tables.get`, building a
//!   self-contained proto2 descriptor for the mapped columns, encoding Arrow batches directly into
//!   proto2 rows under exact type and `< 20 MB` RPC bounds, and appending batches through the
//!   Storage Write API `_default` stream with typed error classification and separate reporting of
//!   uncertain append replies.
//! - **Depends on.** The connector contract, vocabulary values, driver-free BigQuery declarations,
//!   the node's DNS resolver, bounded executor and outward TLS policy, Arrow, `prost`,
//!   `googleapis-tonic-google-cloud-bigquery-storage-v1`, `tonic`, `reqwest`, `hyper-rustls` and
//!   `reqsign-google`.
//! - **Must not know.** Models or Plexus, graph routing, registry state, placement, the host's
//!   retry schedule or another connector implementation.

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

mod authorization;
mod config;
mod encode;
mod errors;
mod schema;
mod sign_in;
pub mod table;
mod transport;

pub use config::validate_client_configuration;
pub use sign_in::BigQuerySignIn;
pub use table::*;
