//! HTTP request polling ingestor and outbound request emitter connector entities.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** `HttpRequestIngestor` and `HttpRequestEmitter`: shared declared headers and client
//!   transport rules, polling and outbound request exchanges, and their typed outcomes.
//! - **Depends on.** `nervix-connector` for host handles, client settings and boundary values;
//!   `nervix-models` for typed plans and vocabulary; `nervix-dns` and `nervix-primitives` for node
//!   resolution, budgets, sockets, time and cancellation; Reqwest for polls, Hyper and Hyper Util
//!   for emitted requests, and rustls, rustls-pki-types and Tokio rustls for TLS; Tokio and
//!   async-trait for asynchronous I/O; `http`, `http-body-util`, `bytes` and `url` for request
//!   values; `error-stack`, `thiserror`, `meticulous` and `nervix-recovery` for error handling.
//!   Tests additionally use the fake connector host, Bolero, base64, rcgen, tempfile and
//!   `nervix-crypto`.
//! - **Must not know.** The HTTP endpoint listener, graph routing, host retry and ACK decisions,
//!   registry state, placement or other connector engines.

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

pub mod request;
pub use request::*;
