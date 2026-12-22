//! HTTP request polling ingestor and outbound request emitter connector entities.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** `HttpRequestIngestor` and `HttpRequestEmitter`: shared declared headers and client
//!   transport rules, polling and outbound request exchanges, the judgement of an answer by the
//!   statement's response arms, and their typed outcomes.
//! - **Depends on.** `nervix-connector` for host handles, client settings and boundary values;
//!   `nervix-models` for typed plans and vocabulary; `nervix-dns` and `nervix-primitives` for node
//!   resolution, budgets, sockets, time and cancellation; `nervix-jaq` for the arms' programs over an
//!   answer's body, with `serde_json` for the codes they yield, and `nervix-execution` for the
//!   bounded executor that runs them; Reqwest for polls, Hyper and Hyper Util for emitted requests,
//!   and rustls, rustls-pki-types and Tokio rustls for TLS; Tokio and async-trait for asynchronous
//!   I/O; `http`, `http-body-util`, `bytes` and `url` for request values; `error-stack`, `thiserror`,
//!   `meticulous`, `arch-into` and `nervix-recovery` for error handling and lossless conversions.
//!   Tests additionally use the fake connector host, the Model generators, Bolero, base64, rcgen,
//!   tempfile and `nervix-crypto`.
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
