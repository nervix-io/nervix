//! `SyslogListenerIngestor` and `SyslogCollectorEmitter` for Nervix.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The listener's socket binding, frame intake and peer metadata, the collector's
//!   sender setup and per-record publication outcomes, and their TLS setup and RFC 6587 framing.
//! - **Depends on.** `nervix-connector` for lifecycle and host services, `nervix-models` for typed
//!   client configuration and capabilities, `nervix-dns` for destination resolution,
//!   `nervix-primitives` for sockets and execution primitives, and `nervix-crypto` for the TLS
//!   provider. Transport uses `tokio` I/O traits, `rustls`, `rustls-pki-types`, `tokio-rustls`,
//!   `x509-parser`, `bytes` and `memchr`. Conversions, lifecycle declarations, reports and
//!   diagnostics use `arch-into`, `async-trait`, `error-stack`, `meticulous`, `strum`, `thiserror`
//!   and `tracing`.
//! - **Must not know.** Host scheduling, retry or quiesce policy, runtime batches, relays,
//!   branches, registry state, or Plexus.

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

pub mod collector;
mod config;
pub mod listener;

pub use collector::{SyslogCollectorEmitter, SyslogCollectorEmitterConfig};
pub use config::SyslogConfigError;
#[cfg(feature = "testing")]
pub use listener::SyslogListenerFault;
#[cfg(feature = "benchmarks")]
pub use listener::{SyslogFrameError, frame_stream};
pub use listener::{
    SyslogIntakeQueueCapacity, SyslogListenerIngestor, SyslogListenerIngestorMessage,
    SyslogListenerIngestorPlan, SyslogListenerSettings, SyslogListenerSettingsError,
    SyslogReadChunkBytes,
};
