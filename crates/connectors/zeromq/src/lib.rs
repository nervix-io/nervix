//! ZeroMQ PULL ingestor and PUSH emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Network-free client configuration checks, PULL and PUSH socket setup and teardown,
//!   whether a socket listens for at most `max_connections` peers or connects to one, the largest
//!   message every socket admits from a peer, first-frame payload extraction, and per-record
//!   publication.
//! - **Depends on.** The connector contract, typed client configuration, `error-stack`,
//!   `nervix-primitives` for execution primitives, and the ZeroMQ driver.
//! - **Must not know.** Host retry policy, runtime batches, relays, branches, schedules, registry
//!   state, or another connector implementation.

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

mod attachment;
mod message_size;
mod offline_config;
pub mod pull;
pub mod push;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod scripted_peer;
pub use attachment::ZeroMqAttachmentError;
pub use message_size::ZeroMqMessageSizeError;
pub use offline_config::validate_client_configuration;
pub use pull::{
    ZeroMqPullIngestor, ZeroMqPullIngestorError, ZeroMqPullIngestorMessage, ZeroMqPullIngestorPlan,
};
pub use push::{ZeroMqPushEmitter, ZeroMqPushEmitterConfig, ZeroMqPushEmitterError};
