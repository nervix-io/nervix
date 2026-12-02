//! ZeroMQ PULL ingestor and PUSH emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Network-free client configuration checks, PULL and PUSH socket setup and teardown,
//!   first-frame payload extraction, and per-record publication.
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

mod offline_config;
pub mod pull;
pub mod push;
pub use offline_config::validate_client_configuration;
pub use pull::{
    ZeroMqPullIngestor, ZeroMqPullIngestorError, ZeroMqPullIngestorMessage, ZeroMqPullIngestorPlan,
};
pub use push::{ZeroMqPushEmitter, ZeroMqPushEmitterConfig, ZeroMqPushEmitterError};
