//! The JetStream entities: the `NATS STREAM` ingestor and emitter, each in a module of its own, and
//! the pull the ingestor reads through.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The public surface of the two `NATS STREAM` entities: the plan each opens from, the
//!   ingestor's messages, positions and errors, and the refusal a pull request can end with.
//! - **Depends on.** Its `emitter`, `ingestor` and `pull` modules, and through them the connector
//!   contract, vocabulary values, the `subject` module's client connections and message headers,
//!   `error-stack`, the primitives boundary, and `async-nats`' JetStream API.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.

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

mod emitter;
mod ingestor;
mod pull;

pub use emitter::{NatsStreamEmitter, NatsStreamEmitterConfig};
pub use ingestor::{
    NatsPullRefusal, NatsStreamIngestor, NatsStreamIngestorError, NatsStreamIngestorMessage,
    NatsStreamIngestorPlan, NatsStreamIngestorPosition,
};
