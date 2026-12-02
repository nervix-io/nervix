//! Nervix's `KAFKA TOPIC` connector, with [`KafkaTopicIngestor`] and [`KafkaTopicEmitter`].
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Kafka client configuration checks, the ingestor and emitter plans, consumer polling
//!   and offset handling, topic partition inspection, and consumer and producer retirement off the
//!   async workers. The emitter owns record and header publication, native queue admission and
//!   backpressure, the records held for delivery reports, classification of those reports,
//!   confirmed publish deadlines, and producer queue shutdown.
//! - **Depends on.** The connector contract and its confirmation window, vocabulary values, the
//!   primitive boundary, `error-stack`, and `rust-rdkafka`. `IngestorHost` supplies the bounded
//!   executor and domain offsets. `EmitterHost` and `PartitionInspectorHost` supply the bounded
//!   executor to the emitter and partition inspector respectively.
//! - **Must not know.** Runtime batches, relays, branches, placement or partition scheduling
//!   decisions, the storage and replication of domain offsets, registry state, or another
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
#![cfg_attr(
    nervix_lint,
    nervix::connector(implementation, reason = "owns a concrete connector and its driver")
)]

pub mod topic;
pub use topic::*;

mod offline_config;
pub use offline_config::validate_client_configuration;
