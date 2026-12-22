//! Retirement of the Kafka ingestor's consumers: their native destruction, off the async workers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The consumer an ingestor or partition inspector shares with the driver jobs it admits,
//!   created once the charge of the job that will destroy it is taken.
//! - **Depends on.** The crate's retirement of native clients, the bounded executor, `error-stack`
//!   and librdkafka.
//! - **Must not know.** Graphs, placement, registry state or the host that drives the ingestor.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the native destruction of Kafka consumers")
)]

use error_stack::{Report, ResultExt as _};
use nervix_execution::Executor;
use rdkafka::config::ClientConfig;

use super::{KafkaTopicIngestorError, rejection::KafkaConsumer};
use crate::topic::retirement::{NativeClient, RetirementCharge, Retiring};

/// A handle to a librdkafka consumer, which the ingestor or partition inspector that created it
/// shares with the driver jobs it admits.
pub(super) type KafkaConsumerHandle = Retiring<KafkaConsumer>;

/// Destroying a consumer is native work that waits. rust-rdkafka closes a consumer that has a
/// group, polling it in steps of 100 milliseconds until it is closed. There a consumer under the
/// driver's cadence commits what it delivered once more, and one that joined its group then waits
/// for its coordinator to answer the LeaveGroup request, which librdkafka gives five seconds.
/// librdkafka then joins its threads.
impl NativeClient for KafkaConsumer {
    const ROLE: &'static str = "consumer";
}

impl Retiring<KafkaConsumer> {
    /// Creates the consumer `config` describes, taking the charge of the job that will destroy it
    /// first.
    pub(super) async fn create(
        config: ClientConfig,
        executor: Executor,
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let retirement = RetirementCharge::reserve(executor)
            .await
            .change_context(KafkaTopicIngestorError::RetirementAdmission)?;
        retirement
            .create(move || KafkaConsumer::new(&config))
            .await
            .change_context(KafkaTopicIngestorError::CreateConsumer)?
            .change_context(KafkaTopicIngestorError::Initialize)
    }
}
