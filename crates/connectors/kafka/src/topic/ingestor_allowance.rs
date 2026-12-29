//! Kafka consumer-group control while the host holds an ingestor's reads back: during its read
//! allowance hold, and while a step of the host, such as an intake or a flush, waits.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The native fetch pauses taken during a hold, their release before the next read,
//!   and when a held consumer's group is due for service.
//! - **Depends on.** The connector contract, Kafka control execution and the consumer's context,
//!   the primitive boundary, and rust-rdkafka's partition assignment APIs.
//! - **Must not know.** Why the host holds the reads, how it calculates its allowance, graph
//!   acknowledgements, relays, or schedules.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "services one retained Kafka consumer during a read hold"
    )
)]

use std::{
    collections::BTreeSet, convert::Infallible, future::pending, ops::Deref, time::Duration,
};

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{IngestorError, IngestorReadHold};
use nervix_models::{ConnectorKind, KafkaTopicName};
use nervix_primitives::time::{Instant, sleep_until};
use rdkafka::{
    config::ClientConfig,
    consumer::Consumer,
    error::{KafkaResult, RDKafkaErrorCode},
    topic_partition_list::TopicPartitionList,
};

use super::{
    InstanceOffsetMode, KafkaTopicIngestor, KafkaTopicIngestorError,
    control::KafkaControl,
    rejection::{KafkaConsumer, KafkaConsumerContext},
};

/// rust-rdkafka's stream consumer wakes every reader waiting on its stream twice per
/// `max.poll.interval.ms`, so a reader waiting for records polls the driver at least every half
/// interval and keeps the other half for its own scheduling. A held consumer's service is due on
/// the same cadence, half an interval after the consumer's last poll, which leaves the other half,
/// as the driver leaves it to a woken reader, for the executor admission of the job that pauses
/// the consumer's fetches. From then on the service waits on the stream like any reader.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "rust-rdkafka's StreamConsumer wakes a reader waiting on its stream at half of \
                  librdkafka's max.poll.interval.ms"
    )
)]
const STREAM_WAKES_PER_POLL_INTERVAL: u32 = 2;

/// What the ingestor knows of its consumer's fetches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConsumerFetches {
    /// No hold has paused a partition, so the consumer can be read.
    Running,
    /// A job that pauses or resumes partitions was admitted and its end has not been seen. It can
    /// outlive the caller that admitted it, so only a job of its own tells a hold or a read more.
    Changing,
    /// Every assigned partition is paused, those of each rebalance that has finished since
    /// included.
    Paused,
}

pub(super) struct KafkaAllowanceHold {
    /// Half the consumer's poll interval: how long after its last poll its group service is due.
    service_delay: Duration,
    /// When the group service is due, counted from the last poll that handed a read its record;
    /// `None` before the consumer's first one since it subscribed, when the service is due at
    /// once.
    next_service: Option<Instant>,
    fetches: ConsumerFetches,
}

impl KafkaAllowanceHold {
    pub(super) fn new(config: &ClientConfig) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let native = config
            .create_native_config()
            .change_context(KafkaTopicIngestorError::Initialize)?;
        let interval = native
            .get("max.poll.interval.ms")
            .change_context(KafkaTopicIngestorError::Initialize)?;
        let milliseconds = interval.parse::<u64>().assured(
            "librdkafka validates max.poll.interval.ms as an integer and renders decimal digits",
        );
        Ok(Self {
            service_delay: Duration::from_millis(milliseconds) / STREAM_WAKES_PER_POLL_INTERVAL,
            next_service: None,
            fetches: ConsumerFetches::Running,
        })
    }

    pub(super) fn subscribed(&mut self) {
        self.next_service = None;
    }

    /// Records a driver poll that has just handed a read its record. A read that waits out its
    /// batch deadline or ends at a failure records none, so the service stays due from the latest
    /// poll recorded, which is never later than the driver's actual last poll.
    pub(super) fn polled(&mut self) {
        self.next_service = Some(Instant::now().checked_add(self.service_delay).assured(
            "half of librdkafka's maximum one-day poll interval fits the monotonic clock",
        ));
    }

    /// Whether a hold may have paused partitions that a read has to resume first.
    pub(super) fn may_be_paused(&self) -> bool {
        self.fetches != ConsumerFetches::Running
    }

    /// Whether a hold can poll `consumer` without taking a record: every assigned partition is
    /// paused. A rebalance whose end nobody saw may yet assign one the driver refuses to pause, and
    /// one that did leaves its note with the consumer, whoever saw it end.
    pub(super) fn is_paused(
        &self,
        control: &KafkaControl,
        consumer: &impl Deref<Target: HeldConsumer>,
    ) -> bool {
        self.fetches == ConsumerFetches::Paused
            && !control.has_unfinished_rebalance()
            && !consumer.group().has_refused_held()
    }

    /// Pauses every partition the consumer is assigned, and has each later rebalance pause what it
    /// assigns, until [`resume_fetches`](Self::resume_fetches).
    pub(super) async fn pause_fetches<C>(
        &mut self,
        control: &KafkaControl,
        consumer: &C,
        topic: &KafkaTopicName,
    ) -> Result<(), Report<KafkaTopicIngestorError>>
    where
        C: Deref<Target: HeldConsumer> + Clone + Send + 'static,
    {
        let topic = topic.as_str().to_owned();
        self.fetches = ConsumerFetches::Changing;
        control
            .run(consumer, move |consumer, _budget| {
                consumer.group().begin_hold();
                let assignment = consumer.assigned().change_context_lazy(|| {
                    KafkaTopicIngestorError::ReadAssignment {
                        topic: topic.clone(),
                    }
                })?;
                consumer
                    .pause_if_held(&assignment)
                    .change_context(KafkaTopicIngestorError::PauseForAllowance { topic })
            })
            .await?;
        self.fetches = ConsumerFetches::Paused;
        Ok(())
    }

    /// Resumes every partition a hold paused, except the ones in `kept`, so the consumer can be
    /// read.
    pub(super) async fn resume_fetches<C>(
        &mut self,
        control: &KafkaControl,
        consumer: &C,
        topic: &KafkaTopicName,
        kept: BTreeSet<i32>,
    ) -> Result<(), Report<KafkaTopicIngestorError>>
    where
        C: Deref<Target: HeldConsumer> + Clone + Send + 'static,
    {
        let topic = topic.as_str().to_owned();
        self.fetches = ConsumerFetches::Changing;
        control
            .run(consumer, move |consumer, _budget| {
                consumer
                    .end_hold(&topic, &kept)
                    .change_context(KafkaTopicIngestorError::ResumeAfterAllowance { topic })
            })
            .await?;
        self.fetches = ConsumerFetches::Running;
        Ok(())
    }
}

/// A consumer whose fetches a hold pauses. The native calls mark each partition they could not
/// change with an error.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a source can be held before each of its reads, and every hold pauses and \
                  resumes its consumer's partitions and pauses what a rebalance assigns in between"
    )
)]
pub(super) trait HeldConsumer {
    /// The context that remembers which partitions the hold in effect paused.
    fn group(&self) -> &KafkaConsumerContext;
    fn assigned(&self) -> KafkaResult<TopicPartitionList>;
    fn pause(&self, partitions: &TopicPartitionList) -> KafkaResult<()>;
    fn resume(&self, partitions: &TopicPartitionList) -> KafkaResult<()>;

    /// Pauses `partitions`, which the consumer is assigned, if a hold is in effect. The driver
    /// drops the copies it prefetched of a paused partition and fetches it from its next unread
    /// record once it is resumed. The context records the partitions first, so their release finds
    /// them whatever becomes of this call, and a refusal, so the hold pauses anew.
    fn pause_if_held(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        if !self.group().record_held(partitions) {
            return Ok(());
        }
        let mut paused = self.pause(partitions);
        if paused.is_ok() {
            paused = refused_partition(partitions);
        }
        if paused.is_err() {
            self.group().refuse_held();
        }
        paused
    }

    /// Resumes the partitions of `topic` paused by a hold or by `return_positions`, except the
    /// ones in `kept`, and ends the hold. That includes the ones the group has revoked since,
    /// because the driver keeps a revoked partition paused for its next assignment.
    fn end_hold(&self, topic: &str, kept: &BTreeSet<i32>) -> KafkaResult<()> {
        let mut paused = self.group().held();
        paused.extend(self.group().return_paused());
        let mut partitions = TopicPartitionList::new();
        for &partition in paused.difference(kept) {
            partitions.add_partition(topic, partition);
        }
        if partitions.count() > 0 {
            self.resume(&partitions)?;
            refused_partition(&partitions)?;
        }
        self.group().end_hold();
        self.group().clear_return_paused();
        Ok(())
    }
}

/// The error of the first of `partitions` a pause or a resume could not change. The driver fetches
/// no partition it does not know, so such a one needs neither.
pub(super) fn refused_partition(partitions: &TopicPartitionList) -> KafkaResult<()> {
    for partition in partitions.elements() {
        if let Err(error) = partition.error()
            && error.rdkafka_error_code() != Some(RDKafkaErrorCode::UnknownPartition)
        {
            return Err(error);
        }
    }
    Ok(())
}

impl HeldConsumer for KafkaConsumer {
    fn group(&self) -> &KafkaConsumerContext {
        self.context()
    }

    fn assigned(&self) -> KafkaResult<TopicPartitionList> {
        self.assignment()
    }

    fn pause(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        Consumer::pause(&**self, partitions)
    }

    fn resume(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        Consumer::resume(&**self, partitions)
    }
}

#[async_trait]
impl IngestorReadHold for KafkaTopicIngestor {
    async fn maintain(&mut self, until: Option<Instant>) -> Report<IngestorError> {
        match self.service_held_group(until).await {
            Err(error) => error.change_context(IngestorError::Read {
                connector: ConnectorKind::Kafka.keyword(),
            }),
            Ok(never) => match never {},
        }
    }
}

impl KafkaTopicIngestor {
    /// Services the held consumer's group until the host stops polling. A hold with a deadline
    /// needs no service it would end before, and a hold without one, a payload waiting for a
    /// data-path permit, is serviced for as long as it lasts.
    ///
    /// The service pauses the consumer's fetches once and then receives like a read, so only a
    /// rebalance takes another job. The driver queues its log lines, statistics and errors for the
    /// same reader, ahead of a rebalance where they are log lines, and each costs one poll here.
    async fn service_held_group(
        &mut self,
        until: Option<Instant>,
    ) -> Result<Infallible, Report<KafkaTopicIngestorError>> {
        let hold = self
            .allowance_hold
            .as_mut()
            .verified("only a consumer with allowance maintenance offers the hook");
        if !hold.is_paused(&self.control, &self.consumer) {
            if let Some(next_service) = hold.next_service {
                if let Some(until) = until
                    && next_service >= until
                {
                    return pending().await;
                }
                nervix_primitives::declare_timer!(
                    silence,
                    "Keeps a held consumer in its group by polling the driver before the group's \
                     poll deadline",
                    sleep_until(next_service)
                )
                .await;
            }
            if let Some(until) = until
                && Instant::now() >= until
            {
                return pending().await;
            }
            hold.pause_fetches(&self.control, &self.consumer, &self.topic)
                .await?;
        }
        let received = self.control.receive(&self.consumer).await?;
        let error = received.err().assured(
            "every assigned partition is paused before the consumer is polled, and the driver \
             hands over no record of a paused partition",
        );
        Err(Self::receive_failure(&self.topic, error))
    }

    /// Whether any partition was paused by an allowance hold or by `return_positions` and must be
    /// resumed before reading.
    pub(super) fn needs_resume_fetches(&self) -> bool {
        self.allowance_hold
            .as_ref()
            .is_some_and(KafkaAllowanceHold::may_be_paused)
            || self.consumer.context().has_return_paused()
    }

    /// Releases every allowance-hold and return pause while leaving an inherited topology's pauses
    /// in force, once every control job admitted before it has ended.
    pub(super) async fn resume_after_allowance(
        &mut self,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        let mut paused_for_topology = BTreeSet::new();
        if let InstanceOffsetMode::ConsumerGroup {
            committed_partitions: Some(read),
            ..
        } = &self.offset_mode
        {
            paused_for_topology.clone_from(&read.paused_for_topology);
        }
        if let Some(hold) = self.allowance_hold.as_mut() {
            return hold
                .resume_fetches(
                    &self.control,
                    &self.consumer,
                    &self.topic,
                    paused_for_topology,
                )
                .await;
        }
        let topic = self.topic.as_str().to_owned();
        self.control
            .run(&self.consumer, move |consumer, _budget| {
                consumer
                    .end_hold(&topic, &paused_for_topology)
                    .change_context(KafkaTopicIngestorError::ResumeAfterAllowance { topic })
            })
            .await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_allowance_tests.rs"]
mod tests;
