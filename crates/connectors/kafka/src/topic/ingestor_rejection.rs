//! Where a consumer-group ingestor starts a partition it rejected records of, whenever its group
//! assigns it that partition, until a commit passes the earliest of them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The earliest rejected record of each partition no commit has passed yet, and the
//!   consumer context that starts each such partition at that record when the group assigns it.
//!   The context also retains a rebalance event until a connector worker applies it.
//! - **Depends on.** `rust-rdkafka`'s client and consumer contexts, its assignment calls and
//!   topic partition lists, and the boundary's thread-blocking lock.
//! - **Must not know.** The host, domain-owned offsets, how a commit reaches its coordinator, or
//!   any other connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeMap, ops::Deref};

use nervix_connector::DomainOffsetPosition;
use nervix_models::ConnectorKind;
use nervix_primitives::sync::blocking::Mutex;
use rdkafka::{
    ClientContext,
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer, ConsumerContext, RebalanceProtocol, StreamConsumer},
    error::{KafkaError, KafkaResult, RDKafkaErrorCode},
    topic_partition_list::{Offset, TopicPartitionList},
    types::RDKafkaRespErr,
};
use tracing::warn;

/// The consumer of every Kafka ingestor and partition inspector.
pub(super) struct KafkaConsumer(StreamConsumer<KafkaConsumerContext>);

impl KafkaConsumer {
    pub(super) fn new(config: &ClientConfig) -> KafkaResult<Self> {
        config
            .create_with_context(KafkaConsumerContext::default())
            .map(Self)
    }

    pub(super) fn finish_rebalance(&self) {
        if let Some(mut event) = self.context().take_rebalance() {
            self.context()
                .apply_rebalance(&self.0, event.reason, &mut event.partitions);
        }
    }
}

impl Deref for KafkaConsumer {
    type Target = StreamConsumer<KafkaConsumerContext>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for KafkaConsumer {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "marks the consumer as retiring once on its worker before native close"
        )
    )]
    fn drop(&mut self) {
        // The retirement worker owns this consumer exclusively. Respond to an event a cancelled
        // read already took before the native destructor polls for the group's final revocation.
        self.finish_rebalance();
        self.context().group.lock().retiring = true;
    }
}

/// One partition of a topic an ingestor rejected records of.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RejectedPartition {
    topic: String,
    partition: i32,
}

/// The earliest rejected record of each partition whose rejection no commit has passed yet.
///
/// A consumer group resumes a partition it assigns from the group's committed offset, or, when the
/// group committed none, from where its `START AT` places a partition. Neither is
/// at a rejected record once the seek that rewound the partition is lost, which happens whenever
/// the group revokes the partition before its records are read again: after the ingestor leaves and
/// rejoins the group, and after its group session lapses. A floor outlives every such loss, until
/// a commit at or past the record after it confirms that the rejected records were delivered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct RejectionFloors {
    /// The offset of each partition's earliest rejected record.
    partitions: BTreeMap<RejectedPartition, i64>,
}

impl RejectionFloors {
    /// Records each of `starts`, the offset of a partition's earliest rejected record. A partition
    /// that already has a floor keeps the earlier one, which an earlier rejection left unread.
    pub(super) fn record(&mut self, starts: &[DomainOffsetPosition]) {
        for start in starts {
            let partition = RejectedPartition {
                topic: start.topic.clone(),
                partition: start.partition,
            };
            if let Some(floor) = self.partitions.get_mut(&partition) {
                *floor = (*floor).min(start.offset);
            } else {
                self.partitions.insert(partition, start.offset);
            }
        }
    }

    /// Forgets the floor of every partition that `committed`, the next offsets a commit stored,
    /// moved past its earliest rejected record.
    pub(super) fn confirm(&mut self, committed: &[DomainOffsetPosition]) {
        for position in committed {
            let partition = RejectedPartition {
                topic: position.topic.clone(),
                partition: position.partition,
            };
            if let Some(floor) = self.partitions.get(&partition)
                && position.offset > *floor
            {
                self.partitions.remove(&partition);
            }
        }
    }

    /// Starts every partition of `assignment` that has a floor at its floor.
    ///
    /// Under the eager protocol an assignment names every partition the group gives this member,
    /// so a partition it omits went to another member, which resumes it from the group's committed
    /// offset, and its floor is forgotten. A cooperative assignment names only the partitions it
    /// adds, so it leaves the other floors in place.
    pub(super) fn stage(
        &mut self,
        assignment: &mut TopicPartitionList,
        protocol: &RebalanceProtocol,
    ) -> Result<(), KafkaError> {
        let mut assigned = BTreeMap::new();
        for element in assignment.elements() {
            let partition = RejectedPartition {
                topic: element.topic().to_string(),
                partition: element.partition(),
            };
            if let Some(floor) = self.partitions.get(&partition) {
                assigned.insert(partition, *floor);
            }
        }
        for (partition, floor) in &assigned {
            assignment.set_partition_offset(
                &partition.topic,
                partition.partition,
                Offset::Offset(*floor),
            )?;
        }
        if let RebalanceProtocol::Eager = protocol {
            self.partitions = assigned;
        }
        Ok(())
    }

    /// Whether every rejection has been passed by a commit.
    pub(super) fn is_empty(&self) -> bool {
        self.partitions.is_empty()
    }
}

struct KafkaRebalance {
    reason: RDKafkaRespErr,
    partitions: TopicPartitionList,
}

#[derive(Default)]
struct KafkaGroupState {
    floors: RejectionFloors,
    rebalance: Option<KafkaRebalance>,
    retiring: bool,
}

/// The context of every Kafka ingestor and partition inspector consumer.
///
/// Logging, errors and statistics keep rust-rdkafka's default handling. A rebalance assigns and
/// revokes partitions as rust-rdkafka's default handling does, after it started every assigned
/// partition that has a floor at that floor. A driver poll delivers at most one rebalance and
/// yields. The caller applies that event on a connector worker before it polls again. Only the
/// retired consumer's native destructor applies callbacks inline, already on its retirement worker.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the consumer holds a rebalance across the poll and the connector job, and \
                  stages the rejected partitions once per assignment",
        key = "one Kafka consumer's group state",
        bound = "one floor per topic partition and one native rebalance; no guard is held across \
                 an await or native assignment"
    )
)]
#[derive(Default)]
pub(super) struct KafkaConsumerContext {
    group: Mutex<KafkaGroupState>,
}

impl KafkaConsumerContext {
    /// Records `starts`, the earliest rejected record of each partition of a rejected batch, before
    /// the ingestor rewinds the partitions it is still assigned, so a partition the group assigns
    /// from then on starts at its floor.
    pub(super) fn record_rejection(&self, starts: &[DomainOffsetPosition]) {
        self.group.lock().floors.record(starts);
    }

    /// Forgets the floors that `committed`, the next offsets a commit stored, passed, and returns
    /// whether any rejection is still outstanding.
    pub(super) fn confirm_commit(&self, committed: &[DomainOffsetPosition]) -> bool {
        let mut group = self.group.lock();
        group.floors.confirm(committed);
        !group.floors.is_empty()
    }

    /// Starts every partition of `assignment` that has a floor at its floor, as
    /// [`RejectionFloors::stage`] describes.
    pub(super) fn stage_assignment(
        &self,
        assignment: &mut TopicPartitionList,
        protocol: &RebalanceProtocol,
    ) -> Result<(), KafkaError> {
        self.group.lock().floors.stage(assignment, protocol)
    }

    /// The partitions whose rejections no commit has passed yet.
    #[cfg(test)]
    pub(super) fn floors(&self) -> RejectionFloors {
        self.group.lock().floors.clone()
    }

    pub(super) fn has_pending_rebalance(&self) -> bool {
        self.group.lock().rebalance.is_some()
    }

    fn retain_rebalance(&self, reason: RDKafkaRespErr, partitions: &TopicPartitionList) -> bool {
        let mut group = self.group.lock();
        if group.retiring {
            return false;
        }
        assert!(
            group.rebalance.is_none(),
            "a Kafka poll must finish the previous rebalance"
        );
        group.rebalance = Some(KafkaRebalance {
            reason,
            partitions: partitions.clone(),
        });
        true
    }

    fn take_rebalance(&self) -> Option<KafkaRebalance> {
        self.group.lock().rebalance.take()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the connector job's stream consumer and the retirement \
                                   callback's base consumer both apply the native rebalance \
                                   under a connector permit")
    )]
    fn apply_rebalance(
        &self,
        consumer: &impl Consumer<Self>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        let connector = ConnectorKind::Kafka;
        let protocol = consumer.rebalance_protocol();
        match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                if let Err(error) = self.stage_assignment(tpl, &protocol) {
                    warn!(
                        error = %error,
                        "failed to start rejected {connector} partitions at their earliest rejected \
                         record; the group's committed offsets start them"
                    );
                }
                let assigned = match protocol {
                    RebalanceProtocol::Cooperative => consumer.incremental_assign(tpl),
                    RebalanceProtocol::Eager | RebalanceProtocol::None => consumer.assign(tpl),
                };
                if let Err(error) = assigned {
                    warn!(error = %error, "failed to take up a {connector} consumer group assignment");
                }
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                let revoked = match protocol {
                    RebalanceProtocol::Cooperative => consumer.incremental_unassign(tpl),
                    RebalanceProtocol::Eager | RebalanceProtocol::None => consumer.unassign(),
                };
                if let Err(error) = revoked {
                    warn!(error = %error, "failed to give up a revoked {connector} assignment");
                }
            }
            other => {
                warn!(
                    error = %RDKafkaErrorCode::from(other),
                    "{connector} consumer group rebalance failed; the consumer gives up its assignment"
                );
                let revoked = match protocol {
                    RebalanceProtocol::Cooperative => consumer.incremental_unassign(tpl),
                    RebalanceProtocol::Eager | RebalanceProtocol::None => consumer.unassign(),
                };
                if let Err(error) = revoked {
                    warn!(error = %error, "failed to give up a {connector} assignment after a failed rebalance");
                }
            }
        }
    }
}

impl ClientContext for KafkaConsumerContext {}

impl ConsumerContext for KafkaConsumerContext {
    fn rebalance(
        &self,
        consumer: &BaseConsumer<Self>,
        reason: RDKafkaRespErr,
        partitions: &mut TopicPartitionList,
    ) {
        if !self.retain_rebalance(reason, partitions) {
            self.apply_rebalance(consumer, reason, partitions);
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "ingestor_rejection_shuttle_tests.rs"]
mod shuttle_tests;
