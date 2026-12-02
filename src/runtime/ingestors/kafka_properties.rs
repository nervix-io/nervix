//! What a Kafka ingestor's connector opens with, against what its statement declares.
//!
//! Layer: test harness.
//!
//! - **Owns.** The property that the plan a connector opens with, read back, is the declaration it
//!   was decided from.
//! - **Depends on.** Generated Kafka topic inputs, the decided start plan and its conversion at the
//!   composition root.
//! - **Must not know.** Connectors at work, brokers, tasks, or how a client's mounts are resolved.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_connector_kafka::{
    KafkaGroupCommit, KafkaTopicIngestorOffsetMode, KafkaTopicIngestorPlan,
    KafkaTopicIngestorSettings,
};
use nervix_models::{
    ClientConfigEntry, CreateClientKafka, ExternalPartitionSet, IngestStartPosition,
    IngestorEntity, IngestorInstances, KafkaIngestMode, KafkaIngestor, KafkaOffsetMode,
    KafkaTopicIngestor, KafkaTopicName, Model, RateLimits, RetryPolicy,
};

use super::super::{super::*, tests::transport_ingestor_models};

/// The bytes one case reads its statement from.
const CASE_BYTES: usize = 1024;

/// What a statement declares of the plan its connector opens with, over the partitions the cluster
/// committed for it.
#[derive(Debug, PartialEq, Eq)]
struct Declared {
    config: Vec<ClientConfigEntry>,
    topic: KafkaTopicName,
    offsets: DeclaredOffsets,
}

/// Where a statement has its ingestor keep its positions.
#[derive(Debug, PartialEq, Eq)]
enum DeclaredOffsets {
    ConsumerGroup {
        group: String,
        start_at: IngestStartPosition,
        /// Whether the ingestor commits what its messages' acknowledgements confirm. Without one
        /// the driver commits what it delivered.
        acknowledged: bool,
        committed_partitions: Option<ExternalPartitionSet>,
    },
    /// The domain keeps them. The driver's group belongs to the ingestor of this domain alone.
    Domain { group: String },
}

impl From<KafkaTopicIngestorPlan> for Declared {
    /// The declaration `plan` was decided from.
    fn from(plan: KafkaTopicIngestorPlan) -> Self {
        let KafkaTopicIngestorPlan {
            settings: _,
            config,
            topic,
            offset_mode,
        } = plan;
        let offsets = match offset_mode {
            KafkaTopicIngestorOffsetMode::ConsumerGroup {
                group_id,
                commit,
                start_at,
                committed_partitions,
            } => DeclaredOffsets::ConsumerGroup {
                group: group_id,
                start_at,
                acknowledged: match commit {
                    KafkaGroupCommit::DriverCadence => false,
                    KafkaGroupCommit::EachAcknowledgedBatch => true,
                },
                committed_partitions,
            },
            KafkaTopicIngestorOffsetMode::Domain { group_id } => {
                DeclaredOffsets::Domain { group: group_id }
            }
        };
        Self {
            config,
            topic,
            offsets,
        }
    }
}

/// A delivery mode of a Kafka topic ingestor, whose durations a statement may write.
fn delivery_mode(arbitrary: &mut Arbitrary<'_>) -> KafkaIngestMode {
    let retry_policy = RetryPolicy {
        backoff: "1ms".to_owned(),
        max_backoff: "1s".to_owned(),
    };
    match arbitrary.entropy().byte() % 3 {
        0 => KafkaIngestMode::NoAck,
        1 => KafkaIngestMode::AckSequential {
            timeout: "30s".to_owned(),
            retry_policy,
        },
        _ => KafkaIngestMode::AckParallel {
            max: arbitrary.positive_u64(),
            batch_timeout: "10ms".to_owned(),
            timeout: "30s".to_owned(),
            retry_policy,
        },
    }
}

/// The decided plan of the ingestor that reads `source` through a client of `config`.
fn planned(
    domain: &DomainName,
    source: KafkaTopicIngestor,
    config: Vec<ClientConfigEntry>,
) -> Arc<IngestorStartPlan> {
    let client = Model::ClientKafka(CreateClientKafka {
        labels: Default::default(),
        name: source.client.clone(),
        mount: None,
        config,
    });
    let entity = IngestorEntity::Kafka(KafkaIngestor::Topic(source));
    planned_entrypoints_for_test(domain, transport_ingestor_models(entity, client))
        .ingestors()
        .next()
        .cloned()
        .assured("the statement declares at least one unit")
}

/// The plan a connector opens with, read back, is what its statement declares: the client's entries
/// in their order, the topic, and either the consumer group, where it starts, who commits its
/// positions and the partitions the cluster committed for it, or the domain's own offsets.
#[test]
fn bolero_the_plan_a_kafka_ingestors_connector_opens_with_reads_back_as_its_declaration() {
    let domain = named::<DomainName>("sales");
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let mode = delivery_mode(&mut arbitrary);
            let committed_partitions = if arbitrary.entropy().flag() {
                Some(arbitrary.external_partition_set())
            } else {
                None
            };
            let config = arbitrary.config_entries();
            let mut source = arbitrary.kafka_topic_source();
            source.instances = IngestorInstances::Count(nonzero_ext::nonzero!(1u64));
            source.mode = mode;
            // No connector's plan carries them, and a generated clause may declare no allowance.
            source.rate_limits = RateLimits::NONE;
            let expected = Declared {
                config: config.clone(),
                topic: source.topic.clone(),
                offsets: match &source.offset_mode {
                    KafkaOffsetMode::ConsumerGroup { group, start_at } => {
                        DeclaredOffsets::ConsumerGroup {
                            group: group.as_str().to_owned(),
                            start_at: *start_at,
                            acknowledged: !matches!(source.mode, KafkaIngestMode::NoAck),
                            committed_partitions,
                        }
                    }
                    KafkaOffsetMode::Domain => DeclaredOffsets::Domain {
                        group: "nervix_domain_sales_orders_ingestor".to_owned(),
                    },
                },
            };

            let plan = planned(&domain, source, config);
            let IngestorInputPlan::Transport(TransportInputPlan {
                source: IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(decided)),
                ..
            }) = &plan.input
            else {
                panic!("a Kafka topic ingestor is planned as one");
            };
            let mut decided = decided.clone();
            decided.committed_partitions = committed_partitions;
            let acknowledgement = Runtime::parse_ingest_acknowledgement(
                &domain,
                &plan.ingestor.name,
                decided.mode.acknowledgement(),
            )
            .assured("the generated delivery mode writes usable durations");
            let entries = decided.client.config.clone();
            let opened = decided.into_connector_plan(
                &plan.ingestor,
                acknowledgement,
                KafkaTopicIngestorSettings::default(),
                entries,
            );

            assert_eq!(Declared::from(opened), expected);
        });
}
