//! A domain-offset Kafka ingestor waiting for the partitions its domain commits.
//!
//! Layer: test harness.
//!
//! - **Owns.** The checks that a domain-offset resume registers for the next change of its
//!   assignment before it reads the assignment, answers `Waiting` with that registration while the
//!   cluster has committed no partitions for it, and is ready once the registration completes and
//!   the partitions are there.
//! - **Depends on.** The production ingestor, librdkafka's mock cluster, the fake host and domain
//!   offsets the test scripts and announces.
//! - **Must not know.** The runtime that keeps domain offsets, or how it announces a change.

use async_trait::async_trait;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    DomainOffsetInitialization, DomainOffsetPosition, DomainOffsetResult, DomainOffsetServices,
    DomainOffsetStart, DomainOffsets, HostAnnouncement, IngestorConnector as _, IngestorResume,
};
use nervix_connector_fake::FakeIngestorHost;
use nervix_execution::Executor;
use nervix_models::{ClientConfigEntry, ExternalPartitionAssignment, KafkaTopicName};
use nervix_primitives::sync::{Arc, blocking::Mutex, watch};

use super::{
    KafkaTopicIngestor, KafkaTopicIngestorOffsetMode, KafkaTopicIngestorPlan, commit_tests::cluster,
};

/// The topic the shared mock cluster holds, with one partition.
const TOPIC: &str = "orders";

/// Domain offsets whose cluster commits the test topic's one partition only once the test says so,
/// and which record the order the ingestor reached them in.
struct AnnouncedOffsets {
    /// What the ingestor asked for, in order.
    calls: Arc<Mutex<Vec<&'static str>>>,
    /// Whether the cluster has committed the topic's partition for the ingestor.
    assigned: Arc<Mutex<bool>>,
    /// How many changes of the assignment the test announced.
    changes: Arc<watch::Sender<u64>>,
}

#[async_trait]
impl DomainOffsetServices for AnnouncedOffsets {
    fn generation(&self) -> Option<u64> {
        Some(1)
    }

    fn assignment_change(&self) -> HostAnnouncement {
        self.calls.lock().push("assignment_change");
        let mut changes = self.changes.subscribe();
        changes.borrow_and_update();
        HostAnnouncement::new(async move {
            changes
                .changed()
                .await
                .assured("the test keeps announcing for as long as the ingestor waits");
        })
    }

    async fn initialization(
        &self,
        _partitions: &[i32],
    ) -> DomainOffsetResult<DomainOffsetInitialization> {
        self.calls.lock().push("initialization");
        let assignment = if *self.assigned.lock() {
            Some(ExternalPartitionAssignment {
                partitions: nervix_models::ExternalPartitionSet::Partitioned(
                    std::num::NonZeroU32::MIN,
                ),
                readers: std::num::NonZeroU64::MIN,
                epoch: 0,
            })
        } else {
            None
        };
        Ok(DomainOffsetInitialization {
            generation: 1,
            start: DomainOffsetStart::Resume {
                positions: Vec::new(),
                missing_partition_timestamp: None,
            },
            assignment,
        })
    }

    async fn reset(
        &self,
        _generation: u64,
        _positions: Vec<DomainOffsetPosition>,
    ) -> DomainOffsetResult<()> {
        Ok(())
    }

    async fn commit(&self, _position: DomainOffsetPosition) -> DomainOffsetResult<()> {
        Ok(())
    }
}

/// A resume whose partitions the cluster has not committed registers for their change before it
/// reads them and answers `Waiting` with that registration, which a change committed after the
/// read still completes; the resume after it finds the partitions and is ready.
#[nervix_primitives::test]
async fn a_resume_waits_for_its_partitions_on_a_registration_taken_before_it_reads_them() {
    let cluster = cluster();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let assigned = Arc::new(Mutex::new(false));
    let changes = Arc::new(watch::channel(0_u64).0);
    let offsets = AnnouncedOffsets {
        calls: Arc::clone(&calls),
        assigned: Arc::clone(&assigned),
        changes: Arc::clone(&changes),
    };
    let host = FakeIngestorHost::default()
        .with_executor(Executor::default())
        .with_domain_offsets(DomainOffsets::new(offsets))
        .host();
    let plan = KafkaTopicIngestorPlan {
        config: vec![ClientConfigEntry {
            key: "bootstrap.servers".to_string(),
            value: cluster.bootstrap_servers(),
        }],
        topic: KafkaTopicName::parse(TOPIC).assured("the test topic is a valid Kafka topic"),
        offset_mode: KafkaTopicIngestorOffsetMode::Domain {
            group_id: "orders-domain".to_string(),
        },
    };
    let mut ingestor = KafkaTopicIngestor::open(plan, &host, 0)
        .await
        .assured("librdkafka accepts the test consumer configuration");

    let resumed = ingestor
        .resume(&host)
        .await
        .assured("the broker lists the test topic's partition");
    let IngestorResume::Waiting { until } = resumed else {
        panic!("an instance whose partitions the cluster has not committed waits for them");
    };
    assert_eq!(*calls.lock(), ["assignment_change", "initialization"]);

    // The cluster commits the partition after the read, and the registration still sees it.
    *assigned.lock() = true;
    changes.send_modify(|announced| {
        *announced = announced
            .checked_add(1)
            .assured("the test announces one change");
    });
    until.arrived().await;

    let resumed = ingestor
        .resume(&host)
        .await
        .assured("the broker lists the test topic's partition");
    assert!(
        matches!(resumed, IngestorResume::Ready),
        "an instance whose partitions are committed reads them"
    );
    assert_eq!(
        *calls.lock(),
        [
            "assignment_change",
            "initialization",
            "assignment_change",
            "initialization"
        ]
    );
}
