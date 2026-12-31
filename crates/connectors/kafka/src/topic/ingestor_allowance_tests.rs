//! When a held Kafka consumer's group service is due: half of librdkafka's `max.poll.interval.ms`
//! after the consumer's last poll, the cadence on which rust-rdkafka's stream wakes a reader that
//! waits for records. What a hold does with the partitions its group takes away and gives back,
//! also while the driver logs, whose lines arrive on the same queue, and that the read after it
//! takes the next record wherever the hold ended. The reads run against librdkafka's in-process
//! mock cluster.

use std::{
    io,
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};

use futures_util::future::join;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, IngestorBatch, IngestorBatchRequest, IngestorConnector, IngestorHost,
    IngestorReadCancellation, IngestorReadHold as _, IngestorResume,
};
use nervix_execution::{Executor, MemoryClass};
use nervix_models::{ClientConfigEntry, ExternalPartitionSet};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        watch,
    },
    time::{Instant, sleep, timeout},
};
use rdkafka::{
    ClientContext,
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer as _, ConsumerContext, Rebalance, StreamConsumer},
    mocking::MockCluster,
    producer::{DefaultProducerContext, FutureProducer, FutureRecord},
};
use tracing_subscriber::util::SubscriberInitExt as _;

use super::{
    super::{
        DomainOffsetPosition, KafkaGroupCommit, KafkaTopicIngestor, KafkaTopicIngestorOffsetMode,
        KafkaTopicIngestorPlan,
        commit_tests::{GROUP, READ_DEADLINE, cluster, host_on, plan, publish, read_positions},
        retirement::KafkaConsumerHandle,
    },
    KafkaAllowanceHold,
};
use crate::topic::retirement_tests::{
    BusyConnectorWorker, connector_workers_reach, single_connector_worker,
};

/// The instant `delay` after `instant`, for a test whose delays all fit the monotonic clock.
fn after(instant: Instant, delay: Duration) -> Instant {
    instant
        .checked_add(delay)
        .assured("half of librdkafka's longest poll interval, one day, fits the monotonic clock")
}

#[nervix_primitives::test]
async fn the_group_service_is_due_half_a_poll_interval_after_the_last_poll() {
    // librdkafka accepts a poll interval from 1 to 86400000 milliseconds, 300000 when unset.
    let intervals = [
        (Some("1"), Duration::from_micros(500)),
        (None, Duration::from_secs(150)),
        (Some("86400000"), Duration::from_secs(43_200)),
    ];
    for (interval, half) in intervals {
        let mut config = ClientConfig::new();
        if let Some(interval) = interval {
            config.set("max.poll.interval.ms", interval);
        }
        let mut hold = KafkaAllowanceHold::new(&config)
            .assured("librdkafka accepts every poll interval within its range");
        assert_eq!(
            hold.next_service, None,
            "a consumer that has not polled since it subscribed is serviced as soon as it is held"
        );

        let before = Instant::now();
        hold.polled();
        let polled = Instant::now();
        let due = hold
            .next_service
            .assured("a recorded poll makes the next service due");
        assert!(
            due >= after(before, half) && due <= after(polled, half),
            "with max.poll.interval.ms {interval:?} the service is due {half:?} after the poll"
        );
    }
}

#[nervix_primitives::test]
async fn a_read_that_waits_out_its_batch_deadline_keeps_its_record_poll_for_the_service() {
    const POLL_INTERVAL: Duration = Duration::from_secs(6);
    const BATCH_TIMEOUT: Duration = Duration::from_secs(2);

    let broker = cluster();
    publish(&broker).await;
    let mut plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    for key in ["session.timeout.ms", "max.poll.interval.ms"] {
        plan.config.push(ClientConfigEntry {
            key: key.to_owned(),
            value: POLL_INTERVAL.as_millis().to_string(),
        });
    }
    let executor = Executor::default();
    let host = host_on(&executor);
    let mut ingestor = KafkaTopicIngestor::open(plan, &host, 0)
        .await
        .assured("the held consumer accepts its group configuration");
    let resumed = ingestor
        .resume(&host)
        .await
        .assured("the group subscribes to the broker's topic");
    assert!(matches!(resumed, IngestorResume::Ready));
    let joined = read_positions(&mut ingestor, &host).await;
    assert_eq!(
        joined.len(),
        1,
        "the group's first read takes the first record"
    );

    publish(&broker).await;
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(8).assured("eight is a nonzero batch bound"),
        batch_timeout: Some(BATCH_TIMEOUT),
    };
    let batch = timeout(
        READ_DEADLINE,
        ingestor.next_batch(&host, request, &IngestorReadCancellation::new()),
    )
    .await
    .assured("the consumer reads the second record within the test observation deadline")
    .assured("an uncancelled read of a stored record succeeds");
    let ended = Instant::now();
    let IngestorBatch::Messages(messages) = batch else {
        panic!("an uncancelled read returns its gathered messages");
    };
    assert_eq!(
        messages.len(),
        1,
        "the read gathers the one stored record and then waits out its batch deadline"
    );

    // The record's poll came at least the batch deadline before the read ended, and nothing
    // polled the consumer after that the ingestor could observe.
    let latest_record_poll = ended
        .checked_sub(BATCH_TIMEOUT)
        .assured("the read waited its batch deadline after the monotonic clock began");
    let due = ingestor
        .allowance_hold
        .as_ref()
        .assured("a consumer-group member services its group while it is held")
        .next_service
        .assured("the read's poll makes the next service due");
    assert!(
        due <= after(latest_record_poll, POLL_INTERVAL / 2),
        "the service is due half a poll interval after the record's poll, not after the read's \
         batch deadline"
    );
}

/// The topic of the tests below, whose partitions are published to one at a time.
const TOPIC: &str = "orders";

/// The debug contexts whose lines name every group, partition and fetch operation, so each driver
/// call writes several.
const DRIVER_LOGGING: &str = "cgrp,topic,fetch";

/// The group session of the tests below, and the longest gap between two polls that their driver
/// grants, so a held consumer's service falls due half of it after the last poll.
const GROUP_SESSION: Duration = Duration::from_secs(3);

/// How long a hold of the tests below may take to show what its test waits for.
const HOLD_DEADLINE: Duration = Duration::from_secs(30);

/// How long a test goes on holding a consumer whose service it has seen start. A service whose
/// consumer is not paused would take the record that waits for it well within that.
const HELD_ON: Duration = Duration::from_millis(500);

/// How long a test goes on holding, one wake at a time, each of which polls the driver again.
const HELD_POLL: Duration = Duration::from_millis(10);

/// A mock cluster of one broker holding the test topic with `partitions` partitions.
fn broker_of(partitions: i32) -> MockCluster<'static, DefaultProducerContext> {
    let broker = MockCluster::new(1).assured("librdkafka builds an in-process mock cluster");
    broker
        .create_topic(TOPIC, partitions, 1)
        .assured("the mock cluster creates the test topic");
    broker
}

/// Publishes one record to `partition` of the test topic and returns once the broker stored it.
async fn publish_to(broker: &MockCluster<'static, DefaultProducerContext>, partition: i32) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", broker.bootstrap_servers())
        .create()
        .assured("librdkafka accepts the test producer configuration");
    let record = FutureRecord::<(), str>::to(TOPIC)
        .partition(partition)
        .payload("order");
    producer
        .send(record, Duration::from_secs(10))
        .await
        .map_err(|(error, _record)| error)
        .assured("the mock broker stores the test record");
}

/// An ingestor subscribed in the test group, which its test holds and reads in turns as a host
/// does.
struct HeldIngestor {
    executor: Executor,
    host: IngestorHost,
    ingestor: KafkaTopicIngestor,
}

impl HeldIngestor {
    /// Subscribes the ingestor `plan` describes, with [`GROUP_SESSION`], on `executor`.
    async fn subscribe(mut plan: KafkaTopicIngestorPlan, executor: Executor) -> Self {
        for (key, value) in [
            ("session.timeout.ms", GROUP_SESSION.as_millis()),
            ("max.poll.interval.ms", GROUP_SESSION.as_millis()),
            ("heartbeat.interval.ms", 200),
        ] {
            plan.config.push(ClientConfigEntry {
                key: key.to_owned(),
                value: value.to_string(),
            });
        }
        let host = host_on(&executor);
        let ingestor = KafkaTopicIngestor::open(plan, &host, 0)
            .await
            .assured("librdkafka accepts the test consumer configuration");
        let mut held = Self {
            executor,
            host,
            ingestor,
        };
        held.resume().await;
        held
    }

    async fn resume(&mut self) {
        let resumed = self
            .ingestor
            .resume(&self.host)
            .await
            .assured("a consumer subscribes to a topic its broker serves");
        assert!(matches!(resumed, IngestorResume::Ready));
    }

    /// Reads the next record and returns its position.
    async fn read(&mut self) -> Vec<DomainOffsetPosition> {
        read_positions(&mut self.ingestor, &self.host).await
    }

    async fn acknowledge(&mut self, positions: &[DomainOffsetPosition]) {
        self.ingestor
            .acknowledge(positions)
            .await
            .assured("the group's coordinator stores the offset after the record");
    }

    /// Holds the ingestor's reads until `ended` is, and returns what it answers.
    async fn hold_until<T>(&mut self, ended: impl Future<Output = T>) -> T {
        nervix_primitives::select! {
            failure = self.ingestor.maintain(None) => {
                panic!("the held consumer's service failed: {failure:?}")
            }
            ended = timeout(HOLD_DEADLINE, ended) => {
                ended.assured("the hold shows what its test waits for within its deadline")
            }
        }
    }

    /// Holds the ingestor's reads until its service paused the consumer, and for [`HELD_ON`] more.
    async fn hold_past_its_pause(&mut self) {
        let executor = self.executor.clone();
        let before = executor.connector_blocking().submitted;
        self.hold_until(async {
            connector_workers_reach(&executor, "the service pauses the consumer", |workers| {
                workers.submitted > before && workers.active == 0
            })
            .await;
            hold_on().await;
        })
        .await;
    }
}

/// The position after the record at `offset - 1` of `partition`, which reading it returns.
fn position(partition: i32, offset: i64) -> DomainOffsetPosition {
    DomainOffsetPosition {
        topic: TOPIC.to_owned(),
        partition,
        offset,
    }
}

/// Goes on for [`HELD_ON`], waking the task that polls it, and the hold it is awaited beside,
/// every [`HELD_POLL`].
async fn hold_on() {
    let deadline = after(Instant::now(), HELD_ON);
    while Instant::now() < deadline {
        nervix_primitives::task::consume_budget().await;
        sleep(HELD_POLL).await;
    }
}

/// Waits until the driver reports that `consumer` is assigned `partitions` partitions.
async fn assigned(consumer: &KafkaConsumerHandle, partitions: usize) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let assignment = consumer
            .assignment()
            .assured("a consumer reports its assignment");
        if assignment.count() == partitions {
            return;
        }
        sleep(HELD_POLL).await;
    }
}

/// The context of a second member of the ingestor's group, which publishes how many partitions its
/// latest rebalance assigned it.
struct SecondMember {
    assigned: watch::Sender<usize>,
}

impl ClientContext for SecondMember {}

impl ConsumerContext for SecondMember {
    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let assigned = match rebalance {
            Rebalance::Assign(partitions) => partitions.count(),
            Rebalance::Revoke(_) | Rebalance::Error(_) => 0,
        };
        self.assigned.send_replace(assigned);
    }
}

/// Joins the test group as its second member under `strategy`, polls until the group assigns it a
/// partition, leaves again, and returns how many partitions it held.
async fn join_and_leave(
    broker: &MockCluster<'static, DefaultProducerContext>,
    strategy: &str,
) -> usize {
    let (assigned, mut assignments) = watch::channel(0);
    let second: StreamConsumer<SecondMember> = ClientConfig::new()
        .set("bootstrap.servers", broker.bootstrap_servers())
        .set("group.id", GROUP)
        .set("enable.auto.commit", "false")
        .set("partition.assignment.strategy", strategy)
        .set("session.timeout.ms", GROUP_SESSION.as_millis().to_string())
        .create_with_context(SecondMember { assigned })
        .assured("librdkafka accepts the second member's configuration");
    second
        .subscribe(&[TOPIC])
        .assured("the second member subscribes to the test topic");
    let polling = async {
        loop {
            nervix_primitives::task::consume_budget().await;
            drop(second.recv().await);
        }
    };
    let partitions = nervix_primitives::select! {
        () = polling => unreachable!("the second member polls until it leaves"),
        assigned = assignments.wait_for(|partitions| *partitions > 0) => {
            *assigned.assured("the second member's context lives as long as its consumer")
        }
    };
    // The member is another process's, so its driver call does not count among the ingestor's.
    let elsewhere = Executor::default();
    let charge = elsewhere
        .try_reserve(MemoryClass::Commands, 1)
        .assured("the closing job's envelope fits");
    elsewhere
        .connector_blocking_permit()
        .await
        .run(charge, move |_, _| drop(second))
        .await
        .assured("the second member leaves the group as its consumer closes");
    partitions
}

/// Counts the lines the driver logs on a test's thread, and keeps none of them.
#[derive(Clone, Default)]
struct DriverLog {
    lines: Arc<AtomicU64>,
}

impl DriverLog {
    fn lines(&self) -> u64 {
        self.lines.load(Ordering::Relaxed)
    }
}

impl io::Write for DriverLog {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        // librdkafka names the thread that wrote a line in each of them.
        if String::from_utf8_lossy(line).contains("[thrd:") {
            self.lines.fetch_add(1, Ordering::Relaxed);
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A held consumer whose driver logs still takes part in its group's rebalances. The driver queues
/// its log lines ahead of the rebalance the service has to answer, on the one queue both arrive on,
/// so the service has to read past however many lines there are, and its own driver calls must not
/// keep adding more than it reads.
async fn a_held_consumer_whose_driver_logs_hands_a_partition_over_and_back(strategy: &str) {
    // One job pauses the consumer. The second member's arrival and its departure each take a
    // partition set back and give one out, and a member that joins late can repeat that.
    const MOST_SERVICE_JOBS: u64 = 10;

    let broker = broker_of(2);
    publish_to(&broker, 0).await;
    let mut plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    for (key, value) in [
        ("debug", DRIVER_LOGGING),
        ("partition.assignment.strategy", strategy),
    ] {
        plan.config.push(ClientConfigEntry {
            key: key.to_owned(),
            value: value.to_owned(),
        });
    }
    // rust-rdkafka asks the thread that configures a client whether it logs the driver's debug
    // lines, and librdkafka writes none for a client configured without them.
    let driver_log = DriverLog::default();
    let lines = driver_log.clone();
    let logs_the_driver = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || lines.clone())
        .set_default();
    let mut held = HeldIngestor::subscribe(plan, Executor::default()).await;
    let first = held.read().await;
    assert_eq!(first, [position(0, 1)]);
    held.acknowledge(&first).await;

    let executor = held.executor.clone();
    let consumer = held.ingestor.consumer.clone();
    let before = executor.connector_blocking().submitted;
    let logged_before_hold = driver_log.lines();
    let handed_over = held
        .hold_until(async {
            connector_workers_reach(&executor, "the service pauses the consumer", |workers| {
                workers.submitted > before
            })
            .await;
            let handed_over = join_and_leave(&broker, strategy).await;
            assigned(&consumer, 2).await;
            handed_over
        })
        .await;
    drop(consumer);

    assert_eq!(
        handed_over, 1,
        "the held consumer gives one of its two partitions up and keeps the other, instead of \
         being evicted from its group"
    );
    let service_jobs = executor.connector_blocking().submitted - before;
    assert!(
        driver_log.lines() > logged_before_hold,
        "the driver wrote no line during the hold, so its consumer was held in silence"
    );
    assert!(
        service_jobs <= MOST_SERVICE_JOBS,
        "servicing a held consumer whose driver logs took {service_jobs} connector jobs"
    );
    for partition in [0, 1] {
        nervix_primitives::task::consume_budget().await;
        publish_to(&broker, partition).await;
    }
    let mut next = Vec::new();
    for _ in 0..2 {
        nervix_primitives::task::consume_budget().await;
        for position in held.read().await {
            next.push((position.partition, position.offset));
        }
    }
    drop(logs_the_driver);
    next.sort_unstable();
    assert_eq!(
        next,
        [(0, 2), (1, 1)],
        "the consumer reads on in both partitions, and reads no record twice"
    );
}

#[nervix_primitives::test]
async fn a_held_consumer_whose_driver_logs_hands_a_partition_over_and_back_in_an_eager_group() {
    a_held_consumer_whose_driver_logs_hands_a_partition_over_and_back("range").await;
}

#[nervix_primitives::test]
async fn a_held_consumer_whose_driver_logs_hands_a_partition_over_and_back_in_a_cooperative_group()
{
    a_held_consumer_whose_driver_logs_hands_a_partition_over_and_back("cooperative-sticky").await;
}

#[nervix_primitives::test]
async fn a_partition_first_assigned_during_a_hold_is_read_once_the_hold_ended() {
    let broker = broker_of(1);
    publish_to(&broker, 0).await;
    let plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    let mut held = HeldIngestor::subscribe(plan, Executor::default()).await;
    let consumer = held.ingestor.consumer.clone();

    held.hold_until(async {
        assigned(&consumer, 1).await;
        hold_on().await;
    })
    .await;

    assert_eq!(held.read().await, [position(0, 1)]);
}

/// The driver keeps a partition paused while its consumer is out of the group, so the end of the
/// hold has to release a partition that is no longer the one the hold paused.
#[nervix_primitives::test]
async fn a_consumer_that_left_its_group_during_a_hold_reads_on_once_it_returned() {
    let broker = broker_of(1);
    publish_to(&broker, 0).await;
    let plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    let mut held = HeldIngestor::subscribe(plan, Executor::default()).await;
    let first = held.read().await;
    held.acknowledge(&first).await;
    held.hold_past_its_pause().await;

    held.ingestor
        .suspend()
        .await
        .assured("a held consumer leaves its group");
    held.resume().await;
    publish_to(&broker, 0).await;

    assert_eq!(held.read().await, [position(0, 2)]);
}

/// A payload read before a hold can be rejected during it, which rewinds its paused partition. The
/// host then holds on, and a consumer that is still paused takes no further job for that.
#[nervix_primitives::test]
async fn a_record_rejected_during_a_hold_is_read_again_once_the_hold_ended() {
    let broker = broker_of(1);
    publish_to(&broker, 0).await;
    let plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    let mut held = HeldIngestor::subscribe(plan, Executor::default()).await;
    let first = held.read().await;
    held.hold_past_its_pause().await;

    held.ingestor
        .reject(&first)
        .await
        .assured("the rejected record's partition is still assigned");
    let before = held.executor.connector_blocking().submitted;
    held.hold_until(hold_on()).await;

    assert_eq!(
        held.executor.connector_blocking().submitted,
        before,
        "a hold that goes on finds its consumer paused already"
    );
    assert_eq!(held.read().await, first);
}

/// The host can end a hold, and then stop a read, before the job that pauses or resumes the
/// consumer got a connector worker.
#[nervix_primitives::test]
async fn a_hold_and_a_read_that_end_before_their_jobs_run_leave_the_next_record_unread() {
    let broker = broker_of(1);
    publish_to(&broker, 0).await;
    let executor = single_connector_worker();
    let plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    let mut held = HeldIngestor::subscribe(plan, executor.clone()).await;
    let first = held.read().await;
    held.acknowledge(&first).await;
    publish_to(&broker, 0).await;

    let busy = BusyConnectorWorker::fill(&executor).await;
    held.hold_until(connector_workers_reach(
        &executor,
        "the job that pauses the consumer waits for the only worker",
        |workers| workers.waiting == 2,
    ))
    .await;
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    };
    let cancellation = IngestorReadCancellation::new();
    let mut reading = Box::pin(held.ingestor.next_batch(&held.host, request, &cancellation));
    nervix_primitives::select! {
        _ = &mut reading => panic!("the read waits until it can resume the consumer"),
        () = connector_workers_reach(
            &executor,
            "the job that resumes the consumer waits for the only worker",
            |workers| workers.waiting == 2,
        ) => {}
    }
    cancellation.cancel();
    let stopped = reading
        .await
        .assured("the host can stop a read that waits for a worker");
    let IngestorBatch::Interrupted { gathered } = stopped else {
        panic!("a stopped read reports what it gathered");
    };
    assert!(gathered.is_empty());
    busy.release().await;

    held.hold_past_its_pause().await;
    assert_eq!(held.read().await, [position(0, 2)]);
}

/// The reader of an inherited topology pauses a partition its cluster has not committed yet, and
/// that pause is not the hold's to release.
#[nervix_primitives::test]
async fn the_end_of_a_hold_leaves_a_partition_outside_its_topology_paused() {
    let broker = broker_of(2);
    publish_to(&broker, 1).await;
    let mut plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    let KafkaTopicIngestorOffsetMode::ConsumerGroup {
        committed_partitions,
        ..
    } = &mut plan.offset_mode
    else {
        unreachable!("the test plan reads through the test group");
    };
    *committed_partitions = Some(ExternalPartitionSet::Partitioned(NonZeroU32::MIN));
    let mut held = HeldIngestor::subscribe(plan, Executor::default()).await;
    let executor = held.executor.clone();

    let before = executor.connector_blocking().completed;
    let (first, ()) = join(held.read(), async {
        // The assignment, the pause of the partition the topology lacks, and the commit of its
        // unread offset.
        connector_workers_reach(&executor, "the reader sets partition 1 aside", |workers| {
            workers.completed == before + 3
        })
        .await;
        publish_to(&broker, 0).await;
    })
    .await;
    assert_eq!(first, [position(0, 1)]);
    held.hold_past_its_pause().await;

    let before = executor.connector_blocking().submitted;
    let (second, ()) = join(held.read(), async {
        hold_on().await;
        publish_to(&broker, 0).await;
    })
    .await;
    assert_eq!(second, [position(0, 2)]);
    assert_eq!(
        executor.connector_blocking().submitted,
        before + 1,
        "the read resumes partition 0 in one job, and has no record of partition 1 to set aside \
         again"
    );
}

/// Returning excess records pauses fetching of the returned partition immediately, rewinds to the
/// earliest returned offset, and resumes cleanly on the next read without counting a rejection.
#[nervix_primitives::test]
async fn return_positions_pauses_immediately_rewinds_and_resumes_on_next_read() {
    let broker = broker_of(1);
    for _ in 0..3 {
        publish_to(&broker, 0).await;
    }
    let plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    let mut held = HeldIngestor::subscribe(plan, Executor::default()).await;
    let batch_req = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(3).assured("three is nonzero"),
        batch_timeout: Some(Duration::from_secs(2)),
    };
    let batch = timeout(
        READ_DEADLINE,
        held.ingestor
            .next_batch(&held.host, batch_req, &IngestorReadCancellation::new()),
    )
    .await
    .assured("read finishes in time")
    .assured("read succeeds");
    let IngestorBatch::Messages(messages) = batch else {
        panic!("expected messages");
    };
    let positions: Vec<_> = messages.iter().map(|m| m.position.clone()).collect();
    assert_eq!(positions, [position(0, 1), position(0, 2), position(0, 3)]);

    // Settle only the first record and return the remaining two.
    held.acknowledge(&positions[..1]).await;
    held.ingestor
        .return_positions(&positions[1..])
        .await
        .assured("return_positions pauses and seeks partition 0 back to offset 1");
    assert!(
        held.ingestor.needs_resume_fetches(),
        "returned partitions are paused immediately before any maintenance poll"
    );

    // Next read resumes partition 0 and reads starting at offset 1 (position offset 2).
    let next = held.read().await;
    assert_eq!(next, [position(0, 2)]);
    held.acknowledge(&next).await;
    let last = held.read().await;
    assert_eq!(last, [position(0, 3)]);
}

/// In MODE NO ACK (`DriverCadence`), offsets are stored only when acknowledged, never on receive,
/// so leaving the group during a pause commits the exact stop offset and never passes returned
/// records.
#[nervix_primitives::test]
async fn mode_no_ack_never_stores_or_commits_past_returned_positions() {
    let broker = broker_of(1);
    for _ in 0..3 {
        publish_to(&broker, 0).await;
    }
    let plan = plan(&broker, KafkaGroupCommit::DriverCadence);
    let mut held = HeldIngestor::subscribe(plan.clone(), Executor::default()).await;
    let first = held.read().await;
    assert_eq!(first, [position(0, 1)]);
    held.acknowledge(&first).await;

    let second = held.read().await;
    assert_eq!(second, [position(0, 2)]);
    // Return record 1 (next offset 2) without acknowledging it, then suspend (leave_group).
    held.ingestor
        .return_positions(&second)
        .await
        .assured("return_positions rewinds and pauses partition 0");
    held.ingestor
        .suspend()
        .await
        .assured("leaving the group commits stored offsets up to the stop");

    // Rejoining in a fresh consumer starts at record 1 (next offset 2), never skipping it.
    let mut rejoined = HeldIngestor::subscribe(plan, Executor::default()).await;
    let resumed = rejoined.read().await;
    assert_eq!(
        resumed,
        [position(0, 2)],
        "MODE NO ACK committed only the accepted offset 1 and did not pass returned record 1"
    );
}

/// When a partition is revoked and reassigned during a pause after `return_positions`, the
/// consumer forgets its return pause on revoke and starts the partition at its returned record
/// when reassigned.
#[nervix_primitives::test]
async fn rebalance_during_pause_forgets_return_pause_and_resumes_at_returned_record() {
    let broker = broker_of(2);
    publish_to(&broker, 0).await;
    publish_to(&broker, 0).await;
    let mut plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    plan.config.push(ClientConfigEntry {
        key: "partition.assignment.strategy".to_owned(),
        value: "cooperative-sticky".to_owned(),
    });
    let mut held = HeldIngestor::subscribe(plan, Executor::default()).await;
    let first = held.read().await;
    assert_eq!(first, [position(0, 1)]);
    held.acknowledge(&first).await;

    let second = held.read().await;
    assert_eq!(second, [position(0, 2)]);
    held.ingestor
        .return_positions(&second)
        .await
        .assured("return_positions pauses and seeks partition 0 back to offset 1");

    let consumer = held.ingestor.consumer.clone();
    let executor = held.executor.clone();
    let before = executor.connector_blocking().submitted;
    held.hold_until(async {
        connector_workers_reach(
            &executor,
            "maintenance pauses all assigned partitions",
            |w| w.submitted > before,
        )
        .await;
        let _ = join_and_leave(&broker, "cooperative-sticky").await;
        assigned(&consumer, 2).await;
    })
    .await;
    drop(consumer);

    // After the pause ends, partition 0 resumes at record 1 (next offset 2).
    let next = held.read().await;
    assert_eq!(next, [position(0, 2)]);
}
