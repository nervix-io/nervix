//! Cancellation of a read or a hold while a worker still changes its Kafka consumer.
//!
//! Layer: test harness.
//! - **Owns.** Proof that a later read waits for a native mutation started by a cancelled read, and
//!   that a hold cut short anywhere polls only a paused consumer and leaves the next read no paused
//!   partition.
//! - **Depends on.** KafkaControl, the read hold and the consumer context it records its pauses in,
//!   and the modeled executor and synchronization primitives.
//! - **Must not know.** Kafka wire messages, actual broker behavior or domain scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models one Kafka consumer control job")
)]

use std::{
    collections::{BTreeSet, VecDeque},
    future::{Future, poll_fn},
    task::Poll,
};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::KafkaTopicName;
use nervix_primitives::sync::{Arc, blocking::Mutex, oneshot};
use rdkafka::{
    config::ClientConfig,
    error::{KafkaError, KafkaResult, RDKafkaErrorCode},
    topic_partition_list::TopicPartitionList,
};

use super::{
    super::{
        allowance::{HeldConsumer, KafkaAllowanceHold},
        rejection::KafkaConsumerContext,
    },
    KafkaControl, KafkaTopicIngestorError,
};

struct NativeAssignment {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    applied: oneshot::Sender<()>,
}

#[test]
fn shuttle_a_cancelled_read_leaves_its_rebalance_ordered_before_the_next_read() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let mut control = KafkaControl::new(&ClientConfig::new(), Executor::default())
                .assured("the driver has a valid default control timeout");
            let (entered, running) = oneshot::channel();
            let (release, released) = oneshot::channel();
            let (applied, mut completed) = oneshot::channel();
            let driver = Arc::new(Mutex::new(Some(NativeAssignment {
                entered,
                release: released,
                applied,
            })));
            control.rebalance_pending = true;

            let mut apply = Box::pin(control.finish_rebalance_with(&driver, queued, execute));
            nervix_primitives::select! {
                biased;
                _ = &mut apply => panic!("the native assignment is held"),
                started = running => started.assured("the worker took the assignment"),
            }
            drop(apply);

            let mut next = Box::pin(control.finish_rebalance_with(&driver, queued, execute));
            let waiting = poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await;
            release
                .send(())
                .assured("the worker still holds the native mutation");
            assert!(
                waiting,
                "the next read cannot pass an unfinished native assignment"
            );
            next.await
                .assured("the next read may proceed after the native reply");
            completed
                .try_recv()
                .assured("the native assignment ended before the read");
            assert_eq!(control.executor.connector_blocking().submitted, 1);
        })
    });
}

fn queued(driver: &Arc<Mutex<Option<NativeAssignment>>>) -> bool {
    driver.lock().is_some()
}

fn execute(
    driver: &Arc<Mutex<Option<NativeAssignment>>>,
) -> Result<(), Report<KafkaTopicIngestorError>> {
    let work = driver.lock().take().assured("a native mutation runs once");
    work.entered
        .send(())
        .assured("the reader observes native admission");
    work.release
        .blocking_recv()
        .assured("the native answer arrives");
    work.applied
        .send(())
        .assured("the reader observes the native answer");
    Ok(())
}

const TOPIC: &str = "orders";

/// What librdkafka keeps for a consumer of [`TOPIC`], as far as a hold can change it.
struct FakeDriver {
    assigned: BTreeSet<i32>,
    /// A partition stays paused when the group revokes it, and is still paused when it returns.
    paused: BTreeSet<i32>,
    /// The assignments the group decides one after the other, each of which a poll delivers.
    rebalances: VecDeque<BTreeSet<i32>>,
    /// The assignment a poll delivered, until a worker applies it.
    delivered: Option<BTreeSet<i32>>,
    /// Told as the driver refuses to pause what the last assignment brought, which it does once.
    refuses_last_pause: Option<oneshot::Sender<()>>,
}

struct FakeConsumer {
    group: KafkaConsumerContext,
    driver: Mutex<FakeDriver>,
}

impl FakeConsumer {
    /// Applies the assignment a poll delivered on a worker, as a consumer's rebalance job does.
    fn finish_rebalance(&self) -> Result<(), Report<KafkaTopicIngestorError>> {
        let assigned = {
            let mut driver = self.driver.lock();
            let assigned = driver
                .delivered
                .take()
                .assured("a worker applies a delivered assignment once");
            driver.assigned.clone_from(&assigned);
            assigned
        };
        self.pause_if_held(&listed(&assigned))
            .change_context(KafkaTopicIngestorError::PauseHeldAssignment)
    }

    /// Polls the driver, and returns whether the poll delivered a rebalance.
    fn poll(&self) -> bool {
        let mut driver = self.driver.lock();
        driver.delivered = driver.rebalances.pop_front();
        driver.delivered.is_some()
    }
}

impl HeldConsumer for FakeConsumer {
    fn group(&self) -> &KafkaConsumerContext {
        &self.group
    }

    fn assigned(&self) -> KafkaResult<TopicPartitionList> {
        Ok(listed(&self.driver.lock().assigned))
    }

    fn pause(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        let mut driver = self.driver.lock();
        if driver.rebalances.is_empty()
            && let Some(refusing) = driver.refuses_last_pause.take()
        {
            refusing
                .send(())
                .assured("the host holds the reads until the driver refuses");
            return Err(KafkaError::PauseResume(RDKafkaErrorCode::Fail.to_string()));
        }
        for partition in partitions.elements() {
            driver.paused.insert(partition.partition());
        }
        Ok(())
    }

    fn resume(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        let mut driver = self.driver.lock();
        for partition in partitions.elements() {
            driver.paused.remove(&partition.partition());
        }
        Ok(())
    }
}

fn listed(partitions: &BTreeSet<i32>) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    for &partition in partitions {
        list.add_partition(TOPIC, partition);
    }
    list
}

/// An ingestor of one topic, whose host holds and reads it in turns and may stop either anywhere.
struct HeldIngestor {
    control: KafkaControl,
    hold: KafkaAllowanceHold,
    topic: KafkaTopicName,
    consumer: Arc<FakeConsumer>,
}

impl HeldIngestor {
    /// An ingestor that reads partition 0, which the group will take away and then return together
    /// with one the consumer never held.
    fn of_a_rebalancing_group() -> Self {
        let config = ClientConfig::new();
        Self {
            control: KafkaControl::new(&config, Executor::default())
                .assured("the driver has a valid default control timeout"),
            hold: KafkaAllowanceHold::new(&config)
                .assured("the driver has a valid default poll interval"),
            topic: KafkaTopicName::parse(TOPIC).assured("the test topic is a valid Kafka topic"),
            consumer: Arc::new(FakeConsumer {
                group: KafkaConsumerContext::default(),
                driver: Mutex::new(FakeDriver {
                    assigned: BTreeSet::from([0]),
                    paused: BTreeSet::new(),
                    rebalances: VecDeque::from([BTreeSet::from([1]), BTreeSet::from([0, 2])]),
                    delivered: None,
                    refuses_last_pause: None,
                }),
            }),
        }
    }

    /// Follows the group while the host holds the reads, as the service of a hold does, until the
    /// group decided its last assignment or the driver refused a pause.
    async fn follow_group(&mut self) {
        if !self.hold.is_paused(&self.control, &self.consumer)
            && self
                .hold
                .pause_fetches(&self.control, &self.consumer, &self.topic)
                .await
                .is_err()
        {
            return;
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.finish_rebalance().await.is_err() {
                return;
            }
            {
                let driver = self.consumer.driver.lock();
                assert!(
                    driver.assigned.is_subset(&driver.paused),
                    "a hold polls its consumer only while every assigned partition is paused, but \
                     of {:?} only {:?} are",
                    driver.assigned,
                    driver.paused
                );
            }
            if !self.consumer.poll() {
                return;
            }
            self.control.rebalance_pending = true;
        }
    }

    /// Holds the reads until the driver refuses to pause what the last assignment brought, and stops
    /// right then, while the worker that asked still has to say so.
    async fn hold_until_a_pause_is_refused(&mut self) {
        let (refusing, refused) = oneshot::channel();
        self.consumer.driver.lock().refuses_last_pause = Some(refusing);
        nervix_primitives::select! {
            biased;
            refused = refused => refused.assured("the driver refuses the last assignment's pause"),
            () = self.follow_group() => {}
        }
    }

    /// Reads until the consumer is readable, which every partition a hold paused must be, whatever
    /// became of the holds and reads before this one.
    async fn read(&mut self) {
        self.start_read().await;
        let driver = self.consumer.driver.lock();
        assert!(
            driver.paused.is_empty(),
            "a read finds no partition paused by an earlier hold, but {:?} are",
            driver.paused
        );
    }

    /// Makes the consumer readable, as an admitted read does before it waits for a record.
    async fn start_read(&mut self) {
        if self.hold.may_be_paused() {
            self.hold
                .resume_fetches(&self.control, &self.consumer, &self.topic, BTreeSet::new())
                .await
                .assured("the driver resumes every partition it knows");
        }
        self.finish_rebalance()
            .await
            .assured("a rebalance outside a hold pauses nothing");
    }

    /// Finishes a rebalance before anything else, as an acknowledgement does, which the host repeats
    /// if it failed.
    async fn acknowledge(&mut self) {
        if self.finish_rebalance().await.is_err() {
            self.finish_rebalance()
                .await
                .assured("a rebalance is answered once, whatever became of its pause");
        }
    }

    async fn finish_rebalance(&mut self) -> Result<(), Report<KafkaTopicIngestorError>> {
        self.control
            .finish_rebalance_with(
                &self.consumer,
                |consumer| consumer.driver.lock().delivered.is_some(),
                |consumer| consumer.finish_rebalance(),
            )
            .await
    }
}

/// Runs `work` until it ends or the host stops it, which can happen at any point.
async fn until_the_host_stops_it(work: impl Future<Output = ()>) {
    let (stop, stopped) = oneshot::channel();
    let host = nervix_primitives::task::spawn(async move { stop.send(()).is_ok() });
    nervix_primitives::select! {
        biased;
        stopped = stopped => stopped.assured("the host stops what it runs"),
        () = work => {}
    }
    host.await
        .assured("a check task that panics fails the execution before its join returns");
}

#[test]
fn shuttle_a_hold_or_read_stopped_anywhere_leaves_the_next_read_no_paused_partition() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let mut ingestor = HeldIngestor::of_a_rebalancing_group();
            until_the_host_stops_it(ingestor.follow_group()).await;
            until_the_host_stops_it(ingestor.start_read()).await;
            until_the_host_stops_it(ingestor.follow_group()).await;
            ingestor.read().await;
            ingestor.follow_group().await;
            ingestor.read().await;
        })
    });
}

#[test]
fn shuttle_a_hold_pauses_anew_after_a_rebalance_whose_failure_nobody_saw() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let mut ingestor = HeldIngestor::of_a_rebalancing_group();
            ingestor.hold_until_a_pause_is_refused().await;
            ingestor.follow_group().await;
            ingestor.read().await;
        })
    });
}

#[test]
fn shuttle_a_hold_pauses_anew_after_an_acknowledgement_ended_a_failed_rebalance() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let mut ingestor = HeldIngestor::of_a_rebalancing_group();
            ingestor.hold_until_a_pause_is_refused().await;
            ingestor.acknowledge().await;
            ingestor.follow_group().await;
            ingestor.read().await;
        })
    });
}
