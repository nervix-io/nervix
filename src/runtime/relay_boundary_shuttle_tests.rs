//! Races of a relay's senders and readers with each other and with what a change makes of the relay.
//!
//! Layer: test harness.
//! - **Owns.** What the source of a batch hears, and which readers get the batch and how often,
//!   while readers join, leave and end, senders wait for their turn, gates close, and the relay
//!   changes its capacity or its owner or takes nothing more.
//! - **Depends on.** The production relay with its gates and readers, the acknowledgement tree, and
//!   the Shuttle runner.
//! - **Must not know.** Plexus, placement policy, or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the test harness creates and ends independent production owners"
    )
)]

use std::num::{NonZeroU16, NonZeroU64};

use nervix_model_harness::shuttle::{check_interleavings, check_spinning_interleavings};
use nervix_models::ResolvedParametrizerPartitions;
use nervix_primitives::{
    sync::oneshot,
    task::{JoinHandle, spawn, yield_now},
};
use nervix_relay_channel::PlacesUsage;
use nonzero_ext::nonzero;

use super::{
    relay_sending::{Entering, Entrance, NotEntered, Reached, Sender},
    tests::fixtures::{RelayUnderTest, routed_to},
    *,
};
use crate::{
    runtime::entity_gate::NodeQuiesceCounters,
    runtime_ack::{AckCompletion, AckOutcome},
};

const JOINS: &str = "Shuttle fails an execution when a model task panics";

impl RelayUnderTest {
    /// A relay parametrized by tenant and divided into `partitions`, with one place for the branch
    /// of each of `tenants`.
    fn of_tenants(partitions: NonZeroU16, tenants: &[&str]) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let parametrizer = named("by_tenant");
        let relay = named("orders");
        let partitioning =
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(partitions));
        for unit in partitioning.units() {
            let mut branches = Vec::new();
            for tenant in tenants {
                let key = string_branch_key("tenant", tenant);
                let holder = partitioning
                    .unit_of(&key)
                    .expect("a resolved partitioning places every key");
                if holder == unit {
                    branches.push((key.expect("one string field forms a key"), 1));
                }
            }
            runtime.install_test_branch_partition(
                &domain,
                &parametrizer,
                unit,
                named("node-1"),
                branches,
            );
        }
        let fanout = RelayBoundaryFanout::parametrized_with_capacity(
            &runtime,
            &domain,
            &parametrizer,
            &relay,
            NonZeroUsize::MIN,
        );
        Self {
            runtime,
            domain,
            relay,
            services: test_partitioned_services_of(fanout, partitioning),
        }
    }

    /// Registers the graph node `name` as a reader of one partition of the relay.
    fn unit_reader(&self, name: &str, mode: AckMode, unit: Unit) -> RelayRuntimeFanIn {
        self.services
            .fanout
            .register_unit_reader(&test_reader(name), mode, unit)
    }
}

/// A batch of `key` with `value`, and what its source hears.
fn tracked(key: Option<BranchKey>, value: i64) -> (RelayRecordBatch, AckCompletion) {
    let (acks, completion) = AckSet::root();
    (valued_batch(key, value, acks), completion)
}

/// Sends `batch` as a producer on a task of its own, which completes its own share once the relay
/// took the batch, and tells whether the relay did.
fn producer(relay: &Arc<RelayUnderTest>, batch: RelayRecordBatch) -> JoinHandle<bool> {
    let relay = relay.clone();
    spawn(async move {
        let taken = relay.send(&batch).await.is_ok();
        if taken {
            batch.ack_success();
        }
        taken
    })
}

/// Sends batches with `values` one after another on a task of its own, for no acknowledgement.
fn producer_of(relay: &Arc<RelayUnderTest>, values: &'static [i64]) -> JoinHandle<()> {
    let relay = relay.clone();
    spawn(async move {
        for value in values {
            nervix_primitives::task::consume_budget().await;
            relay
                .send(&valued_batch(None, *value, AckSet::empty()))
                .await
                .assured("nothing ends the relay or its sender");
        }
    })
}

/// Takes and completes what `reader` has now, and tells the values.
fn complete_waiting(reader: &mut RelayRuntimeFanIn) -> Vec<i64> {
    let mut values = Vec::new();
    while let RelayTryRecv::Batch(batch) = reader.try_recv() {
        values.push(value_of(&batch));
        batch.ack_success();
    }
    values
}

/// Takes and completes one batch after another up to the one with `last`, and tells the values.
async fn complete_through(reader: &mut RelayRuntimeFanIn, last: i64) -> Vec<i64> {
    let mut values = Vec::new();
    while values.last() != Some(&last) {
        nervix_primitives::task::consume_budget().await;
        let batch = reader
            .recv()
            .await
            .assured("the relay keeps this reader until it has its last batch");
        values.push(value_of(&batch));
        batch.ack_success();
    }
    values
}

/// The next `count` batches of `reader`, completed, as their values.
async fn complete_next(reader: &mut RelayRuntimeFanIn, count: usize) -> Vec<i64> {
    let mut values = Vec::with_capacity(count);
    while values.len() < count {
        nervix_primitives::task::consume_budget().await;
        let batch = reader
            .recv()
            .await
            .assured("the relay keeps this reader until it has every batch");
        values.push(value_of(&batch));
        batch.ack_success();
    }
    values
}

/// Those of `values` a sender sent that numbers its batches from `first` to `last`.
fn sent_between(values: &[i64], first: i64, last: i64) -> Vec<i64> {
    let mut sent = Vec::new();
    for value in values {
        if (first..=last).contains(value) {
            sent.push(*value);
        }
    }
    sent
}

/// A relay with nothing inside and nobody waiting.
fn idle(capacity: NonZeroUsize) -> PlacesUsage {
    PlacesUsage {
        capacity,
        taken: 0,
        waiting: 0,
    }
}

/// A drop destroys a relay together with the reader of the batch it holds. The batch is reported
/// once, whichever of the two the drop comes to first, and its source hears that it is done.
#[test]
fn shuttle_drop_captures_a_consumer_departure_racing_relay_destruction() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
            let mut reader = relay.reader("reader", AckMode::Attached);
            let (batch, completion) = tracked(None, 1);
            relay
                .send(&batch)
                .await
                .assured("the relay has a free place");
            batch.ack_success();
            drop(batch);

            let held = relay.services.fanout.held_messages().clone();
            held.capture_departures();
            let departing = spawn(async move { reader.depart_releasing().len() });
            let reported = held.discard();
            assert_eq!(
                departing.await.assured(JOINS),
                0,
                "the relay reports what it held, so its reader has nothing to report"
            );
            assert_eq!(reported.len(), 1);
            assert_eq!(reported[0].message_count(), Some(1));
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        });
    });
}

/// Another node counts a batch until this one reports that it admitted it. A drain that reads this
/// node after the report, the relay first and its reader's node next, finds the batch until the
/// reader has finished it.
#[test]
fn shuttle_a_routed_batch_is_counted_before_its_admission_is_reported() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut reader = relay.reader("reader", AckMode::Attached);
            let counters = Arc::new(NodeQuiesceCounters::default());
            let finished = Arc::new(AtomicBool::new(false));
            let (batch, completion) = tracked(None, 1);
            let (reported, report) = oneshot::channel();
            let routing = spawn({
                let relay = relay.clone();
                async move {
                    let named = [routed_to("reader", AckMode::Attached)];
                    let reached = relay.route(&batch, &named).await;
                    reported.send(()).assured("the drain waits for the report");
                    batch.ack_success();
                    reached
                }
            });
            let reading = spawn({
                let counters = counters.clone();
                let finished = finished.clone();
                async move {
                    let (batch, work) = std::future::poll_fn(|cx| {
                        reader.poll_recv_with_quiesce(cx, Some(&counters))
                    })
                    .await
                    .assured("the relay keeps its reader");
                    batch.ack_success();
                    finished.store(true, Ordering::SeqCst);
                    drop(work);
                }
            });

            report.await.assured("the batch is admitted");
            let in_the_relay = relay.services.fanout.outstanding_work_len();
            let at_the_reader = counters.outstanding_work();
            assert!(
                in_the_relay != 0 || at_the_reader != 0 || finished.load(Ordering::SeqCst),
                "a drain missed a batch that its sender counts no longer and nobody finished"
            );
            assert_eq!(routing.await.assured(JOINS), Ok(Reached::All));
            reading.await.assured(JOINS);
            assert_eq!(completion.wait().await, AckOutcome::Ack);
            assert_eq!(relay.services.fanout.outstanding_work_len(), 0);
            assert_eq!(counters.outstanding_work(), 0);
        });
    });
}

/// A reader joins while a sender waits for the attached reader to make room. It gets the batch that
/// sender waits with, once, and not the one that was inside before it came, whether it reads the
/// whole relay or one partition.
#[test]
fn shuttle_a_detached_consumer_joins_during_attached_backpressure() {
    for partitions in [nonzero!(1u16), nonzero!(2u16)] {
        for reads_every_partition in [false, true] {
            check_interleavings(move || {
                joins_during_attached_backpressure(partitions, reads_every_partition)
            });
        }
    }
}

fn joins_during_attached_backpressure(partitions: NonZeroU16, reads_every_partition: bool) {
    shuttle::future::block_on(async {
        let relay = Arc::new(RelayUnderTest::of_tenants(partitions, &["acme"]));
        let key = string_branch_key("tenant", "acme");
        let unit = relay
            .services
            .unit_of(&key)
            .assured("the relay's partitions place every key");
        let mut attached = relay.unit_reader("attached", AckMode::Attached, unit);
        relay
            .send(&valued_batch(key.clone(), 1, AckSet::empty()))
            .await
            .assured("the branch has a free place");
        let sender = producer(&relay, valued_batch(key, 2, AckSet::empty()));
        let joining = spawn({
            let relay = relay.clone();
            async move {
                if reads_every_partition {
                    relay.reader("detached", AckMode::Detached)
                } else {
                    relay.unit_reader("detached", AckMode::Detached, unit)
                }
            }
        });

        let mut detached = joining.await.assured(JOINS);
        assert_eq!(complete_through(&mut attached, 2).await, [1, 2]);
        assert!(sender.await.assured(JOINS));
        assert_eq!(complete_waiting(&mut detached), [2]);
    });
}

/// A move holds one partition of a relay. What enters that partition waits for the end of the move,
/// while the sibling's batches keep flowing and complete.
#[test]
fn shuttle_a_partition_handoff_fences_its_delivery_and_materialized_reads_while_its_sibling_flows()
{
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::of_tenants(nonzero!(2u16), &["eta", "acme"]));
            let eta = string_branch_key("tenant", "eta");
            let acme = string_branch_key("tenant", "acme");
            let moved = Unit::partition(0);
            let stays = Unit::partition(1);
            assert_eq!(
                relay.services.unit_of(&eta).assured("eta has a partition"),
                moved
            );
            assert_eq!(
                relay
                    .services
                    .unit_of(&acme)
                    .assured("acme has a partition"),
                stays
            );
            let mut moving = relay.unit_reader("moving", AckMode::Attached, moved);
            let mut sibling = relay.unit_reader("sibling", AckMode::Attached, stays);
            let (held_back, held_back_completion) = tracked(eta, 1);
            let sender = producer(&relay, held_back);

            let hold = relay.held_in(Some(moved), RelayHold::Entries).await;
            assert!(relay.services.dispatch_is_fenced(moved));
            assert!(!relay.services.dispatch_is_fenced(stays));
            let (flowing, flowing_completion) = tracked(acme, 2);
            relay
                .send(&flowing)
                .await
                .assured("the move of one partition holds no other");
            flowing.ack_success();
            assert_eq!(complete_waiting(&mut sibling), [2]);
            assert_eq!(flowing_completion.wait().await, AckOutcome::Ack);
            drop(hold);

            assert!(
                sender.await.assured(JOINS),
                "the move refuses nothing it holds back"
            );
            assert_eq!(complete_waiting(&mut moving), [1]);
            assert_eq!(held_back_completion.wait().await, AckOutcome::Ack);
        });
    });
}

/// One tenant of each partition, found by the routing of the relays.
fn tenant_of_each_partition(partitions: NonZeroU16) -> BTreeMap<Unit, String> {
    let partitioning = RelayPartitioning::of_partitions(
        nervix_models::ResolvedParametrizerPartitions::Direct(partitions),
    );
    let mut tenants = BTreeMap::new();
    for candidate in 0..1024 {
        let tenant = format!("tenant-{candidate}");
        let unit = partitioning
            .unit_of(&string_branch_key("tenant", &tenant))
            .assured("the partitions place every key");
        tenants.entry(unit).or_insert(tenant);
        if tenants.len() == usize::from(partitions.get()) {
            return tenants;
        }
    }
    panic!("1024 keys name every one of {partitions} partitions")
}

/// The number of the batch that each partition gets.
fn batch_of(unit: Unit) -> i64 {
    for number in 0..4 {
        if unit == Unit::partition(number) {
            return i64::from(number);
        }
    }
    panic!("the relay has four partitions")
}

/// Two instances of an emitter read a relay of four partitions, one instance the even ones and the
/// other the odd ones, each through one reader for each partition. While the second instance moves,
/// with its partitions held and its readers replaced, the first gets exactly the batches of its own
/// partitions, and each batch of the second reaches one reader of its partition, once.
#[test]
fn shuttle_emitter_instances_receive_only_their_partitions_while_a_sibling_moves() {
    const PARTITIONS: NonZeroU16 = nonzero!(4u16);
    const INSTANCES: NonZeroU64 = nonzero!(2u64);
    let tenants = tenant_of_each_partition(PARTITIONS);
    check_interleavings(move || {
        let tenants = tenants.clone();
        shuttle::future::block_on(async move {
            let partitions = nervix_models::ResolvedParametrizerPartitions::Direct(PARTITIONS);
            let staying = partitions.units_served_by(0, INSTANCES);
            let moving = partitions.units_served_by(1, INSTANCES);
            assert_eq!(staying, [Unit::partition(0), Unit::partition(2)]);
            assert_eq!(moving, [Unit::partition(1), Unit::partition(3)]);
            let mut names = Vec::new();
            for tenant in tenants.values() {
                names.push(tenant.as_str());
            }
            let relay = Arc::new(RelayUnderTest::of_tenants(PARTITIONS, &names));
            let mut readers = BTreeMap::new();
            for unit in staying.iter().chain(&moving) {
                readers.insert(
                    *unit,
                    relay.unit_reader("emitter", AckMode::Attached, *unit),
                );
            }

            // One producer sends a batch to every partition, one after another.
            let mut completions = Vec::new();
            let mut batches = Vec::new();
            for (unit, tenant) in &tenants {
                let (batch, completion) =
                    tracked(string_branch_key("tenant", tenant), batch_of(*unit));
                batches.push(batch);
                completions.push(completion);
            }
            let sending = spawn({
                let relay = relay.clone();
                async move {
                    for batch in batches {
                        nervix_primitives::task::consume_budget().await;
                        relay
                            .send(&batch)
                            .await
                            .assured("the move refuses nothing it holds back");
                        batch.ack_success();
                    }
                }
            });

            let mut leaving = Vec::new();
            for unit in &moving {
                let reader = readers.remove(unit).assured("each partition has a reader");
                leaving.push((*unit, reader));
            }
            let mover = spawn({
                let relay = relay.clone();
                async move {
                    let mut holds = Vec::new();
                    for (unit, _) in &leaving {
                        nervix_primitives::task::consume_budget().await;
                        holds.push(
                            relay
                                .held_in(Some(*unit), RelayHold::EntriesAndArrivals)
                                .await,
                        );
                    }
                    let mut taken = Vec::new();
                    let mut successors = Vec::new();
                    for (unit, mut reader) in leaving {
                        for value in complete_waiting(&mut reader) {
                            taken.push((unit, value));
                        }
                        drop(reader);
                        relay
                            .services
                            .fanout
                            .withdraw_unit_reader(&test_reader("emitter"), unit);
                        successors
                            .push((unit, relay.unit_reader("emitter", AckMode::Attached, unit)));
                    }
                    drop(holds);
                    (taken, successors)
                }
            });

            let (mut taken, successors) = mover.await.assured(JOINS);
            sending.await.assured(JOINS);
            for (unit, mut reader) in readers {
                assert_eq!(
                    complete_waiting(&mut reader),
                    [batch_of(unit)],
                    "the instance that stays gets the batches of its own partitions"
                );
            }
            for (unit, mut reader) in successors {
                for value in complete_waiting(&mut reader) {
                    taken.push((unit, value));
                }
            }
            taken.sort_unstable();
            let mut expected = Vec::new();
            for unit in moving {
                expected.push((unit, batch_of(unit)));
            }
            assert_eq!(
                taken, expected,
                "each batch of the moved instance reaches one reader of its partition"
            );
            for completion in completions {
                assert_eq!(completion.wait().await, AckOutcome::Ack);
            }
        });
    });
}

/// A swap takes one of two attached readers off this node while a producer sends. The batch is
/// inside before the swap holds the gates and reaches both, or it waits for the swap and reaches the
/// one that stays. It is never refused, and its source hears that it is done either way.
#[test]
fn shuttle_a_send_waits_for_an_attached_consumer_move_and_is_acknowledged() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut sibling = relay.reader("sibling", AckMode::Attached);
            let mut moving = relay.reader("moving", AckMode::Attached);
            let (batch, completion) = tracked(None, 1);
            let sender = producer(&relay, batch);
            let mover = spawn({
                let relay = relay.clone();
                async move {
                    let hold = relay.held(RelayHold::EntriesAndArrivals).await;
                    let taken = complete_waiting(&mut moving);
                    drop(moving);
                    relay
                        .services
                        .fanout
                        .withdraw_reader(&test_reader("moving"));
                    drop(hold);
                    taken
                }
            });

            assert!(
                sender.await.assured(JOINS),
                "the move refuses nothing it holds back"
            );
            let taken = mover.await.assured(JOINS);
            assert!(taken.is_empty() || taken == [1]);
            assert_eq!(complete_waiting(&mut sibling), [1]);
            assert_eq!(completion.wait().await, AckOutcome::Ack);

            let (next, next_completion) = tracked(None, 2);
            assert!(producer(&relay, next).await.assured(JOINS));
            assert_eq!(complete_waiting(&mut sibling), [2]);
            assert_eq!(next_completion.wait().await, AckOutcome::Ack);
        });
    });
}

/// Who brings a batch into the relay on this node.
#[derive(Debug, Clone, Copy)]
enum Origin {
    /// A producer here, for whoever reads the relay.
    Producer,
    /// The relay's owner on another node, for the two readers its revision names here.
    Owner,
}

/// A reader joins while a batch enters. Every reader that gets the batch has a share of its
/// acknowledgement, so the source never hears that the batch is done when one of them failed it. A
/// batch the owner named that reader for is not done either when the reader came too late for it.
#[test]
fn shuttle_a_batch_racing_a_joining_consumer_reserves_a_share_for_every_delivery() {
    for origin in [Origin::Producer, Origin::Owner] {
        check_interleavings(move || races_a_joining_reader(origin));
    }
}

fn races_a_joining_reader(origin: Origin) {
    shuttle::future::block_on(async {
        let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
        let mut sibling = relay.reader("sibling", AckMode::Attached);
        let (batch, completion) = tracked(None, 1);
        let bringing = spawn({
            let relay = relay.clone();
            async move {
                let reached = match origin {
                    Origin::Producer => {
                        relay
                            .send(&batch)
                            .await
                            .assured("nothing holds or ends the relay");
                        Reached::All
                    }
                    Origin::Owner => relay
                        .route(
                            &batch,
                            &[
                                routed_to("sibling", AckMode::Attached),
                                routed_to("joining", AckMode::Attached),
                            ],
                        )
                        .await
                        .assured("one of the named readers runs here all the time"),
                };
                // Whoever brought the batch answers its own share by whom the batch reached.
                match reached {
                    Reached::All => batch.ack_success(),
                    Reached::SomeAreMissing => {
                        for acks in &batch.acks {
                            acks.no_ack("a reader named for the batch does not run here");
                        }
                    }
                }
                reached
            }
        });
        let joining = spawn({
            let relay = relay.clone();
            async move { relay.reader("joining", AckMode::Attached) }
        });

        let reached = bringing.await.assured(JOINS);
        let mut joined = joining.await.assured(JOINS);
        assert_eq!(complete_waiting(&mut sibling), [1]);
        let got_the_batch = match joined.try_recv() {
            RelayTryRecv::Batch(batch) => {
                for acks in &batch.acks {
                    acks.no_ack("the joining reader fails the batch it got");
                }
                true
            }
            RelayTryRecv::Empty | RelayTryRecv::Closed => false,
        };
        let answered = completion.wait().await;
        if got_the_batch || reached == Reached::SomeAreMissing {
            assert_ne!(
                answered,
                AckOutcome::Ack,
                "the source heard that a batch is done which one of its readers did not process"
            );
        } else {
            assert_eq!(answered, AckOutcome::Ack);
        }
    });
}

/// How far a swap came with the relay's reader before it failed.
#[derive(Debug, Clone, Copy)]
enum FailedSwap {
    /// The previous task handled what waited for it and ended. Its registration stayed.
    StoppedTheReader,
    /// The previous task ended without reading what waits for it.
    LeftABatchUnread,
    /// The new revision did not read the relay, so the previous registration was withdrawn too.
    WithdrewTheReader,
}

/// A producer sends while a swap replaces the relay's reader, fails and restores it. The batch is
/// read once, by the previous reader or by the restored one, which also finds what the previous one
/// left. The hold refuses nothing, and the source hears that the batch is done.
#[test]
fn shuttle_a_batch_held_through_a_failed_swap_reaches_the_restored_consumer_once() {
    for partitions in [nonzero!(1u16), nonzero!(2u16)] {
        for failed in [
            FailedSwap::StoppedTheReader,
            FailedSwap::LeftABatchUnread,
            FailedSwap::WithdrewTheReader,
        ] {
            check_interleavings(move || holds_through_a_failed_swap(partitions, failed));
        }
    }
}

fn holds_through_a_failed_swap(partitions: NonZeroU16, failed: FailedSwap) {
    shuttle::future::block_on(async {
        let relay = Arc::new(RelayUnderTest::of_tenants(partitions, &["acme"]));
        let key = string_branch_key("tenant", "acme");
        let unit = relay
            .services
            .unit_of(&key)
            .assured("the relay's partitions place every key");
        let mut previous = relay.unit_reader("reader", AckMode::Attached, unit);
        let (batch, completion) = tracked(key, 1);
        let sender = producer(&relay, batch);

        let kept = relay.kept_readers();
        let hold = relay
            .held_in(
                (unit != Unit::SINGLE).then_some(unit),
                RelayHold::EntriesAndArrivals,
            )
            .await;
        let read_before = match failed {
            FailedSwap::StoppedTheReader | FailedSwap::WithdrewTheReader => {
                complete_waiting(&mut previous).len()
            }
            FailedSwap::LeftABatchUnread => 0,
        };
        drop(previous);
        if let FailedSwap::WithdrewTheReader = failed {
            relay
                .services
                .fanout
                .withdraw_unit_reader(&test_reader("reader"), unit);
        }
        let mut restored = relay.unit_reader("reader", AckMode::Attached, unit);
        drop(kept);
        drop(hold);

        assert!(
            sender.await.assured(JOINS),
            "the hold refuses nothing it holds back"
        );
        let read_later = complete_waiting(&mut restored).len();
        assert_eq!(
            read_before.checked_add(read_later),
            Some(1),
            "the batch is read once, before the swap or after it"
        );
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    });
}

/// Three producers want the relay's one place, and nobody reads before the swap that holds the
/// relay is over. The swap still gets its gates: a producer waits for its turn outside of them. All
/// three batches then reach the reader once and are done.
#[test]
fn shuttle_a_swap_fence_never_waits_for_a_producer_that_waits_for_its_turn() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            // A relay declared without CAPACITY holds one batch.
            let relay = Arc::new(RelayUnderTest::with_places(
                nervix_models::default_relay_buffer(),
            ));
            let mut reader = relay.reader("reader", AckMode::Attached);
            let mut completions = Vec::new();
            let mut producers = Vec::new();
            for value in 1..=3 {
                let (batch, completion) = tracked(None, value);
                completions.push(completion);
                producers.push(producer(&relay, batch));
            }

            drop(relay.held(RelayHold::EntriesAndArrivals).await);

            let mut taken = complete_next(&mut reader, 3).await;
            taken.sort_unstable();
            assert_eq!(taken, [1, 2, 3]);
            for producer in producers {
                assert!(producer.await.assured(JOINS), "the swap refuses no batch");
            }
            for completion in completions {
                assert_eq!(completion.wait().await, AckOutcome::Ack);
            }
            assert_eq!(relay.places(), idle(nervix_models::default_relay_buffer()));
        });
    });
}

/// A phase of an alteration closes a relay and waits for it to empty. It counts exactly what entered
/// before it, which the reader takes while the gates stay closed. Nothing enters meanwhile, and
/// whoever came too late is let in afterwards.
#[test]
fn shuttle_an_owner_delivery_counts_from_its_admission_and_waits_at_a_hold_as_its_senders_do() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut reader = relay.reader("reader", AckMode::Attached);
            let (first, first_completion) = tracked(None, 1);
            let (second, second_completion) = tracked(None, 2);
            let senders = [producer(&relay, first), producer(&relay, second)];

            let hold = relay.held(RelayHold::Entries).await;
            let fanout = &relay.services.fanout;
            let counted = fanout.outstanding_work_len();
            let mut taken = complete_waiting(&mut reader);
            assert_eq!(counted, taken.len());
            yield_now().await;
            assert_eq!(
                fanout.outstanding_work_len(),
                0,
                "nothing enters the relay while the hold waits for it to empty"
            );
            drop(hold);

            let left = 2_usize
                .checked_sub(taken.len())
                .assured("two producers send one batch each");
            taken.extend(complete_next(&mut reader, left).await);
            taken.sort_unstable();
            assert_eq!(taken, [1, 2]);
            for sender in senders {
                assert!(sender.await.assured(JOINS), "the hold refuses no batch");
            }
            assert_eq!(first_completion.wait().await, AckOutcome::Ack);
            assert_eq!(second_completion.wait().await, AckOutcome::Ack);
        });
    });
}

/// A hold that empties the relay keeps the relay's own producers out for the whole check, while the
/// batches its owner on another node counts go on to their reader here. A swap that replaces the
/// reader keeps those out too, for exactly as long as it holds the gates, and wakes them after it.
#[test]
fn shuttle_routed_batches_pass_a_hold_that_empties_the_relay_and_wait_for_a_swap() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut reader = relay.reader("reader", AckMode::Detached);
            let emptying = relay.held(RelayHold::Entries).await;
            let mut routing = Vec::new();
            for values in [[11, 12], [21, 22]] {
                let relay = relay.clone();
                routing.push(spawn(async move {
                    for value in values {
                        nervix_primitives::task::consume_budget().await;
                        let batch = valued_batch(None, value, AckSet::empty());
                        let named = [routed_to("reader", AckMode::Detached)];
                        assert_eq!(relay.route(&batch, &named).await, Ok(Reached::All));
                    }
                }));
            }
            let swap = spawn({
                let relay = relay.clone();
                async move {
                    let hold = relay.held(RelayHold::EntriesAndArrivals).await;
                    let admitted = relay.services.fanout.transit().admissions();
                    yield_now().await;
                    assert_eq!(
                        relay.services.fanout.transit().admissions(),
                        admitted,
                        "nothing reaches a reader the swap is replacing"
                    );
                    drop(hold);
                }
            });

            let taken = complete_next(&mut reader, 4).await;
            assert_eq!(sent_between(&taken, 11, 12), [11, 12]);
            assert_eq!(sent_between(&taken, 21, 22), [21, 22]);
            for routed in routing {
                routed.await.assured(JOINS);
            }
            swap.await.assured(JOINS);
            assert!(relay.services.dispatch_is_fenced(Unit::SINGLE));
            drop(emptying);
        });
    });
}

/// Three senders stand in line for the one place when a swap closes the gates at some point and the
/// second sender gives up at another. The batches enter in the order their senders came: neither the
/// hold nor the one that gave up costs anybody the place in line, and no place stays taken.
#[test]
fn shuttle_senders_keep_their_turns_through_a_hold_and_past_one_that_gives_up() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut reader = relay.reader("reader", AckMode::Detached);
            relay
                .send(&valued_batch(None, 0, AckSet::empty()))
                .await
                .assured("the relay has a free place");
            let mut in_line = Vec::new();
            for value in [1, 2, 3] {
                let sender = relay.clone();
                let mut sending = Box::pin(async move {
                    sender
                        .send(&valued_batch(None, value, AckSet::empty()))
                        .await
                        .is_ok()
                });
                while relay.places().waiting == in_line.len() {
                    nervix_primitives::task::consume_budget().await;
                    assert!(futures_util::poll!(sending.as_mut()).is_pending());
                }
                in_line.push(spawn(sending));
            }
            let third = in_line.pop().assured("three senders stand in line");
            let second = in_line.pop().assured("three senders stand in line");
            let first = in_line.pop().assured("three senders stand in line");

            let swap = spawn({
                let relay = relay.clone();
                async move { drop(relay.held(RelayHold::EntriesAndArrivals).await) }
            });
            let giving_up = spawn(async move {
                second.abort();
                second.await.is_ok()
            });

            let taken = complete_through(&mut reader, 3).await;
            swap.await.assured(JOINS);
            let sent_before_giving_up = giving_up.await.assured(JOINS);
            assert!(
                taken == [0, 1, 2, 3] || (taken == [0, 1, 3] && !sent_before_giving_up),
                "the batches entered in another order than their senders came: {taken:?}"
            );
            assert!(first.await.assured(JOINS));
            assert!(third.await.assured(JOINS));
            assert_eq!(relay.places(), idle(NonZeroUsize::MIN));
        });
    });
}

/// The relay's owner changes while a batch waits for its turn or for the gates. The batch is inside
/// before the change holds the gates, or it never enters here and its sender learns of the change, so
/// it goes to the new owner. It takes no place with it either way.
#[test]
fn shuttle_a_batch_is_inside_before_its_relay_changes_the_owner_or_never_enters_here() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut reader = relay.reader("reader", AckMode::Detached);
            relay
                .send(&valued_batch(None, 0, AckSet::empty()))
                .await
                .assured("the relay has a free place");
            let entering = spawn({
                let relay = relay.clone();
                let route = relay
                    .services
                    .unit(Unit::SINGLE)
                    .assured("an unparametrized relay is one unit")
                    .owner_route();
                async move {
                    let part = relay
                        .services
                        .bind_part(&None, None)
                        .assured("an unparametrized relay has one part for every batch");
                    let entered = Entrance {
                        runtime: &relay.runtime,
                        domain: &relay.domain,
                        relay: &relay.relay,
                        part: part.part(),
                        batch: &valued_batch(None, 1, AckSet::empty()),
                        entering: Entering::Relay { route: &route },
                        sender: Sender::Producer(None),
                    }
                    .pass(&relay.services)
                    .await?;
                    Ok::<_, NotEntered>(entered.reached)
                }
            });
            let changing = spawn({
                let relay = relay.clone();
                async move {
                    let hold = relay.held(RelayHold::EntriesAndArrivals).await;
                    let admitted = relay.services.fanout.transit().admissions();
                    relay.services.replace_owner_routes(
                        &RelayOwnerRoutes::single(named("node-2")),
                        RouteChange::Planned,
                    );
                    drop(hold);
                    admitted
                }
            });

            let mut taken = complete_next(&mut reader, 1).await;
            let entered = entering.await.assured(JOINS);
            let admitted_before = changing.await.assured(JOINS);
            taken.extend(complete_waiting(&mut reader));
            match entered {
                Ok(reached) => {
                    assert_eq!(reached, Reached::All);
                    assert_eq!(taken, [0, 1]);
                    assert_eq!(admitted_before, 2);
                }
                Err(refused) => {
                    assert_eq!(refused, NotEntered::RouteChanged);
                    assert_eq!(taken, [0]);
                    assert_eq!(admitted_before, 1);
                }
            }
            assert_eq!(relay.places(), idle(NonZeroUsize::MIN));
        });
    });
}

/// A relay gets a smaller capacity while it is full and two producers wait. What it holds is read
/// first and in its order, each producer's batches follow in theirs, and no producer is forgotten.
#[test]
fn shuttle_a_smaller_capacity_keeps_what_the_relay_holds_and_still_wakes_its_senders() {
    const HELD: [i64; 3] = [1, 2, 3];
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(nonzero!(3usize)));
            let mut reader = relay.reader("reader", AckMode::Detached);
            for value in HELD {
                relay
                    .send(&valued_batch(None, value, AckSet::empty()))
                    .await
                    .assured("the relay has a place for each of these");
            }
            let first = producer_of(&relay, &[11, 12]);
            let second = producer_of(&relay, &[21, 22]);
            let shrinking = spawn({
                let relay = relay.clone();
                async move { relay.services.fanout.set_capacity(NonZeroUsize::MIN) }
            });

            let mut taken = Vec::new();
            while taken.len() < 7 {
                nervix_primitives::task::consume_budget().await;
                assert!(relay.places().taken <= HELD.len());
                taken.extend(complete_next(&mut reader, 1).await);
            }
            first.await.assured(JOINS);
            second.await.assured(JOINS);
            shrinking.await.assured(JOINS);
            assert_eq!(taken[..HELD.len()], HELD);
            assert_eq!(sent_between(&taken, 11, 12), [11, 12]);
            assert_eq!(sent_between(&taken, 21, 22), [21, 22]);
            assert_eq!(relay.places(), idle(NonZeroUsize::MIN));
        });
    });
}

/// Senders wait for the slowest reader, and only as long as it is there. One reader never reads, and
/// a swap withdraws it at some point, which fails the batch it had and lets the next one in. Another
/// joins at some point and gets, in order, every batch sent after that.
#[test]
fn shuttle_senders_wait_for_the_slowest_reader_and_never_for_one_that_left() {
    const LAST: i64 = 3;
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut readers = Vec::new();
            for name in ["first", "second"] {
                readers.push(relay.reader(name, AckMode::Attached));
            }
            let lagging = relay.reader("lagging", AckMode::Attached);
            let (failed, failed_completion) = tracked(None, 0);
            relay
                .send(&failed)
                .await
                .assured("the relay has a free place");
            failed.ack_success();

            let sender = producer_of(&relay, &[1, 2]);
            let leaving = spawn({
                let relay = relay.clone();
                async move {
                    let swap = relay.held(RelayHold::EntriesAndArrivals).await;
                    relay
                        .services
                        .fanout
                        .withdraw_reader(&test_reader("lagging"));
                    drop(lagging);
                    drop(swap);
                }
            });
            let mut reading = Vec::new();
            for mut reader in readers {
                reading.push(spawn(
                    async move { complete_through(&mut reader, LAST).await },
                ));
            }
            let (joined, has_joined) = oneshot::channel();
            let late = spawn({
                let relay = relay.clone();
                async move {
                    let mut reader = relay.reader("late", AckMode::Attached);
                    joined
                        .send(())
                        .assured("the last batch waits for this reader");
                    complete_through(&mut reader, LAST).await
                }
            });

            sender.await.assured(JOINS);
            leaving.await.assured(JOINS);
            has_joined.await.assured("the late reader joins");
            let (last, last_completion) = tracked(None, LAST);
            assert!(producer(&relay, last).await.assured(JOINS));
            for reader in reading {
                assert_eq!(reader.await.assured(JOINS), [0, 1, 2, LAST]);
            }
            let late = late.await.assured(JOINS);
            assert!(
                [1, 2, LAST].ends_with(&late),
                "the late reader got other batches than those sent after it joined: {late:?}"
            );
            assert_ne!(
                failed_completion.wait().await,
                AckOutcome::Ack,
                "a reader left without the batch it was given"
            );
            assert_eq!(last_completion.wait().await, AckOutcome::Ack);
            assert_eq!(relay.places(), idle(NonZeroUsize::MIN));
        });
    });
}

/// Both readers of a full relay leave without reading while a producer waits, and another reader
/// joins. The waiting batch enters once both are gone, and reaches the new reader once or nobody.
/// Each source hears one answer.
#[test]
fn shuttle_a_sender_gets_its_turn_once_every_reader_of_a_full_relay_left() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut readers = Vec::new();
            for name in ["first", "second"] {
                readers.push((name, relay.reader(name, AckMode::Attached)));
            }
            let (failed, failed_completion) = tracked(None, 0);
            relay
                .send(&failed)
                .await
                .assured("the relay has a free place");
            failed.ack_success();
            let (batch, completion) = tracked(None, 1);
            let sender = producer(&relay, batch);
            let mut leaving = Vec::new();
            for (name, reader) in readers {
                let relay = relay.clone();
                leaving.push(spawn(async move {
                    relay.services.fanout.withdraw_reader(&test_reader(name));
                    drop(reader);
                }));
            }
            let joining = spawn({
                let relay = relay.clone();
                async move { relay.reader("late", AckMode::Attached) }
            });

            assert!(sender.await.assured(JOINS));
            for left in leaving {
                left.await.assured(JOINS);
            }
            let mut late = joining.await.assured(JOINS);
            let taken = complete_waiting(&mut late);
            assert!(taken.is_empty() || taken == [1]);
            assert_ne!(failed_completion.wait().await, AckOutcome::Ack);
            assert_eq!(completion.wait().await, AckOutcome::Ack);
            assert_eq!(relay.places(), idle(NonZeroUsize::MIN));
        });
    });
}

/// A reader's task ends with a batch unread, and nobody reads after it. Of two producers that send
/// meanwhile, one may find room and the other waits for it. Each source hears that its batch was not
/// processed, whether or not the relay had taken it, and no producer waits for a reader that will
/// not come.
#[test]
fn shuttle_a_reader_that_ends_holds_back_no_sender_and_its_batches_are_refused() {
    const PLACES: NonZeroUsize = nonzero!(2usize);
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(PLACES));
            let ending = relay.reader("ending", AckMode::Attached);
            let (left, left_completion) = tracked(None, 1);
            relay
                .send(&left)
                .await
                .assured("the relay has a free place");
            left.ack_success();
            let mut sources = vec![left_completion];
            let mut senders = Vec::new();
            for value in [2, 3] {
                let (batch, completion) = tracked(None, value);
                senders.push(producer(&relay, batch));
                sources.push(completion);
            }
            let end = spawn(async move { drop(ending) });

            for sender in senders {
                sender.await.assured(JOINS);
            }
            end.await.assured(JOINS);
            for source in sources {
                assert!(matches!(source.wait().await, AckOutcome::NoAck(_)));
            }
            assert_eq!(relay.places(), idle(PLACES));
        });
    });
}

/// A reader's task ends with a batch unread just as the one that replaces it registers, and nothing
/// else holds the registration in between. The new task reads that batch, or its source hears that
/// it was not processed. Later batches reach the new task either way.
#[test]
fn shuttle_a_reader_that_registers_as_the_one_before_it_ends_reads_on_or_starts_afresh() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let ending = relay.reader("reader", AckMode::Attached);
            let (left, left_completion) = tracked(None, 1);
            relay
                .send(&left)
                .await
                .assured("the relay has a free place");
            left.ack_success();
            let end = spawn(async move { drop(ending) });
            let joining = spawn({
                let relay = relay.clone();
                async move { relay.reader("reader", AckMode::Attached) }
            });
            end.await.assured(JOINS);
            let mut successor = joining.await.assured(JOINS);

            let (next, next_completion) = tracked(None, 2);
            let sender = producer(&relay, next);
            let read = complete_through(&mut successor, 2).await;
            assert!(sender.await.assured(JOINS));
            let reads_on = left_completion.wait().await == AckOutcome::Ack;
            let expected: &[i64] = if reads_on { &[1, 2] } else { &[2] };
            assert_eq!(read, expected);
            assert_eq!(next_completion.wait().await, AckOutcome::Ack);
            assert_eq!(relay.places(), idle(NonZeroUsize::MIN));
        });
    });
}

/// Lets a producer send a batch of `key` while a relay takes nothing more from some point on, as at
/// its domain's teardown. The relay's reader looks once after that point, as a task does that ends.
fn stop_taking_beside_a_sender(relay: fn() -> RelayUnderTest, key: fn() -> Option<BranchKey>) {
    check_interleavings(move || {
        shuttle::future::block_on(async {
            let relay = Arc::new(relay());
            let mut reader = relay.reader("reader", AckMode::Attached);
            let (batch, completion) = tracked(key(), 1);
            let sender = producer(&relay, batch);
            relay.services.stop_taking();
            let read = complete_waiting(&mut reader);

            let taken = sender.await.assured(JOINS);
            let expected: &[i64] = if taken { &[1] } else { &[] };
            assert_eq!(read, expected);
            assert_eq!(completion.wait().await == AckOutcome::Ack, taken);
        });
    });
}

/// Once a relay takes nothing more, its readers have every batch it took, so a reader that looks
/// once more and ends misses none. That holds for a branch that nothing used before as well.
#[test]
fn shuttle_a_relay_that_stops_taking_leaves_every_batch_it_took_to_its_readers() {
    stop_taking_beside_a_sender(|| RelayUnderTest::with_places(NonZeroUsize::MIN), || None);
    stop_taking_beside_a_sender(
        || RelayUnderTest::of_tenants(nonzero!(1u16), &["acme"]),
        || string_branch_key("tenant", "acme"),
    );
}

/// A drop destroys one of two readers while a producer waits for the place that reader holds. Its
/// batches are done with it, each once: those it had are given back to the drop, and the next one
/// is given back as well or never reached it. The reader that stays gets every batch.
#[test]
fn shuttle_a_dropped_reader_racing_a_send_releases_each_share_once() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(NonZeroUsize::MIN));
            let mut staying = relay.reader("staying", AckMode::Attached);
            let mut departing = relay.reader("departing", AckMode::Attached);
            let (first, first_completion) = tracked(None, 1);
            relay
                .send(&first)
                .await
                .assured("the relay has a free place");
            first.ack_success();
            assert_eq!(complete_waiting(&mut staying), [1]);

            let (second, second_completion) = tracked(None, 2);
            let sender = producer(&relay, second);
            let dropping = spawn({
                let relay = relay.clone();
                async move {
                    let mut given_back = Vec::new();
                    for batch in departing.depart_releasing() {
                        given_back.push(value_of(&batch));
                        batch.ack_success();
                    }
                    relay
                        .services
                        .fanout
                        .withdraw_dropped_reader(&test_reader("departing"));
                    given_back
                }
            });

            assert!(sender.await.assured(JOINS));
            let given_back = dropping.await.assured(JOINS);
            assert!(given_back == [1] || given_back == [1, 2]);
            assert_eq!(complete_waiting(&mut staying), [2]);
            assert_eq!(first_completion.wait().await, AckOutcome::Ack);
            assert_eq!(second_completion.wait().await, AckOutcome::Ack);
            assert_eq!(relay.places(), idle(NonZeroUsize::MIN));
        });
    });
}

/// A DROP reads what its relay holds while the relay cuts a batch in two and lets go of the rows
/// that went first. Whichever holds the DROP finds, together they name every message of the batch
/// once: all of them, or the later rows alone once the first ones are gone. A half cut after the
/// DROP is held no more.
#[test]
fn shuttle_a_drop_racing_a_cut_batch_counts_each_message_once() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let held = Arc::new(RelayHeldMessages::new(
                &super::relay_boundary::test_held_memory(),
            ));
            let rows = (0..3).map(|_| quiesce_test_batch()).collect();
            let mut batch = RelayRecordBatch::concat(rows).expect("the rows share a schema");
            let hold = RelayHeldMessages::admit_local(&held, 3, 0).expect("the relay is active");
            let all = hold.first().span(3).expect("the test span fits");
            let rest = hold
                .first()
                .offset(1)
                .and_then(|second| second.span(2))
                .expect("the test span fits");
            batch.relay_hold = Some(hold);
            let cutting = spawn(async move {
                let crate::runtime::relay_batch::CutRelayBatch { first, rest } = batch.cut_after(1);
                drop(first);
                rest
            });
            let discarded = held.discard();
            assert!(
                discarded == [all] || discarded == [rest],
                "the drop finds each message once: {discarded:?}"
            );
            let rest = cutting.await.expect("the cutting task joins");
            assert_eq!(rest.message_count(), 2);
            assert!(held.discard().is_empty(), "nothing is held after the drop");
        });
    });
}

/// While a consumer of a relay is unplaced and then placed back onto this node under a swap gate
/// hold, a concurrent sender never deadlocks the gate hold, never drops or falsely acknowledges
/// its batch, and delivers it to exactly one of the two consumers.
#[test]
fn shuttle_unplaced_and_replaced_consumer_races_owner_fanout() {
    // Waiting on an unplaced consumer renews acknowledgements on a periodic timer, which yields
    // without blocking under Shuttle, so explore with random and PCT schedules rather than DFS.
    check_spinning_interleavings(|| {
        shuttle::future::block_on(async {
            let relay = Arc::new(RelayUnderTest::with_places(nonzero!(2usize)));
            let mut old_consumer = relay.reader("sink", AckMode::Attached);
            let (batch, completion) = tracked(None, 1);

            let sender = producer(&relay, batch);
            let swapping = relay.clone();
            let swap = spawn(async move {
                // First schedule update retires the local consumer and leaves it unplaced.
                let mut unplace_lease = RelayDispatchGateLease::engage(
                    swapping.services.fanout.dispatch_gate(),
                    Instant::now() + Duration::from_secs(86_400),
                    "consumer becomes unplaced",
                );
                assert!(unplace_lease.wait_quiescent().await);
                let old_received = match old_consumer.try_recv() {
                    RelayTryRecv::Batch(batch) => Some(batch),
                    RelayTryRecv::Empty | RelayTryRecv::Closed => None,
                };
                drop(old_consumer);
                swapping
                    .services
                    .fanout
                    .withdraw_reader(&test_reader("sink"));
                let mut unplaced = RemoteRuntimeConsumers::default();
                unplaced.add(
                    None,
                    &test_reader("sink"),
                    AckMode::Attached,
                    ReadUnits::Every,
                );
                swapping
                    .services
                    .replace_remote_runtime_consumers(
                        &domain("default"),
                        &named("orders"),
                        &unplaced,
                        RouteChange::Planned,
                    )
                    .await;
                drop(unplace_lease);

                // Second schedule update places the consumer onto this node again.
                let mut place_lease = RelayDispatchGateLease::engage(
                    swapping.services.fanout.dispatch_gate(),
                    Instant::now() + Duration::from_secs(86_400),
                    "consumer placed onto this node",
                );
                assert!(place_lease.wait_quiescent().await);
                let new_consumer = swapping.reader("sink", AckMode::Attached);
                swapping
                    .services
                    .replace_remote_runtime_consumers(
                        &domain("default"),
                        &named("orders"),
                        &RemoteRuntimeConsumers::default(),
                        RouteChange::Planned,
                    )
                    .await;
                drop(place_lease);
                (old_received, new_consumer)
            });

            let (old_received, mut new_consumer) = swap
                .await
                .assured("schedule updates complete without deadlock");
            assert!(sender.await.assured(JOINS));

            let new_received = match new_consumer.try_recv() {
                RelayTryRecv::Batch(batch) => Some(batch),
                RelayTryRecv::Empty | RelayTryRecv::Closed => None,
            };
            let delivered_count =
                usize::from(old_received.is_some()) + usize::from(new_received.is_some());
            assert_eq!(
                delivered_count, 1,
                "the batch must be delivered to exactly one consumer and never dropped or falsely \
                 acknowledged while unplaced"
            );
            let mut completion = std::pin::pin!(completion.wait());
            assert!(
                futures_util::poll!(&mut completion).is_pending(),
                "the batch must not be acknowledged before a consumer completes it"
            );
            if let Some(delivered) = old_received {
                delivered.ack_success();
            }
            if let Some(delivered) = new_received {
                delivered.ack_success();
            }
            assert_eq!(completion.await, AckOutcome::Ack);
        });
    });
}
