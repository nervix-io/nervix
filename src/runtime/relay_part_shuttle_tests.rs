//! Races over a branch's part of a relay and over the routes its batches follow.
//!
//! Layer: test harness.
//!
//! - **Owns.** Races of senders, deliveries and a branch's runs with the change or the end of the route
//!   they follow, of one lifetime of a branch with the next, of a part's uses with its end, and of
//!   what a part takes with the relay's stop.
//! - **Depends on.** The production relay part, unit and routes, and the primitive and model
//!   boundaries.
//! - **Must not know.** Sockets, gates, graph scheduling or who decides that a branch exists.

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

use futures_util::FutureExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{sync::atomic::AtomicBool, thread};

use super::{
    tests::{Stored, part_of, read_on, store, store_from, undivided_unit},
    *,
};
use crate::runtime_ack::{AckCompletion, AckOutcome};

const JOINS: &str = "Shuttle fails an execution when a model thread panics";

/// Whether a delivery on `way` need not wait for the node it leads to any more.
fn is_withdrawn(way: &RelayOutboundSlot) -> bool {
    way.route_withdrawn().now_or_never().is_some()
}

/// What the nodes that read a branch took, in the order they took it.
#[derive(Clone, Default)]
struct Taken(Arc<blocking::Mutex<Vec<TakenBatch>>>);

#[derive(Debug, Clone, PartialEq, Eq)]
struct TakenBatch {
    node: ClusterNodeName,
    value: i64,
}

impl Taken {
    /// Starts the runs `part` asked for, each as a task of its own.
    fn start(&self, part: &RelayPart, targets: Vec<ForwardTarget>) -> Vec<JoinHandle<()>> {
        let mut runs = Vec::new();
        for target in targets {
            let part = part
                .begin_use()
                .assured("a batch that waits for a run keeps its part");
            runs.push(nervix_primitives::task::spawn(
                self.clone().run(part, target),
            ));
        }
        runs
    }

    /// Delivers what `part` has for `target`, as a node's forwarding task does. The other node takes
    /// a batch unless the way there ended before.
    async fn run(self, part: PartUse, target: ForwardTarget) {
        let part = part.part();
        loop {
            nervix_primitives::task::consume_budget().await;
            let forward = match part.next_forward(&target) {
                NextForward::Deliver(forward) => forward,
                NextForward::After(looks_again) => {
                    looks_again.cancelled().await;
                    continue;
                }
                NextForward::Nothing => return,
            };
            nervix_primitives::task::yield_now().await;
            if forward.slot.cancellation().is_cancelled() {
                part.return_forward(&target, forward.batch);
            } else {
                let batch = forward.batch.stored.batch();
                self.0.lock().push(TakenBatch {
                    node: target.node.clone(),
                    value: value_of(batch),
                });
                if forward.batch.recipients.mode() == AckMode::Attached {
                    batch.ack_success();
                }
            }
            // Whoever withdrew the way waits for the end of this delivery, which is the end of
            // `forward`.
        }
    }

    fn batches(&self) -> Vec<TakenBatch> {
        self.0.lock().clone()
    }

    fn values(&self) -> Vec<i64> {
        self.0.lock().iter().map(|taken| taken.value).collect()
    }
}

/// A sender that read the owner's route just before another one replaced it gets a way that ends with
/// that route. It never displaces the one way that every other sender of the branch shares.
#[test]
fn shuttle_a_late_sender_never_displaces_the_way_the_others_share() {
    check_interleavings(|| {
        let unit = undivided_unit(1);
        unit.replace_owner(Some(named("node-2")), None, RouteChange::Planned);
        let part = part_of(&unit, "acme", 1, None);
        let senders = [(); 2].map(|()| {
            let part = part.clone();
            thread::spawn(move || part.ingress(&part.unit().owner_route()))
        });
        let moving = unit.clone();
        let mover = thread::spawn(move || {
            moving.replace_owner(Some(named("node-3")), None, RouteChange::Planned);
        });
        let ways = senders.map(|sender| sender.join().assured(JOINS));
        mover.join().assured(JOINS);

        let shared = part.ingress(&unit.owner_route());
        assert!(!shared.cancellation().is_cancelled());
        for way in ways {
            assert_eq!(
                way.cancellation().is_cancelled(),
                !StdArc::ptr_eq(&way, &shared)
            );
        }
    });
}

/// The owner of one partition of a relay moves, by force or as planned, and ends the ways of that
/// partition's branches alone. A sender that binds meanwhile gets the way to the next owner or one
/// that ended.
#[test]
fn shuttle_an_owners_move_ends_the_ways_of_its_own_partition_alone() {
    for change in [RouteChange::Planned, RouteChange::Forced] {
        check_interleavings(move || {
            let relay = undivided_unit(1).relay().clone();
            let units = [0, 1]
                .map(|partition| RelayUnit::new(relay.clone(), Unit::partition(partition), None));
            for unit in &units {
                unit.replace_owner(Some(named("node-2")), None, RouteChange::Planned);
            }
            let [moving, staying] = &units;
            let parts = [
                part_of(moving, "acme", 1, None),
                part_of(staying, "globex", 1, None),
            ];
            let [former, stays] = parts
                .each_ref()
                .map(|part| part.ingress(&part.unit().owner_route()));
            let senders = parts.each_ref().map(|part| {
                let part = part.clone();
                thread::spawn(move || part.ingress(&part.unit().owner_route()))
            });
            let mover = {
                let moving = moving.clone();
                thread::spawn(move || moving.replace_owner(Some(named("node-3")), None, change))
            };
            let [racing, racing_elsewhere] = senders.map(|sender| sender.join().assured(JOINS));
            mover.join().assured(JOINS);

            assert!(!stays.cancellation().is_cancelled());
            assert!(StdArc::ptr_eq(&stays, &racing_elsewhere));
            let forced = change == RouteChange::Forced;
            assert!(former.cancellation().is_cancelled());
            assert_eq!(is_withdrawn(&former), forced);
            let next = parts[0].ingress(&moving.owner_route());
            assert!(!next.cancellation().is_cancelled());
            assert!(!is_withdrawn(&next));
            if !StdArc::ptr_eq(&racing, &next) {
                assert!(racing.cancellation().is_cancelled());
                assert_eq!(is_withdrawn(&racing), forced);
            }
        });
    }
}

/// Whoever withdraws the way to a node waits for each delivery that began along it, and none begins
/// afterwards.
#[test]
fn shuttle_a_withdrawn_way_is_settled_after_its_last_delivery() {
    check_interleavings(|| {
        let unit = undivided_unit(1);
        read_on(&unit, "node-2", AckMode::Attached);
        let way = unit
            .remote_readers()
            .routes()
            .next()
            .assured("the reader runs on another node")
            .clone();
        let settled = Arc::new(AtomicBool::new(false));
        let deliveries = [(); 2].map(|()| {
            let way = way.clone();
            let settled = settled.clone();
            thread::spawn(move || {
                let Some(delivery) = way.begin_delivery() else {
                    return;
                };
                thread::yield_now();
                assert!(!settled.load(Ordering::Acquire));
                drop(delivery);
            })
        });

        way.withdraw(RouteChange::Planned);
        shuttle::future::block_on(way.settled());
        settled.store(true, Ordering::Release);

        for delivery in deliveries {
            delivery.join().assured(JOINS);
        }
        assert!(way.begin_delivery().is_none());
    });
}

/// A reader moves while the batches for it are on their way. Whichever of them its former node still
/// took, the rest follows it in order, and the next one is not lost between the two runs.
#[test]
fn shuttle_a_moved_reader_gets_every_batch_once_and_in_order() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let unit = undivided_unit(3);
            read_on(&unit, "node-2", AckMode::Attached);
            let part = part_of(&unit, "acme", 1, None);
            let taken = Taken::default();
            let mut runs = Vec::new();
            let mut sources = Vec::new();
            for value in [1, 2] {
                let Stored {
                    source,
                    runs: targets,
                } = store(&part, "acme", value);
                sources.push(source);
                runs.extend(taken.start(&part, targets));
            }

            let lost = read_on(&unit, "node-3", AckMode::Attached);
            for former in &lost {
                former.withdraw(RouteChange::Planned);
            }
            for former in &lost {
                former.settled().await;
            }
            part.reassign_forwards(&unit.remote_readers(), &[]);
            runs.extend(taken.start(&part, part.take_idle_runs().0));
            let Stored {
                source,
                runs: targets,
            } = store(&part, "acme", 3);
            sources.push(source);
            runs.extend(taken.start(&part, targets));
            for run in runs {
                run.await.assured(JOINS);
            }

            assert_eq!(taken.values(), [1, 2, 3]);
            let mut moved = false;
            for batch in taken.batches() {
                moved |= batch.node == named("node-3");
                assert_eq!(batch.node == named("node-3"), moved);
            }
            for source in sources {
                assert_eq!(source.wait().await, AckOutcome::Ack);
            }
            assert_eq!(part.usage().taken, 0);
        });
    });
}

/// A branch ends and its key comes back while the last batch of the ended one is on its way. The next
/// branch's batch goes after it, and its run always learns when.
#[test]
fn shuttle_a_later_branch_follows_the_last_batch_of_the_one_before_it() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let unit = undivided_unit(1);
            read_on(&unit, "node-2", AckMode::Detached);
            let earlier = part_of(&unit, "acme", 1, None);
            let taken = Taken::default();
            let first = store(&earlier, "acme", 1);
            let mut runs = taken.start(&earlier, first.runs);
            let partition = {
                let earlier = earlier.clone();
                nervix_primitives::task::spawn(async move { earlier.follow(BranchStanding::Ended) })
            };
            let later = part_of(&unit, "acme", 2, Some(earlier.clone()));
            let second = store(&later, "acme", 2);
            runs.extend(taken.start(&later, second.runs));
            partition.await.assured(JOINS);
            for run in runs {
                run.await.assured(JOINS);
            }

            assert_eq!(taken.values(), [1, 2]);
            assert!(earlier.begin_use().is_none());
            assert!(later.begin_use().is_some());
        });
    });
}

/// A relay ends while two lifetimes of a branch have a batch for another node. Every source hears
/// what became of its batch, and no run waits for one that will not come.
#[test]
fn shuttle_a_relay_that_ends_answers_every_batch_and_ends_every_run() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let unit = undivided_unit(1);
            read_on(&unit, "node-2", AckMode::Attached);
            let earlier = part_of(&unit, "acme", 1, None);
            let taken = Taken::default();
            let first = store(&earlier, "acme", 1);
            let mut runs = taken.start(&earlier, first.runs);
            earlier.follow(BranchStanding::Ended);
            let later = part_of(&unit, "acme", 2, Some(earlier.clone()));
            let second = store(&later, "acme", 2);
            runs.extend(taken.start(&later, second.runs));

            for part in [&later, &earlier] {
                part.end(RelayEnd::Stopped);
            }
            for run in runs {
                run.await.assured(JOINS);
            }

            let taken = taken.values();
            for (value, source) in [(1, first.source), (2, second.source)] {
                let outcome = source.wait().await;
                assert_eq!(outcome == AckOutcome::Ack, taken.contains(&value));
            }
        });
    });
}

/// A relay takes nothing more from some point on while a sender stores two batches for another node
/// and their run delivers. The run delivers exactly the batches the part took, in their order, and
/// each of their sources hears so.
#[test]
fn shuttle_a_part_that_stops_taking_still_delivers_every_batch_it_took() {
    struct Accepted {
        value: i64,
        source: AckCompletion,
        runs: Vec<JoinHandle<()>>,
    }

    check_interleavings(|| {
        shuttle::future::block_on(async {
            let unit = undivided_unit(2);
            read_on(&unit, "node-2", AckMode::Attached);
            let part = part_of(&unit, "acme", 1, None);
            let taken = Taken::default();
            let sender = nervix_primitives::task::spawn({
                let part = part.clone();
                let taken = taken.clone();
                async move {
                    let mut accepted = Vec::new();
                    for value in [1, 2] {
                        nervix_primitives::task::consume_budget().await;
                        let TryTake::Reserved(turn) = part.try_take_turn() else {
                            break;
                        };
                        let Ok(stored) = store_from(turn, &part, "acme", value, &[]) else {
                            break;
                        };
                        accepted.push(Accepted {
                            value,
                            source: stored.source,
                            runs: taken.start(&part, stored.runs),
                        });
                    }
                    accepted
                }
            });
            part.stop_taking();

            let mut expected = Vec::new();
            for accepted in sender.await.assured(JOINS) {
                for run in accepted.runs {
                    run.await.assured(JOINS);
                }
                assert_eq!(accepted.source.wait().await, AckOutcome::Ack);
                expected.push(accepted.value);
            }
            assert_eq!(taken.values(), expected);
            assert_eq!(part.usage().taken, 0);
        });
    });
}

/// A part leaves its branch exactly when the branch ended and nothing uses it any more. Whoever still
/// got a use of it keeps it there.
#[test]
fn shuttle_a_part_leaves_an_ended_branch_with_its_last_use() {
    check_interleavings(|| {
        let unit = undivided_unit(1);
        let part = part_of(&unit, "acme", 1, None);
        let used = part.begin_use().assured("the branch goes on");
        let sender = thread::spawn(move || drop(used));
        let partition = {
            let part = part.clone();
            thread::spawn(move || part.follow(BranchStanding::Ended))
        };
        let late = {
            let part = part.clone();
            thread::spawn(move || {
                let Some(used) = part.begin_use() else {
                    return;
                };
                assert!(part.begin_use().is_some());
                drop(used);
            })
        };
        for ended in [sender, partition, late] {
            ended.join().assured(JOINS);
        }
        assert!(part.begin_use().is_none());
    });
}

/// A session reads a batch while the batch's branch ends. It gets the batch once, by one way or the
/// other, and the batch gives up its place.
#[test]
fn shuttle_a_session_gets_what_an_ending_branch_left_once() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let unit = undivided_unit(1);
            let mut session = unit.relay().subscriptions().attach_undeclared();
            let part = part_of(&unit, "acme", 1, None);
            store(&part, "acme", 1);
            let partition = {
                let part = part.clone();
                nervix_primitives::task::spawn(async move { part.follow(BranchStanding::Ended) })
            };

            let batch = match session.next().await {
                Some(SubscribedBatch::Due(batch) | SubscribedBatch::Offered(batch)) => batch,
                None => panic!("the session is still attached"),
            };
            assert_eq!(value_of(&batch), 1);
            partition.await.assured(JOINS);

            assert!(session.next().now_or_never().is_none());
            assert_eq!(part.usage().taken, 0);
            assert!(part.begin_use().is_none());
        });
    });
}
