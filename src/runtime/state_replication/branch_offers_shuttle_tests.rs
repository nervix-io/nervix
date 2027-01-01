//! The wait of an owner for its first replica, the task that offers an entity's changes and the
//! per-replica changed-branch offers, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the assignment giving an owner its first replica is never
//!   missed, that an owner's offers end up naming the list a save beside its loop stored however
//!   that races the changes of its branches, and that per-replica changed-branch offers coalesce
//!   onto one worker per replica, deliver the newest catalog cursor across send completion, replica
//!   return and schedule changes, and leave no waiting task behind once unassigned or ended.
//! - **Depends on.** The production wait, the production loop over a production branch lifecycle,
//!   the production `BranchOfferLedger` and the Shuttle runner of the model harness.
//! - **Must not know.** How a save stores a list, what a replica does with an offer, or how an
//!   assignment is committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{CheckpointLineage, CheckpointRevision, ClusterNodeName, SchemaFingerprint};
use nervix_primitives::{
    sync::{
        Arc, CancellationToken, StdArc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        blocking::Mutex,
        oneshot, watch,
    },
    task::TaskTracker,
};

use super::{
    BranchOfferHooks, BranchOfferLedger, ChangeOfferHooks, offer_changes_until_ended,
    report_first_replica,
};
use crate::runtime::{
    CheckpointLineageHandle, RuntimeState,
    branch_lifecycle_state::{
        BranchLifecycleCheckpoint, ChangedBranches, LifecycleReach, ReplicatedBranchLifecycle,
    },
    remote_dispatch::RemoteDispatchError,
    test_fixtures::{branch_lifecycle_snapshot, string_branch_key},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The owner history the entity of these checks runs in.
const HISTORY: CheckpointLineage = CheckpointLineage::new(0);

/// The list of branches on offer before the one [`LATER_LIST`] numbers is stored.
const EARLIER_LIST: u64 = 5;

/// The list of branches a save beside the unit's loop stores.
const LATER_LIST: u64 = 6;

/// Between two offers the modelled clock lets every other task run, however short this is.
const BETWEEN_OFFERS: Duration = Duration::from_nanos(1);

fn replica() -> ClusterNodeName {
    ClusterNodeName::parse("node-2").assured("a literal node name is valid")
}

/// A node stores an assignment that gives an owner its first replica, then announces it, while the
/// task that waits for that replica starts. Whichever comes first, the task reports the replica: a
/// task that read the assignment before it registered for the announcement could miss it and wait
/// for ever, which Shuttle reports as a deadlock.
fn an_assignment_racing_the_wait_for_a_first_replica() {
    shuttle::future::block_on(async {
        let replicated = StdArc::new(AtomicBool::new(false));
        let (assignments, announced) = watch::channel(0_u64);
        let (report, reported) = oneshot::channel();
        let waiting = nervix_primitives::task::spawn(report_first_replica(announced, report, {
            let replicated = replicated.clone();
            move || replicated.load(Ordering::SeqCst)
        }));
        replicated.store(true, Ordering::SeqCst);
        assignments.send_replace(1);
        reported
            .await
            .expect("the wait reports the first replica before it ends");
        waiting.await.assured(MODEL_TASK_JOINS);
        // The node keeps announcing assignments for as long as its owners run.
        drop(assignments);
    });
}

#[test]
fn shuttle_an_assignment_racing_the_wait_for_a_first_replica_is_never_missed() {
    check_interleavings(an_assignment_racing_the_wait_for_a_first_replica);
}

/// A holder that gives up a key for a settled claim ends the key's branch, and a save beside its loop
/// stores the list without the branch for the replicas. Each signals the task that offers the
/// holder's changes, in any order and whatever that task does then: it may wait for a signal or
/// for its interval, or be making an offer. In the end it has offered that list together with the
/// branch's end, and it never made the same offer twice in a row. The forget waits for the replicas
/// to copy that list. Without the save's signal the task could stop at the list before and wait for
/// ever, which Shuttle reports as a deadlock.
fn a_list_stored_beside_the_end_of_its_branch() {
    shuttle::future::block_on(async {
        let lifecycle = Arc::new(ReplicatedBranchLifecycle::default());
        let branch = string_branch_key("tenant", "acme");
        lifecycle.publish(branch_lifecycle_snapshot(
            EARLIER_LIST,
            std::slice::from_ref(&branch),
        ));
        let state = RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([7; 32]),
        };
        let registration = lifecycle.catalog().register(branch, state, 1);
        let (making, mut made) = watch::channel(Vec::new());
        let offering = nervix_primitives::task::spawn({
            let lifecycle = Arc::clone(&lifecycle);
            async move {
                let read = Mutex::new(None);
                offer_changes_until_ended(
                    lifecycle.catalog(),
                    &lifecycle.offers_ended(),
                    BETWEEN_OFFERS,
                    ChangeOfferHooks {
                        changes: || {
                            let changes = lifecycle.changed_branches();
                            *read.lock() = Some(changes);
                            Some(changes)
                        },
                        offer: || {
                            let changes: Option<ChangedBranches> = *read.lock();
                            let changes = changes.expect("the task reads what it offers");
                            making.send_modify(|made| made.push(changes));
                            true
                        },
                    },
                )
                .await;
            }
        });
        let saving = nervix_primitives::task::spawn({
            let lifecycle = Arc::clone(&lifecycle);
            async move {
                let list = StdArc::new(BranchLifecycleCheckpoint::new(branch_lifecycle_snapshot(
                    LATER_LIST,
                    &[],
                )));
                lifecycle.install_own(
                    &list,
                    &CheckpointLineageHandle::from(HISTORY),
                    LifecycleReach::Replicas,
                );
                // The store writes the list here.
                nervix_primitives::task::yield_now().await;
                lifecycle.catalog().signal_news();
            }
        });
        drop(registration);

        let everything = ChangedBranches {
            lifecycle: Some(CheckpointRevision::new(HISTORY, LATER_LIST)),
            catalog: lifecycle.catalog().cursor(),
        };
        made.wait_for(|made| made.last() == Some(&everything))
            .await
            .expect("the task makes offers for as long as the entity's owner runs");
        saving.await.assured(MODEL_TASK_JOINS);
        lifecycle.offers_ended().cancel();
        offering.await.assured(MODEL_TASK_JOINS);
        let made = made.borrow().clone();
        for pair in made.windows(2) {
            assert_ne!(pair[0], pair[1], "the replicas hear nothing twice in a row");
        }
    });
}

#[test]
fn shuttle_a_list_stored_beside_the_end_of_its_branch_is_offered_with_it() {
    check_interleavings(a_list_stored_beside_the_end_of_its_branch);
}

/// Concurrent changed-branch publications, send completion / `TargetLeft`, replica return, and a
/// schedule dropping and re-adding the replica race in any order over the production
/// `BranchOfferLedger`. At most one worker runs for the replica at a time, the replica ends up
/// observing the newest catalog sequence, and no task remains once everything settles.
fn changed_branch_offers_across_return_and_schedule_change() {
    shuttle::future::block_on(async {
        let ledger = Arc::new(BranchOfferLedger::default());
        let ended = CancellationToken::new();
        let route_ended = CancellationToken::new();
        let (assigned_tx, _) = watch::channel(true);
        let (member_tx, _) = watch::channel(false);
        let catalog_seq = StdArc::new(AtomicU64::new(1));
        let delivered_seq = StdArc::new(AtomicU64::new(0));
        let active = StdArc::new(AtomicUsize::new(0));
        let in_flight = StdArc::new(AtomicUsize::new(0));
        let max_in_flight = StdArc::new(AtomicUsize::new(0));
        let tasks = TaskTracker::new();

        let trigger = {
            let ledger = Arc::clone(&ledger);
            let ended = ended.clone();
            let route_ended = route_ended.clone();
            let assigned_tx = assigned_tx.clone();
            let member_tx = member_tx.clone();
            let catalog_seq = catalog_seq.clone();
            let delivered_seq = delivered_seq.clone();
            let active = active.clone();
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            let tasks = tasks.clone();
            move || {
                let target = replica();
                if !ledger.request(&target) {
                    return;
                }
                let ledger = Arc::clone(&ledger);
                let ended = ended.clone();
                let route_ended = route_ended.clone();
                let assigned_tx = assigned_tx.clone();
                let member_tx = member_tx.clone();
                let catalog_seq = catalog_seq.clone();
                let delivered_seq = delivered_seq.clone();
                let active = active.clone();
                let in_flight = in_flight.clone();
                let max_in_flight = max_in_flight.clone();
                drop(tasks.spawn(async move {
                    active.fetch_add(1, Ordering::SeqCst);
                    struct CounterGuard(StdArc<AtomicUsize>);
                    impl Drop for CounterGuard {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                    let _active_guard = CounterGuard(active);

                    BranchOfferLedger::deliver_until_settled(
                        &ledger,
                        &target,
                        &ended,
                        BranchOfferHooks {
                            is_stopped: || route_ended.is_cancelled(),
                            wait_route_ended: || {
                                let route_ended = route_ended.clone();
                                async move {
                                    route_ended.cancelled().await;
                                }
                            },
                            next_offer: || {
                                if !*assigned_tx.borrow() {
                                    return None;
                                }
                                Some(catalog_seq.load(Ordering::SeqCst))
                            },
                            send: |seq: u64| {
                                let member_tx = member_tx.clone();
                                let delivered_seq = delivered_seq.clone();
                                let in_flight = in_flight.clone();
                                let max_in_flight = max_in_flight.clone();
                                let target = target.clone();
                                async move {
                                    let concurrent = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                    max_in_flight.fetch_max(concurrent, Ordering::SeqCst);
                                    let _send_guard = CounterGuard(in_flight);
                                    nervix_primitives::task::yield_now().await;
                                    if !*member_tx.borrow() {
                                        return Err(Report::new(RemoteDispatchError::TargetLeft {
                                            target,
                                        }));
                                    }
                                    delivered_seq.fetch_max(seq, Ordering::SeqCst);
                                    Ok(())
                                }
                            },
                            wait_unassigned: || {
                                let mut rx = assigned_tx.subscribe();
                                async move {
                                    let _ = rx.wait_for(|assigned| !*assigned).await;
                                }
                            },
                            target_returned: || {
                                let mut rx = member_tx.subscribe();
                                let in_flight = in_flight.clone();
                                let max_in_flight = max_in_flight.clone();
                                async move {
                                    let concurrent = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                    max_in_flight.fetch_max(concurrent, Ordering::SeqCst);
                                    let _wait_guard = CounterGuard(in_flight);
                                    let _ = rx.wait_for(|member| *member).await;
                                }
                            },
                        },
                    )
                    .await
                    .assured("only TargetLeft is injected in this model");
                }));
            }
        };

        trigger();
        let publishing = nervix_primitives::task::spawn({
            let catalog_seq = catalog_seq.clone();
            let trigger = trigger.clone();
            async move {
                catalog_seq.store(2, Ordering::SeqCst);
                trigger();
            }
        });
        let returning = nervix_primitives::task::spawn({
            let member_tx = member_tx.clone();
            async move {
                nervix_primitives::task::yield_now().await;
                member_tx.send_replace(true);
            }
        });
        let scheduling = nervix_primitives::task::spawn({
            let assigned_tx = assigned_tx.clone();
            let trigger = trigger.clone();
            async move {
                assigned_tx.send_replace(false);
                nervix_primitives::task::yield_now().await;
                assigned_tx.send_replace(true);
                trigger();
            }
        });

        publishing.await.assured(MODEL_TASK_JOINS);
        returning.await.assured(MODEL_TASK_JOINS);
        scheduling.await.assured(MODEL_TASK_JOINS);
        tasks.close();
        tasks.wait().await;

        assert!(
            max_in_flight.load(Ordering::SeqCst) <= 1,
            "at most one changed-branch send or return wait runs per replica at a time"
        );
        assert_eq!(
            active.load(Ordering::SeqCst),
            0,
            "no worker task left behind"
        );
        assert_eq!(
            delivered_seq.load(Ordering::SeqCst),
            2,
            "the replica ends up observing the newest catalog sequence"
        );
    });
}

#[test]
fn shuttle_changed_branch_offers_survive_new_copy_send_end_return_and_schedule_change() {
    check_interleavings(changed_branch_offers_across_return_and_schedule_change);
}

/// Repeated changed-branch publications while a replica is absent leave one worker waiting for its
/// return, and that worker ends on its own when the schedule drops the replica or the lifecycle
/// ends.
fn changed_branch_return_wait_ends_when_unassigned_or_ended() {
    shuttle::future::block_on(async {
        for end_lifecycle in [false, true] {
            let ledger = Arc::new(BranchOfferLedger::default());
            let ended = CancellationToken::new();
            let route_ended = CancellationToken::new();
            let (assigned_tx, _) = watch::channel(true);
            let tasks = TaskTracker::new();
            let target = replica();

            assert!(ledger.request(&target));
            let worker = tasks.spawn({
                let ledger = Arc::clone(&ledger);
                let ended = ended.clone();
                let route_ended = route_ended.clone();
                let assigned_tx = assigned_tx.clone();
                let target = target.clone();
                async move {
                    BranchOfferLedger::deliver_until_settled(
                        &ledger,
                        &target,
                        &ended,
                        BranchOfferHooks {
                            is_stopped: || route_ended.is_cancelled(),
                            wait_route_ended: || {
                                let route_ended = route_ended.clone();
                                async move {
                                    route_ended.cancelled().await;
                                }
                            },
                            next_offer: || (*assigned_tx.borrow()).then_some(1_u64),
                            send: |_: u64| {
                                let target = target.clone();
                                async move {
                                    Err(Report::new(RemoteDispatchError::TargetLeft { target }))
                                }
                            },
                            wait_unassigned: || {
                                let mut rx = assigned_tx.subscribe();
                                async move {
                                    let _ = rx.wait_for(|assigned| !*assigned).await;
                                }
                            },
                            target_returned: std::future::pending::<()>,
                        },
                    )
                    .await
                    .assured("only TargetLeft is injected in this model");
                }
            });
            for _ in 0..5 {
                assert!(
                    !ledger.request(&target),
                    "repeated publications for an absent replica coalesce onto the single worker"
                );
            }
            if end_lifecycle {
                ended.cancel();
            } else {
                assigned_tx.send_replace(false);
            }
            worker.await.assured(MODEL_TASK_JOINS);
            tasks.close();
            tasks.wait().await;
            assert_eq!(tasks.len(), 0);
        }
    });
}

#[test]
fn shuttle_changed_branch_return_wait_ends_when_unassigned_or_lifecycle_ends() {
    check_interleavings(changed_branch_return_wait_ends_when_unassigned_or_ended);
}
