//! The wait of an owner for its first replica and per-replica changed-branch offers, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the assignment giving an owner its first replica is never
//!   missed, and that per-replica changed-branch offers coalesce onto one worker per replica,
//!   deliver the newest catalog cursor across send completion, replica return and schedule changes,
//!   and leave no waiting task behind once unassigned or ended.
//! - **Depends on.** The production wait, the production `BranchOfferLedger` and the Shuttle runner
//!   of the model harness.
//! - **Must not know.** What the owner offers its replica, or how an assignment is committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    sync::{
        Arc, CancellationToken, StdArc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        oneshot, watch,
    },
    task::TaskTracker,
};

use super::{BranchOfferHooks, BranchOfferLedger, report_first_replica};
use crate::runtime::remote_dispatch::RemoteDispatchError;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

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
