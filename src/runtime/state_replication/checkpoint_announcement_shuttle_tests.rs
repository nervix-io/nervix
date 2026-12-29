//! One placement's checkpoint replication, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants of one placement's per-replica announcements, return waits,
//!   schedule changes and replica reports: each replica gets its own announcer, an offered
//!   revision always reaches every assigned ready replica, a new copy, send end, replica return
//!   and schedule change in any order leave the replica with the newest copy and no waiting task
//!   behind, a retired replication ends its announcers, and an owner's announcement wakes the
//!   replica task that keeps that replica's copy current.
//! - **Depends on.** The production checkpoint replication and the Shuttle runner of the model
//!   harness.
//! - **Must not know.** What a checkpoint holds, the interconnect, or stable storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_checkpoint_replication::{
    Announcer, AnnouncerStep, CheckpointReplication, ReadinessSwitch,
};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation, ClusterNodeName,
};
use nervix_primitives::sync::{
    StdArc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    oneshot, watch,
};

use super::CheckpointAnnouncementTasks;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn replica() -> ClusterNodeName {
    ClusterNodeName::parse("node-2").assured("a literal node name is valid")
}

/// Drive `announcer` as the runtime's per-replica announcer task does, with the replica fetching
/// and acknowledging every revision the announcer offers it.
async fn announce(replication: StdArc<CheckpointReplication>, mut announcer: Announcer) {
    loop {
        let step = announcer.next(|| true);
        let AnnouncerStep::Offer { revision } = step else {
            return;
        };
        replication.record(announcer.replica(), revision);
        announcer.delivered();
        nervix_primitives::task::yield_now().await;
    }
}

/// The owner offers a second revision while the announcer of the first finds its replica holding
/// the first and ends. Whichever comes first, the second revision is announced, so the replica ends
/// up holding it: an offer that joined an announcer in the middle of ending would leave the
/// revision without one.
fn an_offer_racing_the_end_of_an_announcement() {
    shuttle::future::block_on(async {
        let replication = StdArc::new(CheckpointReplication::new());
        let replicas = BTreeSet::from([replica()]);
        let first = replication
            .offer(1, || replicas.clone())
            .pop()
            .assured("an idle replication starts an announcer");
        let announcing = nervix_primitives::task::spawn(announce(replication.clone(), first));
        let offering = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let replicas = replicas.clone();
            async move {
                for second in replication.offer(2, || replicas.clone()) {
                    announce(replication.clone(), second).await;
                }
            }
        });
        announcing.await.assured(MODEL_TASK_JOINS);
        offering.await.assured(MODEL_TASK_JOINS);
        let held = replication.with_progress(|progress| progress.held(&replica()));
        assert_eq!(
            held,
            Some(2),
            "a revision offered while the previous announcement ended was never announced"
        );
    });
}

#[test]
fn shuttle_an_offer_racing_the_end_of_an_announcement_is_always_announced() {
    check_interleavings(an_offer_racing_the_end_of_an_announcement);
}

/// The run of the replica's node that says whether it takes offers.
const REPLICA_RUN: ClusterNodeIncarnation = ClusterNodeIncarnation::new(1);

fn switch(counter: u64) -> ReadinessSwitch {
    ReadinessSwitch {
        incarnation: REPLICA_RUN,
        counter,
    }
}

/// A replica that declined the owner's offers says it is ready again while the owner offers a newer
/// revision. Whichever comes first, an announcer offers the replica the newest revision after it
/// said it is ready, so the replica ends up holding it: an offer that skipped the replica as not
/// ready, racing a ready switch that found the announcement running, would leave the replica
/// behind with nothing to offer it the revision again.
fn a_ready_switch_racing_an_announcement() {
    shuttle::future::block_on(async {
        let replication = StdArc::new(CheckpointReplication::new());
        let replicas = BTreeSet::from([replica()]);
        replication.replica_not_ready(&replica(), switch(1), || Some(REPLICA_RUN));
        assert!(replication.offer(1, || replicas.clone()).is_empty());
        let offering = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let replicas = replicas.clone();
            async move {
                for second in replication.offer(2, || replicas.clone()) {
                    announce_to_ready(replication.clone(), second).await;
                }
            }
        });
        let resuming = nervix_primitives::task::spawn({
            let replication = replication.clone();
            async move {
                if replication.replica_ready(&replica(), switch(2))
                    && let Some(resumed) = replication.offer_again(&replica())
                {
                    announce_to_ready(replication, resumed).await;
                }
            }
        });
        offering.await.assured(MODEL_TASK_JOINS);
        resuming.await.assured(MODEL_TASK_JOINS);
        let held = replication.with_progress(|progress| progress.held(&replica()));
        assert_eq!(
            held,
            Some(2),
            "a replica ready again was left without the newest revision"
        );
    });
}

/// Drive `announcer` as the runtime's announcer task does, with the replica fetching and
/// acknowledging every revision the announcer offers it.
async fn announce_to_ready(replication: StdArc<CheckpointReplication>, mut announcer: Announcer) {
    loop {
        let step = announcer.next(|| true);
        let AnnouncerStep::Offer { revision } = step else {
            return;
        };
        nervix_primitives::task::yield_now().await;
        replication.record(announcer.replica(), revision);
        announcer.delivered();
    }
}

#[test]
fn shuttle_a_replica_ready_again_is_offered_the_newest_revision() {
    check_interleavings(a_ready_switch_racing_an_announcement);
}

/// A schedule names the replica while the owner offers the newest revision. The schedule's
/// installation publishes who the replicas are and then offers the revision again. Whichever comes
/// first, the replica is offered it.
fn a_replica_named_as_an_announcement_ends() {
    shuttle::future::block_on(async {
        let replication = StdArc::new(CheckpointReplication::new());
        let named = StdArc::new(AtomicBool::new(false));
        let offering = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let named = named.clone();
            async move {
                let announcers = replication.offer(1, || {
                    if named.load(Ordering::SeqCst) {
                        BTreeSet::from([replica()])
                    } else {
                        BTreeSet::new()
                    }
                });
                for announcer in announcers {
                    announce_to_named(replication.clone(), named.clone(), announcer).await;
                }
            }
        });
        let installing = nervix_primitives::task::spawn({
            let replication = replication.clone();
            async move {
                named.store(true, Ordering::SeqCst);
                if let Some(again) = replication.offer_again(&replica()) {
                    announce_to_named(replication, named, again).await;
                }
            }
        });
        offering.await.assured(MODEL_TASK_JOINS);
        installing.await.assured(MODEL_TASK_JOINS);
        let held = replication.with_progress(|progress| progress.held(&replica()));
        assert_eq!(
            held,
            Some(1),
            "a replica the schedule names was never offered the newest revision"
        );
    });
}

/// Drive `announcer` as the runtime's announcer task does, with a schedule that names the
/// placement's one replica once `named` says so. The replica fetches and acknowledges every
/// revision it is offered.
async fn announce_to_named(
    replication: StdArc<CheckpointReplication>,
    named: StdArc<AtomicBool>,
    mut announcer: Announcer,
) {
    loop {
        let step = announcer.next(|| named.load(Ordering::SeqCst));
        let AnnouncerStep::Offer { revision } = step else {
            return;
        };
        nervix_primitives::task::yield_now().await;
        replication.record(announcer.replica(), revision);
        announcer.delivered();
    }
}

#[test]
fn shuttle_a_replica_named_as_an_announcement_ends_is_offered_the_newest_revision() {
    check_interleavings(a_replica_named_as_an_announcement_ends);
}

/// A new copy, the end of a send (including `TargetLeft`), the replica's return to membership, and
/// a schedule dropping and re-adding the replica race in any order. Whichever order occurs, at most
/// one send or return wait is in flight for the replica at a time, the replica ends up with the
/// newest copy, and no task is left behind once everything settles.
fn a_new_copy_send_end_return_and_schedule_change() {
    shuttle::future::block_on(async {
        struct CounterGuard(StdArc<AtomicUsize>);
        impl Drop for CounterGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        async fn drive(
            replication: StdArc<CheckpointReplication>,
            assigned_tx: watch::Sender<bool>,
            member_tx: watch::Sender<bool>,
            active: StdArc<AtomicUsize>,
            in_flight: StdArc<AtomicUsize>,
            max_in_flight: StdArc<AtomicUsize>,
            mut announcer: Announcer,
        ) {
            active.fetch_add(1, Ordering::SeqCst);
            let _active_guard = CounterGuard(active);
            let ended = announcer.end_signal();

            loop {
                let step = announcer.next(|| *assigned_tx.borrow());
                let AnnouncerStep::Offer { revision } = step else {
                    return;
                };
                let outcome = {
                    let concurrent = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    max_in_flight.fetch_max(concurrent, Ordering::SeqCst);
                    let _send_guard = CounterGuard(in_flight.clone());
                    let wait_unassigned = async {
                        let mut rx = assigned_tx.subscribe();
                        let _ = rx.wait_for(|assigned| !*assigned).await;
                    };
                    let send = async {
                        nervix_primitives::task::yield_now().await;
                        *member_tx.borrow()
                    };
                    nervix_primitives::select! {
                        biased;
                        () = ended.until_ended() => return,
                        () = wait_unassigned => {
                            announcer.undelivered();
                            continue;
                        }
                        delivered = send => delivered,
                    }
                };
                if outcome {
                    replication.record(announcer.replica(), revision);
                    announcer.delivered();
                } else {
                    announcer.undelivered();
                    let concurrent = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    max_in_flight.fetch_max(concurrent, Ordering::SeqCst);
                    let _wait_guard = CounterGuard(in_flight.clone());
                    let wait_unassigned = async {
                        let mut rx = assigned_tx.subscribe();
                        let _ = rx.wait_for(|assigned| !*assigned).await;
                    };
                    let target_returned = async {
                        let mut rx = member_tx.subscribe();
                        let _ = rx.wait_for(|member| *member).await;
                    };
                    nervix_primitives::select! {
                        biased;
                        () = ended.until_ended() => return,
                        () = wait_unassigned => continue,
                        () = target_returned => {}
                    }
                }
            }
        }

        let replication = StdArc::new(CheckpointReplication::new());
        let (assigned_tx, _) = watch::channel(true);
        let (member_tx, _) = watch::channel(false);
        let tasks = CheckpointAnnouncementTasks::default();
        let active = StdArc::new(AtomicUsize::new(0));
        let in_flight = StdArc::new(AtomicUsize::new(0));
        let max_in_flight = StdArc::new(AtomicUsize::new(0));

        let first_announcers = replication.offer(1, || {
            if *assigned_tx.borrow() {
                BTreeSet::from([replica()])
            } else {
                BTreeSet::new()
            }
        });
        for announcer in first_announcers {
            drop(tasks.spawn(drive(
                replication.clone(),
                assigned_tx.clone(),
                member_tx.clone(),
                active.clone(),
                in_flight.clone(),
                max_in_flight.clone(),
                announcer,
            )));
        }

        let offering = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let assigned_tx = assigned_tx.clone();
            let member_tx = member_tx.clone();
            let active = active.clone();
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            async move {
                nervix_primitives::task::yield_now().await;
                let announcers = replication.offer(2, || {
                    if *assigned_tx.borrow() {
                        BTreeSet::from([replica()])
                    } else {
                        BTreeSet::new()
                    }
                });
                for announcer in announcers {
                    drive(
                        replication.clone(),
                        assigned_tx.clone(),
                        member_tx.clone(),
                        active.clone(),
                        in_flight.clone(),
                        max_in_flight.clone(),
                        announcer,
                    )
                    .await;
                }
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
            let replication = replication.clone();
            let assigned_tx = assigned_tx.clone();
            let member_tx = member_tx.clone();
            let active = active.clone();
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            async move {
                assigned_tx.send_replace(false);
                nervix_primitives::task::yield_now().await;
                assigned_tx.send_replace(true);
                if let Some(announcer) = replication.offer_again(&replica()) {
                    drive(
                        replication,
                        assigned_tx,
                        member_tx,
                        active,
                        in_flight,
                        max_in_flight,
                        announcer,
                    )
                    .await;
                }
            }
        });

        offering.await.assured(MODEL_TASK_JOINS);
        returning.await.assured(MODEL_TASK_JOINS);
        scheduling.await.assured(MODEL_TASK_JOINS);
        tasks.tracker.close();
        tasks.wait().await;

        assert!(
            max_in_flight.load(Ordering::SeqCst) <= 1,
            "at most one offer send or return wait runs for a replica at a time"
        );
        assert_eq!(
            active.load(Ordering::SeqCst),
            0,
            "no announcer task left behind"
        );
        assert_eq!(
            replication.with_progress(|progress| progress.held(&replica())),
            Some(2),
            "the replica ends up holding the newest copy after return and schedule changes"
        );
    });
}

#[test]
fn shuttle_a_new_copy_send_end_return_and_schedule_change_leave_the_newest_copy_and_no_task() {
    check_interleavings(a_new_copy_send_end_return_and_schedule_change);
}

/// Repeated offers for an absent replica keep one return-wait task, which ends on its own when the
/// schedule drops the replica or when the replication is retired, without cancelling the runtime.
fn an_absent_replicas_return_wait_ends_when_unassigned_or_retired() {
    shuttle::future::block_on(async {
        for retire_instead_of_unassign in [false, true] {
            let replication = Some(StdArc::new(CheckpointReplication::new()));
            let (assigned_tx, _) = watch::channel(true);
            let tasks = CheckpointAnnouncementTasks::default();
            let mut announcer = replication
                .as_ref()
                .assured("live")
                .offer(1, || BTreeSet::from([replica()]))
                .pop()
                .assured("first offer starts one announcer");
            let ended = announcer.end_signal();
            let waiting = tasks.spawn({
                let assigned_tx = assigned_tx.clone();
                async move {
                    loop {
                        let step = announcer.next(|| *assigned_tx.borrow());
                        let AnnouncerStep::Offer { .. } = step else {
                            return;
                        };
                        announcer.undelivered();
                        let mut assigned_rx = assigned_tx.subscribe();
                        nervix_primitives::select! {
                            biased;
                            () = ended.until_ended() => return,
                            _ = assigned_rx.wait_for(|assigned| !*assigned) => continue,
                            () = std::future::pending::<()>() => {}
                        }
                    }
                }
            });
            // Further offers while absent must coalesce onto the running announcer.
            for rev in 2..=4 {
                assert!(
                    replication
                        .as_ref()
                        .assured("live")
                        .offer(rev, || BTreeSet::from([replica()]))
                        .is_empty(),
                    "missed copies for an absent replica must not spawn additional announcers"
                );
            }
            if retire_instead_of_unassign {
                drop(replication);
            } else {
                assigned_tx.send_replace(false);
            }
            waiting.await.assured(MODEL_TASK_JOINS);
            tasks.tracker.close();
            tasks.wait().await;
            assert_eq!(tasks.tracker.len(), 0);
        }
    });
}

#[test]
fn shuttle_an_absent_replicas_return_wait_ends_when_unassigned_or_retired() {
    check_interleavings(an_absent_replicas_return_wait_ends_when_unassigned_or_retired);
}

/// The replicated state goes away while its announcer offers a revision to a replica that never
/// acknowledges it. The announcer ends rather than offering forever, which Shuttle would stop at
/// its step bound.
fn a_retired_replication_while_its_announcer_offers() {
    shuttle::future::block_on(async {
        let replication = CheckpointReplication::new();
        let mut announcer = replication
            .offer(1, || BTreeSet::from([replica()]))
            .pop()
            .assured("an idle replication starts an announcer");
        let announcing = nervix_primitives::task::spawn(async move {
            loop {
                let step = announcer.next(|| true);
                if step == AnnouncerStep::Finished {
                    return;
                }
                nervix_primitives::task::yield_now().await;
            }
        });
        drop(replication);
        announcing.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_retired_replication_ends_its_announcer() {
    check_interleavings(a_retired_replication_while_its_announcer_offers);
}

/// The owner holds a newer checkpoint and announces it while the replica task that keeps the
/// replica's copy current synchronizes and then waits for the next announcement. The replica ends
/// up holding the newer checkpoint whether the announcement lands while it synchronizes or while it
/// waits: a lost announcement would leave it waiting, which Shuttle reports as a deadlock.
fn an_announcement_racing_the_replica_wait() {
    shuttle::future::block_on(async {
        let replication = StdArc::new(CheckpointReplication::new());
        let owner_holds = StdArc::new(AtomicU64::new(1));
        let replicating = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let owner_holds = owner_holds.clone();
            async move {
                loop {
                    let held = owner_holds.load(Ordering::SeqCst);
                    if held == 2 {
                        return held;
                    }
                    replication.next_announcement().await;
                }
            }
        });
        owner_holds.store(2, Ordering::SeqCst);
        replication.announced();
        let held = replicating.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            held, 2,
            "the replica stopped before it held the announced checkpoint"
        );
    });
}

#[test]
fn shuttle_an_announcement_racing_the_replica_wait_is_never_missed() {
    check_interleavings(an_announcement_racing_the_replica_wait);
}

/// Closing the production task owner cancels dispatch even when it never becomes ready. Explore
/// both close racing the task's first poll and close after the pending dispatch has started.
fn close_racing_checkpoint_dispatch() {
    shuttle::future::block_on(async {
        for await_started in [false, true] {
            let tasks = CheckpointAnnouncementTasks::default();
            let replication = CheckpointReplication::new();
            let announcer = replication
                .offer(1, || BTreeSet::from([replica()]))
                .pop()
                .assured("the checkpoint starts an announcer");
            let (started, entered) = oneshot::channel();
            let announcing = tasks.spawn(async move {
                let _announcer = announcer;
                let _ = started.send(());
                std::future::pending::<()>().await;
            });
            if await_started {
                entered
                    .await
                    .assured("the dispatch starts before its owner closes");
            }
            tasks.close();
            assert!(tasks.is_closed());
            tasks.wait().await;
            announcing.await.assured(MODEL_TASK_JOINS);
            assert!(
                !replication
                    .offer(2, || BTreeSet::from([replica()]))
                    .is_empty(),
                "cancelling a pending dispatch releases the exact announcer it retained"
            );
        }
    });
}

#[test]
fn shuttle_checkpoint_announcement_close_cancels_pending_dispatch() {
    check_interleavings(close_racing_checkpoint_dispatch);
}

/// A report sent during the former owner's run may arrive on either side of the committed
/// transition. Neither interleaving can count it as progress for the new owner's checkpoint.
fn former_owner_report_racing_new_history() {
    shuttle::future::block_on(async {
        let replication = StdArc::new(CheckpointReplication::new());
        let former = CheckpointLineage::new(10);
        let current = CheckpointLineage::new(11);
        let peer = replica();
        replication.set_lineage(former);
        let late = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let peer = peer.clone();
            async move {
                replication.record_in_line(&peer, CheckpointRevision::new(former, 50));
            }
        });
        replication.set_lineage(current);
        let fresh = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let peer = peer.clone();
            async move {
                replication.record_in_line(&peer, CheckpointRevision::new(current, 2));
            }
        });
        late.await.assured(MODEL_TASK_JOINS);
        fresh.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            replication.with_progress(|progress| progress.held(&peer)),
            Some(2),
            "only the new owner's report confirms its checkpoint"
        );
    });
}

#[test]
fn shuttle_a_former_owner_report_cannot_confirm_the_new_history() {
    check_interleavings(former_owner_report_racing_new_history);
}

/// A replica round can still hold the former owner's announcer while the restarted owner begins
/// a later history. Its late report and drop must not consume the new owner's offer.
fn former_round_racing_restarted_owner_offer() {
    shuttle::future::block_on(async {
        let replication = StdArc::new(CheckpointReplication::new());
        let former = CheckpointLineage::new(10);
        let current = CheckpointLineage::new(11);
        let peer = replica();
        replication.set_lineage(former);
        let mut former_announcer = replication
            .offer(50, || BTreeSet::from([peer.clone()]))
            .pop()
            .assured("the former owner starts an offer");
        let former_round = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let peer = peer.clone();
            async move {
                let step = former_announcer.next(|| true);
                nervix_primitives::task::yield_now().await;
                if let AnnouncerStep::Offer { revision } = step {
                    replication.record_in_line(&peer, CheckpointRevision::new(former, revision));
                }
                drop(former_announcer);
            }
        });
        replication.set_lineage(current);
        let mut current_announcer = replication
            .offer(2, || BTreeSet::from([peer.clone()]))
            .pop()
            .assured("the restarted owner starts its lower-numbered offer");
        nervix_primitives::task::yield_now().await;
        former_round.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            current_announcer.next(|| true),
            AnnouncerStep::Offer { revision: 2 },
            "the former round cannot end the restarted owner's announcement"
        );
        replication.record_in_line(&peer, CheckpointRevision::new(current, 2));
        assert_eq!(
            replication.with_progress(|progress| progress.held(&peer)),
            Some(2)
        );
    });
}

#[test]
fn shuttle_a_replica_round_racing_an_owner_restart_keeps_the_new_offer() {
    check_interleavings(former_round_racing_restarted_owner_offer);
}

/// Drive `announcer` in the history it was created for, confirming every offered revision in that
/// history to `replication`.
async fn announce_in_lineage(replication: StdArc<CheckpointReplication>, mut announcer: Announcer) {
    let Some(lineage) = announcer.lineage() else {
        return;
    };
    let peer = announcer.replica().clone();
    loop {
        let step = announcer.next(|| true);
        let AnnouncerStep::Offer { revision } = step else {
            return;
        };
        nervix_primitives::task::yield_now().await;
        announcer.delivered();
        replication.record_in_line(&peer, CheckpointRevision::new(lineage, revision));
    }
}

/// An owner offers a revision while a stale confirmation of the earlier history arrives, the
/// replica switches not-ready and ready again, and the owner continues into a later history. In
/// every interleaving, the replica ends up confirming the revision in the later history (so any
/// waiter on that revision completes), never leaving the revision unoffered after the history
/// change.
fn offer_confirmation_ready_and_later_history() {
    shuttle::future::block_on(async {
        let replication = StdArc::new(CheckpointReplication::new());
        let former = CheckpointLineage::new(10);
        let later = CheckpointLineage::new(11);
        let peer = replica();
        replication.set_lineage(former);
        replication.replica_not_ready(&peer, switch(1), || Some(REPLICA_RUN));

        let offering = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let peer = peer.clone();
            async move {
                for announcer in replication.offer(5, || BTreeSet::from([peer])) {
                    announce_in_lineage(replication.clone(), announcer).await;
                }
            }
        });
        let stale_ack = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let peer = peer.clone();
            async move {
                replication.record_in_line(&peer, CheckpointRevision::new(former, 5));
            }
        });
        let ready_again = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let peer = peer.clone();
            async move {
                if replication.replica_ready(&peer, switch(2))
                    && let Some(announcer) = replication.offer_again(&peer)
                {
                    announce_in_lineage(replication, announcer).await;
                }
            }
        });
        let continuing = nervix_primitives::task::spawn({
            let replication = replication.clone();
            let peer = peer.clone();
            async move {
                for announcer in
                    replication.continue_lineage(later, None, || BTreeSet::from([peer]))
                {
                    announce_in_lineage(replication.clone(), announcer).await;
                }
            }
        });

        offering.await.assured(MODEL_TASK_JOINS);
        stale_ack.await.assured(MODEL_TASK_JOINS);
        ready_again.await.assured(MODEL_TASK_JOINS);
        continuing.await.assured(MODEL_TASK_JOINS);

        assert_eq!(
            replication.with_progress(|progress| progress.held(&peer)),
            Some(5),
            "the replica must confirm revision 5 in the later history in every interleaving"
        );
        assert!(
            replication.offer_again(&peer).is_none(),
            "the replica already holds revision 5 in the later history"
        );
        assert_eq!(
            replication.newest_offered(),
            Some(5),
            "the newest revision stays on record in the later history"
        );
        let other = ClusterNodeName::parse("node-3").assured("valid node name");
        let mut joining = replication
            .offer_again(&other)
            .assured("a replica joining in the later history is offered the newest revision");
        assert_eq!(joining.lineage(), Some(later));
        assert_eq!(joining.next(|| true), AnnouncerStep::Offer { revision: 5 });
    });
}

#[test]
fn shuttle_an_offer_confirmation_ready_switch_and_later_history_converge_in_any_order() {
    check_interleavings(offer_confirmation_ready_and_later_history);
}
