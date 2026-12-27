//! An owed request's rounds and waits, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** That a member found out of the live set costs exactly one more round once it is live
//!   again, whenever it returns, that a burst of departures and returns costs at most one round per
//!   return the request observed, and that committed membership dropping the member, or this node
//!   stopping, ends the request with no round after the request saw it, at most the one it was
//!   polling when the end arrived, and no presence wait left subscribed, also while the member
//!   stays away.
//! - **Depends on.** The production delivery loop and its presence waits, and Shuttle's scheduler.
//! - **Must not know.** What the request asks, the interconnect or Raft.
//!
//! A round here stands in for the interconnect's sends: it reaches the member while the live set
//! lists it and finds it out otherwise. It counts once it is polled, as a production round sends
//! only then. The live set and committed membership are flags published
//! by hand.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicUsize, Ordering},
        watch,
    },
    task,
};
use shuttle::future::block_on;

use super::{MemberPresence, Owed, Sent, deliver};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

/// Explores `invariant` under random and PCT schedules. The delivery loop selects among its inputs,
/// which takes random data from the scheduler, and a depth-first search refuses to supply any.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

/// The member's presence, published by hand: whether the live set lists it and whether committed
/// membership still does.
struct Presence {
    live: watch::Receiver<bool>,
    member: watch::Receiver<bool>,
}

impl MemberPresence for Presence {
    async fn returned(&self) {
        let mut live = self.live.clone();
        loop {
            if *live.borrow_and_update() {
                return;
            }
            task::consume_budget().await;
            if live.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }

    async fn left(&self) {
        let mut member = self.member.clone();
        loop {
            if !*member.borrow_and_update() {
                return;
            }
            task::consume_budget().await;
            if member.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }
}

/// What became of a request.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Answered,
    MemberLeft,
    Stopped,
}

/// What a finished delivery leaves: its outcome, the rounds it sent, those of them that started
/// once this node had stopped or committed membership had dropped the member, and the
/// subscriptions still held to the live set and to committed membership.
struct Finished {
    outcome: Outcome,
    rounds: usize,
    late_rounds: usize,
    live_subscriptions: usize,
    membership_subscriptions: usize,
}

/// A request owed to a member that the live set does not list yet, delivered on a task of its own,
/// and the hands that change the member's presence.
struct Model {
    live: watch::Sender<bool>,
    member: watch::Sender<bool>,
    stop: CancellationToken,
    rounds: Arc<AtomicUsize>,
    late_rounds: Arc<AtomicUsize>,
    delivery: task::JoinHandle<(Outcome, Presence)>,
}

impl Model {
    fn start() -> Self {
        let (live, live_published) = watch::channel(false);
        let (member, member_published) = watch::channel(true);
        let stop = CancellationToken::new();
        let rounds = Arc::new(AtomicUsize::new(0));
        let late_rounds = Arc::new(AtomicUsize::new(0));
        let presence = Presence {
            live: live_published,
            member: member_published,
        };
        let stopping = stop.clone();
        let counted = rounds.clone();
        let counted_late = late_rounds.clone();
        let reached = live.subscribe();
        let departed = member.subscribe();
        let delivery = task::spawn(async move {
            let owed = deliver(&presence, &stopping, || {
                // Like every production round, an async fn, the round does nothing until the loop
                // polls it: a round the loop builds and drops for a stop it polls first sends
                // nothing, so only a polled round counts.
                let counted = counted.clone();
                let counted_late = counted_late.clone();
                let reached = reached.clone();
                let departed = departed.clone();
                let ended = stopping.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    if ended.is_cancelled() || !*departed.borrow() {
                        counted_late.fetch_add(1, Ordering::SeqCst);
                    }
                    if *reached.borrow() {
                        Sent::Answered(())
                    } else {
                        Sent::MemberOut
                    }
                }
            })
            .await;
            let outcome = match owed {
                Owed::Answered(()) => Outcome::Answered,
                Owed::MemberLeft => Outcome::MemberLeft,
                Owed::Stopped => Outcome::Stopped,
                Owed::Ended(()) => unreachable!("no round in the model ends the request"),
            };
            // The presence outlives the delivery, so the subscriptions it holds afterwards are the
            // ones the delivery's waits left behind, beside its own.
            (outcome, presence)
        });
        Self {
            live,
            member,
            stop,
            rounds,
            late_rounds,
            delivery,
        }
    }

    /// Waits for the delivery to end and reports what it left.
    async fn finish(self) -> Finished {
        let (outcome, presence) = self
            .delivery
            .await
            .assured("the delivery task ends on its own and is never aborted");
        let finished = Finished {
            outcome,
            rounds: self.rounds.load(Ordering::SeqCst),
            late_rounds: self.late_rounds.load(Ordering::SeqCst),
            live_subscriptions: self.live.receiver_count(),
            membership_subscriptions: self.member.receiver_count(),
        };
        drop(presence);
        finished
    }
}

#[test]
fn shuttle_a_member_found_out_of_the_live_set_costs_one_more_round_once_it_returns() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            // The member returns before the first round, while it runs, before the wait for its
            // return subscribes, or while that wait waits: each costs at most one more round.
            model.live.send_replace(true);
            let finished = model.finish().await;
            assert_eq!(finished.outcome, Outcome::Answered);
            assert!(
                (1..=2).contains(&finished.rounds),
                "a member that returned once cost {} rounds",
                finished.rounds
            );
        });
    });
}

#[test]
fn shuttle_a_burst_of_departures_and_returns_costs_at_most_one_round_per_return() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            // The live set lists the member, drops it and lists it again while the request runs
            // its rounds and waits. A wait wakes once for whatever it finds when it runs, so the
            // request sends one round more than the returns it observed at most, and ends answered
            // once the member stays live.
            const RETURNS: usize = 3;
            for _ in 1..RETURNS {
                model.live.send_replace(true);
                model.live.send_replace(false);
            }
            model.live.send_replace(true);
            let finished = model.finish().await;
            assert_eq!(finished.outcome, Outcome::Answered);
            assert!(
                (1..=RETURNS + 1).contains(&finished.rounds),
                "a burst of {RETURNS} returns cost {} rounds",
                finished.rounds
            );
            assert_eq!(
                (
                    finished.live_subscriptions,
                    finished.membership_subscriptions
                ),
                (1, 1),
                "an answered request left a presence wait subscribed"
            );
        });
    });
}

/// How often the member comes back after its request should have ended: a delivery that missed
/// the end would start a round for each return it observes.
const RETURNS_AFTER_THE_END: usize = 3;

/// Makes the member return `RETURNS_AFTER_THE_END` times, staying live after the last.
fn return_repeatedly(live: &watch::Sender<bool>) {
    for _ in 1..RETURNS_AFTER_THE_END {
        live.send_replace(true);
        live.send_replace(false);
    }
    live.send_replace(true);
}

/// Checks what a request that ended by `ending` left. A round the delivery was polling when the end
/// arrived may still be answered, and one of them may have started after the end: the delivery had
/// polled the end before it arrived. No round starts once the delivery has seen the end, and no
/// presence wait stays subscribed.
fn assert_ended(finished: &Finished, ending: Outcome, what: &str) {
    assert!(
        finished.outcome == ending || finished.outcome == Outcome::Answered,
        "a request that {what} ended {:?}",
        finished.outcome
    );
    assert!(
        finished.late_rounds <= 1,
        "the request started {} rounds after it {what}",
        finished.late_rounds
    );
    assert_eq!(
        (
            finished.live_subscriptions,
            finished.membership_subscriptions
        ),
        (1, 1),
        "a request that {what} left a presence wait subscribed"
    );
}

#[test]
fn shuttle_a_member_leaving_committed_membership_ends_its_request_with_no_round_after() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            // Membership drops the member before the first round, during it or while the request
            // waits for its return; its returns afterwards cost no round.
            model.member.send_replace(false);
            return_repeatedly(&model.live);
            let finished = model.finish().await;
            assert_ended(&finished, Outcome::MemberLeft, "lost its member");
        });
    });
}

#[test]
fn shuttle_a_stopped_request_ends_with_no_round_after_and_no_wait_left() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            // This node stops before the first round, during it or while the request waits for the
            // member's return; the member's returns afterwards cost no round.
            model.stop.cancel();
            return_repeatedly(&model.live);
            let finished = model.finish().await;
            assert_ended(&finished, Outcome::Stopped, "was stopped");
        });
    });
}

#[test]
fn shuttle_a_stop_ends_the_wait_for_a_member_that_stays_away() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            // The member never returns, so only the stop can end the request, whether it arrives
            // before the first round, during it or while the request waits for the return.
            model.stop.cancel();
            let finished = model.finish().await;
            assert_ended(&finished, Outcome::Stopped, "was stopped");
            assert_eq!(finished.outcome, Outcome::Stopped);
        });
    });
}

#[test]
fn shuttle_leaving_committed_membership_ends_the_wait_for_a_member_that_stays_away() {
    explore(|| {
        block_on(async {
            let model = Model::start();
            // The member never returns, so only committed membership dropping it can end the
            // request, before the first round, during it or while the request waits.
            model.member.send_replace(false);
            let finished = model.finish().await;
            assert_ended(&finished, Outcome::MemberLeft, "lost its member");
            assert_eq!(finished.outcome, Outcome::MemberLeft);
        });
    });
}
