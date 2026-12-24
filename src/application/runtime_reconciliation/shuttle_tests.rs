//! The wait of a healthy node between two attempts to apply a revision another node failed,
//! explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the production supervisor's wait: whatever shows that the other
//!   node no longer holds the revision back ends the wait, wherever it lands, and an election or
//!   another failure alone begins no attempt. Every check lets its changes set out before the wait
//!   begins and, a second time, in the middle of a pass of it.
//! - **Depends on.** The production supervisor, revision barriers and progress state, with model
//!   leadership and availability in place of consensus and gossip.
//! - **Must not know.** Sockets, Raft or gossip.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores the installation supervisor under Shuttle")
)]

use std::{
    collections::BTreeSet,
    future::Future,
    pin::{Pin, pin},
    task::{Context, Wake, Waker},
};

use meticulous::ResultExt as _;
use nervix_interconnect::ApplicationProgress;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::ClusterNodeIdentity;
use nervix_primitives::{
    sync::{
        Arc, CancellationToken, StdArc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::JoinHandle,
};
use shuttle::future::block_on;

use super::tests::{Inputs, attempt, recovered};
use crate::application::completion::{
    model::{
        ChangingAvailability, ChangingAvailabilityWatch, ModelNode, REVISION, failed, identity,
        tenure,
    },
    observation::ObservedAvailability,
};

const PCT_DEPTH: usize = 3;
const PCT_ITERATIONS: usize = 500;
const RANDOM_ITERATIONS: usize = 500;

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// The attempts a supervised node begins in every check: the one that met the other node's failure
/// and the one that applied the revision after the wait.
const ATTEMPTS: usize = 2;
const ONE_MORE_ATTEMPT: &str = "the wait's end did not begin exactly one attempt";

/// When the changes that race a healthy node's wait set out.
#[derive(Clone, Copy)]
enum Start {
    /// As the first attempt meets the other node's failure, so a change can land before the wait
    /// after it registered for one.
    BeforeTheWait,
    /// As a pass of that wait read the live nodes, so a change can land after the pass read what it
    /// changes and before the wait blocks.
    InAPass,
}

/// A healthy node's view of the live nodes, which lets the changes that race its wait set out.
struct RacedAvailability {
    view: ChangingAvailability,
    start: Start,
    /// Whether the next pass that reads the view belongs to the wait, and starts the race.
    starts_in_a_pass: AtomicBool,
    /// Cancelled once the changes set out.
    race: CancellationToken,
}

impl RacedAvailability {
    /// The first attempt met the other node's failure, so the wait after it begins next.
    fn wait_begins(&self) {
        match self.start {
            Start::BeforeTheWait => self.race.cancel(),
            Start::InAPass => self.starts_in_a_pass.store(true, Ordering::SeqCst),
        }
    }
}

impl ObservedAvailability for RacedAvailability {
    type Watch<'a> = ChangingAvailabilityWatch;

    fn watch(&self) -> impl Future<Output = ChangingAvailabilityWatch> + Send {
        self.view.watch()
    }

    async fn live(&self) -> BTreeSet<ClusterNodeIdentity> {
        let live = self.view.live().await;
        if self.starts_in_a_pass.load(Ordering::SeqCst) {
            self.race.cancel();
        }
        live
    }
}

/// A node that can do its part of `REVISION`, leading its first term and holding the other live
/// node's failure to prepare that revision.
struct HealthyNode {
    node: ModelNode<RacedAvailability>,
    other: ClusterNodeIdentity,
    inputs: Inputs,
    /// How many attempts the node's supervisor began.
    begun: AtomicUsize,
}

/// A change that races a healthy node's wait.
type Change = fn(&HealthyNode);

impl HealthyNode {
    fn beside_a_failing_node(start: Start) -> Arc<Self> {
        let other = identity("failing", 1);
        let availability = RacedAvailability {
            view: ChangingAvailability::new(BTreeSet::from([other.clone()])),
            start,
            starts_in_a_pass: AtomicBool::new(false),
            race: CancellationToken::new(),
        };
        let healthy = Self {
            node: ModelNode::leading(identity("healthy", 2), availability),
            other,
            inputs: Inputs::new(),
            begun: AtomicUsize::new(0),
        };
        healthy.report(failed(healthy.other.clone(), REVISION, "the swap failed"));
        Arc::new(healthy)
    }

    /// The other node reports `progress` to this node.
    fn report(&self, progress: ApplicationProgress) {
        let live = BTreeSet::from([self.other.clone()]);
        self.node.progress.record_report(progress, &live);
    }

    /// The other node's next try fails too, for another reason, so its record changes.
    fn fails_again(&self) {
        self.report(failed(self.other.clone(), REVISION, "the next swap failed"));
    }

    /// The other node's next try succeeds, so its record shows the revision prepared and ready.
    fn recovers(&self) {
        self.report(recovered());
    }

    /// The other node leaves the live nodes without ever reporting a success.
    fn departs(&self) {
        self.node.availability.view.leave(&self.other);
    }

    /// This node loses its leadership, and the live nodes with it, and is elected again.
    fn is_elected_again(&self) {
        let local = self.node.progress.identity();
        self.node.leadership.observe(None);
        self.node.leadership.observe(Some(tenure(&local, 2)));
    }

    /// Makes `change` to `healthy` on a task of its own once the race began.
    fn races(healthy: &Arc<Self>, change: Change) -> JoinHandle<()> {
        let healthy = Arc::clone(healthy);
        nervix_primitives::task::spawn(async move {
            healthy.node.availability.race.cancelled().await;
            change(&healthy);
        })
    }

    /// Runs the production supervisor until an attempt applied the revision, which stops it.
    async fn supervise(&self) {
        let supervisor = self.inputs.supervisor();
        supervisor
            .run(self.node.barrier(), (), |()| async {
                let begun_before = self.begun.fetch_add(1, Ordering::SeqCst);
                assert!(
                    begun_before < ATTEMPTS,
                    "an attempt began before anything could let it end differently"
                );
                let outcome = attempt(&self.node).await;
                match &outcome {
                    Ok(()) => self.inputs.shutdown.cancel(),
                    Err(_) => self.node.availability.wait_begins(),
                }
                ((), outcome)
            })
            .await;
    }

    /// The attempts the supervisor began so far.
    fn begun(&self) -> usize {
        self.begun.load(Ordering::SeqCst)
    }
}

/// Notices that the supervisor was woken. `std::task::Wake` takes the standard `Arc`.
struct NoticedWake(AtomicBool);

impl Wake for NoticedWake {
    fn wake(self: StdArc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Polls `supervisor` until it is at rest: it returned without having been woken meanwhile, so
/// only a change from outside lets it go on.
async fn rest(mut supervisor: Pin<&mut impl Future<Output = ()>>) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let woken = StdArc::new(NoticedWake(AtomicBool::new(false)));
        let waker = Waker::from(StdArc::clone(&woken));
        let polled = supervisor.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(
            polled.is_pending(),
            "the supervisor ended before an attempt could apply the revision"
        );
        if !woken.0.load(Ordering::SeqCst) {
            return;
        }
    }
}

/// Explores `cases`, all of them in one execution, so that a saved schedule replays them.
fn explore<Cases>(cases: fn() -> Cases)
where
    Cases: Future<Output = ()> + 'static,
{
    let invariant = move || block_on(cases());
    // Fair select polling requests modeled random data, so both searches supply that data.
    check_random(invariant, RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

/// `changes` race the healthy node's wait and show together that the other node no longer holds the
/// revision back. Whichever lands last ends the wait: a wake lost after a pass read the state before
/// it would leave the node waiting with no change to come, which the model reports as a deadlock.
/// Exactly one attempt follows and applies the revision.
async fn one_more_attempt_follows<const CHANGES: usize>(start: Start, changes: [Change; CHANGES]) {
    let healthy = HealthyNode::beside_a_failing_node(start);
    let racing = changes.map(|change| HealthyNode::races(&healthy, change));

    healthy.supervise().await;
    assert_eq!(healthy.begun(), ATTEMPTS, "{ONE_MORE_ATTEMPT}");
    for change in racing {
        nervix_primitives::task::consume_budget().await;
        change.await.assured(CHECK_TASK_JOINS);
    }
}

/// The other node's next try succeeds. Beside an election, which hides the live nodes for a while,
/// the recovery can land while the node knows no participants.
#[test]
fn shuttle_a_recovery_racing_a_healthy_nodes_wait_is_followed_by_exactly_one_more_attempt() {
    explore(|| async {
        let beside_an_election: [Change; 2] =
            [HealthyNode::recovers, HealthyNode::is_elected_again];
        one_more_attempt_follows(Start::BeforeTheWait, beside_an_election).await;
        one_more_attempt_follows(Start::InAPass, beside_an_election).await;
        one_more_attempt_follows(Start::InAPass, [HealthyNode::recovers]).await;
    });
}

/// The failing node leaves the live nodes and never reports a success.
#[test]
fn shuttle_the_failing_nodes_departure_racing_a_healthy_nodes_wait_ends_it() {
    explore(|| async {
        one_more_attempt_follows(Start::BeforeTheWait, [HealthyNode::departs]).await;
        one_more_attempt_follows(Start::InAPass, [HealthyNode::departs]).await;
    });
}

/// An election and another failure of the other node race the healthy node's wait. Once both landed,
/// the node is at rest again without another attempt, which would have met the failure again. The
/// other node's recovery then begins the one that applies the revision.
async fn no_attempt_follows_an_election_or_another_failure(start: Start) {
    let healthy = HealthyNode::beside_a_failing_node(start);
    let failure = HealthyNode::races(&healthy, HealthyNode::fails_again);
    let election = HealthyNode::races(&healthy, HealthyNode::is_elected_again);
    let landed = async {
        failure.await.assured(CHECK_TASK_JOINS);
        election.await.assured(CHECK_TASK_JOINS);
    };
    let mut supervisor = pin!(healthy.supervise());
    nervix_primitives::select! {
        () = supervisor.as_mut() => {
            panic!("the supervisor ended while the other node kept failing")
        }
        () = landed => {}
    }
    rest(supervisor.as_mut()).await;
    assert_eq!(
        healthy.begun(),
        1,
        "an attempt began while the other node kept failing"
    );

    healthy.recovers();
    supervisor.await;
    assert_eq!(healthy.begun(), ATTEMPTS, "{ONE_MORE_ATTEMPT}");
}

#[test]
fn shuttle_an_election_or_another_failure_alone_begins_no_attempt() {
    explore(|| async {
        no_attempt_follows_an_election_or_another_failure(Start::BeforeTheWait).await;
        no_attempt_follows_an_election_or_another_failure(Start::InAPass).await;
    });
}
