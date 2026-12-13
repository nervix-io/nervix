//! A leader's wait for a renewed lease, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the wait, however the node's reports, its leadership and the end
//!   of its consensus interleave with it: it never misses the acknowledgement that renews the lease,
//!   it never reports a lease renewed under the acknowledgement the write was refused under, and it
//!   ends with the tenure and with the node's consensus.
//! - **Depends on.** The production wait and its rule, and the model harness's Shuttle runner.
//! - **Must not know.** Raft, or what a leader proposes once its lease is renewed.
//!
//! The model node publishes whole reports, as the running node publishes its complete metrics. It
//! has no clock. A wait that missed a renewal would stay blocked after the model's last report, and
//! Shuttle reports that as a deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    sync::{Arc, blocking::Mutex, watch},
    task,
};

use super::{LeaseObservations, LeaseRenewal, LeaseReport, renewal};
use crate::{ClusterNodeName, LeaderTenure, LeadershipObservation};

const MODEL_TASKS_JOIN: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The acknowledgement the write was refused under, and the one after it.
const REFUSED: u64 = 1;
const RENEWING: u64 = 2;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the literal follows the node-name grammar")
}

/// The node whose wait is explored.
fn local() -> ClusterNodeName {
    node("node-2")
}

fn own_tenure() -> LeaderTenure {
    LeaderTenure {
        leader_id: local(),
        term: 2,
    }
}

/// The node that replaces it as the leader.
fn successor() -> ClusterNodeName {
    node("node-3")
}

/// A report of the node leading its tenure under `acknowledged`, among other voters.
fn leading(acknowledged: u64) -> LeaseReport<u64> {
    LeaseReport {
        leadership: Some(own_tenure()),
        acknowledgement: Some(acknowledged),
        alone_a_majority: false,
    }
}

/// What the running node publishes, until its consensus stops.
struct Node {
    reports: Mutex<Option<watch::Sender<LeaseReport<u64>>>>,
}

impl Node {
    /// The node leading its tenure under the acknowledgement its write was refused under.
    fn refused() -> Arc<Self> {
        Arc::new(Self {
            reports: Mutex::new(Some(watch::channel(leading(REFUSED)).0)),
        })
    }

    fn publish(&self, report: LeaseReport<u64>) {
        if let Some(reports) = self.reports.lock().as_ref() {
            reports.send_replace(report);
        }
    }

    /// The node's consensus stops, and what published its reports with it.
    fn stop(&self) {
        let reports = self.reports.lock().take();
        drop(reports);
    }

    /// What a wait observes of the node, subscribed before it reads anything.
    fn observe(&self) -> Observations {
        let reports = match self.reports.lock().as_ref() {
            Some(reports) => reports.subscribe(),
            // A node whose consensus stopped publishes nothing any more.
            None => watch::channel(leading(REFUSED)).1,
        };
        Observations { reports }
    }
}

struct Observations {
    reports: watch::Receiver<LeaseReport<u64>>,
}

impl LeaseObservations for Observations {
    type Acknowledgement = u64;

    fn report(&self) -> LeaseReport<u64> {
        self.reports.borrow().clone()
    }

    async fn changed(&mut self) -> bool {
        self.reports.changed().await.is_ok()
    }
}

/// The wait of a node whose write was refused under [`REFUSED`].
async fn renewed(mut observations: Observations) -> LeaseRenewal {
    renewal(&mut observations, &local(), &own_tenure(), Some(&REFUSED)).await
}

/// Explores `model` on the modeled runtime.
fn explore<Model>(model: impl Fn() -> Model + Send + Sync + 'static)
where
    Model: Future<Output = ()>,
{
    check_random_and_pct(move || {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(model());
    });
}

#[test]
fn shuttle_a_refused_leader_never_misses_the_acknowledgement_that_renews_its_lease() {
    explore(|| async {
        let node = Node::refused();
        let waiting = task::spawn(renewed(node.observe()));
        let acknowledging = {
            let node = node.clone();
            task::spawn(async move {
                // A report that changes nothing of the lease, then the renewing acknowledgement.
                node.publish(leading(REFUSED));
                node.publish(leading(RENEWING));
            })
        };
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(ended, LeaseRenewal::Renewed);
        acknowledging.await.assured(MODEL_TASKS_JOIN);
    });
}

#[test]
fn shuttle_a_lease_is_never_renewed_under_the_acknowledgement_it_was_refused_under() {
    explore(|| async {
        let node = Node::refused();
        let waiting = task::spawn(renewed(node.observe()));
        let stopping = {
            let node = node.clone();
            task::spawn(async move {
                node.publish(leading(REFUSED));
                node.stop();
            })
        };
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(
            ended,
            LeaseRenewal::NotLeading(LeadershipObservation::NoLeader),
            "no report under the refused acknowledgement renews the lease"
        );
        stopping.await.assured(MODEL_TASKS_JOIN);
    });
}

#[test]
fn shuttle_a_lease_wait_ends_with_its_tenure() {
    explore(|| async {
        let node = Node::refused();
        let waiting = task::spawn(renewed(node.observe()));
        let replacing = {
            let node = node.clone();
            task::spawn(async move {
                node.publish(LeaseReport {
                    leadership: Some(LeaderTenure {
                        leader_id: successor(),
                        term: 3,
                    }),
                    acknowledgement: None,
                    alone_a_majority: false,
                });
            })
        };
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(
            ended,
            LeaseRenewal::NotLeading(LeadershipObservation::Leader(successor()))
        );
        replacing.await.assured(MODEL_TASKS_JOIN);
    });
}
