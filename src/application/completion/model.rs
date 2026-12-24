//! The inputs completion's owner tests and Shuttle checks give the production owners in place of
//! consensus and gossip: a leadership a test publishes, an availability view that does not change
//! and one whose nodes a test lets leave or start again, and the node whose barriers read them.
//!
//! Layer: test harness.
//!
//! - **Owns.** Model leadership and availability that keep the registration contract the owners
//!   rely on: a registration's next wait ends at a change made after it was taken. The records of
//!   nodes that prepared a revision, made it ready or failed it.
//! - **Depends on.** The observation traits, the production barrier and its node's progress and
//!   exchanges, and the selected watch channel.
//! - **Must not know.** Raft, gossip or the transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models completion's inputs for its tests")
)]

use std::{collections::BTreeSet, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::LeaderTenure;
use nervix_interconnect::{ApplicationProgress, ApplicationProgressPhase};
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::sync::{Arc, watch};

use super::{
    ApplicationProgressState, ApplicationRevisionParticipants, ApplicationRevisionPhase,
    BarrierNode, CompletionExchanges,
    observation::{AvailabilityWatch, LeadershipWatch, ObservedAvailability, ObservedLeadership},
    wait_for_application_revision,
};

/// The revision every check's participants reach.
pub(in crate::application) const REVISION: u64 = 7;

#[cfg(feature = "shuttle")]
pub(in crate::application) const MODEL_THREAD_JOINS: &str =
    "Shuttle fails the whole execution when a model thread panics, so no join observes one";

/// A barrier's deadline far beyond the test. Shuttle expires it only when a check's clock does.
pub(super) fn far_deadline() -> nervix_primitives::time::Instant {
    nervix_primitives::time::Instant::now()
        .checked_add(Duration::from_secs(3_600))
        .assured("an hour from now is a representable instant")
}

pub(in crate::application) fn identity(name: &str, incarnation: u64) -> ClusterNodeIdentity {
    ClusterNodeIdentity::new(
        ClusterNodeName::parse(name).assured("the model node name is valid"),
        ClusterNodeIncarnation::new(incarnation),
    )
}

/// The tenure in which `leader` leads `term`.
pub(in crate::application) fn tenure(leader: &ClusterNodeIdentity, term: u64) -> LeaderTenure {
    LeaderTenure::new(leader.node_id().clone(), term)
}

/// `identity`'s record once it prepared `revision` and reached no other phase.
pub(in crate::application) fn prepared(
    identity: ClusterNodeIdentity,
    revision: u64,
) -> ApplicationProgress {
    let mut progress = ApplicationProgress::new(identity);
    progress.advance(ApplicationProgressPhase::RuntimePrepared, revision);
    progress
}

/// `identity`'s record once it made `revision` ready and reached no other phase.
pub(super) fn ready(identity: ClusterNodeIdentity, revision: u64) -> ApplicationProgress {
    let mut progress = ApplicationProgress::new(identity);
    progress.advance(ApplicationProgressPhase::RuntimeReady, revision);
    progress
}

/// `identity`'s record once it failed to prepare `revision` for `reason` and reached no phase.
pub(in crate::application) fn failed(
    identity: ClusterNodeIdentity,
    revision: u64,
    reason: &str,
) -> ApplicationProgress {
    let mut progress = ApplicationProgress::new(identity);
    progress.fail_runtime(revision, reason.to_owned());
    progress
}

/// A node whose barriers a test runs: what they read and the exchanges they share.
pub(in crate::application) struct ModelNode<A = ModelAvailability> {
    pub(in crate::application) leadership: ModelLeadership,
    pub(in crate::application) availability: A,
    pub(super) exchanges: CompletionExchanges,
    pub(in crate::application) progress: ApplicationProgressState,
}

impl<A: ObservedAvailability> ModelNode<A> {
    /// The node `identity` leading its first term, with the live nodes `availability` gives.
    pub(in crate::application) fn leading(identity: ClusterNodeIdentity, availability: A) -> Self {
        Self {
            leadership: ModelLeadership::new(Some(tenure(&identity, 1))),
            availability,
            exchanges: CompletionExchanges::new(),
            progress: ApplicationProgressState::new(identity),
        }
    }

    /// What this node's production barriers read.
    pub(in crate::application) fn barrier(&self) -> BarrierNode<'_, ModelLeadership, A> {
        BarrierNode {
            leadership: &self.leadership,
            availability: &self.availability,
            exchanges: &self.exchanges,
            progress: &self.progress,
        }
    }

    /// The production barrier of this node, waiting for every live participant to make `REVISION`
    /// ready.
    pub(super) async fn wait_for_ready_revision(&self) -> bool {
        wait_for_application_revision(
            self.barrier(),
            REVISION,
            ApplicationRevisionPhase::RuntimeReady,
            ApplicationRevisionParticipants::EveryLiveNode,
            far_deadline(),
        )
        .await
        .is_ok()
    }
}

/// Runs the production readiness observer with the model node as its own leader.
#[cfg(feature = "shuttle")]
pub(in crate::application) async fn wait_for_model_runtime_revision_ready(
    progress: ApplicationProgressState,
    revision: u64,
) {
    let local = progress.identity();
    let node = ModelNode {
        leadership: ModelLeadership::new(Some(tenure(&local, 1))),
        availability: ModelAvailability::new(BTreeSet::new()),
        exchanges: CompletionExchanges::new(),
        progress,
    };
    node.barrier()
        .wait_until_runtime_revision_ready(revision)
        .await;
}

/// The leadership a model node observes: a value the check publishes.
#[derive(Clone)]
pub(in crate::application) struct ModelLeadership {
    tenure: Arc<watch::Sender<Option<LeaderTenure>>>,
}

impl ModelLeadership {
    pub(in crate::application) fn new(tenure: Option<LeaderTenure>) -> Self {
        let (tenure, _) = watch::channel(tenure);
        Self {
            tenure: Arc::new(tenure),
        }
    }

    /// Publishes that the node now observes `tenure`.
    pub(in crate::application) fn observe(&self, tenure: Option<LeaderTenure>) {
        self.tenure.send_replace(tenure);
    }
}

pub(in crate::application) struct ModelLeadershipWatch {
    tenure: watch::Receiver<Option<LeaderTenure>>,
}

impl ObservedLeadership for ModelLeadership {
    type Watch = ModelLeadershipWatch;

    fn watch(&self) -> ModelLeadershipWatch {
        ModelLeadershipWatch {
            tenure: self.tenure.subscribe(),
        }
    }
}

impl LeadershipWatch for ModelLeadershipWatch {
    fn tenure(&self) -> Option<LeaderTenure> {
        self.tenure.borrow().clone()
    }

    async fn changed(&mut self) -> bool {
        self.tenure.changed().await.is_ok()
    }
}

/// A model node's availability view, which no check changes.
#[derive(Clone)]
pub(in crate::application) struct ModelAvailability {
    live: BTreeSet<ClusterNodeIdentity>,
}

impl ModelAvailability {
    pub(in crate::application) fn new(live: BTreeSet<ClusterNodeIdentity>) -> Self {
        Self { live }
    }
}

/// A registration for a change of an availability view that does not change.
pub(in crate::application) struct StillAvailability;

impl ObservedAvailability for ModelAvailability {
    type Watch<'a> = StillAvailability;

    async fn watch(&self) -> StillAvailability {
        StillAvailability
    }

    async fn live(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.live.clone()
    }
}

impl AvailabilityWatch for StillAvailability {
    async fn changed(&mut self) {
        std::future::pending::<()>().await;
    }
}

/// A model node's availability view whose live incarnations a test lets leave or start again.
pub(in crate::application) struct ChangingAvailability {
    live: watch::Sender<BTreeSet<ClusterNodeIdentity>>,
}

impl ChangingAvailability {
    pub(in crate::application) fn new(live: BTreeSet<ClusterNodeIdentity>) -> Self {
        let (live, _) = watch::channel(live);
        Self { live }
    }

    /// Publishes that `identity` is no longer live.
    pub(in crate::application) fn leave(&self, identity: &ClusterNodeIdentity) {
        self.live.send_if_modified(|live| live.remove(identity));
    }

    /// Publishes that `next` runs in the place of `previous`.
    pub(in crate::application) fn replace(
        &self,
        previous: &ClusterNodeIdentity,
        next: ClusterNodeIdentity,
    ) {
        self.live.send_modify(|live| {
            live.remove(previous);
            live.insert(next);
        });
    }
}

/// A registration for the next change of an availability view that changes.
pub(in crate::application) struct ChangingAvailabilityWatch {
    live: watch::Receiver<BTreeSet<ClusterNodeIdentity>>,
}

impl ObservedAvailability for ChangingAvailability {
    type Watch<'a> = ChangingAvailabilityWatch;

    async fn watch(&self) -> ChangingAvailabilityWatch {
        ChangingAvailabilityWatch {
            live: self.live.subscribe(),
        }
    }

    async fn live(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.live.borrow().clone()
    }
}

impl AvailabilityWatch for ChangingAvailabilityWatch {
    async fn changed(&mut self) {
        self.live
            .changed()
            .await
            .assured("a barrier borrows the availability view, which owns the sender");
    }
}
