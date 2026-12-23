//! The inputs completion's owner tests and Shuttle checks give the production owners in place of
//! consensus and gossip: a leadership a test publishes and an availability view that does not
//! change.
//!
//! Layer: test harness.
//!
//! - **Owns.** Model leadership and availability that keep the registration contract the owners
//!   rely on: a registration's next wait ends at a change made after it was taken.
//! - **Depends on.** The observation traits and the selected watch channel.
//! - **Must not know.** Raft, gossip or the transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models completion's inputs for its tests")
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_consensus::LeaderTenure;
use nervix_interconnect::{ApplicationProgress, ApplicationProgressPhase};
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::sync::{Arc, watch};

use super::observation::{
    AvailabilityWatch, LeadershipWatch, ObservedAvailability, ObservedLeadership,
};

/// The revision every check's participants reach.
pub(super) const REVISION: u64 = 7;

#[cfg(feature = "shuttle")]
pub(in crate::application) const MODEL_THREAD_JOINS: &str =
    "Shuttle fails the whole execution when a model thread panics, so no join observes one";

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

/// `identity`'s record once it made `revision` ready and reached no other phase.
pub(super) fn ready(identity: ClusterNodeIdentity, revision: u64) -> ApplicationProgress {
    let mut progress = ApplicationProgress::new(identity);
    progress.advance(ApplicationProgressPhase::RuntimeReady, revision);
    progress
}

/// Runs the production readiness observer with the model node as its own leader.
#[cfg(feature = "shuttle")]
pub(in crate::application) async fn wait_for_model_runtime_revision_ready(
    progress: super::ApplicationProgressState,
    revision: u64,
) {
    use super::{BarrierNode, CompletionExchanges};

    let local = progress.identity();
    let leadership = ModelLeadership::new(Some(tenure(&local, 1)));
    let availability = ModelAvailability::new(BTreeSet::new());
    let exchanges = CompletionExchanges::new();
    let barrier = BarrierNode {
        leadership: &leadership,
        availability: &availability,
        exchanges: &exchanges,
        progress: &progress,
    };
    barrier.wait_until_runtime_revision_ready(revision).await;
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
pub(super) struct ModelAvailability {
    live: BTreeSet<ClusterNodeIdentity>,
}

impl ModelAvailability {
    pub(super) fn new(live: BTreeSet<ClusterNodeIdentity>) -> Self {
        Self { live }
    }
}

/// A registration for a change of an availability view that does not change.
pub(super) struct StillAvailability;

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
