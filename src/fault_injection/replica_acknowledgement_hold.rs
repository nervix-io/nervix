//! Holds the acknowledgements a replica returns to the owner of the state it copied.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The holds a scenario arms on the replica acknowledgements of one pair of nodes
//!   before they set out, their release, and the observation that one ended undelivered.
//! - **Depends on.** Vocabulary identities and the shared pause barriers.
//! - **Must not know.** What a replica copied, how an acknowledgement travels or what records it.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test holds of replica acknowledgements and their observations"
    )
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{Arc, watch};

use super::{FaultInjection, pause::TestPause};

/// The way from a replica back to the owner of the state it copied.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ReplicaAcknowledgementLink {
    replica: ClusterNodeName,
    owner: ClusterNodeName,
}

/// A hold of every acknowledgement a replica returns over one link.
#[derive(Debug, Default)]
pub(super) struct ReplicaAcknowledgementHold {
    pause: TestPause,
    /// Whether an acknowledgement ended undelivered since the scenario armed the hold.
    undelivered: watch::Sender<bool>,
}

impl FaultInjection {
    /// Holds every acknowledgement of a copied runtime state that `replica` returns to `owner` from
    /// now on before it sets out, until the scenario releases them.
    pub fn hold_replica_acknowledgements(&self, replica: ClusterNodeName, owner: ClusterNodeName) {
        self.inner.replica_acknowledgement_holds.insert(
            ReplicaAcknowledgementLink { replica, owner },
            Arc::new(ReplicaAcknowledgementHold::default()),
        );
    }

    /// Waits until the hold from `replica` to `owner` holds an acknowledgement.
    pub async fn wait_for_held_replica_acknowledgement(
        &self,
        replica: &ClusterNodeName,
        owner: &ClusterNodeName,
    ) {
        let hold = self
            .replica_acknowledgement_hold(replica, owner)
            .assured("a scenario waits only for a hold it armed");
        hold.pause.wait_until_reached().await;
    }

    /// Lets every acknowledgement held from `replica` to `owner` set out, and every later one pass.
    pub fn release_replica_acknowledgements(
        &self,
        replica: &ClusterNodeName,
        owner: &ClusterNodeName,
    ) {
        let hold = self
            .replica_acknowledgement_hold(replica, owner)
            .assured("a scenario releases only a hold it armed");
        hold.pause.release();
    }

    /// Releases every hold, so an acknowledgement a failed scenario left held keeps no node's
    /// shutdown waiting for the replica task that sends it.
    pub fn release_all_replica_acknowledgements(&self) {
        for hold in self.inner.replica_acknowledgement_holds.iter() {
            hold.value().pause.release();
        }
    }

    /// Waits until an acknowledgement from `replica` to `owner` has ended undelivered since the
    /// scenario armed its hold.
    pub async fn wait_for_undelivered_replica_acknowledgement(
        &self,
        replica: &ClusterNodeName,
        owner: &ClusterNodeName,
    ) {
        let hold = self
            .replica_acknowledgement_hold(replica, owner)
            .assured("a scenario waits only on a link whose hold it armed");
        hold.undelivered
            .subscribe()
            .wait_for(|undelivered| *undelivered)
            .await
            .assured("the hold owns its sender for the full wait");
    }

    /// Waits while a scenario holds the acknowledgements `replica` returns to `owner`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario holds the acknowledgements of an armed link until it releases \
                      them",
            key = "one test replica and owner link",
            bound = "one keyed read; the guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn hold_replica_acknowledgement_if_armed(
        &self,
        replica: &ClusterNodeName,
        owner: &ClusterNodeName,
    ) {
        let Some(hold) = self.replica_acknowledgement_hold(replica, owner) else {
            return;
        };
        hold.pause.reach();
        hold.pause.wait_until_released().await;
    }

    /// Records that an acknowledgement `replica` returned to `owner` ended undelivered, for a
    /// scenario that armed a hold on their link.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario observes the lost acknowledgements of an armed link",
            key = "one test replica and owner link",
            bound = "one keyed read and one publication"
        )
    )]
    pub(crate) fn observe_undelivered_replica_acknowledgement(
        &self,
        replica: &ClusterNodeName,
        owner: &ClusterNodeName,
    ) {
        if let Some(hold) = self.replica_acknowledgement_hold(replica, owner) {
            hold.undelivered.send_replace(true);
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned hold of an armed link is read",
            key = "one test replica and owner link",
            bound = "one keyed read; the guard ends before the caller continues"
        )
    )]
    fn replica_acknowledgement_hold(
        &self,
        replica: &ClusterNodeName,
        owner: &ClusterNodeName,
    ) -> Option<Arc<ReplicaAcknowledgementHold>> {
        let link = ReplicaAcknowledgementLink {
            replica: replica.clone(),
            owner: owner.clone(),
        };
        let held = self.inner.replica_acknowledgement_holds.get(&link)?;
        Some(held.value().clone())
    }
}
