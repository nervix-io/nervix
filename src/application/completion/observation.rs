//! What command completion observes about the cluster besides application progress: the
//! leadership this node observes and the incarnations its availability view holds live.
//!
//! Layer: control plane.
//!
//! - **Owns.** The order every completion wait keeps with these inputs: it registers for their next
//!   change before it reads them, so a change between its read and its wait ends that wait. How the
//!   leadership a node observes stands against a term in which another node observed it leading.
//! - **Depends on.** The consensus topology watch and the cluster's availability view.
//! - **Must not know.** What a barrier waits for, or how one node reaches another.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, future::Future};

use nervix_consensus::{LeaderTenure, Observer, RaftTopologyWatcher};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};

use crate::cluster::{ClusterHandle, ClusterStateWatcher};

/// The leadership this node observes.
pub(in crate::application) trait ObservedLeadership: Send + Sync {
    /// A registration for the changes of the leadership this node observes.
    type Watch: LeadershipWatch;

    /// Registers for the next change of the leadership this node observes. A wait reads the
    /// leadership through the registration after it registered, so a change after that read ends
    /// the registration's next wait.
    fn watch(&self) -> Self::Watch;
}

/// One registration for the changes of the leadership this node observes.
pub(in crate::application) trait LeadershipWatch: Send {
    /// The leader and term this node observes now, absent while it observes no committed election.
    fn tenure(&self) -> Option<LeaderTenure>;

    /// Resolves at the first change of the leadership after the registration or after the last
    /// change this registration resolved for, or with `false` once the leadership is no longer
    /// published because consensus stopped. A change of Raft membership also resolves it.
    fn changed(&mut self) -> impl Future<Output = bool> + Send;

    /// Resolves once the observed tenure differs from `observed`, at once when it already does, or
    /// with `false` once consensus stopped. A change that leaves the tenure as it was, such as a
    /// membership change, does not resolve it.
    fn tenure_differs_from(
        &mut self,
        observed: Option<&LeaderTenure>,
    ) -> impl Future<Output = bool> + Send {
        async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                if self.tenure().as_ref() != observed {
                    return true;
                }
                if !self.changed().await {
                    return false;
                }
            }
        }
    }
}

/// How the leadership a node observes stands against a term in which another node observed it
/// leading. A node learns the leader of a term only from that leader, which may lead the term before
/// it observes that it does, so a node answers that it does not lead a term only once it observes
/// that term or a later one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum AddressedTerm {
    /// The node observes itself leading the term.
    Led,
    /// The node observes the term, or a later one, without leading it: it never leads that term.
    NotLed,
    /// The node observes no leader, or an earlier term: it may lead the term already.
    Unobserved,
}

impl AddressedTerm {
    /// How `observed`, the leadership `local` observes, stands against `term`.
    pub(in crate::application) fn of(
        local: &ClusterNodeName,
        term: u64,
        observed: Option<&LeaderTenure>,
    ) -> Self {
        let Some(observed) = observed else {
            return Self::Unobserved;
        };
        if observed.term() < term {
            return Self::Unobserved;
        }
        if observed.term() == term && observed.leader_id() == local {
            return Self::Led;
        }
        Self::NotLed
    }
}

/// The incarnations this node's availability view holds live.
pub(in crate::application) trait ObservedAvailability: Send + Sync {
    /// A registration for the next change of the availability view.
    type Watch<'a>: AvailabilityWatch + 'a
    where
        Self: 'a;

    /// Registers for the next change of the availability view. A wait reads the view after it
    /// registered, so a change after that read ends the registration's wait.
    fn watch(&self) -> impl Future<Output = Self::Watch<'_>> + Send;

    /// The incarnations the availability view holds live now.
    fn live(&self) -> impl Future<Output = BTreeSet<ClusterNodeIdentity>> + Send;
}

/// One registration for the next change of the availability view.
pub(in crate::application) trait AvailabilityWatch: Send {
    /// Resolves at the first change of the availability view after the registration, including
    /// an unavailability that takes effect at its own instant.
    fn changed(&mut self) -> impl Future<Output = ()> + Send;
}

impl ObservedLeadership for Observer {
    type Watch = RaftTopologyWatcher;

    fn watch(&self) -> RaftTopologyWatcher {
        self.subscribe_topology()
    }
}

impl LeadershipWatch for RaftTopologyWatcher {
    fn tenure(&self) -> Option<LeaderTenure> {
        self.leader_tenure()
    }

    fn changed(&mut self) -> impl Future<Output = bool> + Send {
        RaftTopologyWatcher::changed(self)
    }
}

impl ObservedAvailability for ClusterHandle {
    type Watch<'a> = ClusterStateWatcher<'a>;

    fn watch(&self) -> impl Future<Output = ClusterStateWatcher<'_>> + Send {
        self.subscribe_state_changes()
    }

    async fn live(&self) -> BTreeSet<ClusterNodeIdentity> {
        self.availability_state().await.live_identities()
    }
}

impl AvailabilityWatch for ClusterStateWatcher<'_> {
    fn changed(&mut self) -> impl Future<Output = ()> + Send {
        self.wait_for_change_or_next_unavailability()
    }
}
