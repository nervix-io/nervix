//! Which replicas owners last heard refusing the offers of a graph node's state, as a scenario
//! observes it.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The refusals owners heard and have not heard taken back, and the wait for one.
//! - **Depends on.** Vocabulary identities, the kinds of runtime state and the primitives boundary's
//!   watch.
//! - **Must not know.** Why a replica refuses an offer, how its answer travels or what the owner
//!   makes of it.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns the test observation of what owners heard their replicas refuse"
    )
)]

use std::collections::HashSet;

use ahash::RandomState;
use meticulous::ResultExt as _;
use nervix_interconnect::RuntimeStateKind;
use nervix_models::{ClusterNodeName, DomainNodeRef};

use super::FaultInjection;

/// A replica that takes no offer of one kind of a graph node's state.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct HeardReplicaRefusal {
    replica: ClusterNodeName,
    node: DomainNodeRef,
    state: RuntimeStateKind,
}

/// The refusals owners heard and have not heard taken back.
pub(super) type HeardReplicaRefusals = HashSet<HeardReplicaRefusal, RandomState>;

impl FaultInjection {
    /// Records that the owner of `node` has heard, and acted on, whether `replica` takes its offers
    /// of the state `state`.
    pub(crate) fn observe_state_replica_readiness(
        &self,
        replica: &ClusterNodeName,
        node: &DomainNodeRef,
        state: RuntimeStateKind,
        takes_offers: bool,
    ) {
        let refusal = HeardReplicaRefusal {
            replica: replica.clone(),
            node: node.clone(),
            state,
        };
        self.inner
            .heard_replica_refusals
            .send_if_modified(|refusals| {
                if takes_offers {
                    refusals.remove(&refusal)
                } else {
                    refusals.insert(refusal)
                }
            });
    }

    /// Waits until the owner of `node` has heard that `replica` takes no offer of its state
    /// `state`, and has not heard since that it takes them again.
    pub async fn wait_for_heard_replica_refusal(
        &self,
        replica: &ClusterNodeName,
        node: &DomainNodeRef,
        state: RuntimeStateKind,
    ) {
        let refusal = HeardReplicaRefusal {
            replica: replica.clone(),
            node: node.clone(),
            state,
        };
        self.inner
            .heard_replica_refusals
            .subscribe()
            .wait_for(|refusals| refusals.contains(&refusal))
            .await
            .assured("the injector keeps the observation's sender for as long as it lives");
    }
}
