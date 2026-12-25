//! Whether the owner of a unit is lost to what waits for it on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** Telling whether an owner left the cluster while no other node can take its units
//!   over, and announcing it to what waits for such an owner, or for a unit that no node owns any
//!   more.
//! - **Depends on.** The mark of this node as one that saves what it holds, which says whether
//!   another node can take work, and the live members the interconnect knows.
//! - **Must not know.** What waits for an owner and what it does once the owner is lost, consensus,
//!   or how the application layer judges which nodes can take work.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "only a wait for the owner of a unit asks, and an owner is lost once, while this \
                  node stops"
    )
)]

use std::collections::BTreeSet;

use nervix_models::ClusterNodeName;

use super::Runtime;

/// Why input that waits for a unit whose owner is lost is refused.
pub(in crate::runtime) const LOST_OWNER_REFUSAL: &str = "a node that has to take part in moving \
                                                         the key left, and no other node can take \
                                                         its units over";

/// The owners of the units that something on this node waits for, as the installed revision names
/// them.
#[derive(Debug, Default)]
pub(in crate::runtime) struct AwaitedOwners {
    nodes: BTreeSet<ClusterNodeName>,
    /// Whether no node owns one of the units, as in a revision made after its owner left while no
    /// other node could take the unit.
    one_is_unowned: bool,
}

impl FromIterator<Option<ClusterNodeName>> for AwaitedOwners {
    /// The owner of each unit, absent for a unit that no node owns.
    fn from_iter<T: IntoIterator<Item = Option<ClusterNodeName>>>(units: T) -> Self {
        let mut owners = Self::default();
        for owner in units {
            match owner {
                Some(owner) => {
                    owners.nodes.insert(owner);
                }
                None => owners.one_is_unowned = true,
            }
        }
        owners
    }
}

impl Runtime {
    /// Whether a unit whose owner left the cluster may still get another owner, as far as this node
    /// can tell.
    pub(in crate::runtime) fn may_name_next_owners(&self) -> bool {
        self.inner.node_save.borrow().may_name_next_owners()
    }

    /// Whether `owner` left the cluster while no other node can take its units over. Its units run
    /// again only once the owner itself is started again, which a node that stops does not wait for.
    pub(in crate::runtime) fn owner_is_lost(&self, owner: &ClusterNodeName) -> bool {
        if self.may_name_next_owners() {
            return false;
        }
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            // Without an interconnect there is no other node that could have left.
            return false;
        };
        owner != dispatcher.local_node_id() && !dispatcher.target_is_live(owner)
    }

    /// Resolves once one of the units whose owners `owners` reads can get no owner any more: its
    /// owner is lost as [`Self::owner_is_lost`] says, or no node owns it while no other one can take
    /// it. Resolves at once when that is so now.
    ///
    /// The owners are read only once no other node can take units over. A caller that has to notice a
    /// revision with other owners waits for that beside this.
    pub(in crate::runtime) async fn until_owner_is_lost(&self, owners: impl Fn() -> AwaitedOwners) {
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let mut saves = self.inner.node_save.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let others_take_work = saves.borrow_and_update().may_name_next_owners();
            let owner_lost = async {
                if others_take_work {
                    std::future::pending::<()>().await;
                }
                let AwaitedOwners {
                    mut nodes,
                    one_is_unowned,
                } = owners();
                if one_is_unowned {
                    return;
                }
                let Some(dispatcher) = &dispatcher else {
                    // Without an interconnect there is no other node that could leave.
                    return std::future::pending().await;
                };
                nodes.remove(dispatcher.local_node_id());
                if nodes.is_empty() {
                    std::future::pending::<()>().await;
                }
                let departures = nodes
                    .iter()
                    .map(|owner| Box::pin(dispatcher.target_left(owner)));
                futures_util::future::select_all(departures).await;
            };
            nervix_primitives::select! {
                biased;
                () = owner_lost => return,
                changed = saves.changed() => {
                    if changed.is_err() {
                        // The runtime owns the sender for as long as it lives, and `self` keeps it
                        // alive.
                        return std::future::pending().await;
                    }
                }
            }
        }
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "lost_owners_tests.rs"]
mod tests;
