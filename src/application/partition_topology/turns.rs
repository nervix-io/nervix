//! The turns that topology publications take while they hand over the same graph node.
//!
//! Layer: control plane.
//! - **Owns.** Which graph nodes the publications under way on this node hand over, and the wait of
//!   another publication for them.
//! - **Depends on.** The identity of a graph node in its domain.
//! - **Must not know.** What a publication is planned from, how it hands a graph node over, or what
//!   follows when it fails.
//!
//! An ingestor that feeds several inherited parametrizers has a watcher for each of them. A topic
//! that grew gives all these watchers the same topology to publish, so their publications hand over
//! the same units. A node refuses to prepare a unit that another handoff holds. Two such publications
//! made at once could each win one unit and be refused another, so that both fail on a healthy
//! cluster. In turns, the first one publishes for all of them, and one that fails has let go of
//! everything before the next begins.
//!
//! Publications that hand over no common graph node are made beside each other.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "orders the topology publications this leader makes"
    )
)]

use std::collections::BTreeSet;

use meticulous::ResultExt as _;
use nervix_models::DomainNodeRef;
use nervix_primitives::sync::watch;

/// The publications under way on this node, shared by every watcher.
#[derive(Debug, Clone)]
pub(super) struct PublicationTurns {
    /// The graph nodes they hand over.
    handed_over: watch::Sender<BTreeSet<DomainNodeRef>>,
}

/// One publication's turn. It ends as the value is dropped.
#[derive(Debug)]
#[must_use = "the turn ends as soon as this is dropped"]
pub(super) struct PublicationTurn {
    turns: PublicationTurns,
    nodes: BTreeSet<DomainNodeRef>,
}

impl PublicationTurns {
    /// No publication is under way.
    pub(super) fn new() -> Self {
        Self {
            handed_over: watch::Sender::new(BTreeSet::new()),
        }
    }

    /// Begins the turn of a publication that hands over `nodes`, unless another one under way hands
    /// over any of them.
    pub(super) fn begin(&self, nodes: &BTreeSet<DomainNodeRef>) -> Option<PublicationTurn> {
        let begun = self.handed_over.send_if_modified(|handed_over| {
            if !handed_over.is_disjoint(nodes) {
                return false;
            }
            handed_over.extend(nodes.iter().cloned());
            true
        });
        if !begun {
            return None;
        }
        Some(PublicationTurn {
            turns: self.clone(),
            nodes: nodes.clone(),
        })
    }

    /// Resolves once no publication under way hands over any of `nodes`. Another one can begin
    /// before the caller does, so the caller asks for its turn again.
    pub(super) async fn until_free(&self, nodes: &BTreeSet<DomainNodeRef>) {
        let mut handed_over = self.handed_over.subscribe();
        let free = handed_over
            .wait_for(|handed_over| handed_over.is_disjoint(nodes))
            .await
            .assured("the caller's own turns keep the sender while they wait");
        drop(free);
    }
}

impl Drop for PublicationTurn {
    fn drop(&mut self) {
        self.turns.handed_over.send_modify(|handed_over| {
            for node in &self.nodes {
                handed_over.remove(node);
            }
        });
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "explores publications that end beside the wait for them"
    )
)]
mod shuttle_tests;
