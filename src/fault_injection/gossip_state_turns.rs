//! The turns a scenario makes another task take of one node's gossip state.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** How long each turn holds a node's gossip state, whether the first turn began, and
//!   when the turns end.
//! - **Depends on.** Vocabulary identities.
//! - **Must not know.** What gossip carries, who reads its state or why.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns the turns a scenario takes of one test node's gossip state"
    )
)]

use std::{future::Future, time::Duration};

use meticulous::ResultExt as _;
use nervix_models::ClusterNodeName;

use super::FaultInjection;

/// The turns one node's gossip state is held in.
#[derive(Debug, Clone, Copy)]
pub(super) struct GossipStateTurns {
    hold: Duration,
    began: bool,
}

impl FaultInjection {
    /// Makes another task hold the gossip state of `node` for `hold` at a time, turn after turn, as
    /// a slow gossip round does, until [`Self::leave_gossip_state_free`]. Every other reader of the
    /// state gets it between two turns.
    pub fn hold_gossip_state_in_turns(&self, node: ClusterNodeName, hold: Duration) {
        self.inner.gossip_state_turns.send_modify(|turns| {
            turns.insert(node, GossipStateTurns { hold, began: false });
        });
    }

    /// Waits until the first turn holds the gossip state of `node`.
    pub async fn wait_for_gossip_state_turn(&self, node: &ClusterNodeName) {
        self.inner
            .gossip_state_turns
            .subscribe()
            .wait_for(|turns| turns.get(node).is_some_and(|turns| turns.began))
            .await
            .assured("the injector keeps the sender of its turns while a scenario waits on it");
    }

    /// Ends the turns of `node`'s gossip state once the turn under way is over.
    pub fn leave_gossip_state_free(&self, node: &ClusterNodeName) {
        self.inner.gossip_state_turns.send_modify(|turns| {
            turns.remove(node);
        });
    }

    /// Takes the turns a scenario asks for of the gossip state of `node`, which `take` acquires and
    /// its result holds. The node drops this when it stops, which ends a turn under way.
    pub(crate) async fn take_gossip_state_turns<Held, Acquired>(
        &self,
        node: &ClusterNodeName,
        take: impl Fn() -> Acquired,
    ) where
        Acquired: Future<Output = Held>,
    {
        let mut asked = self.inner.gossip_state_turns.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let turns = asked.borrow_and_update().get(node).copied();
            let Some(turns) = turns else {
                asked
                    .changed()
                    .await
                    .assured("the injector keeps the sender of its turns while a node runs");
                continue;
            };
            let held = take().await;
            if !turns.began {
                self.inner.gossip_state_turns.send_modify(|asked| {
                    if let Some(turns) = asked.get_mut(node) {
                        turns.began = true;
                    }
                });
            }
            nervix_primitives::declare_timer!(
                pacing,
                "Makes each turn hold the gossip state for the duration supplied by the test",
                nervix_primitives::time::sleep(turns.hold)
            )
            .await;
            drop(held);
        }
    }
}
