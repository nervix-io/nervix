//! The health rounds a scenario holds, and the gossip peers it keeps those rounds from hearing of.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Holding one node's next health round before it begins until a scenario releases it,
//!   noting the live set that round's node publishes afterwards, and the peers a node's rounds do
//!   not hear of from gossip.
//! - **Depends on.** Vocabulary identities, the shared test injector and its pause primitive.
//! - **Must not know.** What a round decides about a peer, membership, gossip itself or relay
//!   delivery.

use std::collections::BTreeMap;

use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{Arc, atomic::Ordering};

use super::{FaultInjection, TestPause};

/// A peer whose gossip one node's health rounds do not hear, as a scenario withholds it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct WithheldGossipPeer {
    observer: ClusterNodeName,
    peer: ClusterNodeName,
}

impl FaultInjection {
    /// Makes the health rounds of `observer` compose its live set as if its gossip had never
    /// introduced `peer`: gossip lists `peer` neither live nor known to them, as at the start of a
    /// run whose gossip has not heard from it yet. The rounds still probe `peer` as a member.
    pub fn withhold_gossip_peer(&self, observer: ClusterNodeName, peer: ClusterNodeName) {
        self.inner
            .withheld_gossip_peers
            .insert(WithheldGossipPeer { observer, peer }, ());
    }

    /// `known`, the nodes gossip knows of for a health round of `observer`, without the peers a
    /// scenario withholds from its rounds, which are also taken out of `listed`, the nodes gossip
    /// lists live for that round.
    pub(crate) fn withhold_gossip_peers<Node>(
        &self,
        observer: &ClusterNodeName,
        listed: &mut BTreeMap<ClusterNodeName, Node>,
        mut known: BTreeMap<ClusterNodeName, Node>,
    ) -> BTreeMap<ClusterNodeName, Node> {
        for withheld in self.inner.withheld_gossip_peers.iter() {
            let withheld = withheld.key();
            if &withheld.observer != observer {
                continue;
            }
            listed.remove(&withheld.peer);
            known.remove(&withheld.peer);
        }
        known
    }

    /// Holds the next health round of `node` before it begins, until [`Self::release_health_round`].
    /// Arm it while `node` is stopped to hold the first round of its next run.
    pub fn hold_health_round(&self, node: ClusterNodeName) {
        self.inner
            .health_round_holds
            .insert(node, Arc::new(TestPause::default()));
    }

    /// Waits until the round a scenario holds on `node` has reached its hold.
    pub async fn wait_for_held_health_round(&self, node: &ClusterNodeName) {
        let hold = self.health_round_hold(node);
        hold.wait_until_reached().await;
    }

    /// Lets the round held on `node` begin.
    pub fn release_health_round(&self, node: &ClusterNodeName) {
        self.health_round_hold(node).release();
    }

    /// Waits until `node` has published a live set to its transport since the round a scenario
    /// held there began.
    pub async fn wait_for_released_health_round_publication(&self, node: &ClusterNodeName) {
        let hold = self.health_round_hold(node);
        hold.wait_until_delivered().await;
    }

    /// Holds the health round `node` is about to begin while a scenario holds its next one. Only
    /// the first round to arrive is held.
    pub(crate) async fn hold_health_round_if_armed(&self, node: &ClusterNodeName) {
        let Some(hold) = self
            .inner
            .health_round_holds
            .get(node)
            .map(|hold| hold.value().clone())
        else {
            return;
        };
        if hold.claimed.swap(true, Ordering::AcqRel) {
            return;
        }
        hold.reach();
        hold.wait_until_released().await;
    }

    /// Notes that `node` published a live set, which completes a round a scenario held and
    /// released there.
    pub(super) fn note_health_round_publication(&self, node: &ClusterNodeName) {
        let Some(hold) = self
            .inner
            .health_round_holds
            .get(node)
            .map(|hold| hold.value().clone())
        else {
            return;
        };
        if hold.claimed.load(Ordering::Acquire) {
            hold.mark_delivered();
        }
    }

    fn health_round_hold(&self, node: &ClusterNodeName) -> Arc<TestPause> {
        self.inner
            .health_round_holds
            .entry(node.clone())
            .or_insert_with(|| Arc::new(TestPause::default()))
            .clone()
    }
}
