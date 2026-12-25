//! Outbound peer target registration and exact retirement.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Endpoint selection, the target of every peer the transport dials and the address
//!   announced for it, the nodes whose target is kept although membership does not hold them live,
//!   and retirement of target-owned pool slots.
//! - **Depends on.** The transport owner, vocabulary identities and primitive publications.
//! - **Must not know.** Runtime graphs, scheduling or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::ClusterNodeIdentity;

use super::*;
use crate::Transport;

impl Transport {
    /// The claims this node's retained outbound pools currently use, for cold inspection.
    pub fn peer_capability_records(
        &self,
    ) -> BTreeMap<ClusterNodeName, nervix_models::NodeCapabilityRecord> {
        self.inner
            .targets
            .load()
            .iter()
            .filter_map(|(node, target)| {
                target
                    .pool
                    .capabilities
                    .record()
                    .map(|record| (node.clone(), record))
            })
            .collect()
    }
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "copies immutable receiver bounds without a lookup or lock"
        )
    )]
    pub fn local_receive_bounds(&self) -> nervix_models::PeerReceiveBounds {
        self.inner.local_receive_bounds()
    }
    /// Retain the single control plane publisher's committed claims for present and future
    /// targets. An equal view leaves the pools alone, as when the publication only changed a cordon.
    pub fn publish_peer_capabilities(
        &self,
        records: &BTreeMap<ClusterNodeName, nervix_models::NodeCapabilityRecord>,
    ) {
        if self.inner.targets.load().claims.as_ref() == records {
            return;
        }
        let claims = StdArc::new(records.clone());
        let preceding = self.inner.targets.rcu(|current| OutboundTargets {
            peers: current.peers.clone(),
            claims: StdArc::clone(&claims),
        });
        for (node, target) in preceding.iter() {
            target.pool.capabilities.publish(records.get(node));
        }
    }
}

impl TransportState {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "projects immutable receiver settings without shared access"
        )
    )]
    pub(crate) fn local_receive_bounds(&self) -> nervix_models::PeerReceiveBounds {
        self.peer_receive.bounds()
    }
    /// Makes `endpoints` the peers this node dials: every one of them, however many there are,
    /// because every member must reach every other member.
    pub(crate) fn replace_outbound_targets(
        &self,
        endpoints: &BTreeMap<ClusterNodeName, NodeEndpoint>,
    ) {
        // Retire in node order, not map order, so the cancellations a replacement causes happen in
        // the same sequence in every process.
        let kept = self.kept_targets.load();
        let mut removed = BTreeSet::new();
        for (node, target) in self.targets.load().iter() {
            let stays = match endpoints.get(node) {
                Some(endpoint) => *endpoint == target.endpoint,
                None => kept.contains(node),
            };
            if !stays {
                removed.insert(node.clone());
            }
        }
        for node in removed {
            self.remove_target(&node);
        }

        for (node, endpoint) in endpoints {
            let outbound = self.install_outbound_target(
                node.clone(),
                endpoint.clone(),
                OutboundDial::Advertised,
            );
            self.ensure_preconnected_slots(&outbound);
        }
        self.prune_links();
    }

    /// Makes `kept` the nodes whose target stays although membership does not hold them live. Each
    /// keeps the target it has, with its connections, and gets one at its endpoint only when it has
    /// none. A node that is kept no longer is dialled at once where it is not connected: something
    /// found it, or it is about to be retired.
    pub(crate) fn keep_outbound_targets(&self, kept: &BTreeMap<ClusterNodeName, NodeEndpoint>) {
        let preceding = self.kept_targets.load_full();
        self.kept_targets
            .store(StdArc::new(kept.keys().cloned().collect()));
        for (node, endpoint) in kept {
            self.restore_outbound_target(node.clone(), endpoint.clone());
        }
        let targets = self.targets.load();
        for node in preceding.iter() {
            if !kept.contains_key(node)
                && let Some(target) = targets.get(node)
            {
                target.redial();
            }
        }
    }

    /// Retires the target of every node `live_nodes` does not hold, unless it is kept.
    pub(crate) fn retire_departed_connections(&self, live_nodes: &BTreeSet<ClusterNodeName>) {
        self.retire_departed_relay_owners(live_nodes);
        let kept = self.kept_targets.load();
        let mut departed = BTreeSet::new();
        for (node, _) in self.targets.load().iter() {
            if !live_nodes.contains(node) && !kept.contains(node) {
                departed.insert(node.clone());
            }
        }
        for node in departed {
            self.remove_target(&node);
        }
        self.prune_links();
    }

    /// Dials every slot of `nodes` that waits to dial again as soon as the first delay after its
    /// previous dial allows: membership reports each of them live again.
    pub(crate) fn redial_returned_members(&self, nodes: &BTreeSet<ClusterNodeName>) {
        let targets = self.targets.load();
        for node in nodes {
            if let Some(target) = targets.get(node) {
                target.redial();
            }
        }
    }

    pub(crate) fn register_outbound_target(
        &self,
        node_id: ClusterNodeName,
        endpoint: NodeEndpoint,
    ) {
        let kept = self.kept_targets.load().contains(&node_id);
        let outbound = self.install_outbound_target(node_id, endpoint, OutboundDial::Advertised);
        self.ensure_preconnected_slots(&outbound);
        if kept {
            // The node is heard from again, so a delay its silence stretched is not waited out.
            outbound.redial();
        }
    }

    /// Takes `target`'s address as the one `node_id` announced for itself.
    pub(crate) fn note_announced_address(&self, node_id: &ClusterNodeName, target: &PeerTarget) {
        if let Some(registered) = self.registered_at(node_id, &target.endpoint()) {
            registered.pool.announcement.announce(target.addr);
        }
    }

    /// Takes `target`'s address as the one gossip lists `run` at.
    pub(crate) fn note_reported_address(&self, run: &ClusterNodeIdentity, target: &PeerTarget) {
        if let Some(registered) = self.registered_at(run.node_id(), &target.endpoint()) {
            registered
                .pool
                .announcement
                .report(run.incarnation(), target.addr);
        }
    }

    /// The registration of `node_id`, when it is reached at `endpoint`. An address of another
    /// endpoint says nothing about where this one leads.
    fn registered_at(
        &self,
        node_id: &ClusterNodeName,
        endpoint: &NodeEndpoint,
    ) -> Option<Arc<OutboundTarget>> {
        let targets = self.targets.load();
        let registered = targets.get(node_id)?;
        (registered.endpoint == *endpoint).then(|| registered.clone())
    }

    /// Make `endpoint` the endpoint `node_id` is reached at only when the node has none, and
    /// return the endpoint it is reached at afterwards. A registered endpoint, whichever it is,
    /// keeps its slots and connections, so a probe of an address one of the node's earlier runs
    /// advertised never moves the node away from where it runs now.
    pub(crate) fn restore_outbound_target(
        &self,
        node_id: ClusterNodeName,
        endpoint: NodeEndpoint,
    ) -> NodeEndpoint {
        loop {
            let current = self.targets.load_full();
            if let Some(registered) = current.get(&node_id) {
                return registered.endpoint.clone();
            }
            let outbound = current.new_target(&node_id, endpoint.clone(), OutboundDial::Advertised);
            let mut next = (*current).clone();
            next.peers.insert(node_id.clone(), outbound.clone());
            let observed = self.targets.compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                self.publish_link(&node_id, None);
                self.connection_changed.notify_waiters();
                self.ensure_preconnected_slots(&outbound);
                return endpoint;
            }
        }
    }

    /// Install the address a bootstrap exchange authenticated as `node_id`. An endpoint the node
    /// already has keeps how it is dialled, so a later bootstrap never narrows an advertised
    /// endpoint down to one of its addresses.
    pub(super) fn install_authenticated_target(
        &self,
        node_id: ClusterNodeName,
        target: PeerTarget,
    ) -> Arc<OutboundTarget> {
        let endpoint = target.endpoint();
        let current = self.targets.load().get(&node_id).cloned();
        if let Some(current) = current
            && current.endpoint == endpoint
        {
            return current;
        }
        self.install_outbound_target(node_id, endpoint, OutboundDial::Authenticated(target.addr))
    }

    /// Make `endpoint` the endpoint `node_id` is reached at, dialled through `dial`, and return its
    /// registration. A different endpoint replaces the registered one and cancels the slots that
    /// belonged to it. The same endpoint keeps its slots and connections, and only a different
    /// `dial` changes where the next connection goes.
    pub(super) fn install_outbound_target(
        &self,
        node_id: ClusterNodeName,
        endpoint: NodeEndpoint,
        dial: OutboundDial,
    ) -> Arc<OutboundTarget> {
        loop {
            let current = self.targets.load_full();
            let registered = current.get(&node_id);
            let outbound = if let Some(registered) = registered
                && registered.endpoint == endpoint
            {
                if registered.dial == dial {
                    return registered.clone();
                }
                Arc::new(registered.with_dial(dial))
            } else {
                if let Some(registered) = registered {
                    self.retire_target(registered);
                }
                current.new_target(&node_id, endpoint.clone(), dial)
            };
            let mut next = (*current).clone();
            next.peers.insert(node_id.clone(), outbound.clone());
            let observed = self.targets.compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                self.publish_link(&node_id, None);
                self.connection_changed.notify_waiters();
                return outbound;
            }
        }
    }

    pub(super) fn remove_target(&self, node_id: &ClusterNodeName) {
        let current = self.targets.load_full();
        let Some(target) = current.get(node_id).cloned() else {
            return;
        };
        self.retire_target(&target);
        self.withdraw_target(node_id, &target);
    }

    pub(super) fn withdraw_target(&self, node_id: &ClusterNodeName, target: &Arc<OutboundTarget>) {
        let mut current = self.targets.load_full();
        loop {
            let Some(published) = current.get(node_id) else {
                return;
            };
            // A dial-policy publication retains the exact pool lifetime under a new wrapper.
            // Only a newly created pool may survive withdrawal of this retained owner.
            if !Arc::ptr_eq(&published.pool, &target.pool) {
                return;
            }
            let mut next = (*current).clone();
            next.peers.remove(node_id);
            let observed = self.targets.compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                self.publish_link(node_id, None);
                return;
            }
            current = StdArc::clone(&observed);
        }
    }

    pub(super) fn retire_target(&self, target: &OutboundTarget) {
        for slots in target.pool.slots.iter() {
            for slot in slots.iter() {
                self.retire_slot(slot);
            }
        }
    }

    /// The published peer targets in node order. A walk that acts on every target, by retiring its
    /// slots or starting its reconnect workers, follows this order instead of the table's hash
    /// order, which a per-process seed decides, so every process acts in the same sequence.
    pub(super) fn targets_in_node_order(&self) -> BTreeMap<ClusterNodeName, Arc<OutboundTarget>> {
        self.targets
            .load()
            .iter()
            .map(|(node, target)| (node.clone(), target.clone()))
            .collect()
    }
}

#[cfg(test)]
#[path = "target_order_tests.rs"]
mod target_order_tests;

#[cfg(test)]
#[path = "target_table_tests.rs"]
mod target_table_tests;
