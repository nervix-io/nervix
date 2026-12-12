//! This node's failure detection: the health rounds that tell the transport which peers are live and
//! probe every peer and committed member.
//!
//! Layer: control plane.
//! - **Owns.** The cadence of the health rounds, the live set and the outbound and kept targets each
//!   round publishes to the transport, and recording what each round's probes find.
//! - **Depends on.** The committed members, gossip's view and the run probes through the cluster
//!   handle, the transport's targets and probes, and the token the runtime's stop leaves to it.
//! - **Must not know.** What availability, a loss verdict or placement makes of a probe, or what the
//!   transport ends for a peer a round leaves out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns this node's failure detection")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::ControlFlow,
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_consensus::{Observer, RecordedMember};
use nervix_interconnect::{HealthProbeAnswer, Transport};
use nervix_models::{ClusterNodeName, NodeEndpoint};
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    task::{self, JoinHandle},
    time::sleep,
};

use super::member_probes::{EndedProbe, ScheduledProbe, UnlistedMembers};
use crate::{
    ConfiguredFaultInjection,
    cluster::{self, ClusterHandle},
};

/// The task that runs this node's health rounds until the runtime has stopped.
pub(super) struct FailureDetection {
    pub(super) interconnect: Transport,
    pub(super) cluster: Arc<ClusterHandle>,
    pub(super) consensus: Observer,
    pub(super) local_node_id: ClusterNodeName,
    /// Whether this node still waits to reach a bootstrap peer, until which a round publishes no
    /// live set and no outbound targets.
    pub(super) awaiting_initial_bootstrap_peer: bool,
    /// How long the first round waits after the node starts.
    pub(super) startup_delay: Duration,
    /// How long the next round waits after one ends, unless gossip changes first.
    pub(super) cadence: Duration,
    /// Ends the rounds once the runtime has stopped.
    pub(super) shutdown: CancellationToken,
    pub(super) fault_injection: ConfiguredFaultInjection,
}

/// One live peer whose advertised interconnect endpoint this health round can reach.
struct ReachablePeer {
    node_id: ClusterNodeName,
    endpoint: NodeEndpoint,
}

/// The probes one round sends, and the committed members their results are recorded against.
struct PublishedRound {
    recorded_members: BTreeMap<ClusterNodeName, RecordedMember>,
    probes: Vec<ScheduledProbe>,
}

impl FailureDetection {
    pub(super) fn spawn(self) -> JoinHandle<()> {
        task::spawn(async move { self.run().await })
    }

    async fn run(mut self) {
        let mut topology = self.cluster.subscribe_live_node_states().await;
        if self
            .shutdown
            .run_until_cancelled(nervix_primitives::expect_lint!(
                nervix::undeclared_timer,
                "Delays the first pass by one gossip interval. https://app.clickup.com/t/86bd9gp8d",
                sleep(self.startup_delay)
            ))
            .await
            .is_none()
        {
            return;
        }
        loop {
            task::consume_budget().await;
            if self.shutdown.is_cancelled() {
                break;
            }
            if self
                .shutdown
                .run_until_cancelled(
                    self.fault_injection
                        .hold_health_round_if_armed(&self.local_node_id),
                )
                .await
                .is_none()
            {
                break;
            }
            drop(topology.borrow_and_update());
            let round = self.publish_round().await;
            if self.record_probes(round).await.is_break() {
                return;
            }
            nervix_primitives::select! {
                _ = self.shutdown.cancelled() => break,
                changed = topology.changed() => {
                    changed.assured(
                        "the cluster handle retains its Chitchat state sender for the server lifetime",
                    );
                }
                _ = nervix_primitives::declare_timer!(silence, "Sends peer health probes on the heartbeat schedule or when gossip reports a membership change", sleep(self.cadence)) => {}
            }
        }
    }

    /// Publishes this round's live set and targets to the transport, and returns the probes the
    /// round sends.
    async fn publish_round(&mut self) -> PublishedRound {
        let recorded_members = self.consensus.recorded_members();
        self.cluster.follow_member_runs(
            &recorded_members
                .iter()
                .filter(|(member, _)| **member != self.local_node_id)
                .map(|(member, recorded)| (member.clone(), recorded.run))
                .collect(),
        );
        let gossip = self.cluster.gossip_state().await;
        let mut probed_nodes = gossip
            .live_nodes
            .into_iter()
            .map(|node| (node.node_id.clone(), node))
            .collect::<BTreeMap<_, _>>();
        let previous_health = self.cluster.peer_health_snapshot();
        let known_nodes = self.cluster.known_nodes().await;
        let known_nodes = self.fault_injection.withhold_gossip_peers(
            &self.local_node_id,
            &mut probed_nodes,
            known_nodes,
        );
        // Members gossip gives no health target: each is probed at the endpoint gossip last
        // knew for it, or the one the committed membership records.
        let unlisted_members = UnlistedMembers::of(
            &recorded_members,
            &self.local_node_id,
            &probed_nodes,
            &known_nodes,
            |node| previous_health.retains_known_node(node),
        );
        for (node_id, node) in known_nodes {
            if !probed_nodes.contains_key(&node_id) && previous_health.retains_known_node(&node) {
                probed_nodes.insert(node_id, node);
            }
        }
        let mut live_node_ids = probed_nodes.keys().cloned().collect::<BTreeSet<_>>();
        // A peer whose interconnect endpoint has never been discovered is neither
        // observable nor reachable. A previously established target stays reachable
        // while application health determines whether a gossip miss is a real failure.
        let mut reachable_peers = Vec::new();
        let mut health_endpoints = Vec::new();
        for node in probed_nodes.into_values() {
            if node.node_id == self.local_node_id {
                continue;
            }
            let identity = node.identity();
            let Some(endpoint) = node.interconnect_endpoint else {
                continue;
            };
            health_endpoints.push(cluster::PeerHealthEndpoint::new(identity, endpoint.clone()));
            reachable_peers.push(ReachablePeer {
                node_id: node.node_id,
                endpoint,
            });
        }
        let health_targets = self
            .cluster
            .replace_peer_health_endpoints(health_endpoints, &live_node_ids)
            .into_iter()
            .map(|target| (target.node_id().clone(), target))
            .collect::<BTreeMap<_, _>>();

        // Every peer is dialled at the endpoint it advertised. The transport resolves that
        // endpoint for each connection attempt, inside the attempt's setup deadline, so a
        // name that does not resolve fails the probe as an unreachable peer would.
        let mut outbound_targets = BTreeMap::new();
        let mut scheduled_probes = Vec::new();
        for peer in reachable_peers {
            let Some(health_target) = health_targets.get(&peer.node_id).cloned() else {
                continue;
            };
            outbound_targets.insert(peer.node_id.clone(), peer.endpoint);
            scheduled_probes.push(ScheduledProbe {
                node_id: peer.node_id,
                target: Some(health_target),
            });
        }
        // A member whose recorded run answers is live whatever gossip says of it, so it
        // keeps its target and its connections like any other. So is a member whose
        // recorded run this node has not probed yet, until the probe of that run ends: a
        // node that has just started, or whose member has just recorded another run, has
        // no evidence that the run is gone, and leaving the member out would end every
        // exchange it has open with this node, a relay batch this node already took from it
        // among them. Any other member gossip does not list, and one not probed yet, keeps
        // a target its probe travels by, at the endpoint it has.
        let present_members = self
            .cluster
            .present_runs()
            .into_iter()
            .map(|run| run.node_id().clone())
            .collect::<BTreeSet<_>>();
        let unprobed_members = self
            .cluster
            .unprobed_runs()
            .into_iter()
            .map(|run| run.node_id().clone())
            .collect::<BTreeSet<_>>();
        let mut unanswering_members = BTreeMap::new();
        for (member, endpoint) in unlisted_members.into_endpoints() {
            if present_members.contains(&member) {
                live_node_ids.insert(member.clone());
                outbound_targets.insert(member.clone(), endpoint);
            } else {
                if unprobed_members.contains(&member) {
                    live_node_ids.insert(member.clone());
                }
                unanswering_members.insert(member.clone(), endpoint);
            }
            scheduled_probes.push(ScheduledProbe {
                node_id: member,
                target: None,
            });
        }
        if !outbound_targets.is_empty() {
            self.awaiting_initial_bootstrap_peer = false;
        }
        self.interconnect
            .keep_outbound_targets(&unanswering_members);
        if !self.awaiting_initial_bootstrap_peer {
            self.interconnect.replace_live_nodes(&live_node_ids);
            self.fault_injection
                .observe_published_live_targets(&self.local_node_id, &live_node_ids);
            self.interconnect
                .replace_outbound_targets(&outbound_targets);
        }
        PublishedRound {
            recorded_members,
            probes: scheduled_probes,
        }
    }

    /// Waits for every probe of `round` to end and records what each found, or breaks once the
    /// runtime has stopped.
    async fn record_probes(&self, round: PublishedRound) -> ControlFlow<()> {
        let PublishedRound {
            recorded_members,
            probes,
        } = round;
        // One round probes every peer together: each peer's management connection
        // reserves streams of its own for health probes.
        let probe_results = probes
            .into_iter()
            .map(|probe| probe.send(self.interconnect.clone()))
            .collect::<FuturesUnordered<_>>();
        tokio::pin!(probe_results);
        // Let each bounded probe finish even when gossip publishes another update.
        // Cancelling the round on every update can indefinitely hide an unreachable
        // peer's one-second timeout. Publication checks the current incarnation and
        // endpoint, so a result superseded by discovery is still discarded.
        loop {
            task::consume_budget().await;
            nervix_primitives::select! {
                _ = self.shutdown.cancelled() => return ControlFlow::Break(()),
                result = probe_results.next() => match result {
                    Some(EndedProbe {
                        probe,
                        answered,
                        observed_at,
                    }) => {
                        if let Some(recorded) = recorded_members.get(&probe.node_id) {
                            self.cluster.record_run_probe(
                                &probe.node_id,
                                recorded.run,
                                &HealthProbeAnswer::of(&answered),
                                observed_at,
                            );
                        }
                        if let Some(target) = probe.target {
                            self.cluster
                                .record_peer_health_result(
                                    cluster::PeerHealthProbeResult::of_probe(
                                        target,
                                        answered,
                                        observed_at,
                                    ),
                                )
                                .await;
                        }
                    }
                    None => return ControlFlow::Continue(()),
                }
            }
        }
    }
}
