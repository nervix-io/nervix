//! The cluster and schedule report a client asks for.
//!
//! Layer: control plane.
//!
//! - **Owns.** Rendering membership, leadership and every domain schedule as printable lines.
//! - **Depends on.** The cluster handle and the consensus observer.
//! - **Must not know.** How membership or a schedule is decided.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_consensus::{GossipState, Observer};
use nervix_models::{
    ClusterNodeName, DomainName, MoveId, MoveKind, MovePhase, NodeUnitRef, RecordedMoves,
    ScheduledUnit,
};

use super::node_rule_observation::NodeRuleAnnotations;
use crate::cluster;

/// Renders the cluster's report; `stops` are the lines of every stopping domain, which only the
/// stop's owner can complete with what each stop waits for, and `node_rules` names the units
/// that break a node rule.
pub(in crate::application) async fn render_cluster_status(
    cluster: &cluster::ClusterHandle,
    consensus: &Observer,
    stops: Vec<String>,
    node_rules: &NodeRuleAnnotations,
) -> String {
    let gossip = cluster.gossip_state().await;
    let mut lines = Vec::new();

    lines.push("[chitchat]".to_string());
    lines.extend(cluster.status_lines().await);
    lines.push(String::new());
    lines.push("[raft]".to_string());
    lines.extend(consensus.status_lines().await);
    lines.push(String::new());
    lines.push("[interconnect]".to_string());
    lines.extend(cluster.interconnect_status_section());
    lines.push(String::new());
    lines.push("[domains]".to_string());
    lines.extend(consensus.domain_status_lines().await);
    lines.push(String::new());
    lines.push("[stops]".to_string());
    if stops.is_empty() {
        lines.push("- none".to_string());
    } else {
        lines.extend(stops);
    }
    lines.push(String::new());
    lines.push("[schedule]".to_string());
    let recorded = consensus.recorded_moves();
    lines.extend(render_cluster_schedule_lines(
        &consensus.current_schedule().await,
        &UnitMoves::of(&recorded.moves),
        node_rules,
    ));
    lines.push(String::new());
    lines.push("[warnings]".to_string());

    let membership = consensus.membership_nodes().await;
    let raft_ids = membership.keys().cloned().collect::<BTreeSet<_>>();
    let availability = cluster.availability_state().await;
    let health_unavailable = cluster.peer_health_snapshot().unavailable_nodes();
    lines.extend(render_membership_warnings(
        &gossip,
        &availability,
        &raft_ids,
        &health_unavailable,
    ));

    lines.push("[cluster parameters]".to_string());
    lines.extend(super::cluster_parameters::describe_parameters(cluster, consensus).await);
    lines.join("\n")
}

fn render_membership_warnings(
    gossip: &GossipState,
    availability: &GossipState,
    raft_ids: &BTreeSet<ClusterNodeName>,
    health_unavailable: &BTreeSet<ClusterNodeName>,
) -> Vec<String> {
    let gossip_ids = gossip
        .live_nodes
        .iter()
        .map(|node| node.node_id.clone())
        .collect::<BTreeSet<_>>();
    let unavailable = &availability.dead_node_ids;
    let mut lines = Vec::new();
    let mut warned = false;
    for missing in gossip_ids.difference(raft_ids) {
        warned = true;
        lines.push(format!(
            "- gossip node '{missing}' is not present in raft membership"
        ));
    }
    for missing in raft_ids.difference(&gossip_ids) {
        warned = true;
        lines.push(format!(
            "- raft member '{missing}' is not currently visible in gossip"
        ));
    }
    for dead in unavailable.intersection(raft_ids) {
        warned = true;
        let source = if health_unavailable.contains(dead) {
            "application health"
        } else {
            "chitchat"
        };
        lines.push(format!(
            "- raft member '{dead}' is marked unavailable by {source}"
        ));
    }
    if !warned {
        lines.push("- none".to_string());
    }

    lines
}

/// The recorded move each unit takes part in, by domain and unit.
#[derive(Debug, Default)]
struct UnitMoves(BTreeMap<DomainName, BTreeMap<NodeUnitRef, UnitMoveFields>>);

/// What a unit's line shows of the recorded move it takes part in.
#[derive(Debug, Clone, Copy)]
struct UnitMoveFields {
    id: MoveId,
    kind: MoveKind,
    phase: MovePhase,
}

impl UnitMoves {
    fn of(recorded: &RecordedMoves) -> Self {
        let mut moves = Self::default();
        for (id, record) in recorded.iter() {
            let domain = moves.0.entry(record.domain.clone()).or_default();
            for (unit, unit_move) in &record.units {
                domain.insert(
                    unit.clone(),
                    UnitMoveFields {
                        id: *id,
                        kind: unit_move.kind,
                        phase: record.phase,
                    },
                );
            }
        }
        moves
    }

    /// The fields of the move `unit` of `domain` takes part in, or nothing when it takes part in
    /// none.
    fn fields(&self, domain: &DomainName, unit: &NodeUnitRef) -> String {
        let Some(fields) = self.0.get(domain).and_then(|units| units.get(unit)) else {
            return String::new();
        };
        format!(
            " move={} move_kind={} move_phase={}",
            fields.id,
            fields.kind.as_ref(),
            fields.phase.as_ref()
        )
    }
}

fn render_cluster_schedule_lines(
    schedule: &nervix_models::ClusterSchedule,
    moves: &UnitMoves,
    node_rules: &NodeRuleAnnotations,
) -> Vec<String> {
    if schedule.domains.is_empty() {
        return vec!["- none".to_string()];
    }

    let mut lines = Vec::new();
    for (domain, scheduled) in &schedule.domains {
        if scheduled.schedule.nodes.is_empty() {
            lines.push(format!("- domain={} nodes=none", domain.as_str()));
            continue;
        }

        // One line per unit: a node without partitions keeps its one line, and each partition of
        // a partitioned relay names its own owner and replicas. A declaration nothing executes,
        // such as a schema, has no units and one line that names no node.
        for placed in scheduled.nodes() {
            let node = placed.node;
            if node.kind() == nervix_models::ModelKind::Parametrizer {
                continue;
            }
            if !node.kind().is_schedulable() {
                lines.push(format!(
                    "- domain={} kind={} name={} owner=- replicas=-",
                    domain.as_str(),
                    node.kind().as_str(),
                    node.identifier.as_str(),
                ));
                continue;
            }
            for (unit, placement) in &placed.placement.units {
                let owner = match placed.unit_execution_node(*unit) {
                    Some(owner) => owner.as_str(),
                    None => "-",
                };
                let unit_ref = NodeUnitRef::new(node.identity(), *unit);
                lines.push(format!(
                    "- domain={} kind={} name={}{} owner={owner} replicas={}{}{}{}",
                    domain.as_str(),
                    node.kind().as_str(),
                    node.identifier.as_str(),
                    unit.status_field(),
                    format_schedule_status_replicas(placement),
                    format_ownership_transition(placement),
                    moves.fields(domain, &unit_ref),
                    node_rules.fields(domain, &unit_ref)
                ));
            }
        }
    }
    lines
}

fn format_schedule_status_replicas(unit: &ScheduledUnit) -> String {
    let replicas = unit.replica_nodes();
    if replicas.is_empty() {
        "-".to_string()
    } else {
        replicas
            .iter()
            .map(|node| node.as_str())
            .collect::<Vec<_>>()
            .join(",")
    }
}

fn format_ownership_transition(unit: &ScheduledUnit) -> String {
    let Some(transition) = unit.ownership_transition.as_ref() else {
        return String::new();
    };
    let mut rendered = format!(
        " transition_from={} state_recovery={}",
        transition.source,
        transition.state_recovery.as_ref()
    );
    if !transition.resets.is_empty() {
        rendered.push_str(" resets=");
        rendered.push_str(
            &transition
                .resets
                .iter()
                .map(|reset| format!("{}:{}", reset.component.as_ref(), reset.cause.as_ref()))
                .collect::<Vec<_>>()
                .join(","),
        );
    }
    rendered
}

#[cfg(test)]
mod tests {
    use nervix_consensus::GossipNode;
    use nervix_models::{ClusterNodeIncarnation, NodeEndpoint};

    use super::*;

    fn peer() -> GossipNode {
        GossipNode {
            licensing: None,
            parameters: None,
            node_id: ClusterNodeName::parse("node-3").expect("valid peer name"),
            incarnation: ClusterNodeIncarnation::new(7),
            terminating: false,
            client_url: None,
            console_url: None,
            interconnect_endpoint: Some(NodeEndpoint::new("127.0.0.1", 33015)),
            prerequisites: None,
        }
    }

    #[test]
    fn membership_warnings_preserve_a_health_retained_peer() {
        let peer = peer();
        let membership = BTreeSet::from([peer.node_id.clone()]);
        let gossip = GossipState {
            live_nodes: Vec::new(),
            dead_node_ids: membership.clone(),
            dead_node_identities: BTreeSet::from([peer.identity()]),
        };
        let availability = GossipState {
            live_nodes: vec![peer],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: gossip.dead_node_identities.clone(),
        };
        assert_eq!(
            render_membership_warnings(&gossip, &availability, &membership, &BTreeSet::new()),
            vec!["- raft member 'node-3' is not currently visible in gossip"]
        );
    }

    #[test]
    fn membership_warnings_report_each_effective_unavailability_owner() {
        let peer = peer();
        let membership = BTreeSet::from([peer.node_id.clone()]);
        let gossip = GossipState {
            live_nodes: Vec::new(),
            dead_node_ids: membership.clone(),
            dead_node_identities: BTreeSet::from([peer.identity()]),
        };
        for (health_unavailable, owner) in [
            (BTreeSet::new(), "chitchat"),
            (membership.clone(), "application health"),
        ] {
            assert_eq!(
                render_membership_warnings(&gossip, &gossip, &membership, &health_unavailable),
                vec![
                    "- raft member 'node-3' is not currently visible in gossip".to_string(),
                    format!("- raft member 'node-3' is marked unavailable by {owner}"),
                ]
            );
        }
    }

    #[test]
    fn membership_warnings_report_health_exclusion_of_a_gossip_live_peer() {
        let peer = peer();
        let membership = BTreeSet::from([peer.node_id.clone()]);
        let gossip = GossipState {
            live_nodes: vec![peer.clone()],
            dead_node_ids: BTreeSet::new(),
            dead_node_identities: BTreeSet::new(),
        };
        let availability = GossipState {
            live_nodes: vec![peer],
            dead_node_ids: membership.clone(),
            dead_node_identities: BTreeSet::new(),
        };
        assert_eq!(
            render_membership_warnings(&gossip, &availability, &membership, &membership),
            vec!["- raft member 'node-3' is marked unavailable by application health"]
        );
    }
}
