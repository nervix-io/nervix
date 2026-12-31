//! The cluster and schedule report a client asks for.
//!
//! Layer: control plane.
//!
//! - **Owns.** Rendering membership, leadership, the graphs this node loaded and every domain
//!   schedule as printable lines.
//! - **Depends on.** The cluster handle, the consensus observer and the node's typed status.
//! - **Must not know.** How membership or a schedule is decided, or how a graph is built.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::ResultExt as _;
use nervix_consensus::{GossipState, Observer};
use nervix_models::{
    ClusterNodeName, ClusterSchedule, ClusterStatus, DomainName, MoveId, MoveKind, MovePhase,
    NodeUnitRef, RecordedMoves, ScheduledUnit, UnderReplicatedUnit, domain_under_replicated_units,
};

use super::{node_rule_observation::NodeRuleAnnotations, session_service::SessionServiceImpl};
use crate::cluster;

/// Renders the cluster's report; `status` is what the report says of this node and its
/// under-replicated stateful units, `schedule` is the committed schedule snapshot `status` was
/// computed from, `stops` are the lines of every stopping domain, which only the stop's owner can
/// complete with what each stop waits for, `syncs` are those of every running `SYNC`, which only
/// the leader knows, and `node_rules` names the units that break a node rule.
pub(in crate::application) async fn render_cluster_status(
    cluster: &cluster::ClusterHandle,
    consensus: &Observer,
    schedule: &ClusterSchedule,
    status: &ClusterStatus,
    stops: Vec<String>,
    syncs: Vec<String>,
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
    lines.push("[graphs]".to_string());
    lines.push(render_loaded_graphs(status));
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
    lines.push("[syncs]".to_string());
    if syncs.is_empty() {
        lines.push("- none".to_string());
    } else {
        lines.extend(syncs);
    }
    lines.push(String::new());
    lines.push("[schedule]".to_string());
    let recorded = consensus.recorded_moves();
    lines.extend(render_cluster_schedule_lines(
        schedule,
        &status.under_replicated_units,
        &UnitMoves::of(&recorded.moves),
        node_rules,
    ));
    lines.push(String::new());
    lines.push("[warnings]".to_string());

    let membership = consensus.membership_nodes().await;
    let raft_ids = membership.keys().cloned().collect::<BTreeSet<_>>();
    let availability = cluster.availability_state().await;
    let health_unavailable = cluster.peer_health_snapshot().unavailable_nodes();
    let mut warnings = membership_warnings(&gossip, &availability, &raft_ids, &health_unavailable);
    if let Some(warning) = graphs_warning(status) {
        warnings.push(warning);
    }
    if warnings.is_empty() {
        lines.push("- none".to_string());
    } else {
        lines.extend(warnings);
    }

    lines.push("[cluster parameters]".to_string());
    lines.extend(super::cluster_parameters::describe_parameters(cluster, consensus).await);
    lines.join("\n")
}

/// The line that names the graphs this node loaded, and the newer revision it could not load.
fn render_loaded_graphs(status: &ClusterStatus) -> String {
    let mut line = format!("- node={}", status.node.as_str());
    match status.graphs.loaded_revision {
        Some(revision) => line.push_str(&format!(" loaded_revision={revision}")),
        None => line.push_str(" loaded_revision=none"),
    }
    if let Some(refused) = &status.graphs.refused {
        line.push_str(&format!(
            " refused_revision={} refused_domain={}",
            refused.revision,
            refused.domain.as_str()
        ));
    }
    line
}

/// What an operator has to know of the graphs this node could not load, or nothing when it runs the
/// graphs of the newest revision it installed.
fn graphs_warning(status: &ClusterStatus) -> Option<String> {
    let node = status.node.as_str();
    let Some(refused) = &status.graphs.refused else {
        return match status.graphs.loaded_revision {
            Some(_) => None,
            None => Some(format!("- node '{node}' has loaded no graph yet")),
        };
    };
    let domain = refused.domain.as_str();
    // The report is read line by line, so the reason stays on the line of its warning.
    let reason = refused.reason.replace('\n', " ");
    let warning = match status.graphs.loaded_revision {
        Some(loaded) => format!(
            "- node '{node}' still runs the graphs of runtime revision {loaded}: at revision {}, \
             domain '{domain}' does not build: {reason}",
            refused.revision
        ),
        None => format!(
            "- node '{node}' has loaded no graph: domain '{domain}' does not build: {reason}"
        ),
    };
    Some(warning)
}

fn membership_warnings(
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
    for missing in gossip_ids.difference(raft_ids) {
        lines.push(format!(
            "- gossip node '{missing}' is not present in raft membership"
        ));
    }
    for missing in raft_ids.difference(&gossip_ids) {
        lines.push(format!(
            "- raft member '{missing}' is not currently visible in gossip"
        ));
    }
    for dead in unavailable.intersection(raft_ids) {
        let source = if health_unavailable.contains(dead) {
            "application health"
        } else {
            "chitchat"
        };
        lines.push(format!(
            "- raft member '{dead}' is marked unavailable by {source}"
        ));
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
    schedule: &ClusterSchedule,
    under_replicated: &[UnderReplicatedUnit],
    moves: &UnitMoves,
    node_rules: &NodeRuleAnnotations,
) -> Vec<String> {
    if schedule.domains.is_empty() {
        return vec!["- none".to_string()];
    }

    let mut requested_by_unit = BTreeMap::new();
    for entry in under_replicated {
        requested_by_unit.insert(
            (
                &entry.domain,
                NodeUnitRef::new(entry.node.clone(), entry.unit),
            ),
            entry.requested_replicas,
        );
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
                let requested = match requested_by_unit.get(&(domain, unit_ref.clone())) {
                    Some(count) => format!(" requested_replicas={count}"),
                    None => String::new(),
                };
                lines.push(format!(
                    "- domain={} kind={} name={}{} owner={owner} replicas={}{}{}{}{}",
                    domain.as_str(),
                    node.kind().as_str(),
                    node.identifier.as_str(),
                    unit.status_field(),
                    format_schedule_status_replicas(placement),
                    requested,
                    format_ownership_transition(placement),
                    moves.fields(domain, &unit_ref),
                    node_rules.fields(domain, &unit_ref)
                ));
            }
        }
    }
    lines
}

/// Which domains currently export `nervix_placement_under_replicated_units`, so removed domains
/// drop their series once they leave the committed schedule.
#[derive(Debug, Default)]
pub(in crate::application) struct UnderReplicatedObservation {
    exported: BTreeSet<DomainName>,
}

impl SessionServiceImpl {
    pub(in crate::application) fn requested_replicas(&self) -> u32 {
        match self.inner.consensus.cluster_parameters() {
            Some(record) => u32::try_from(record.values.replica_count())
                .assured("the validated replica count fits in u32"),
            None => 0,
        }
    }

    /// Exports `nervix_placement_under_replicated_units{domain}` for every scheduled domain,
    /// computed from the same source as `SHOW CLUSTER STATUS`.
    pub(in crate::application) async fn observe_under_replicated_units(
        &self,
        observation: &mut UnderReplicatedObservation,
    ) {
        let schedule = self.inner.consensus.current_schedule().await;
        let requested_replicas = self.requested_replicas();
        let metrics = self.inner.runtime.metrics();
        let mut exported = BTreeSet::new();
        for (domain, scheduled) in &schedule.domains {
            let count = domain_under_replicated_units(domain, scheduled, requested_replicas).len();
            metrics.set_placement_under_replicated_units(domain, count);
            exported.insert(domain.clone());
        }
        for domain in observation.exported.difference(&exported) {
            metrics.remove_placement_under_replicated_units(domain);
        }
        observation.exported = exported;
    }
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
    use nervix_models::{
        ClusterNodeIncarnation, DomainName, NodeEndpoint, NodeGraphs, RefusedGraphs,
    };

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
            membership_warnings(&gossip, &availability, &membership, &BTreeSet::new()),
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
                membership_warnings(&gossip, &gossip, &membership, &health_unavailable),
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
            membership_warnings(&gossip, &availability, &membership, &membership),
            vec!["- raft member 'node-3' is marked unavailable by application health"]
        );
    }

    /// The status of `node-3`, which loaded `loaded_revision` and refused revision 9 when
    /// `refused` says so.
    fn status(loaded_revision: Option<u64>, refused: bool) -> ClusterStatus {
        let refused = if refused {
            Some(RefusedGraphs {
                revision: 9,
                domain: DomainName::parse("orders").assured("the fixture domain name is valid"),
                reason: "relay 'paid' names\nno schema".to_string(),
            })
        } else {
            None
        };
        ClusterStatus {
            node: ClusterNodeName::parse("node-3").assured("the fixture node name is valid"),
            graphs: NodeGraphs {
                loaded_revision,
                refused,
            },
            under_replicated_units: Vec::new(),
        }
    }

    #[test]
    fn a_node_that_runs_the_newest_graphs_warns_of_nothing() {
        let status = status(Some(7), false);
        assert_eq!(
            render_loaded_graphs(&status),
            "- node=node-3 loaded_revision=7"
        );
        assert_eq!(graphs_warning(&status), None);
    }

    #[test]
    fn a_node_without_graphs_names_the_domain_and_the_reason_on_one_line() {
        let refusing = status(None, true);
        assert_eq!(
            render_loaded_graphs(&refusing),
            "- node=node-3 loaded_revision=none refused_revision=9 refused_domain=orders"
        );
        assert_eq!(
            graphs_warning(&refusing).as_deref(),
            Some(
                "- node 'node-3' has loaded no graph: domain 'orders' does not build: relay \
                 'paid' names no schema"
            )
        );
        let starting = status(None, false);
        assert_eq!(
            render_loaded_graphs(&starting),
            "- node=node-3 loaded_revision=none"
        );
        assert_eq!(
            graphs_warning(&starting).as_deref(),
            Some("- node 'node-3' has loaded no graph yet")
        );
    }

    #[test]
    fn a_node_that_keeps_earlier_graphs_names_the_revision_it_runs_and_the_one_it_refused() {
        let status = status(Some(7), true);
        assert_eq!(
            graphs_warning(&status).as_deref(),
            Some(
                "- node 'node-3' still runs the graphs of runtime revision 7: at revision 9, \
                 domain 'orders' does not build: relay 'paid' names no schema"
            )
        );
    }

    #[test]
    fn schedule_lines_mark_only_under_replicated_stateful_units_beside_replicas() {
        use nervix_models::{
            AckMode, CreateDeduplicator, CreateRelay, DeduplicatorName, EntityLabels, ErrorArms,
            MaterializedRelayState, Model, NodeParametrization, NodeSchedule, ProcessorInputs,
            ProcessorKey, ProcessorOutputs, RelayName, RelayParametrization, ScheduledDomain,
            SchemaFingerprint, SchemaName, Unit, under_replicated_units,
        };
        use nonzero_ext::nonzero;

        let domain = DomainName::parse("orders").assured("fixture domain name is valid");
        let n1 = ClusterNodeName::parse("node-1").assured("fixture node name is valid");
        let n2 = ClusterNodeName::parse("node-2").assured("fixture node name is valid");
        let fp = SchemaFingerprint::from_digest([1; 32]);

        let mut raw = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: EntityLabels::default(),
                memory_request: None,
                name: RelayName::parse("raw").assured("valid"),
                schema: SchemaName::parse("row").assured("valid"),
                buffer: nonzero!(64usize),
                parametrization: RelayParametrization::Unparametrized,
                materialized_state: None,
            }),
            fp,
        );
        raw.placement
            .place_unit(Unit::SINGLE, Some(n1.clone()), vec![n1.clone()]);

        let mut latest = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: EntityLabels::default(),
                memory_request: None,
                name: RelayName::parse("latest").assured("valid"),
                schema: SchemaName::parse("row").assured("valid"),
                buffer: nonzero!(64usize),
                parametrization: RelayParametrization::Unparametrized,
                materialized_state: Some(MaterializedRelayState::LastByTimestamp),
            }),
            fp,
        );
        latest
            .placement
            .place_unit(Unit::SINGLE, Some(n1.clone()), vec![n1.clone()]);

        let mut dedup = NodeSchedule::new(
            Model::Deduplicator(CreateDeduplicator {
                labels: EntityLabels::default(),
                memory_request: None,
                name: DeduplicatorName::parse("ledger").assured("valid"),
                from: ProcessorInputs::new(
                    vec![RelayName::parse("raw").assured("valid")],
                    Vec::new(),
                ),
                output_routes: ProcessorOutputs::single(RelayName::parse("out").assured("valid")),
                parametrized_by: NodeParametrization::Unparametrized,
                deduplicate_on: ProcessorKey {
                    schema: SchemaName::parse("key").assured("valid"),
                    inherit: None,
                    assignments: Vec::new(),
                },
                max_time: "1m".to_string(),
                mode: AckMode::default(),
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: ErrorArms::default(),
            }),
            fp,
        );
        dedup
            .placement
            .place_unit(Unit::SINGLE, Some(n1.clone()), vec![n1.clone(), n2]);

        let scheduled = ScheduledDomain::new(domain.clone(), vec![raw, latest, dedup], Vec::new());
        let mut schedule = ClusterSchedule::default();
        schedule.domains.insert(domain, scheduled);

        let no_moves = UnitMoves::of(&RecordedMoves::default());
        let under_one = under_replicated_units(&schedule, 1);
        let lines_one = render_cluster_schedule_lines(
            &schedule,
            &under_one,
            &no_moves,
            &NodeRuleAnnotations::default(),
        );
        assert_eq!(
            lines_one,
            vec![
                "- domain=orders kind=relay name=raw owner=node-1 replicas=-",
                "- domain=orders kind=relay name=latest owner=node-1 replicas=- \
                 requested_replicas=1",
                "- domain=orders kind=deduplicator name=ledger owner=node-1 replicas=node-2",
            ]
        );

        let under_two = under_replicated_units(&schedule, 2);
        let lines_two = render_cluster_schedule_lines(
            &schedule,
            &under_two,
            &no_moves,
            &NodeRuleAnnotations::default(),
        );
        assert_eq!(
            lines_two,
            vec![
                "- domain=orders kind=relay name=raw owner=node-1 replicas=-",
                "- domain=orders kind=relay name=latest owner=node-1 replicas=- \
                 requested_replicas=2",
                "- domain=orders kind=deduplicator name=ledger owner=node-1 replicas=node-2 \
                 requested_replicas=2",
            ]
        );
    }
}
