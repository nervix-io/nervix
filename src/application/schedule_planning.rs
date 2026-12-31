//! Immutable cluster inputs for synchronous domain-schedule planning.
//!
//! Layer: control plane.
//!
//! - **Owns.** Capturing one membership, liveness, eligibility and scheduler-policy snapshot, the
//!   room each server has for a change that is planned by it, the graph of the committed Models such
//!   a plan reads, and the plan of a transaction whose every step is scheduled from one snapshot.
//! - **Depends on.** Cluster observation, consensus topology, the servers' readings of their memory,
//!   the registry view of the runtime admission, and the registry's scheduler and transaction
//!   planner.
//! - **Must not know.** Transaction syntax, persistence, runtime activation or commit progress.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_consensus::{
    CountedNodes, DomainChange, DomainPlanningInputs, DomainReadConflict, DomainReads,
    ScheduleTopologyInputs, TransactionScheduleEligibility,
};
use nervix_models::{
    CanonicalImpactSet, ChangeDependencies, ClusterNodeIdentity, ClusterNodeName, DomainName,
    DomainSchedule, EntityLabels, ImpactAttribution, ImpactNodeCoverage, InspectedNodeMemory,
    MemoryAssessment, ModelIndex, ModelKind, OwnershipMoveImpact, PlannedServerRoom, ResourceName,
    ScheduledDomain, Statement,
};
use sorted_vec::SortedSet;
use thiserror::Error;

use super::{
    member_runs::MemberRuns,
    ownership_handoff::{
        planned_handoff_dependencies, planned_ownership_moves, planned_relocation_count,
        prefer_former_owners_as_replicas,
    },
    session_service::SessionServiceImpl,
};
use crate::{
    cluster::RunEvidence,
    registry::{
        ActiveGraph, MemoryPlacement, PlannedChange, PlannedTransaction, Registry, RegistryError,
        ServerMemory, StandingNodeRules, TransactionPlanningError, TransactionPlanningSnapshot,
        TransactionScheduleDecision,
    },
};

/// A domain schedule computed from a candidate graph, with how many runtime nodes it moves off
/// the node that owns them today.
pub(in crate::application) struct PreparedDomainSchedule {
    pub(in crate::application) schedule: Option<ScheduledDomain>,
    pub(in crate::application) relocations: usize,
    /// What the schedule depends on besides the records that installing it writes.
    pub(in crate::application) depends_on: ChangeDependencies,
    pub(in crate::application) inputs: DomainPlanningInputs,
    pub(in crate::application) planning: DomainSchedulePlanningSnapshot,
}

impl PreparedDomainSchedule {
    /// The change of the Models that installs this schedule.
    pub(in crate::application) fn model_change(&self) -> DomainChange {
        let change = self.inputs.model_change(self.schedule.as_ref());
        self.inputs.depending_on(change, &self.depends_on)
    }

    /// This schedule as what a step of a transaction decides that starts from `current`, with every
    /// move from there attributed to `attribution`.
    pub(in crate::application) fn into_step_decision(
        self,
        current: Option<&ScheduledDomain>,
        attribution: &ImpactAttribution,
    ) -> TransactionScheduleDecision {
        let ownership_moves = planned_ownership_moves(current, self.schedule.as_ref())
            .into_iter()
            .map(|moved| OwnershipMoveImpact {
                node: ImpactNodeCoverage::all_executions(moved.entity),
                unit: moved.unit,
                source: moved.former_owner,
                destination: moved.destination,
                attribution: attribution.clone(),
            });
        TransactionScheduleDecision {
            schedule: self.schedule,
            ownership_moves: CanonicalImpactSet::new(ownership_moves),
            depends_on: self.depends_on,
        }
    }
}

#[derive(Debug, Error)]
pub(in crate::application) enum SchedulePlanningStale {
    /// Something committed that the plan read changed.
    #[error("{0}")]
    Read(DomainReadConflict),
    /// This node's own evidence about a run the plan uses changed.
    #[error("domain '{}' scheduling eligibility changed while the plan was pending", .domain.as_str())]
    Eligibility { domain: DomainName },
}

#[derive(Clone, Copy)]
enum SchedulePlanningMode {
    Sticky,
    #[cfg(feature = "testing")]
    Random,
}

impl SchedulePlanningMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Sticky => "sticky",
            #[cfg(feature = "testing")]
            Self::Random => "random",
        }
    }

    #[cfg(feature = "testing")]
    const fn scheduler_mode(self) -> crate::registry::SchedulerMode {
        match self {
            Self::Sticky => crate::registry::SchedulerMode::Sticky,
            Self::Random => crate::registry::SchedulerMode::Random,
        }
    }
}

/// Immutable cluster inputs used by the synchronous schedule decision.
///
/// The control plane captures membership, liveness and eligibility once. A transaction planner can
/// then prepare every ordered step without observing a different cluster between steps.
#[derive(Clone)]
pub(in crate::application) struct DomainSchedulePlanningSnapshot {
    domain: DomainName,
    /// The committed topology the plan was captured under, which its publication fence compares.
    topology: ScheduleTopologyInputs,
    live_identities: BTreeSet<ClusterNodeIdentity>,
    /// Captured process state for diagnostics, independent of the placement publication fence.
    terminating_node_ids: BTreeSet<ClusterNodeName>,
    placement_candidate_identities: BTreeSet<ClusterNodeIdentity>,
    live_voters: SortedSet<ClusterNodeName>,
    cluster_nodes: SortedSet<ClusterNodeName>,
    /// The committed record of every live voter's current incarnation: its capacity claim and
    /// the facts node rules select by.
    records: std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord>,
    replica_count: usize,
    mode: SchedulePlanningMode,
    /// Whether the domain executes, so that a change its running units would break is refused
    /// rather than planned.
    executing: bool,
    /// How the committed schedule stands against the node rules of the committed graph: a breach it
    /// already holds refuses no change, which did not cause it.
    standing_rules: StandingNodeRules,
    /// The room every live voter reported, once it was asked for. A change planned with it places
    /// what it adds by the memory it needs, and can be assessed by what it adds to each server.
    server_rooms: Option<BTreeMap<ClusterNodeName, PlannedServerRoom>>,
}

/// Where a domain's units can run, as the committed topology and the member runs placement counts
/// on show it. Unlike a planning snapshot it reads no cluster parameter.
struct DomainPlacementView {
    live_identities: BTreeSet<ClusterNodeIdentity>,
    placement_candidate_identities: BTreeSet<ClusterNodeIdentity>,
    terminating_node_ids: BTreeSet<ClusterNodeName>,
    live_voters: SortedSet<ClusterNodeName>,
    cluster_nodes: SortedSet<ClusterNodeName>,
    records: std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord>,
}

impl DomainPlacementView {
    fn capture(evidence: &RunEvidence, inputs: &DomainPlanningInputs) -> Self {
        let topology = inputs.topology();
        let member_runs = MemberRuns::of(topology, evidence);
        Self {
            live_identities: member_runs.voter_identities(),
            placement_candidate_identities: member_runs.open_identities(),
            terminating_node_ids: member_runs.terminating_voters(),
            live_voters: member_runs.voters().cloned().collect(),
            cluster_nodes: member_runs.candidates().cloned().collect(),
            records: member_runs.current_records(topology),
        }
    }
}

impl DomainSchedulePlanningSnapshot {
    pub(in crate::application) fn prepare(
        &self,
        inputs: &DomainPlanningInputs,
        domain: &DomainName,
        graph: Option<ActiveGraph>,
        current: Option<&ScheduledDomain>,
    ) -> Result<PreparedDomainSchedule, Report<RegistryError>> {
        self.prepare_observed(inputs, domain, graph, current, None)
    }

    pub(in crate::application) fn prepare_observed(
        &self,
        inputs: &DomainPlanningInputs,
        domain: &DomainName,
        graph: Option<ActiveGraph>,
        current: Option<&ScheduledDomain>,
        observed: Option<&nervix_models::PartitionTopology>,
    ) -> Result<PreparedDomainSchedule, Report<RegistryError>> {
        self.prepare_partition_topology(inputs, domain, graph, current, observed, None)
    }

    /// Installs captured coordinates before restored state is staged. Subsequent live decisions
    /// use the installed schedule and observation path normally.
    pub(in crate::application) fn prepare_restored(
        &self,
        inputs: &DomainPlanningInputs,
        domain: &DomainName,
        graph: Option<ActiveGraph>,
        current: Option<&ScheduledDomain>,
        snapshot: Option<&nervix_models::PartitionTopologySnapshot>,
    ) -> Result<PreparedDomainSchedule, Report<RegistryError>> {
        self.prepare_partition_topology(
            inputs,
            domain,
            graph,
            current,
            snapshot.map(|snapshot| &snapshot.topology),
            snapshot,
        )
    }

    fn prepare_partition_topology(
        &self,
        inputs: &DomainPlanningInputs,
        domain: &DomainName,
        graph: Option<ActiveGraph>,
        current: Option<&ScheduledDomain>,
        observed: Option<&nervix_models::PartitionTopology>,
        restored: Option<&nervix_models::PartitionTopologySnapshot>,
    ) -> Result<PreparedDomainSchedule, Report<RegistryError>> {
        let empty = nervix_models::PartitionTopology::default();
        let topology = match (observed, current) {
            (Some(topology), _) => topology,
            (None, Some(current)) => &current.schedule.partition_topology,
            (None, None) => &empty,
        };
        let mut judged = BTreeSet::new();
        let unread = BTreeMap::new();
        let schedule = match graph {
            Some(graph) => {
                let mut schedule = graph.schedule_for_domain_with_topology(
                    crate::registry::DomainSchedulingInputs {
                        domain,
                        cluster_nodes: &self.cluster_nodes,
                        replica_count: self.replica_count,
                        existing: current,
                        records: &self.records,
                        // What an input observed is published without a preview. Every other change
                        // is planned again from the same committed inputs, by the statement that
                        // was queued, by its inspection and by its commit.
                        memory: Some(MemoryPlacement {
                            servers: ServerMemory {
                                rooms: self.server_rooms.as_ref().unwrap_or(&unread),
                                base: inputs.scheduled(),
                                live_nodes: &self.live_voters,
                            },
                            previewed: observed.is_none(),
                        }),
                    },
                    #[cfg(feature = "testing")]
                    self.mode.scheduler_mode(),
                    topology,
                    restored,
                )?;
                let schedulable_set = self.cluster_nodes.iter().cloned().collect::<BTreeSet<_>>();
                let targets = crate::application::scheduling::UnitTargets::of_graph(
                    &graph,
                    domain,
                    &self.records,
                    schedulable_set,
                )?;
                preserve_existing_schedule_for_change(
                    current,
                    &mut schedule,
                    &self.live_voters,
                    &targets,
                    self.executing && restored.is_none(),
                );
                if self.executing {
                    let candidates = self.cluster_nodes.iter().cloned().collect();
                    let judgement = graph.judge_node_rules(
                        domain,
                        &schedule,
                        &self.records,
                        &candidates,
                        crate::registry::ScheduleActivity::Executing,
                    )?;
                    if let Some(refusal) = judgement.new_breach(domain, &self.standing_rules) {
                        return Err(refusal);
                    }
                    judged = judgement.units_constrained_otherwise(&self.standing_rules);
                }
                Some(schedule)
            }
            None => None,
        };
        let relocations = planned_relocation_count(current, schedule.as_ref());
        let mut depends_on = planned_handoff_dependencies(current, schedule.as_ref());
        depends_on.units.extend(judged);
        Ok(PreparedDomainSchedule {
            schedule,
            relocations,
            depends_on,
            inputs: inputs.clone(),
            planning: self.clone(),
        })
    }

    /// The plan of `statements` from `captured`, with every step scheduled from this snapshot, and
    /// what `inspect` makes of the Models and resources they leave.
    pub(in crate::application) fn plan_transaction<T>(
        &self,
        inputs: &DomainPlanningInputs,
        captured: TransactionPlanningSnapshot,
        statements: &[Statement],
        allow_incomplete_final_model_run: bool,
        inspect: impl FnOnce(&ModelIndex, &BTreeMap<ResourceName, EntityLabels>) -> T,
    ) -> Result<(PlannedTransaction, T), Report<TransactionPlanningError>> {
        Registry::plan_transaction_captured(
            captured,
            statements,
            0,
            allow_incomplete_final_model_run,
            |graph, current, attribution| {
                let prepared = self.prepare(inputs, inputs.domain(), graph, current)?;
                Ok(prepared.into_step_decision(current, attribution))
            },
            inspect,
        )
    }

    /// This snapshot with the `rooms` its servers had for graph data when they were asked.
    pub(in crate::application) fn with_server_rooms(
        mut self,
        rooms: BTreeMap<ClusterNodeName, PlannedServerRoom>,
    ) -> Self {
        self.server_rooms = Some(rooms);
        self
    }

    /// What a change of the schedule `base` that leaves `graph` and `schedule` adds to the memory
    /// of the servers. Absent when their room was not read.
    pub(in crate::application) fn assess_memory(
        &self,
        base: Option<&ScheduledDomain>,
        graph: Option<&ActiveGraph>,
        schedule: Option<&ScheduledDomain>,
    ) -> Result<Option<MemoryAssessment>, Report<RegistryError>> {
        let Some(rooms) = &self.server_rooms else {
            return Ok(None);
        };
        let (Some(graph), Some(scheduled)) = (graph, schedule) else {
            return Ok(Some(MemoryAssessment {
                nodes: Vec::new(),
                servers: rooms.clone(),
                crowded: Vec::new(),
            }));
        };
        let assessment = graph.assess_memory(
            &self.domain,
            PlannedChange {
                scheduled,
                memory: ServerMemory {
                    rooms,
                    base,
                    live_nodes: &self.live_voters,
                },
                candidates: &self.cluster_nodes.iter().cloned().collect(),
                records: &self.records,
            },
        )?;
        Ok(Some(assessment))
    }

    pub(in crate::application) fn live_voters(&self) -> &[ClusterNodeName] {
        &self.live_voters
    }

    pub(in crate::application) fn cluster_nodes(&self) -> &[ClusterNodeName] {
        &self.cluster_nodes
    }

    pub(in crate::application) fn records(
        &self,
    ) -> &std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord> {
        &self.records
    }

    pub(in crate::application) fn live_node_ids(&self) -> BTreeSet<ClusterNodeName> {
        self.live_identities
            .iter()
            .map(|identity| identity.node_id().clone())
            .collect()
    }

    pub(in crate::application) fn terminating_node_ids(&self) -> &BTreeSet<ClusterNodeName> {
        &self.terminating_node_ids
    }

    pub(in crate::application) fn live_identities(&self) -> &BTreeSet<ClusterNodeIdentity> {
        &self.live_identities
    }

    pub(in crate::application) fn placement_candidate_identities(
        &self,
    ) -> &BTreeSet<ClusterNodeIdentity> {
        &self.placement_candidate_identities
    }

    pub(in crate::application) const fn replica_count(&self) -> usize {
        self.replica_count
    }

    pub(in crate::application) const fn mode_name(&self) -> &'static str {
        self.mode.as_str()
    }

    /// Recheck this node's own evidence about the runs of `nodes`, the nodes a change made from this
    /// plan counts on, which no committed fence covers: that each still answers as it did and, for a
    /// node the change uses, whether it began terminating. A captured cordon already excludes its
    /// node from placement; observing that same live incarnation terminate does not change a
    /// destination the plan could use. The node's live identity remains fenced because it may still
    /// own the state being handed over. A run of a node the change counts on for nothing decides
    /// nothing about it.
    pub(in crate::application) async fn validate_eligibility(
        &self,
        service: &SessionServiceImpl,
        nodes: CountedNodes,
    ) -> error_stack::Result<(), SchedulePlanningStale> {
        let evidence = service.run_evidence().await;
        let member_runs = MemberRuns::of(&self.topology, &evidence);
        let current = member_runs.eligibility(self.domain.clone(), nodes.clone());
        let planned = TransactionScheduleEligibility::of_nodes(
            self.domain.clone(),
            nodes,
            &self.live_identities,
            &self.placement_candidate_identities,
        );
        if planned != current {
            return Err(Report::new(SchedulePlanningStale::Eligibility {
                domain: self.domain.clone(),
            }));
        }
        Ok(())
    }
}

impl SessionServiceImpl {
    /// The graph `schedule`'s committed Models validate into: the one the registry view of this
    /// node holds when it holds exactly those Models, and otherwise one built from them. A decision
    /// planned from committed inputs therefore never reads the graph of another revision, whether
    /// this node installed that revision yet or not.
    pub(in crate::application) fn committed_graph(
        &self,
        schedule: &DomainSchedule,
    ) -> Result<ActiveGraph, Report<RegistryError>> {
        let viewed = match self.inner.runtime_admission.registry_view() {
            Some(view) => view.active_graph(&schedule.domain),
            None => None,
        };
        match viewed {
            Some(graph) => graph.with_committed_models(schedule),
            None => ActiveGraph::of_committed_models(schedule),
        }
    }

    /// The graph of every domain whose Models the committed schedule holds, in domain name order:
    /// each as [`Self::committed_graph`] gives it.
    pub(in crate::application) async fn committed_graphs(
        &self,
    ) -> Vec<(DomainName, Result<ActiveGraph, Report<RegistryError>>)> {
        let schedule = self.inner.consensus.current_schedule().await;
        let mut graphs = Vec::with_capacity(schedule.domains.len());
        for (domain, scheduled) in &schedule.domains {
            nervix_primitives::task::consume_budget().await;
            if scheduled.schedule.nodes.is_empty() {
                continue;
            }
            graphs.push((domain.clone(), self.committed_graph(&scheduled.schedule)));
        }
        graphs
    }
}

impl SessionServiceImpl {
    pub(in crate::application) async fn validate_transaction_schedule_eligibility(
        &self,
        expected: &TransactionScheduleEligibility,
    ) -> error_stack::Result<(), SchedulePlanningStale> {
        let member_runs = self.member_runs().await;
        let current = member_runs.eligibility(expected.domain().clone(), expected.nodes().clone());
        if current != *expected {
            return Err(Report::new(SchedulePlanningStale::Eligibility {
                domain: expected.domain().clone(),
            }));
        }
        Ok(())
    }

    /// Whether everything a change read is as the change read it, in this node's applied state.
    /// Consensus decides it again where the change applies; asked here first, a change that could
    /// only be refused is never proposed.
    pub(in crate::application) fn validate_domain_reads(
        &self,
        reads: &DomainReads,
    ) -> error_stack::Result<(), SchedulePlanningStale> {
        if let Err(error) = self.inner.consensus.validate_domain_reads(reads) {
            let conflict = error.current_context().clone();
            return Err(error.change_context(SchedulePlanningStale::Read(conflict)));
        }
        Ok(())
    }

    pub(in crate::application) async fn capture_domain_schedule_planning_snapshot(
        &self,
        inputs: &DomainPlanningInputs,
    ) -> DomainSchedulePlanningSnapshot {
        let evidence = self.run_evidence().await;
        let DomainPlacementView {
            live_identities,
            placement_candidate_identities,
            terminating_node_ids,
            live_voters,
            cluster_nodes,
            records,
        } = DomainPlacementView::capture(&evidence, inputs);
        #[cfg(feature = "testing")]
        let mode = match self.inner.runtime.scheduler_mode() {
            crate::registry::SchedulerMode::Sticky => SchedulePlanningMode::Sticky,
            crate::registry::SchedulerMode::Random => SchedulePlanningMode::Random,
        };
        #[cfg(not(feature = "testing"))]
        let mode = SchedulePlanningMode::Sticky;
        let executing = inputs
            .state()
            .is_some_and(|state| !matches!(state.status, nervix_models::DomainStatus::Stopped));
        let standing_rules =
            self.standing_node_rules(inputs, &records, &cluster_nodes.iter().cloned().collect());
        DomainSchedulePlanningSnapshot {
            domain: inputs.domain().clone(),
            topology: inputs.topology().clone(),
            live_identities,
            terminating_node_ids,
            placement_candidate_identities,
            live_voters,
            cluster_nodes,
            records,
            replica_count: usize::try_from(self.cluster_parameters().replica_count())
                .assured("the committed count fits a supported target"),
            mode,
            executing,
            standing_rules,
            server_rooms: None,
        }
    }

    /// Asks every live voter of `planning` for the room its memory has now, so that the change it
    /// plans is placed and assessed by it.
    pub(in crate::application) async fn read_server_rooms(
        &self,
        planning: &mut DomainSchedulePlanningSnapshot,
    ) {
        let rooms = self.server_rooms(&planning.live_identities).await;
        planning.server_rooms = Some(rooms);
    }

    /// The memory of each of the `live` runs now. Every one of them is asked at once, and the wait
    /// for an answer ends with the run that owes it.
    pub(in crate::application) async fn server_memory(
        &self,
        live: &BTreeSet<ClusterNodeIdentity>,
    ) -> BTreeMap<ClusterNodeName, InspectedNodeMemory> {
        let nodes = live.iter().map(|identity| identity.node_id().clone());
        let answers = self
            .inner
            .node_memory
            .ask(nodes, &self.inner.interconnect)
            .await;
        answers.of_live_runs(live.iter().cloned())
    }

    /// The room the memory of each of the `live` runs has now.
    pub(in crate::application) async fn server_rooms(
        &self,
        live: &BTreeSet<ClusterNodeIdentity>,
    ) -> BTreeMap<ClusterNodeName, PlannedServerRoom> {
        let mut rooms = BTreeMap::new();
        for (node, memory) in self.server_memory(live).await {
            let room = match memory {
                InspectedNodeMemory::Reported(reading) => PlannedServerRoom::Read(reading.room()),
                InspectedNodeMemory::Unavailable { reason } => {
                    PlannedServerRoom::NotRead { reason }
                }
            };
            rooms.insert(node, room);
        }
        rooms
    }

    /// What `inputs`' node rules are judged against: the committed record of each live voter and
    /// the voters that may take a unit, as a planning snapshot captures them. It reads no cluster
    /// parameter, so observation can judge while this node still initializes.
    pub(in crate::application) async fn capture_node_rule_inputs(
        &self,
        inputs: &DomainPlanningInputs,
    ) -> (
        std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord>,
        BTreeSet<ClusterNodeName>,
    ) {
        let evidence = self.run_evidence().await;
        let view = DomainPlacementView::capture(&evidence, inputs);
        (view.records, view.cluster_nodes.iter().cloned().collect())
    }

    /// How the committed schedule stands against the node rules of the committed graph. A domain
    /// without a schedule, or whose rules cannot be evaluated, stands against none, so any breach a
    /// change would bring is refused.
    fn standing_node_rules(
        &self,
        inputs: &DomainPlanningInputs,
        records: &std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord>,
        candidates: &BTreeSet<ClusterNodeName>,
    ) -> StandingNodeRules {
        let Some(scheduled) = inputs.scheduled() else {
            return StandingNodeRules::default();
        };
        let graph = match self.committed_graph(&scheduled.schedule) {
            Ok(graph) => graph,
            Err(error) => {
                tracing::warn!(
                    domain = inputs.domain().as_str(),
                    error = %format_args!("{error:#}"),
                    "could not build the committed graph to judge its node rules"
                );
                return StandingNodeRules::default();
            }
        };
        // Only an executing domain's change is judged against them.
        match graph.judge_node_rules(
            inputs.domain(),
            scheduled,
            records,
            candidates,
            crate::registry::ScheduleActivity::Executing,
        ) {
            Ok(judgement) => judgement.standing(),
            Err(error) => {
                tracing::warn!(
                    domain = inputs.domain().as_str(),
                    error = %format_args!("{error:#}"),
                    "could not judge the committed schedule against its node rules"
                );
                StandingNodeRules::default()
            }
        }
    }
}

/// Merges committed placement and WASM state lifetimes into a planned change while leaving lost
/// owners (and, for unrelated executing changes, lost replicas) to failover.
fn preserve_existing_schedule_for_change(
    current: Option<&ScheduledDomain>,
    planned: &mut ScheduledDomain,
    live_voters: &[ClusterNodeName],
    targets: &crate::application::scheduling::UnitTargets,
    defer_replica_repairs: bool,
) {
    SessionServiceImpl::merge_existing_schedule_data_leaving_lost_owners_to_failover(
        planned,
        current,
        live_voters,
        targets,
    );
    prefer_former_owners_as_replicas(current, planned, live_voters, targets);
    leave_lost_assignments_to_failover(current, planned, live_voters, defer_replica_repairs);
}

/// Leaves unreachable assignments for failover to repair.
///
/// An owner whose run is recorded lost and whose probes fail can neither drain nor hand its
/// state over. A planned handoff would wait for work in motion to that owner. Failover instead
/// moves its units through forced recovery once the change has ended. A change to a node's unit
/// layout, such as regrouping an inherited ingestor, keeps its planned assignments.
///
/// In a running domain, an unrelated model change also leaves a lost replica's replacement to
/// failover, so it publishes nothing about units that it has no part in. Every-node listeners keep
/// their live-node assignments.
fn leave_lost_assignments_to_failover(
    current: Option<&ScheduledDomain>,
    planned: &mut ScheduledDomain,
    live_voters: &[ClusterNodeName],
    defer_replica_repairs: bool,
) {
    let Some(current) = current else {
        return;
    };
    let mut same_placement_definition = None;
    for (identity, planned_placement) in planned.placement.nodes_mut() {
        let current_placement = current.placement.of(identity);
        if !planned_placement
            .units
            .keys()
            .eq(current_placement.units.keys())
        {
            continue;
        }
        for (unit, planned_unit) in &mut planned_placement.units {
            let Some(current_unit) = current_placement.unit(*unit) else {
                continue;
            };
            let Some(owner) = current_unit.primary_node.as_ref() else {
                continue;
            };
            if planned_unit.primary_node.as_ref() != Some(owner) {
                if !live_voters.contains(owner) {
                    planned_unit
                        .primary_node
                        .clone_from(&current_unit.primary_node);
                    planned_unit
                        .assigned_nodes
                        .clone_from(&current_unit.assigned_nodes);
                    planned_unit
                        .ownership_transition
                        .clone_from(&current_unit.ownership_transition);
                }
                continue;
            }

            if !defer_replica_repairs
                || planned_unit.assigned_nodes == current_unit.assigned_nodes
                || !live_voters.contains(owner)
            {
                continue;
            }
            let lost_replica = current_unit
                .assigned_nodes
                .iter()
                .any(|replica| replica != owner && !live_voters.contains(replica));
            if lost_replica
                && planned
                    .schedule
                    .nodes
                    .get(identity)
                    .is_some_and(|node| !node.executes_on_every_cluster_node())
                && *same_placement_definition.get_or_insert_with(|| {
                    placement_definition_is_unchanged(&current.schedule, &planned.schedule)
                })
            {
                planned_unit
                    .assigned_nodes
                    .clone_from(&current_unit.assigned_nodes);
            }
        }
    }
}

fn placement_definition_is_unchanged(current: &DomainSchedule, planned: &DomainSchedule) -> bool {
    if current.placement_groups != planned.placement_groups
        || current.partition_epochs != planned.partition_epochs
        || current.partition_topology != planned.partition_topology
    {
        return false;
    }
    current
        .nodes_defined_otherwise_than(planned)
        .into_iter()
        .all(|node| !node.kind.is_schedulable() && node.kind != ModelKind::Placement)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_consensus::{CountedNodes, DomainReadConflict, TransactionScheduleEligibility};
    use nervix_models::{
        BranchKeyFingerprint, ClusterNodeName, CommandExecutionReference, DomainName, DomainStatus,
        Model, ModelKind, ResourceName, ScheduledDomain, Unit, WasmStateGenerations,
        WasmStateResetReason, WasmStateResetScope,
    };
    use nervix_recovery::Discarded as _;

    use super::{
        SchedulePlanningStale, leave_lost_assignments_to_failover,
        preserve_existing_schedule_for_change,
    };
    use crate::{
        application::{
            ownership_handoff::planned_relocation_count,
            test_fixtures::{
                TestService, build_test_service, node_named, scheduled_node, single_unit,
            },
        },
        registry::ScheduleDelta,
    };

    #[nervix_primitives::test]
    async fn planning_parameter_fence_preflight_tracks_the_complete_parameter_record() {
        use std::time::Duration;

        use nervix_consensus::{
            CommandExecution, CommandExecutionAdmissionPolicy, CommandExecutionEffect,
        };
        use nervix_models::{ClusterParameterChange, ClusterParameterUpdates, Timestamp, UserName};

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain =
            DomainName::parse("default").assured("default is an identifier-shaped literal");
        let captured = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let captured_record = captured
            .parameters()
            .copied()
            .assured("build_test_service seeds the cluster before returning");
        for seconds in [20, 10] {
            let inputs = service
                .inner
                .consensus
                .cluster_parameter_planning_inputs()
                .assured("the fixture only publishes changes to its seeded record");
            let reference = nervix_models::CommandExecutionReference::parse(format!(
                "018bcfe5-6800-7000-8000-{:012x}",
                inputs.current.revision.get()
            ))
            .assured("the bounded fixture revision fills a valid UUIDv7 suffix");
            let at = Timestamp::from_unix_nanos(1_700_000_010_000_000_000);
            let changes = ClusterParameterUpdates::try_from(vec![
                ClusterParameterChange::NodeUnavailabilityTimeout(Duration::from_secs(seconds)),
            ])
            .assured("one positive timeout assignment satisfies the update rules");
            let execution = CommandExecution::applying(
                reference.clone(),
                UserName::parse("operator").assured("operator is an identifier-shaped literal"),
                None,
                [3; 32],
                at,
                CommandExecutionEffect::AlterCluster {
                    changes,
                    applied: None,
                },
            );
            service
                .inner
                .consensus
                .admit_command_execution(
                    execution,
                    BTreeSet::new(),
                    CommandExecutionAdmissionPolicy::at(at, Duration::from_secs(60), 16),
                )
                .await
                .assured(
                    "the unique UUIDv7 reference is inside this fault-free fixture policy window",
                );
            service
                .inner
                .consensus
                .alter_cluster_parameters(reference, inputs)
                .await
                .assured(
                    "no competing policy, model, or resource publication changed the captured \
                     inputs",
                );
            let error = service
                .validate_domain_reads(&captured.planning_reads())
                .expect_err("a changed committed parameter record invalidates preflight");
            assert!(matches!(
                error.current_context(),
                SchedulePlanningStale::Read(DomainReadConflict::Parameters(changed))
                    if changed == &domain
            ));
            let current = service
                .inner
                .consensus
                .domain_planning_inputs(&domain)
                .await;
            service
                .validate_domain_reads(&current.planning_reads())
                .assured(
                    "no fixture mutation occurs between the current capture and this validation",
                );
        }
        let current = service
            .inner
            .consensus
            .cluster_parameters()
            .assured("build_test_service seeds the cluster before returning");
        assert_eq!(current.values, captured_record.values);
        assert!(current.revision > captured_record.revision);
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[nervix_primitives::test]
    async fn a_cordoned_owner_can_begin_terminating_after_its_schedule_is_planned() {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").assured("the test domain name is valid");
        let local_node = service.inner.consensus.local_node_id().clone();
        service
            .inner
            .consensus
            .set_node_cordoned(local_node.clone(), true)
            .await
            .assured("the drain's cordon commits before planning");
        let inputs = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let planning = service
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        let eligibility = TransactionScheduleEligibility::of_nodes(
            domain.clone(),
            CountedNodes::used([local_node.clone()]),
            planning.live_identities(),
            planning.placement_candidate_identities(),
        );
        assert!(planning.cluster_nodes().is_empty());
        assert!(planning.placement_candidate_identities().is_empty());
        assert_eq!(planning.live_identities().len(), 1);
        assert!(planning.terminating_node_ids().is_empty());
        service.inner.cluster.mark_local_terminating().await;
        let current = service
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        assert_eq!(
            current.terminating_node_ids(),
            &BTreeSet::from([local_node.clone()])
        );

        service
            .validate_domain_reads(&inputs.start_reads(Some(&local_node)))
            .assured("the terminating advertisement does not change consensus inputs");
        planning
            .validate_eligibility(&service, CountedNodes::used([local_node.clone()]))
            .await
            .assured("a cordoned former owner was already excluded from placement");
        service
            .validate_transaction_schedule_eligibility(&eligibility)
            .await
            .assured("a transaction uses the same captured placement candidates");

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[nervix_primitives::test]
    async fn captured_planning_basis_classifies_each_stale_input() {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").assured("the test domain name is valid");

        let captured = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let mut changed_domain = captured
            .state()
            .cloned()
            .assured("the test fixture created the default domain");
        changed_domain.status = DomainStatus::Running;
        service
            .inner
            .consensus
            .put_domain(changed_domain, None)
            .await
            .assured("the single-node test consensus accepts the domain update");
        let error = service
            .validate_domain_reads(&captured.planning_reads())
            .err()
            .assured("the domain status changed after the planning inputs were captured");
        assert!(matches!(
            error.current_context(),
            SchedulePlanningStale::Read(DomainReadConflict::Domain(_))
        ));

        let captured = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let resource = ResourceName::parse("weights").assured("the test resource name is valid");
        service
            .inner
            .consensus
            .create_resource_catalog(&domain, &resource, nervix_models::EntityLabels::default())
            .await
            .assured("the single-node test consensus accepts the resource catalog");
        let error = service
            .validate_domain_reads(&captured.planning_reads())
            .err()
            .assured("a resource catalog was added after the planning inputs were captured");
        assert!(matches!(
            error.current_context(),
            SchedulePlanningStale::Read(DomainReadConflict::Resources(_))
        ));

        let captured = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        service
            .inner
            .consensus
            .change_domain_schedule(
                captured.placement_change(Some(&ScheduledDomain::new(
                    domain.clone(),
                    [],
                    Vec::new(),
                ))),
                None,
            )
            .await
            .assured("the single-node test consensus accepts the schedule");
        let error = service
            .validate_domain_reads(&captured.planning_reads())
            .err()
            .assured("the Models were replaced after the planning inputs were captured");
        assert!(matches!(
            error.current_context(),
            SchedulePlanningStale::Read(DomainReadConflict::Schedule(_))
        ));

        let captured = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let local_node = service.inner.consensus.local_node_id().clone();
        service
            .inner
            .consensus
            .set_node_cordoned(local_node.clone(), true)
            .await
            .assured("the single-node test consensus accepts the cordon");
        let error = service
            .validate_domain_reads(&captured.start_reads(Some(&local_node)))
            .err()
            .assured("the node was cordoned after the planning inputs were captured");
        assert!(matches!(
            error.current_context(),
            SchedulePlanningStale::Read(DomainReadConflict::Eligibility { node, .. })
                if node == &local_node
        ));
        service
            .validate_domain_reads(&captured.planning_reads())
            .assured("a plan that uses no node leaves the cordon be");

        service
            .inner
            .consensus
            .set_node_cordoned(local_node.clone(), false)
            .await
            .assured("the fixture restores placement eligibility before testing termination");

        let inputs = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let planning = service
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        service.inner.cluster.mark_local_terminating().await;
        planning
            .validate_eligibility(&service, CountedNodes::default())
            .await
            .assured("a change that uses no node leaves the termination be");
        let error = planning
            .validate_eligibility(&service, CountedNodes::used([local_node.clone()]))
            .await
            .err()
            .assured("the process began terminating after eligibility was captured");
        assert!(matches!(
            error.current_context(),
            SchedulePlanningStale::Eligibility { .. }
        ));

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    /// A junction owned by node-2 and a deduplicator owned by node-1, as committed, and a plan that
    /// moves the junction to node-1 and the deduplicator to node-3.
    fn junction_and_deduplicator_moved() -> (ScheduledDomain, ScheduledDomain) {
        let domain =
            DomainName::parse("payments").assured("payments is an identifier-shaped literal");
        let schedule = |junction: &str, deduplicator: &str| {
            ScheduledDomain::new(
                domain.clone(),
                vec![
                    scheduled_node("fanout", ModelKind::Junction)
                        .placed_on(Some(node_named(junction)), vec![node_named(junction)]),
                    scheduled_node("dedupe", ModelKind::Deduplicator).placed_on(
                        Some(node_named(deduplicator)),
                        vec![node_named(deduplicator)],
                    ),
                ],
                Vec::new(),
            )
        };
        (schedule("node-2", "node-1"), schedule("node-1", "node-3"))
    }

    /// A change planned while the junction's owner is recorded lost moves none of that owner's
    /// units: they stay where the committed schedule places them, for failover to move, and the
    /// change begins no handoff from that owner. A unit of a live owner still moves as planned.
    #[test]
    fn a_change_leaves_the_units_of_a_lost_owner_to_failover() {
        let (current, mut planned) = junction_and_deduplicator_moved();

        leave_lost_assignments_to_failover(
            Some(&current),
            &mut planned,
            &[node_named("node-1"), node_named("node-3")],
            true,
        );

        let junction = single_unit(&planned, 0);
        assert_eq!(junction.primary_node, Some(node_named("node-2")));
        assert_eq!(junction.assigned_nodes, vec![node_named("node-2")]);
        assert_eq!(
            single_unit(&planned, 1).primary_node,
            Some(node_named("node-3"))
        );
        assert_eq!(planned_relocation_count(Some(&current), Some(&planned)), 1);
    }

    /// An owner that keeps its work, as a cordoned or terminating voter does, is moved off through
    /// the planned handoff as before.
    #[test]
    fn a_change_moves_the_units_of_an_owner_that_keeps_its_work() {
        let (current, mut planned) = junction_and_deduplicator_moved();
        let live_voters: Vec<ClusterNodeName> = vec![
            node_named("node-1"),
            node_named("node-2"),
            node_named("node-3"),
        ];

        leave_lost_assignments_to_failover(Some(&current), &mut planned, &live_voters, true);

        assert_eq!(
            single_unit(&planned, 0).primary_node,
            Some(node_named("node-1"))
        );
        assert_eq!(planned_relocation_count(Some(&current), Some(&planned)), 2);
    }

    #[test]
    fn a_change_beside_a_lost_owner_keeps_the_guest_state_generation() {
        let domain =
            DomainName::parse("payments").assured("payments is an identifier-shaped literal");
        let schedule = |owner: &str, replica: &str| {
            ScheduledDomain::new(
                domain.clone(),
                vec![
                    scheduled_node("counting_guest", ModelKind::WasmProcessor).placed_on(
                        Some(node_named(owner)),
                        vec![node_named(owner), node_named(replica)],
                    ),
                ],
                Vec::new(),
            )
        };
        let current = schedule("node-2", "node-3");
        let mut planned = schedule("node-1", "node-3");
        let live = [node_named("node-1"), node_named("node-3")];

        let targets = crate::application::scheduling::UnitTargets::unconstrained(
            live.iter().cloned().collect(),
        );
        preserve_existing_schedule_for_change(Some(&current), &mut planned, &live, &targets, true);

        assert_eq!(single_unit(&planned, 0), single_unit(&current, 0));
        assert_eq!(
            ScheduleDelta::between(Some(&current), Some(&planned)),
            ScheduleDelta::Unchanged
        );
    }

    #[test]
    fn a_module_rebind_beside_a_lost_owner_begins_the_guest_state_generation_once() {
        let domain =
            DomainName::parse("payments").assured("payments is an identifier-shaped literal");
        let current = ScheduledDomain::new(
            domain.clone(),
            vec![
                scheduled_node("counting_guest", ModelKind::WasmProcessor).placed_on(
                    Some(node_named("node-2")),
                    vec![node_named("node-2"), node_named("node-3")],
                ),
            ],
            Vec::new(),
        );
        let mut rebound = scheduled_node("counting_guest", ModelKind::WasmProcessor).placed_on(
            Some(node_named("node-1")),
            vec![node_named("node-1"), node_named("node-3")],
        );
        let Model::WasmProcessor(config) = rebound.node.config.as_mut() else {
            panic!("the fixture configures a WASM processor");
        };
        config.resource_version = 2;
        let mut planned = ScheduledDomain::new(domain, vec![rebound], Vec::new());
        let live = [node_named("node-1"), node_named("node-3")];

        let targets = crate::application::scheduling::UnitTargets::unconstrained(
            live.iter().cloned().collect(),
        );
        preserve_existing_schedule_for_change(Some(&current), &mut planned, &live, &targets, true);

        let mut expected_generations = WasmStateGenerations::first();
        expected_generations.begin_every_branch();
        let planned_unit = single_unit(&planned, 0);
        assert_eq!(planned_unit.primary_node, Some(node_named("node-2")));
        assert_eq!(
            planned_unit.assigned_nodes,
            vec![node_named("node-2"), node_named("node-3")]
        );
        assert_eq!(
            planned_unit.wasm_state_generations,
            Some(expected_generations)
        );
    }

    #[test]
    fn a_change_beside_a_lost_owner_preserves_an_intentional_state_reset() {
        let domain =
            DomainName::parse("payments").assured("payments is an identifier-shaped literal");
        let mut reset_node = scheduled_node("counting_guest", ModelKind::WasmProcessor).placed_on(
            Some(node_named("node-2")),
            vec![node_named("node-2"), node_named("node-3")],
        );
        let request = CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000001")
            .assured("the fixture reference is a valid UUIDv7");
        let branch = BranchKeyFingerprint::new([9; 32]);
        assert!(reset_node.placement.begin_wasm_state_reset(
            request,
            WasmStateResetScope::Branch(branch),
            WasmStateResetReason::Transaction,
            None,
        ));
        let current = ScheduledDomain::new(domain.clone(), vec![reset_node], Vec::new());
        let mut planned = ScheduledDomain::new(
            domain,
            vec![
                scheduled_node("counting_guest", ModelKind::WasmProcessor).placed_on(
                    Some(node_named("node-1")),
                    vec![node_named("node-1"), node_named("node-3")],
                ),
            ],
            Vec::new(),
        );
        let live = [node_named("node-1"), node_named("node-3")];

        let targets = crate::application::scheduling::UnitTargets::unconstrained(
            live.iter().cloned().collect(),
        );
        preserve_existing_schedule_for_change(Some(&current), &mut planned, &live, &targets, true);

        assert_eq!(single_unit(&planned, 0), single_unit(&current, 0));
    }

    #[test]
    fn a_change_beside_a_lost_partition_owner_keeps_only_that_partition_for_failover() {
        let domain =
            DomainName::parse("payments").assured("payments is an identifier-shaped literal");
        let mut current_node = scheduled_node("counting_guest", ModelKind::WasmProcessor);
        current_node.placement.units.clear();
        current_node.placement.units.insert(
            Unit::partition(0),
            nervix_models::ScheduledUnit {
                primary_node: Some(node_named("node-2")),
                assigned_nodes: vec![node_named("node-2"), node_named("node-3")],
                ownership_transition: None,
                wasm_state_generations: Some(WasmStateGenerations::first()),
                wasm_state_reset: None,
                wasm_state_recovery: None,
            },
        );
        current_node.placement.units.insert(
            Unit::partition(1),
            nervix_models::ScheduledUnit {
                primary_node: Some(node_named("node-3")),
                assigned_nodes: vec![node_named("node-3"), node_named("node-1")],
                ownership_transition: None,
                wasm_state_generations: Some(WasmStateGenerations::first()),
                wasm_state_reset: None,
                wasm_state_recovery: None,
            },
        );
        let mut planned_node = scheduled_node("counting_guest", ModelKind::WasmProcessor);
        planned_node.placement.units.clear();
        planned_node.placement.units.insert(
            Unit::partition(0),
            nervix_models::ScheduledUnit {
                primary_node: Some(node_named("node-1")),
                assigned_nodes: vec![node_named("node-1"), node_named("node-3")],
                ownership_transition: None,
                wasm_state_generations: Some(WasmStateGenerations::first()),
                wasm_state_reset: None,
                wasm_state_recovery: None,
            },
        );
        planned_node.placement.units.insert(
            Unit::partition(1),
            nervix_models::ScheduledUnit {
                primary_node: Some(node_named("node-1")),
                assigned_nodes: vec![node_named("node-1"), node_named("node-3")],
                ownership_transition: None,
                wasm_state_generations: Some(WasmStateGenerations::first()),
                wasm_state_reset: None,
                wasm_state_recovery: None,
            },
        );
        let identity = current_node.node.identity();
        let current = ScheduledDomain::new(domain.clone(), vec![current_node], Vec::new());
        let mut planned = ScheduledDomain::new(domain, vec![planned_node], Vec::new());
        let live = [node_named("node-1"), node_named("node-3")];

        let targets = crate::application::scheduling::UnitTargets::unconstrained(
            live.iter().cloned().collect(),
        );
        preserve_existing_schedule_for_change(Some(&current), &mut planned, &live, &targets, true);

        assert_eq!(
            planned.placement.of(&identity),
            current.placement.of(&identity)
        );
        assert_eq!(
            ScheduleDelta::between(Some(&current), Some(&planned)),
            ScheduleDelta::Unchanged
        );
    }
}
