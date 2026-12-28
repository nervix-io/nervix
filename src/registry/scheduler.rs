//! Which cluster member each schedulable node runs on.
//!
//! Layer: decisions.
//!
//! - **Owns.** The assignment policy: how many slots a model needs, which cluster nodes a unit's
//!   node rules admit, the order candidates are ranked in, upstream locality, and the
//!   deterministic test mode that replaces the ranking but keeps the admission.
//! - **Depends on.** The active graph it reads, the placement plan that constrains it, the
//!   committed record of every candidate node and, for a change to a domain, the units that stay
//!   where they run and the memory the change adds to each node.
//! - **Must not know.** How an assignment is applied or executed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{cmp::Reverse, collections::BTreeMap};

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt;
#[cfg(test)]
use nervix_models::NodeCapabilities;
use nervix_models::{
    ClusterNodeName, CommittedNodeRecord, DomainName, Model, ModelKind, NodeRef, NodeSchedule,
    NodeUnitRef, PartitionTopology, PlacementGroup, PlacementPolicy, ScheduledDomain,
    SchemaFingerprint, Unit,
};
use num_rational::Ratio;
use petgraph::{Direction, graph::DiGraph, prelude::NodeIndex, visit::EdgeRef};
use sorted_vec::SortedSet;

use crate::registry::{
    RegistryError,
    graph::{ActiveGraph, ActiveNode, EdgeKind, is_schedulable_model, schedulable_depth},
    memory_fit::{AddedMemory, MemoryFit, MemoryLedger, PlannedFit, RequestFit, ServerMemory},
    memory_planning::GraphMemory,
    node_rules::{NodeRuleMatches, NodeRules},
    partition_epochs::PartitionEpochs,
    placement::{EffectivePlacementPlan, PlacementPair, PlacementTopology, ResolvedPlacementPair},
    standing_units::StandingUnits,
    unit_placement::UnitPlacementGroups,
};

/// Server intakes follow live membership even when a node cannot receive placed work.
pub(crate) fn assign_server_listener_nodes(
    scheduled: &mut ScheduledDomain,
    live_nodes: &[ClusterNodeName],
) {
    let live_nodes = SortedSet::from_unsorted(live_nodes.to_vec()).into_vec();
    for (identity, node) in &scheduled.schedule.nodes {
        if !node.executes_on_every_cluster_node() {
            continue;
        }
        let Some(placement) = scheduled.placement.of_mut(identity) else {
            continue;
        };
        let unit = placement.single_unit_mut();
        unit.primary_node = live_nodes.first().cloned();
        unit.assigned_nodes = live_nodes.clone();
    }
}
#[cfg(feature = "testing")]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerMode {
    #[default]
    Sticky,
    Random,
}

/// Captured cluster placement inputs shared by topology resolution and unit assignment.
#[derive(Clone, Copy)]
pub(crate) struct DomainSchedulingInputs<'a> {
    pub domain: &'a DomainName,
    pub cluster_nodes: &'a [ClusterNodeName],
    pub replica_count: usize,
    pub existing: Option<&'a ScheduledDomain>,
    /// The committed record of every live node the plan may read, which supplies both the
    /// capacity claim the load tier weighs and the facts node rules select by.
    pub records: &'a BTreeMap<ClusterNodeName, CommittedNodeRecord>,
    /// For a change to a domain, what its new units are placed around: the units that stay where
    /// they run, and the memory of the nodes. Without it every unit is ranked as if none ran.
    pub memory: Option<MemoryPlacement<'a>>,
}

/// The memory a change is placed by.
#[derive(Clone, Copy)]
pub(crate) struct MemoryPlacement<'a> {
    pub servers: ServerMemory<'a>,
    /// Whether the plan is a preview, which a later plan of the same committed inputs repeats. A
    /// reading is none of those inputs, so it then has no say in where a unit goes that takes over
    /// work, which the preview names.
    pub previewed: bool,
}

/// How well one cluster node suits the entity being placed. Only a node every winning node rule
/// requirement admits is a candidate at all. The field order is the order the candidates are
/// ranked in: node preferences first, then the colocation policy, then room for the memory the
/// entity requests, then upstream locality, then the lightest load, then room for the most the
/// entity can hold, then how far the node sits from the round-robin cursor, with the node name
/// breaking ties.
///
/// A written request is what its author expects, so it can part the entity from what it reads. The
/// most an entity can hold is a worst case, so it only decides between nodes that suit it alike.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct AssignmentCandidate {
    node_preference: usize,
    placement_order: isize,
    request_fit: Option<RequestFit>,
    preferred_order: usize,
    unit_primaries: Reverse<Ratio<u128>>,
    load: Reverse<Ratio<u128>>,
    planned_fit: Option<PlannedFit>,
    round_robin_distance: Reverse<usize>,
    node_id: ClusterNodeName,
}

/// What a change to a domain is placed around.
struct Surroundings<'a> {
    standing: &'a StandingUnits<'a>,
    /// What the change adds to the memory of each node so far. None while a preview decides where
    /// the units go that take over work, which no reading has a say in.
    memory: Option<MemoryLedger<'a>>,
}

impl<'a> Surroundings<'a> {
    fn without_memory(standing: &'a StandingUnits<'a>) -> Self {
        Self {
            standing,
            memory: None,
        }
    }

    /// Counts what is added to a node wherever the rest is placed: by those of `units` that have a
    /// node already, and by those every one of `live_nodes` runs.
    fn with_memory(
        standing: &'a StandingUnits<'a>,
        mut memory: MemoryLedger<'a>,
        live_nodes: &[ClusterNodeName],
        units: &[NodeUnitRef],
    ) -> Self {
        for unit in units {
            if memory.runs_everywhere(&unit.node) {
                for node in live_nodes {
                    memory.settle(unit, node);
                }
            } else if let Some(owner) = standing.owner(unit) {
                memory.settle(unit, owner);
            }
        }
        Self {
            standing,
            memory: Some(memory),
        }
    }
}

/// What the partitions and the rules of one graph resolve to, for every pass that places its units.
struct ResolvedUnits {
    epochs: PartitionEpochs,
    node_matches: NodeRuleMatches,
    placement: EffectivePlacementPlan,
    groups: UnitPlacementGroups,
}

/// The units of a graph with the nodes one pass gave them.
struct PlacedUnits {
    nodes: Vec<NodeSchedule>,
    /// The node that runs each unit that got one.
    owners: HashMap<NodeUnitRef, ClusterNodeName>,
}

/// One graph node awaiting placement, ordered by how deep in the dataflow it sits so upstream
/// nodes are assigned before the nodes that read from them.
struct PlacementCandidate {
    index: NodeIndex,
    node: ActiveNode,
    depth: usize,
}

fn locality_affinity_scores(
    graph: &DiGraph<ActiveNode, EdgeKind>,
    index: NodeIndex,
    assigned_by_key: &HashMap<NodeRef, Vec<ClusterNodeName>>,
) -> HashMap<ClusterNodeName, usize> {
    let mut scores = HashMap::<ClusterNodeName, usize>::new();
    collect_locality_affinity(
        graph,
        index,
        assigned_by_key,
        &mut HashSet::new(),
        &mut scores,
    );
    scores
}

fn collect_locality_affinity(
    graph: &DiGraph<ActiveNode, EdgeKind>,
    index: NodeIndex,
    assigned_by_key: &HashMap<NodeRef, Vec<ClusterNodeName>>,
    visited: &mut HashSet<NodeIndex>,
    scores: &mut HashMap<ClusterNodeName, usize>,
) {
    if !visited.insert(index) {
        return;
    }

    for edge in graph.edges_directed(index, Direction::Incoming) {
        if !edge.weight().is_runtime_flow_edge() {
            continue;
        }
        let source = edge.source();
        let source_node = graph
            .node_weight(source)
            .verified("this endpoint comes from an edge of the same graph");
        if is_schedulable_model(source_node.config.as_ref()) {
            if let Some(node_ids) = assigned_by_key.get(&source_node.node_ref()) {
                for node_id in node_ids {
                    *scores.entry(node_id.clone()).or_insert(0) += 1;
                }
            }
        } else {
            collect_locality_affinity(graph, source, assigned_by_key, visited, scores);
        }
    }
}

/// Affinity to the corresponding upstream unit, never to its sibling partitions.
fn partition_locality_affinity(
    graph: &DiGraph<ActiveNode, EdgeKind>,
    index: NodeIndex,
    unit: Unit,
    assigned: &HashMap<NodeUnitRef, ClusterNodeName>,
    visited: &mut HashSet<NodeIndex>,
    scores: &mut HashMap<ClusterNodeName, usize>,
) {
    if !visited.insert(index) {
        return;
    }
    for edge in graph.edges_directed(index, Direction::Incoming) {
        if !edge.weight().is_runtime_flow_edge() && *edge.weight() != EdgeKind::MaterializedState {
            continue;
        }
        let source = graph
            .node_weight(edge.source())
            .verified("the source belongs to this unchanged graph");
        if is_schedulable_model(source.config.as_ref()) {
            if let Some(node) = assigned.get(&NodeUnitRef::new(source.node_ref(), unit)) {
                let score = scores.entry(node.clone()).or_default();
                *score = score
                    .checked_add(1)
                    .assured("affinity counts graph edges held in memory");
            }
        } else {
            partition_locality_affinity(graph, edge.source(), unit, assigned, visited, scores);
        }
    }
}

/// The parametrizer partition is placed after the graph's existing runtime units, so it can
/// prefer the owners of relay partitions carrying its keys without moving those existing units.
fn parametrizer_partition_affinity(
    graph: &DiGraph<ActiveNode, EdgeKind>,
    parametrizer: &nervix_models::ParametrizerName,
    unit: Unit,
    assigned: &HashMap<NodeUnitRef, ClusterNodeName>,
) -> HashMap<ClusterNodeName, usize> {
    let mut scores = HashMap::new();
    for node in graph.node_weights() {
        if node.kind != ModelKind::Relay
            || node
                .resolved_parametrization
                .as_ref()
                .and_then(|resolved| resolved.parametrizer())
                != Some(parametrizer)
        {
            continue;
        }
        if let Some(owner) = assigned.get(&NodeUnitRef::new(node.node_ref(), unit)) {
            *scores.entry(owner.clone()).or_insert(0) += 1;
        }
    }
    scores
}

/// Affinity of an emitter instance to the owners of the input partitions it serves, one point per
/// partition, so it prefers the node that owns most of them and never its siblings' partitions.
fn served_partition_affinity(
    graph: &DiGraph<ActiveNode, EdgeKind>,
    index: NodeIndex,
    unit: Unit,
    assigned: &HashMap<NodeUnitRef, ClusterNodeName>,
) -> HashMap<ClusterNodeName, usize> {
    let mut scores = HashMap::<ClusterNodeName, usize>::new();
    let emitter = graph
        .node_weight(index)
        .verified("the scheduled emitter belongs to this unchanged graph");
    for edge in graph.edges_directed(index, Direction::Incoming) {
        if !edge.weight().is_runtime_flow_edge() {
            continue;
        }
        let source = graph
            .node_weight(edge.source())
            .verified("the source belongs to this unchanged graph");
        if source.kind != ModelKind::Relay {
            continue;
        }
        let correspondence = super::unit_placement::UnitCorrespondence::decide(source, emitter);
        for partition in correspondence.partners(false, unit) {
            let Some(node) = assigned.get(&NodeUnitRef::new(source.node_ref(), partition)) else {
                continue;
            };
            let score = scores.entry(node.clone()).or_default();
            *score = score
                .checked_add(1)
                .assured("affinity counts partitions held in memory");
        }
    }
    scores
}

struct AssignmentPlanner<'a> {
    capacities: &'a super::node_capacity::CapacityWeights,
    graph: &'a DiGraph<ActiveNode, EdgeKind>,
    cluster_nodes: &'a [ClusterNodeName],
    node_rules: &'a NodeRules,
    node_matches: &'a NodeRuleMatches,
    assigned_by_key: &'a HashMap<NodeRef, Vec<ClusterNodeName>>,
    assigned_by_unit: &'a HashMap<NodeUnitRef, ClusterNodeName>,
    placement_pairs: &'a HashMap<PlacementPair, ResolvedPlacementPair>,
    placement_topology: &'a PlacementTopology,
    node_load: &'a HashMap<ClusterNodeName, usize>,
    unit_primaries: &'a HashMap<ClusterNodeName, usize>,
    next_assignment: &'a mut usize,
    assignment_slots: usize,
    /// What the change adds to the memory of each node so far, for units that have yet to be
    /// placed. A unit that stays where it runs is ranked only for the replicas it lacks.
    memory: Option<&'a MemoryLedger<'a>>,
}

#[cfg(feature = "testing")]
struct RandomAssignmentPlanner<'a> {
    cluster_nodes: &'a [ClusterNodeName],
    assignment_slots: usize,
    domain_seed: [u8; 32],
    node_rules: &'a NodeRules,
    node_matches: &'a NodeRuleMatches,
}

#[cfg(feature = "testing")]
impl<'a> RandomAssignmentPlanner<'a> {
    /// Non-security BLAKE3: seeds deterministic test placement, not secure randomness.
    fn new(
        domain: &DomainName,
        cluster_nodes: &'a [ClusterNodeName],
        assignment_slots: usize,
        node_rules: &'a NodeRules,
        node_matches: &'a NodeRuleMatches,
    ) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/test-random-scheduler/domain");
        hasher.update(&[0]);
        hasher.update(domain.as_str().as_bytes());
        Self {
            cluster_nodes,
            assignment_slots,
            domain_seed: *hasher.finalize().as_bytes(),
            node_rules,
            node_matches,
        }
    }

    /// Keeps the shuffled nodes the node rules of `subjects` admit, ranks the ones they prefer
    /// first without otherwise disturbing the shuffle, and fills the assignment slots from them.
    fn admitted<'n>(
        &self,
        mut nodes: Vec<ClusterNodeName>,
        subjects: impl IntoIterator<Item = &'n NodeRef> + Clone,
    ) -> Vec<ClusterNodeName> {
        if let Some(admitted) = self
            .node_rules
            .admitted_by_all(self.node_matches, subjects.clone())
        {
            nodes.retain(|node| admitted.contains(node));
        }
        nodes.sort_by_cached_key(|node| {
            let mut score = 0usize;
            for subject in subjects.clone() {
                score = score
                    .checked_add(
                        self.node_rules
                            .preference_score(self.node_matches, subject, node),
                    )
                    .assured("a score counts rules held in memory");
            }
            Reverse(score)
        });
        nodes.truncate(self.assignment_slots);
        nodes
    }

    /// Non-security BLAKE3: distributes controlled test assignments, not security decisions.
    fn assignment_seed_for(&self, members: &[NodeRef]) -> u64 {
        let mut hasher = blake3::Hasher::new();
        if let [member] = members {
            hasher.update(b"nervix/test-random-scheduler/model");
            hasher.update(&[0]);
            hasher.update(&self.domain_seed);
            hasher.update(member.kind.as_str().as_bytes());
            hasher.update(&[0]);
            hasher.update(member.identifier.as_str().as_bytes());
        } else {
            let mut members = members.to_vec();
            members.sort();
            hasher.update(b"nervix/test-random-scheduler/placement-unit");
            hasher.update(&[0]);
            hasher.update(&self.domain_seed);
            for member in members {
                hasher.update(member.kind.as_str().as_bytes());
                hasher.update(&[0]);
                hasher.update(member.identifier.as_str().as_bytes());
                hasher.update(&[0]);
            }
        }
        let mut seed = [0; 8];
        seed.copy_from_slice(&hasher.finalize().as_bytes()[..8]);
        u64::from_le_bytes(seed)
    }

    fn assignment(&self, members: &[NodeRef]) -> Vec<ClusterNodeName> {
        let mut nodes = self.cluster_nodes.to_vec();
        fastrand::Rng::with_seed(self.assignment_seed_for(members)).shuffle(&mut nodes);
        self.admitted(nodes, members.iter())
    }

    /// Deals one stable global unit index over a deterministically shuffled node order.
    fn unit_assignment(&self, entity: &NodeRef, position: usize) -> Vec<ClusterNodeName> {
        let mut nodes = self.cluster_nodes.to_vec();
        fastrand::Rng::with_seed(self.assignment_seed_for(std::slice::from_ref(entity)))
            .shuffle(&mut nodes);
        if !nodes.is_empty() {
            let shift = position % nodes.len();
            nodes.rotate_left(shift);
        }
        self.admitted(nodes, std::iter::once(entity))
    }

    /// Deals one unit of a hard colocation group over the shuffled order its members share, so
    /// every member lands where each member's node rules admit it.
    fn group_assignment(&self, members: &[NodeRef], position: usize) -> Vec<ClusterNodeName> {
        let mut order = self.cluster_nodes.to_vec();
        fastrand::Rng::with_seed(self.assignment_seed_for(members)).shuffle(&mut order);
        if !order.is_empty() {
            let shift = position % order.len();
            order.rotate_left(shift);
        }
        self.admitted(order, members.iter())
    }

    fn for_model(&self, key: &NodeRef, model: &Model) -> Vec<ClusterNodeName> {
        if let Model::Ingestor(_) = model
            && model.executes_on_every_cluster_node()
        {
            return self.cluster_nodes.to_vec();
        }
        if is_schedulable_model(model) {
            self.assignment(std::slice::from_ref(key))
        } else {
            Vec::new()
        }
    }
}

impl AssignmentPlanner<'_> {
    /// Ranks the nodes the node rules of every one of `units` admit, which are placed together, and
    /// fills the assignment slots from the best of them. A unit nothing admits gets no node.
    fn ranked_assignment(
        &mut self,
        preferred_order: &HashMap<ClusterNodeName, usize>,
        placement_order: &HashMap<ClusterNodeName, isize>,
        units: &[NodeUnitRef],
    ) -> Vec<ClusterNodeName> {
        let subjects = units
            .iter()
            .map(|unit| &unit.node)
            .collect::<std::collections::BTreeSet<_>>();
        let admitted = self
            .node_rules
            .admitted_by_all(self.node_matches, subjects.iter().copied());
        let suitability = self.memory.map(|memory| memory.suitability(units));
        let mut ordered_nodes = self
            .cluster_nodes
            .iter()
            .enumerate()
            .filter(|(_, node_id)| {
                admitted
                    .as_ref()
                    .is_none_or(|admitted| admitted.contains(*node_id))
            })
            .map(|(position, node_id)| {
                let MemoryFit { request, planned } = match &suitability {
                    Some(suitability) => suitability.of(node_id),
                    None => MemoryFit::default(),
                };
                AssignmentCandidate {
                    node_preference: self.node_preference(subjects.iter().copied(), node_id),
                    placement_order: placement_order.get(node_id).copied().unwrap_or(0),
                    request_fit: request,
                    preferred_order: preferred_order.get(node_id).copied().unwrap_or(0),
                    unit_primaries: Reverse(self.capacities.load(
                        node_id,
                        self.unit_primaries.get(node_id).copied().unwrap_or(0),
                    )),
                    load: Reverse(
                        self.capacities
                            .load(node_id, self.node_load.get(node_id).copied().unwrap_or(0)),
                    ),
                    planned_fit: planned,
                    round_robin_distance: Reverse(
                        (position + self.cluster_nodes.len()
                            - (*self.next_assignment % self.cluster_nodes.len()))
                            % self.cluster_nodes.len(),
                    ),
                    node_id: node_id.clone(),
                }
            })
            .collect::<Vec<_>>();
        ordered_nodes.sort_unstable();
        ordered_nodes.reverse();
        *self.next_assignment += 1;
        ordered_nodes
            .into_iter()
            .take(self.assignment_slots)
            .map(|candidate| candidate.node_id)
            .collect()
    }

    /// How many winning `PREFER` selectors of the runtime nodes in `subjects` admit `node`.
    fn node_preference<'n>(
        &self,
        subjects: impl IntoIterator<Item = &'n NodeRef>,
        node: &ClusterNodeName,
    ) -> usize {
        let mut score = 0usize;
        for subject in subjects {
            score = score
                .checked_add(
                    self.node_rules
                        .preference_score(self.node_matches, subject, node),
                )
                .assured("a score counts rules held in memory");
        }
        score
    }

    fn for_group(
        &mut self,
        members: &[NodeUnitRef],
        indices: &HashMap<NodeRef, NodeIndex>,
    ) -> Vec<ClusterNodeName> {
        if self.cluster_nodes.is_empty() {
            return Vec::new();
        }

        let mut preferred_order = HashMap::<ClusterNodeName, usize>::new();
        for member in members {
            let index = *indices
                .get(&member.node)
                .verified("every hard-group member was resolved against this graph");
            if matches!(member.unit.kind(), nervix_models::UnitKind::Partition(_)) {
                partition_locality_affinity(
                    self.graph,
                    index,
                    member.unit,
                    self.assigned_by_unit,
                    &mut HashSet::new(),
                    &mut preferred_order,
                );
            } else {
                for (node_id, score) in
                    locality_affinity_scores(self.graph, index, self.assigned_by_key)
                {
                    *preferred_order.entry(node_id).or_insert(0) += score;
                }
            }
        }
        let mut placement_order = HashMap::<ClusterNodeName, isize>::new();
        for member in members {
            for (node_id, score) in placement_unit_affinity_scores(
                member,
                self.placement_pairs,
                self.placement_topology,
                self.assigned_by_unit,
            ) {
                *placement_order.entry(node_id).or_insert(0) += score;
            }
        }
        self.ranked_assignment(&preferred_order, &placement_order, members)
    }

    fn for_model(
        &mut self,
        index: NodeIndex,
        unit: &NodeUnitRef,
        model: &Model,
    ) -> Vec<ClusterNodeName> {
        if self.cluster_nodes.is_empty() {
            return Vec::new();
        }

        match model {
            Model::Parametrizer(parametrizer) => {
                let preferred_order = parametrizer_partition_affinity(
                    self.graph,
                    &parametrizer.name,
                    unit.unit,
                    self.assigned_by_unit,
                );
                let placement_order = placement_unit_affinity_scores(
                    unit,
                    self.placement_pairs,
                    self.placement_topology,
                    self.assigned_by_unit,
                );
                self.ranked_assignment(
                    &preferred_order,
                    &placement_order,
                    std::slice::from_ref(unit),
                )
            }
            Model::Ingestor(_) if model.executes_on_every_cluster_node() => {
                self.cluster_nodes.to_vec()
            }
            Model::Generator(_)
            | Model::Inferencer(_)
            | Model::Ingestor(_)
            | Model::Reingestor(_)
            | Model::Relay(_)
            | Model::Lookup(_)
            | Model::Deduplicator(_)
            | Model::Correlator(_)
            | Model::Reorderer(_)
            | Model::Junction(_)
            | Model::WindowProcessor(_)
            | Model::WasmProcessor(_)
            | Model::Emitter(_) => {
                let preferred_order =
                    locality_affinity_scores(self.graph, index, self.assigned_by_key);
                let placement_order = placement_unit_affinity_scores(
                    unit,
                    self.placement_pairs,
                    self.placement_topology,
                    self.assigned_by_unit,
                );
                self.ranked_assignment(
                    &preferred_order,
                    &placement_order,
                    std::slice::from_ref(unit),
                )
            }
            _ => Vec::new(),
        }
    }
}

fn placement_unit_affinity_scores(
    subject: &NodeUnitRef,
    pairs: &HashMap<PlacementPair, ResolvedPlacementPair>,
    topology: &PlacementTopology,
    assigned: &HashMap<NodeUnitRef, ClusterNodeName>,
) -> HashMap<ClusterNodeName, isize> {
    let mut scores = HashMap::new();
    for (other, from_left) in topology.adjacent_hops(&subject.node) {
        let pair = if from_left {
            PlacementPair {
                left: subject.node.clone(),
                right: other.clone(),
            }
        } else {
            PlacementPair {
                left: other.clone(),
                right: subject.node.clone(),
            }
        };
        let Some(resolved) = pairs.get(&pair) else {
            continue;
        };
        let adjustment = match resolved.policy {
            PlacementPolicy::PreferColocation => 1,
            PlacementPolicy::SuggestSeparation => -1,
            PlacementPolicy::RequireColocation | PlacementPolicy::Neutral => continue,
        };
        for unit in resolved.correspondence.partners(from_left, subject.unit) {
            if let Some(primary) = assigned.get(&NodeUnitRef::new(other.clone(), unit)) {
                *scores.entry(primary.clone()).or_insert(0) += adjustment;
            }
        }
    }
    scores
}

/// The cluster nodes one unit of a scheduled node is assigned to, its primary first.
struct UnitAssignment {
    unit: Unit,
    nodes: Vec<ClusterNodeName>,
}

/// The number of cluster nodes one unit of `model` is limited to beyond what its assignment
/// already chose: an ordinary relay keeps only its owner, because only materialized relay state is
/// replicated. Every other node keeps its whole assignment, a listener that executes on every
/// cluster node included.
fn unit_assignment_limit(model: &Model) -> Option<usize> {
    match model {
        Model::Relay(relay) if relay.materialized_state.is_none() => Some(1),
        _ => None,
    }
}

/// What `node` is scheduled as with every unit placed as `assignments` say, after counting each
/// unit's nodes in `node_load` and recording the nodes of all its units in `assigned_by_key` for
/// the locality of the nodes placed after it.
fn place_scheduled_node(
    node: ActiveNode,
    schema_fingerprint: SchemaFingerprint,
    mut assignments: Vec<UnitAssignment>,
    node_load: &mut HashMap<ClusterNodeName, usize>,
    assigned_by_key: &mut HashMap<NodeRef, Vec<ClusterNodeName>>,
) -> NodeSchedule {
    let key = node.node_ref();
    let limit = unit_assignment_limit(node.config.as_ref());
    let mut seen = HashSet::new();
    let mut all_nodes = Vec::new();
    for assignment in &mut assignments {
        if let Some(limit) = limit {
            assignment.nodes.truncate(limit);
        }
        for assigned in &assignment.nodes {
            let count = node_load.entry(assigned.clone()).or_insert(0);
            *count = count
                .checked_add(1)
                .assured("a node's unit count stays below the number of units scheduled");
            if seen.insert(assigned.clone()) {
                all_nodes.push(assigned.clone());
            }
        }
    }
    if !all_nodes.is_empty() {
        assigned_by_key.insert(key, all_nodes);
    }
    let declared_units = assignments
        .iter()
        .map(|assignment| assignment.unit)
        .collect::<Vec<_>>();
    let mut scheduled = NodeSchedule::new((*node.config).clone(), schema_fingerprint)
        .with_resolved_parametrization(node.resolved_parametrization)
        .with_units(&declared_units);
    for assignment in assignments {
        let primary = assignment.nodes.first().cloned();
        scheduled
            .placement
            .place_unit(assignment.unit, primary, assignment.nodes)
            .then_some(())
            .assured("every assigned unit was read from the units this node is scheduled as");
    }
    scheduled
}

impl ActiveGraph {
    /// Product code reaches the scheduler here. A `testing` build routes its own callers through
    /// [`Self::schedule_for_domain_with_mode`] so a scenario can pick the mode, which leaves this
    /// entry point compiled for production builds and for this crate's own tests.
    ///
    /// `existing` is the schedule in force, which decides every parametrizer's partition epoch: a
    /// parametrizer whose count changed begins its next epoch, and its nodes keep the units its
    /// previous count placed keys in scheduled while they may still hold them.
    #[cfg(any(not(feature = "testing"), test))]
    pub(crate) fn schedule_for_domain(
        &self,
        domain: &DomainName,
        cluster_nodes: &[ClusterNodeName],
        replica_count: usize,
        existing: Option<&ScheduledDomain>,
        records: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
    ) -> Result<ScheduledDomain, Report<RegistryError>> {
        #[cfg(feature = "testing")]
        {
            self.schedule_for_domain_inner(
                domain,
                cluster_nodes,
                replica_count,
                existing,
                SchedulerMode::Sticky,
                records,
            )
        }
        #[cfg(not(feature = "testing"))]
        {
            self.schedule_for_domain_inner(domain, cluster_nodes, replica_count, existing, records)
        }
    }

    #[cfg(feature = "testing")]
    pub(crate) fn schedule_for_domain_with_mode(
        &self,
        domain: &DomainName,
        cluster_nodes: &[ClusterNodeName],
        replica_count: usize,
        existing: Option<&ScheduledDomain>,
        scheduler_mode: SchedulerMode,
        records: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
    ) -> Result<ScheduledDomain, Report<RegistryError>> {
        self.schedule_for_domain_inner(
            domain,
            cluster_nodes,
            replica_count,
            existing,
            scheduler_mode,
            records,
        )
    }

    fn schedule_for_domain_inner(
        &self,
        domain: &DomainName,
        cluster_nodes: &[ClusterNodeName],
        replica_count: usize,
        existing: Option<&ScheduledDomain>,
        #[cfg(feature = "testing")] scheduler_mode: SchedulerMode,
        records: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
    ) -> Result<ScheduledDomain, Report<RegistryError>> {
        let empty = PartitionTopology::default();
        let topology = match existing {
            Some(existing) => &existing.schedule.partition_topology,
            None => &empty,
        };
        self.schedule_for_domain_with_topology(
            DomainSchedulingInputs {
                domain,
                cluster_nodes,
                replica_count,
                existing,
                records,
                memory: None,
            },
            #[cfg(feature = "testing")]
            scheduler_mode,
            topology,
            None,
        )
    }

    /// Place the graph only after its observation-dependent units and placement rules resolve.
    pub(crate) fn schedule_for_domain_with_topology(
        &self,
        inputs: DomainSchedulingInputs<'_>,
        #[cfg(feature = "testing")] scheduler_mode: SchedulerMode,
        topology: &PartitionTopology,
        restored: Option<&nervix_models::PartitionTopologySnapshot>,
    ) -> Result<ScheduledDomain, Report<RegistryError>> {
        let domain = inputs.domain;
        let existing = inputs.existing;
        let models = existing.map(|existing| &existing.schedule);
        let specs = super::partition_topology::source_specs(domain, self)?;
        let empty = PartitionTopology::default();
        let previous = match (restored, models) {
            (Some(snapshot), _) => &snapshot.topology,
            (None, Some(schedule)) => &schedule.partition_topology,
            (None, None) => &empty,
        };
        let decision = super::partition_topology::decide(self, &specs, previous, &topology.sources);
        let topology = &decision.topology;
        let changed_sources = super::partition_topology::changed_source_parametrizers(
            domain, &specs, topology, models,
        )?;
        let graph = self.resolve_partition_topology(domain, topology, existing, restored)?;
        let partitions = graph.parametrizer_partitions(topology, models);
        let epochs = match restored {
            Some(snapshot) => {
                PartitionEpochs::restored(snapshot, &partitions).ok_or_else(|| {
                    Report::new(RegistryError::PartitionTopology {
                        domain: domain.clone(),
                    })
                })?
            }
            None => PartitionEpochs::decide(
                existing,
                &partitions,
                topology,
                &changed_sources,
                &graph.parametrizers_with_keyed_state(),
            ),
        };
        let candidates = candidate_records(inputs.cluster_nodes, inputs.records);
        let node_matches = if graph.placement.node_rules().is_empty() {
            NodeRuleMatches::default()
        } else {
            graph.placement.node_rules().evaluate(domain, &candidates)?
        };
        // The random test scheduler replaces the ranking, and with it everything placed around.
        #[cfg(feature = "testing")]
        let memory = match scheduler_mode {
            SchedulerMode::Sticky => inputs.memory,
            SchedulerMode::Random => None,
        };
        #[cfg(not(feature = "testing"))]
        let memory = inputs.memory;
        let placement = graph.placement.effective();
        let groups = UnitPlacementGroups::decide(&graph, &placement);
        let resolved = ResolvedUnits {
            epochs,
            node_matches,
            placement,
            groups,
        };
        let place = |surroundings: Option<Surroundings<'_>>| {
            graph.place_units(
                inputs,
                #[cfg(feature = "testing")]
                scheduler_mode,
                &resolved,
                surroundings,
            )
        };
        let placed = match memory {
            Some(MemoryPlacement { servers, previewed }) => {
                let units = graph.scheduled_units(&resolved.epochs);
                let mut standing = StandingUnits::decide(
                    existing.map(|existing| &existing.placement),
                    servers.live_nodes,
                    &resolved.groups,
                    graph.placement.node_rules(),
                    &resolved.node_matches,
                );
                if previewed {
                    let moves = standing.unsettled_moves(&units);
                    if !moves.is_empty() {
                        let placed = place(Some(Surroundings::without_memory(&standing)));
                        standing.settle_moves(&moves, &placed.owners);
                    }
                }
                let refused = || RegistryError::MemoryPlan {
                    domain: domain.clone(),
                };
                let plans = GraphMemory::of_graph(&graph, &partitions, &resolved.epochs)
                    .change_context_lazy(refused)?;
                let added = AddedMemory::new(&plans, servers.base).change_context_lazy(refused)?;
                let ledger = MemoryLedger::new(added, servers.rooms);
                place(Some(Surroundings::with_memory(
                    &standing,
                    ledger,
                    servers.live_nodes,
                    &units,
                )))
            }
            None => place(None),
        };
        let placement_groups = resolved
            .groups
            .groups
            .into_iter()
            .map(|members| PlacementGroup { members })
            .collect();
        let mut scheduled = ScheduledDomain::new(domain.clone(), placed.nodes, placement_groups)
            .with_partition_epochs(resolved.epochs.into_map())
            .with_partition_topology(topology.clone());
        if restored.is_none() {
            super::partition_topology::continue_source_epochs(&mut scheduled, existing);
        }
        Ok(scheduled)
    }

    /// Every unit the graph's nodes are scheduled as.
    fn scheduled_units(&self, epochs: &PartitionEpochs) -> Vec<NodeUnitRef> {
        let mut units = Vec::new();
        for node in self.graph.node_weights() {
            let identity = node.node_ref();
            for unit in epochs.scheduled_units(node) {
                units.push(NodeUnitRef::new(identity.clone(), unit));
            }
        }
        units
    }

    /// Gives every unit its nodes, one after another from the top of the dataflow, around what the
    /// domain already runs when `surroundings` has it.
    fn place_units(
        &self,
        inputs: DomainSchedulingInputs<'_>,
        #[cfg(feature = "testing")] scheduler_mode: SchedulerMode,
        resolved: &ResolvedUnits,
        mut surroundings: Option<Surroundings<'_>>,
    ) -> PlacedUnits {
        let DomainSchedulingInputs {
            domain: _,
            cluster_nodes,
            replica_count,
            existing,
            records,
            memory: _,
        } = inputs;
        let ResolvedUnits {
            epochs,
            node_matches,
            placement,
            groups: unit_groups,
        } = resolved;
        let cluster_nodes = SortedSet::from_unsorted(
            cluster_nodes
                .iter()
                .filter(|node| records.contains_key(*node))
                .cloned()
                .collect(),
        )
        .into_vec();
        let capabilities = records
            .iter()
            .map(|(node, committed)| (node.clone(), *committed.record.capabilities()))
            .collect::<BTreeMap<_, _>>();
        let capacities = super::node_capacity::CapacityWeights::new(&cluster_nodes, &capabilities);
        let node_rules = self.placement.node_rules();
        let assignment_slots = replica_count
            .min(cluster_nodes.len())
            .checked_add(1)
            .assured("a replica count clamped to the cluster leaves room for the primary slot");
        #[cfg(feature = "testing")]
        let random_assignment_planner = if let SchedulerMode::Random = scheduler_mode {
            Some(RandomAssignmentPlanner::new(
                inputs.domain,
                &cluster_nodes,
                assignment_slots,
                node_rules,
                node_matches,
            ))
        } else {
            None
        };
        let mut next_assignment = 0usize;
        let mut node_load = HashMap::<ClusterNodeName, usize>::new();
        let mut assigned_by_key = HashMap::<NodeRef, Vec<ClusterNodeName>>::new();
        let mut assigned_by_unit = HashMap::<NodeUnitRef, ClusterNodeName>::new();
        let mut group_assignments = HashMap::<usize, Vec<ClusterNodeName>>::new();
        let mut depth_cache = HashMap::<NodeIndex, usize>::new();
        let mut nodes = self
            .graph
            .node_indices()
            .map(|index| {
                let node = self
                    .graph
                    .node_weight(index)
                    .verified("this index came from the same graph, which is not modified here")
                    .clone();
                let depth = schedulable_depth(&self.graph, index, &mut depth_cache);
                PlacementCandidate { index, node, depth }
            })
            .collect::<Vec<_>>();
        nodes.sort_by(|left, right| {
            (left.node.kind == ModelKind::Parametrizer)
                .cmp(&(right.node.kind == ModelKind::Parametrizer))
                .then_with(|| left.depth.cmp(&right.depth))
                .then_with(|| left.node.kind.as_str().cmp(right.node.kind.as_str()))
                .then_with(|| {
                    left.node
                        .identifier
                        .as_str()
                        .cmp(right.node.identifier.as_str())
                })
                .then_with(|| left.index.index().cmp(&right.index.index()))
        });
        let index_by_key = nodes
            .iter()
            .map(|candidate| (candidate.node.node_ref(), candidate.index))
            .collect::<HashMap<_, _>>();
        let mut scheduled_nodes = Vec::with_capacity(nodes.len());
        for PlacementCandidate { index, node, .. } in nodes {
            let key = node.node_ref();
            let units = epochs.scheduled_units(&node);
            let mut working_load = node_load.clone();
            let mut unit_primaries = HashMap::new();
            let mut assignments = Vec::with_capacity(units.len());
            for unit in units.iter().copied() {
                #[cfg(feature = "testing")]
                let position = assignments.len();
                let member = NodeUnitRef::new(key.clone(), unit);
                let group_index = unit_groups.by_member.get(&member).copied();
                let cached = group_index
                    .and_then(|group| group_assignments.get(&group))
                    .cloned();
                let stays_on = match &surroundings {
                    Some(surroundings) if !node.config.executes_on_every_cluster_node() => {
                        surroundings.standing.owner(&member)
                    }
                    Some(_) | None => None,
                };
                let nodes = if let Some(cached) = cached {
                    cached
                } else {
                    let mut planner = AssignmentPlanner {
                        capacities: &capacities,
                        graph: &self.graph,
                        cluster_nodes: &cluster_nodes,
                        node_rules,
                        node_matches,
                        assigned_by_key: &assigned_by_key,
                        assigned_by_unit: &assigned_by_unit,
                        placement_pairs: &placement.pairs,
                        placement_topology: &self.placement.topology,
                        node_load: &working_load,
                        unit_primaries: &unit_primaries,
                        next_assignment: &mut next_assignment,
                        assignment_slots,
                        memory: match (&surroundings, stays_on) {
                            (Some(surroundings), None) => surroundings.memory.as_ref(),
                            (Some(_) | None, _) => None,
                        },
                    };
                    let nodes = if let Some(group) = group_index {
                        #[cfg(feature = "testing")]
                        let members = unit_groups.groups[group]
                            .iter()
                            .map(|member| member.node.clone())
                            .collect::<std::collections::BTreeSet<_>>()
                            .into_iter()
                            .collect::<Vec<_>>();
                        #[cfg(feature = "testing")]
                        if let Some(random) = &random_assignment_planner {
                            random.group_assignment(&members, position)
                        } else {
                            planner.for_group(&unit_groups.groups[group], &index_by_key)
                        }
                        #[cfg(not(feature = "testing"))]
                        planner.for_group(&unit_groups.groups[group], &index_by_key)
                    } else if units.len() > 1 {
                        let (unit_affinity, placement_order) = if node.kind == ModelKind::Emitter {
                            (
                                served_partition_affinity(
                                    &self.graph,
                                    index,
                                    unit,
                                    &assigned_by_unit,
                                ),
                                placement_unit_affinity_scores(
                                    &member,
                                    &placement.pairs,
                                    &self.placement.topology,
                                    &assigned_by_unit,
                                ),
                            )
                        } else if let Model::Parametrizer(parametrizer) = node.config.as_ref() {
                            (
                                parametrizer_partition_affinity(
                                    &self.graph,
                                    &parametrizer.name,
                                    unit,
                                    &assigned_by_unit,
                                ),
                                placement_unit_affinity_scores(
                                    &member,
                                    &placement.pairs,
                                    &self.placement.topology,
                                    &assigned_by_unit,
                                ),
                            )
                        } else if matches!(unit.kind(), nervix_models::UnitKind::Partition(_)) {
                            let mut affinity = HashMap::new();
                            partition_locality_affinity(
                                &self.graph,
                                index,
                                unit,
                                &assigned_by_unit,
                                &mut HashSet::new(),
                                &mut affinity,
                            );
                            let order = placement_unit_affinity_scores(
                                &member,
                                &placement.pairs,
                                &self.placement.topology,
                                &assigned_by_unit,
                            );
                            (affinity, order)
                        } else {
                            (
                                HashMap::new(),
                                placement_unit_affinity_scores(
                                    &member,
                                    &placement.pairs,
                                    &self.placement.topology,
                                    &assigned_by_unit,
                                ),
                            )
                        };
                        #[cfg(feature = "testing")]
                        if let Some(random) = &random_assignment_planner {
                            random.unit_assignment(&key, position)
                        } else {
                            planner.ranked_assignment(
                                &unit_affinity,
                                &placement_order,
                                std::slice::from_ref(&member),
                            )
                        }
                        #[cfg(not(feature = "testing"))]
                        planner.ranked_assignment(
                            &unit_affinity,
                            &placement_order,
                            std::slice::from_ref(&member),
                        )
                    } else {
                        #[cfg(feature = "testing")]
                        if let Some(random) = &random_assignment_planner {
                            random.for_model(&key, node.config.as_ref())
                        } else {
                            planner.for_model(index, &member, node.config.as_ref())
                        }
                        #[cfg(not(feature = "testing"))]
                        planner.for_model(index, &member, node.config.as_ref())
                    };
                    if stays_on.is_none()
                        && let Some(surroundings) = &mut surroundings
                        && let Some(memory) = &mut surroundings.memory
                        && let Some(owner) = nodes.first()
                    {
                        let together = match group_index {
                            Some(group) => unit_groups.groups[group].as_slice(),
                            None => std::slice::from_ref(&member),
                        };
                        memory.place(together, owner);
                    }
                    if let Some(group) = group_index {
                        group_assignments.insert(group, nodes.clone());
                    }
                    nodes
                };
                // A unit that has its node before the ranking keeps it. A unit no candidate's
                // record satisfies keeps its last assignment, which the data plane treats as an
                // unavailable owner, and is reported waiting until a node qualifies. A unit nothing
                // constrains keeps today's empty assignment.
                let constrained = match group_index {
                    Some(group) => node_rules
                        .admitted_by_all(
                            node_matches,
                            unit_groups.groups[group].iter().map(|member| &member.node),
                        )
                        .is_some(),
                    None => node_rules.admitted(node_matches, &key).is_some(),
                };
                let nodes = match (stays_on, &surroundings) {
                    (Some(owner), Some(surroundings)) => {
                        surroundings
                            .standing
                            .assignment(&member, owner, &nodes, assignment_slots)
                    }
                    _ if nodes.is_empty() && constrained => last_assignment(existing, &member),
                    _ => nodes,
                };
                if let Some(primary) = nodes.first() {
                    *unit_primaries.entry(primary.clone()).or_insert(0) += 1;
                }
                for assigned in &nodes {
                    *working_load.entry(assigned.clone()).or_insert(0) += 1;
                }
                assignments.push(UnitAssignment { unit, nodes });
            }
            let scheduled_node = place_scheduled_node(
                node,
                self.schema_fingerprint_for_index(index),
                assignments,
                &mut node_load,
                &mut assigned_by_key,
            );
            for (unit, assignment) in &scheduled_node.placement.units {
                if let Some(primary) = assignment.execution_node() {
                    assigned_by_unit.insert(
                        NodeUnitRef::new(scheduled_node.identity(), *unit),
                        primary.clone(),
                    );
                }
            }
            scheduled_nodes.push(scheduled_node);
        }
        PlacedUnits {
            nodes: scheduled_nodes,
            owners: assigned_by_unit,
        }
    }
}

/// Where `existing` last placed `member`, primary first; empty for a unit it never placed.
fn last_assignment(
    existing: Option<&ScheduledDomain>,
    member: &NodeUnitRef,
) -> Vec<ClusterNodeName> {
    let Some(existing) = existing else {
        return Vec::new();
    };
    let Some(unit) = existing.placement.unit(member) else {
        return Vec::new();
    };
    let mut nodes = Vec::with_capacity(unit.assigned_nodes.len());
    if let Some(primary) = &unit.primary_node {
        nodes.push(primary.clone());
    }
    for assigned in &unit.assigned_nodes {
        if Some(assigned) != unit.primary_node.as_ref() {
            nodes.push(assigned.clone());
        }
    }
    nodes
}

/// The committed records among `records` of the nodes in `cluster_nodes`, the candidates a node
/// rule's selector is evaluated over.
fn candidate_records(
    cluster_nodes: &[ClusterNodeName],
    records: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
) -> BTreeMap<ClusterNodeName, CommittedNodeRecord> {
    let mut candidates = BTreeMap::new();
    for node in cluster_nodes {
        if let Some(record) = records.get(node) {
            candidates.insert(node.clone(), record.clone());
        }
    }
    candidates
}

/// Uniform current records for decision fixtures that exercise neither hardware weighting nor
/// node rules: every node claims the same capacity, detects nothing and carries no tags.
#[cfg(test)]
pub(crate) fn uniform_records(
    nodes: &[ClusterNodeName],
) -> BTreeMap<ClusterNodeName, CommittedNodeRecord> {
    let capabilities = uniform_capabilities();
    nodes
        .iter()
        .map(|node| (node.clone(), committed_record(node, capabilities, &[])))
        .collect()
}

/// A committed record of `node` with `capabilities`, no detected device or runtime, and `tags`.
#[cfg(test)]
pub(crate) fn committed_record(
    node: &ClusterNodeName,
    capabilities: NodeCapabilities,
    tags: &[&str],
) -> CommittedNodeRecord {
    use meticulous::ResultExt as _;

    let mut record = nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
        .committed_node_record();
    let incarnation = record.record.identity().incarnation();
    record.record.claim.identity =
        nervix_models::ClusterNodeIdentity::new(node.clone(), incarnation);
    record.record.claim.capabilities = capabilities;
    record.record.properties.cpu_model =
        nervix_models::Detected::Undetected(nervix_models::UndetectedReason::NotReported);
    record.record.properties.gpus = nervix_models::GpuInventory::NoDevice;
    record.record.properties.onnx = nervix_models::OnnxRuntime {
        version: nervix_models::Detected::Undetected(nervix_models::UndetectedReason::NotReported),
        providers: nervix_models::Detected::Undetected(
            nervix_models::UndetectedReason::NotReported,
        ),
        cuda: nervix_models::CudaProviderRegistration::NotInLibrary,
    };
    record.record.tags = nervix_models::NodeTags::from_assignments(tags.iter().copied())
        .assured("a fixture names valid tags");
    record
}

/// Uniform current claims for decision fixtures that do not exercise hardware weighting.
#[cfg(test)]
pub(crate) fn uniform_capabilities() -> NodeCapabilities {
    NodeCapabilities {
        runtime: nervix_models::DataPlaneSettings::default().capabilities(),
        shutdown: nervix_models::ShutdownSettings::default().capabilities(),
        interconnect: nervix_interconnect::TransportSettings::default().capabilities(),
        dns: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
            .node_capability_record()
            .capabilities
            .dns,
        node_database: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
            .node_capability_record()
            .capabilities
            .node_database,
        consensus_database: nervix_arbitrary::Arbitrary::new(
            &[],
            nervix_arbitrary::Domain::Vocabulary,
        )
        .node_capability_record()
        .capabilities
        .consensus_database,
        consensus: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
            .node_capability_record()
            .capabilities
            .consensus,
        engines: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
            .node_engine_capabilities(),
        connector_host: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
            .node_connector_host_capabilities(),
        membership: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
            .node_membership_capabilities(),
        listeners: crate::application::ListenerSettings::default().bounds(),
        cpu_permits: nervix_models::CpuPermitCapabilities {
            data_path: std::num::NonZeroU64::MIN,
            password: std::num::NonZeroU64::MIN,
            control: std::num::NonZeroU64::MIN,
        },
        data_memory: nervix_models::DataMemoryCapabilities {
            data: std::num::NonZeroU64::MIN,
            completion_extra: std::num::NonZeroU64::MIN,
            transfer_extra: std::num::NonZeroU64::MIN,
            emitting_extra: std::num::NonZeroU64::MIN,
            quiesce_extra: std::num::NonZeroU64::MIN,
        },
        cpu_count: Some(std::num::NonZeroU64::MIN),
        memory_bytes: Some(std::num::NonZeroU64::MIN),
        host_memory_bytes: None,
        database_volume_bytes: 1 << 40,
        receive: nervix_interconnect::PeerReceiveSettings::default().bounds(),
    }
}

#[cfg(test)]
mod tests {

    use meticulous::ResultExt as _;

    #[test]
    fn committed_capacity_weights_partition_owners_and_repeats_the_same_assignment() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("domain name");
        registry
            .apply_batch(
                &domain,
                partitioned_relay_models("tenant_events", 32, false),
            )
            .expect("partitioned graph");
        let graph = registry.active_graph(&domain).expect("active graph");
        let nodes = three_nodes();
        let mut capabilities = uniform_records(&nodes);
        let large = capabilities.get_mut(&nodes[1]).expect("middle node claim");
        large.record.claim.capabilities.cpu_count = std::num::NonZeroU64::new(2);
        large.record.claim.capabilities.memory_bytes = std::num::NonZeroU64::new(2);
        let schedule = graph
            .schedule_for_domain(&domain, &nodes, 0, None, &capabilities)
            .assured("the fixture topology resolves");
        let relay = node_placement(&schedule, ModelKind::Relay, "tenant_events");
        let parametrizer = node_placement(&schedule, ModelKind::Parametrizer, "by_tenant");
        assert_eq!(parametrizer.units.len(), relay.units.len());
        for (unit, relay_assignment) in &relay.units {
            assert_eq!(
                parametrizer.units[unit].execution_node(),
                relay_assignment.execution_node(),
                "the parametrizer partition prefers its existing relay partition owner"
            );
        }
        let counts = nodes
            .iter()
            .map(|node| {
                relay
                    .units
                    .values()
                    .filter(|unit| unit.primary_node.as_ref() == Some(node))
                    .count()
            })
            .collect::<Vec<_>>();
        assert_eq!(counts, vec![8, 16, 8]);
        assert_eq!(
            schedule,
            graph
                .schedule_for_domain(&domain, &nodes, 0, None, &capabilities)
                .assured("the fixture topology resolves")
        );
        capabilities.remove(&nodes[2]);
        let restricted = graph
            .schedule_for_domain(&domain, &nodes, 0, None, &capabilities)
            .assured("the fixture topology resolves");
        assert!(
            node_placement(&restricted, ModelKind::Relay, "tenant_events")
                .units
                .values()
                .all(|unit| !unit.assigned_nodes.contains(&nodes[2]))
        );
        drop(graph);
        drop(registry);
    }

    #[test]
    fn single_parametrizer_partition_has_an_owner_and_replica() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");
        registry
            .apply_batch(&domain, partitioned_relay_models("events", 1, false))
            .expect("batch should succeed");
        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let nodes = three_nodes();
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &nodes,
                1,
                None,
                &crate::registry::uniform_records(&nodes),
            )
            .expect("the fixture topology resolves");
        let owner = node_placement(&schedule, ModelKind::Parametrizer, "by_tenant");
        let relay = node_placement(&schedule, ModelKind::Relay, "events");
        assert_eq!(owner.units.len(), 1);
        let unit = &owner.units[&Unit::SINGLE];
        assert_eq!(
            unit.execution_node(),
            relay.units[&Unit::SINGLE].execution_node()
        );
        assert_eq!(unit.replica_nodes().len(), 1);
        drop(graph);
        drop(registry);
    }

    use nervix_models::{
        AckMode, CodecName, CreateIngestor, CreateJunction, EndpointName, HttpEndpointIngestor,
        HttpIngestor, IngestorEntity, IngestorName, ModelName, NodeParametrization,
        ProcessorInputs, SyslogIngestor, SyslogListenerIngestor, WebsocketsEndpointIngestor,
        WebsocketsIngestor,
    };
    use nonzero_ext::nonzero;

    use super::*;
    use crate::registry::{
        test_fixtures::{
            branch_schema, client_model, codec, emitter, endpoint, full_graph_batch, ingestor,
            ingestor_with_params, named, node_placement, parametrizer_for_relay, placement,
            processor, reingestor, relay, relay_parametrized_by_relay_parametrizer,
            relay_parametrized_like, schema, syslog_client, unparametrized_transforming_outputs,
            vhost, wire_schema,
        },
        view::Registry,
    };

    #[cfg(feature = "testing")]
    #[test]
    fn placement_require_binds_the_random_test_scheduler() {
        let registry = Registry::new();
        let domain = DomainName::parse("placement_random_require").expect("valid domain");
        let mut models = full_graph_batch();
        models.push(placement(
            "critical_path",
            &["ing"],
            &["emit"],
            PlacementPolicy::RequireColocation,
            Some(nonzero!(1u64)),
        ));
        registry
            .apply_batch(&domain, models)
            .expect("placement should validate");
        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let schedule = graph
            .schedule_for_domain_with_mode(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ],
                0,
                None,
                SchedulerMode::Random,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        let owner = node_placement(&schedule, ModelKind::Ingestor, "ing")
            .assigned_single_node()
            .expect("ingestor should be assigned");
        assert_eq!(
            node_placement(&schedule, ModelKind::Deduplicator, "p99_proc").assigned_single_node(),
            Some(owner)
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Emitter, "emit").assigned_single_node(),
            Some(owner)
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Relay, "notifications").assigned_single_node(),
            Some(owner)
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Relay, "p99").assigned_single_node(),
            Some(owner)
        );
        let groups = &schedule.schedule.placement_groups;
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].members.len(), 5);
        assert_eq!(schedule.placement.group_primary(&groups[0]), Some(owner));
    }

    #[test]
    fn placement_suggest_separation_outranks_upstream_locality() {
        let registry = Registry::new();
        let domain = DomainName::parse("placement_suggest").expect("valid domain");
        let mut models = full_graph_batch();
        models.push(placement(
            "spread",
            &["ing"],
            &["p99_proc"],
            PlacementPolicy::SuggestSeparation,
            Some(nonzero!(1u64)),
        ));
        registry
            .apply_batch(&domain, models)
            .expect("placement should validate");
        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        let intake = node_placement(&schedule, ModelKind::Ingestor, "ing")
            .assigned_single_node()
            .assured("the intake has an owner");
        let relay = node_placement(&schedule, ModelKind::Relay, "notifications")
            .assigned_single_node()
            .assured("the relay has an owner");
        let processor = node_placement(&schedule, ModelKind::Deduplicator, "p99_proc")
            .assigned_single_node()
            .assured("the processor has an owner");
        assert_ne!(intake, relay, "the intake-to-relay hop prefers separation");
        assert_ne!(
            relay, processor,
            "the relay-to-processor hop prefers separation"
        );
    }

    #[test]
    fn placement_prefer_colocation_outranks_majority_upstream_locality() {
        let registry = Registry::new();
        let domain = DomainName::parse("placement_prefer").expect("valid domain");
        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_a"),
                    client_model("broker_b"),
                    client_model("broker_c"),
                    relay("source_a", "event_schema"),
                    relay("source_b", "event_schema"),
                    relay("source_c", "event_schema"),
                    relay("joined", "event_schema"),
                    ingestor("ing_a", "source_a", "event_codec", "broker_a"),
                    ingestor("ing_b", "source_b", "event_codec", "broker_b"),
                    ingestor("ing_c", "source_c", "event_codec", "broker_c"),
                    Model::Junction(CreateJunction {
                        labels: Default::default(),
                        memory_request: None,
                        name: named("join"),
                        from: ProcessorInputs::new(
                            vec![named("source_a"), named("source_b"), named("source_c")],
                            Vec::new(),
                        ),
                        output_routes: unparametrized_transforming_outputs("joined"),
                        parametrized_by: NodeParametrization::unparametrized(),
                        mode: AckMode::Attached,
                        filter_where: None,
                        materialized_state: Vec::new(),
                        error_arms: nervix_models::ErrorArms::NONE,
                    }),
                    placement(
                        "follow_b",
                        &["ing_b"],
                        &["join"],
                        PlacementPolicy::PreferColocation,
                        Some(nonzero!(1u64)),
                    ),
                ],
            )
            .expect("placement graph should validate");
        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_a").assigned_single_node(),
            Some(&named::<ClusterNodeName>("node-1"))
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_b").assigned_single_node(),
            Some(&named::<ClusterNodeName>("node-2"))
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_c").assigned_single_node(),
            Some(&named::<ClusterNodeName>("node-1"))
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Junction, "join").assigned_single_node(),
            Some(&named::<ClusterNodeName>("node-2")),
            "explicit placement preference must beat two upstream-locality votes for node-1"
        );
    }

    /// A parametrizer of `partitions` partitions keyed by one string field, and a relay it
    /// parametrizes.
    fn partitioned_relay_models(
        relay_name: &str,
        partitions: u16,
        materialized: bool,
    ) -> Vec<Model> {
        let Model::Parametrizer(mut by_tenant) =
            crate::registry::test_fixtures::parametrizer("by_tenant", "tenant_key")
        else {
            unreachable!("the branch fixture builds a branch model")
        };
        by_tenant.partitions = nervix_models::ParametrizerPartitions::Direct(
            std::num::NonZeroU16::new(partitions).expect("a positive partition count"),
        );
        let relay_model = if materialized {
            let Model::Relay(mut relay) = crate::registry::test_fixtures::relay_parametrized_by(
                relay_name,
                "event_schema",
                "by_tenant",
            ) else {
                unreachable!("the relay fixture builds a relay model")
            };
            relay.materialized_state = Some(nervix_models::MaterializedRelayState::LastByTimestamp);
            Model::Relay(relay)
        } else {
            crate::registry::test_fixtures::relay_parametrized_by(
                relay_name,
                "event_schema",
                "by_tenant",
            )
        };
        vec![
            schema("event_schema"),
            branch_schema("tenant_key", &["value"]),
            Model::Parametrizer(by_tenant),
            relay_model,
        ]
    }

    fn three_nodes() -> Vec<ClusterNodeName> {
        ["node-1", "node-2", "node-3"]
            .into_iter()
            .map(|name| ClusterNodeName::parse(name).expect("valid name"))
            .collect()
    }

    #[test]
    fn processor_partition_locality_prefers_each_upstream_primary_including_materialized_inputs() {
        use meticulous::ResultExt as _;

        let registry = Registry::new();
        let domain = DomainName::parse("default").assured("the fixture name is valid");
        let mut models = partitioned_relay_models("events", 4, true);
        models.push(crate::registry::test_fixtures::relay_parametrized_by(
            "outputs",
            "event_schema",
            "by_tenant",
        ));
        let Model::Junction(mut junction) =
            crate::registry::test_fixtures::junction("route", &["events"], "outputs")
        else {
            unreachable!("the junction fixture constructs a junction");
        };
        junction.parametrized_by = nervix_models::NodeParametrization::parametrized_by(
            "by_tenant"
                .try_into()
                .assured("the fixture parametrizer name is valid"),
        );
        junction
            .materialized_state
            .push(nervix_models::MaterializedStateDependency {
                relay: "events"
                    .try_into()
                    .assured("the fixture relay name is valid"),
                policy: nervix_models::MaterializedStatePolicy::RequiredWait,
            });
        models.push(Model::Junction(junction));
        registry
            .apply_batch(&domain, models)
            .assured("the graph uses one exact schema and named parametrizer");
        let graph = registry
            .active_graph(&domain)
            .assured("the batch installed the graph");
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &three_nodes(),
                1,
                None,
                &crate::registry::uniform_records(&three_nodes()),
            )
            .assured("the fixture topology resolves");
        let upstream = node_placement(&schedule, ModelKind::Relay, "events");
        let processor = node_placement(&schedule, ModelKind::Junction, "route");
        assert_eq!(processor.units.len(), 4);
        for (unit, assignment) in &processor.units {
            assert_eq!(
                assignment.execution_node(),
                upstream.units[unit].execution_node(),
                "partition {unit:?} follows its primary"
            );
            assert_eq!(assignment.replica_nodes().len(), 1);
        }
        drop(graph);
        drop(registry);
    }

    #[test]
    fn schedule_places_each_relay_partition_as_its_own_unit_spread_over_the_cluster() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");
        registry
            .apply_batch(&domain, partitioned_relay_models("tenant_events", 4, false))
            .expect("batch should succeed");
        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let nodes = three_nodes();

        let schedule = graph
            .schedule_for_domain(
                &domain,
                &nodes,
                0,
                None,
                &crate::registry::uniform_records(&nodes),
            )
            .assured("the fixture topology resolves");

        let relay = node_placement(&schedule, ModelKind::Relay, "tenant_events");
        let units = relay.units.keys().copied().collect::<Vec<_>>();
        assert_eq!(
            units,
            vec![
                Unit::partition(0),
                Unit::partition(1),
                Unit::partition(2),
                Unit::partition(3)
            ]
        );
        let mut owners = std::collections::BTreeSet::new();
        for unit in relay.units.values() {
            let owner = unit
                .primary_node
                .clone()
                .expect("every partition has an owner");
            assert_eq!(
                unit.assigned_nodes,
                vec![owner.clone()],
                "an ordinary relay has no replicas"
            );
            owners.insert(owner);
        }
        assert_eq!(
            owners.len(),
            3,
            "four partitions spread over all three nodes"
        );
        assert_eq!(
            relay.primary_node(),
            None,
            "a partitioned relay has no one owner"
        );
        let placed = schedule
            .node(&NodeRef::new(
                ModelKind::Relay,
                named::<ModelName>("tenant_events"),
            ))
            .assured("the schedule holds the fixture relay");
        assert_eq!(placed.execution_node(), None);
        assert_eq!(placed.execution_nodes().len(), 3);

        let again = graph
            .schedule_for_domain(
                &domain,
                &nodes,
                0,
                None,
                &crate::registry::uniform_records(&nodes),
            )
            .assured("the fixture topology resolves");
        assert_eq!(again, schedule, "the same inputs place the same partitions");
    }

    #[test]
    fn schedule_gives_each_materialized_relay_partition_its_own_replicas() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");
        registry
            .apply_batch(&domain, partitioned_relay_models("tenant_state", 2, true))
            .expect("batch should succeed");
        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");

        let schedule = graph
            .schedule_for_domain(
                &domain,
                &three_nodes(),
                1,
                None,
                &crate::registry::uniform_records(&three_nodes()),
            )
            .assured("the fixture topology resolves");

        let relay = node_placement(&schedule, ModelKind::Relay, "tenant_state");
        assert_eq!(relay.units.len(), 2);
        for unit in relay.units.values() {
            assert_eq!(
                unit.assigned_nodes.len(),
                2,
                "each partition keeps one state replica"
            );
            assert_eq!(unit.replica_nodes().len(), 1);
        }
    }

    #[test]
    fn schedule_spreads_independent_ingestors_before_locality_applies() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_a"),
                    client_model("broker_b"),
                    relay("notifications_a", "event_schema"),
                    relay("notifications_b", "event_schema"),
                    ingestor("ing_a", "notifications_a", "event_codec", "broker_a"),
                    ingestor("ing_b", "notifications_b", "event_codec", "broker_b"),
                ],
            )
            .expect("batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_a")
                .single_unit()
                .assigned_nodes,
            vec![named::<ClusterNodeName>("node-1")]
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_b")
                .single_unit()
                .assigned_nodes,
            vec![named::<ClusterNodeName>("node-2")]
        );
    }

    #[test]
    fn schedule_prefers_upstream_locality_for_dedicated_chain() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(&domain, full_graph_batch())
            .expect("batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        let ingestor_node = node_placement(&schedule, ModelKind::Ingestor, "ing")
            .assigned_single_node()
            .cloned()
            .clone();
        let processor_node = node_placement(&schedule, ModelKind::Deduplicator, "p99_proc")
            .assigned_single_node()
            .cloned()
            .clone();
        let emitter_node = node_placement(&schedule, ModelKind::Emitter, "emit")
            .assigned_single_node()
            .cloned()
            .clone();

        assert_eq!(processor_node, ingestor_node);
        assert_eq!(emitter_node, processor_node);
    }

    #[cfg(feature = "testing")]
    #[test]
    fn random_test_scheduler_preserves_singleton_seed_and_assignment() {
        let domain = DomainName::parse("default").expect("valid domain");
        let mut domain_hasher = blake3::Hasher::new();
        domain_hasher.update(b"nervix/test-random-scheduler/domain");
        domain_hasher.update(&[0]);
        domain_hasher.update(domain.as_str().as_bytes());
        let domain_seed = *domain_hasher.finalize().as_bytes();
        let member = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("ing"));

        let mut expected_hasher = blake3::Hasher::new();
        expected_hasher.update(b"nervix/test-random-scheduler/model");
        expected_hasher.update(&[0]);
        expected_hasher.update(&domain_seed);
        expected_hasher.update(member.kind.as_str().as_bytes());
        expected_hasher.update(&[0]);
        expected_hasher.update(member.identifier.as_str().as_bytes());
        let mut expected_seed = [0; 8];
        expected_seed.copy_from_slice(&expected_hasher.finalize().as_bytes()[..8]);
        let expected_seed = u64::from_le_bytes(expected_seed);

        let cluster_nodes = [
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ];
        let node_rules = crate::registry::node_rules::NodeRules::default();
        let node_matches = crate::registry::node_rules::NodeRuleMatches::default();
        let planner = super::RandomAssignmentPlanner::new(
            &domain,
            &cluster_nodes,
            1,
            &node_rules,
            &node_matches,
        );

        assert_eq!(
            planner.assignment_seed_for(std::slice::from_ref(&member)),
            expected_seed,
            "a singleton must retain the pre-placement random-scheduler seed"
        );
        let mut expected_assignment = cluster_nodes.to_vec();
        fastrand::Rng::with_seed(expected_seed).shuffle(&mut expected_assignment);
        expected_assignment.truncate(1);
        assert_eq!(
            planner.assignment(std::slice::from_ref(&member)),
            expected_assignment,
            "a singleton must retain the pre-placement randomized assignment"
        );
    }

    #[cfg(feature = "testing")]
    #[test]
    fn random_test_schedule_is_stable_for_unchanged_inputs() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(&domain, full_graph_batch())
            .expect("batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let cluster_nodes = [
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ];
        let expected = graph
            .schedule_for_domain_with_mode(
                &domain,
                &cluster_nodes,
                0,
                None,
                SchedulerMode::Random,
                &crate::registry::uniform_records(&cluster_nodes),
            )
            .assured("the fixture topology resolves");
        for _ in 0..32 {
            assert_eq!(
                graph
                    .schedule_for_domain_with_mode(
                        &domain,
                        &cluster_nodes,
                        0,
                        None,
                        SchedulerMode::Random,
                        &crate::registry::uniform_records(&cluster_nodes),
                    )
                    .assured("the fixture topology resolves"),
                expected,
                "periodic reconciliation must not move an unchanged random schedule"
            );
        }
    }

    #[test]
    fn syslog_server_ingestor_is_assigned_to_every_cluster_node() {
        let registry = Registry::new();
        let domain = DomainName::parse("syslog_cluster_wide").expect("valid domain");
        let mut models = full_graph_batch();
        let ingestor = models
            .iter_mut()
            .find_map(|model| match model {
                Model::Ingestor(ingestor) if ingestor.name == named("ing") => Some(ingestor),
                _ => None,
            })
            .expect("full graph must contain ing");
        let nervix_models::IngestorInput::Transport(transport) = &mut ingestor.input else {
            panic!("the full graph's ingestor reads a transport");
        };
        transport.source =
            IngestorEntity::Syslog(SyslogIngestor::Listener(SyslogListenerIngestor {
                client: named("syslog_listener"),
                mode: nervix_models::SyslogIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: nervix_models::IngestQuiesceMode::Suspend,
            }));
        models.push(syslog_client("syslog_listener"));
        registry
            .apply_batch(&domain, models)
            .expect("syslog graph should validate");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let cluster_nodes = [
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ];
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &cluster_nodes,
                0,
                None,
                &crate::registry::uniform_records(&cluster_nodes),
            )
            .assured("the fixture topology resolves");
        let ingestor = schedule
            .node(&NodeRef::new(
                ModelKind::Ingestor,
                named::<ModelName>("ing"),
            ))
            .assured("the schedule holds the fixture ingestor");
        assert_eq!(
            ingestor.placement.single_unit().assigned_nodes,
            cluster_nodes
        );
        assert_eq!(ingestor.execution_node(), None);
        assert!(cluster_nodes.iter().all(|node| ingestor.executes_on(node)));
    }

    #[cfg(feature = "testing")]
    #[test]
    fn random_test_schedule_ignores_upstream_locality_across_domains() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(&domain, full_graph_batch())
            .expect("batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let cluster_nodes = [
            named::<ClusterNodeName>("node-1"),
            named::<ClusterNodeName>("node-2"),
            named::<ClusterNodeName>("node-3"),
        ];
        let observed_cross_node_path = (0..32).any(|suffix| {
            let scheduled_domain =
                DomainName::parse(&format!("test_{suffix}")).expect("valid test domain");
            let schedule = graph
                .schedule_for_domain_with_mode(
                    &scheduled_domain,
                    &cluster_nodes,
                    0,
                    None,
                    SchedulerMode::Random,
                    &crate::registry::uniform_records(&cluster_nodes),
                )
                .assured("the fixture topology resolves");
            let ingestor =
                node_placement(&schedule, ModelKind::Ingestor, "ing").assigned_single_node();
            let processor = node_placement(&schedule, ModelKind::Deduplicator, "p99_proc")
                .assigned_single_node();
            let emitter =
                node_placement(&schedule, ModelKind::Emitter, "emit").assigned_single_node();
            ingestor != processor || processor != emitter
        });

        assert!(
            observed_cross_node_path,
            "independent random assignments should split paths across test domains"
        );
    }

    #[test]
    fn schedule_prefers_majority_upstream_locality_for_shared_downstream() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    client_model("broker_a"),
                    client_model("broker_b"),
                    client_model("broker_c"),
                    client_model("broker_out"),
                    relay_parametrized_by_relay_parametrizer("root_a", "event_schema"),
                    relay_parametrized_by_relay_parametrizer("root_b", "event_schema"),
                    relay_parametrized_by_relay_parametrizer("root_c", "event_schema"),
                    relay_parametrized_like("branch_a", "event_schema", "root_a"),
                    relay_parametrized_like("branch_b", "event_schema", "root_b"),
                    relay_parametrized_like("branch_c", "event_schema", "root_c"),
                    relay_parametrized_by_relay_parametrizer("shared", "event_schema"),
                    branch_schema("value_branch", &["value"]),
                    parametrizer_for_relay("root_a", "value_branch"),
                    parametrizer_for_relay("root_b", "value_branch"),
                    parametrizer_for_relay("root_c", "value_branch"),
                    parametrizer_for_relay("shared", "value_branch"),
                    ingestor_with_params("ing_a", "root_a", "event_codec", "broker_a", &["value"]),
                    ingestor_with_params("ing_b", "root_b", "event_codec", "broker_b", &["value"]),
                    ingestor_with_params("ing_c", "root_c", "event_codec", "broker_c", &["value"]),
                    processor("proc_a", "root_a", "branch_a"),
                    processor("proc_b", "root_b", "branch_b"),
                    processor("proc_c", "root_c", "branch_c"),
                    reingestor("shared_a", "branch_a", "shared", &["value"]),
                    reingestor("shared_b", "branch_b", "shared", &["value"]),
                    reingestor("shared_c", "branch_c", "shared", &["value"]),
                    emitter("emit_shared", "shared", "event_codec", "broker_out"),
                ],
            )
            .expect("batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_a")
                .single_unit()
                .assigned_nodes,
            vec![named::<ClusterNodeName>("node-1")]
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_b")
                .single_unit()
                .assigned_nodes,
            vec![named::<ClusterNodeName>("node-2")]
        );
        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "ing_c")
                .single_unit()
                .assigned_nodes,
            vec![named::<ClusterNodeName>("node-1")]
        );

        assert_eq!(
            node_placement(&schedule, ModelKind::Emitter, "emit_shared")
                .single_unit()
                .assigned_nodes,
            vec![named::<ClusterNodeName>("node-1")]
        );
    }

    #[test]
    fn schedule_places_server_side_ingestors_on_all_live_nodes() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    vhost("public", &["events.example.com"]),
                    endpoint(
                        "ingest_http",
                        "public",
                        "/ingest",
                        nervix_models::EndpointType::Http,
                    ),
                    relay("notifications", "event_schema"),
                    Model::Ingestor(CreateIngestor {
                        labels: Default::default(),
                        memory_request: None,
                        name: IngestorName::parse("http_ing").expect("valid identifier"),
                        output_routes: unparametrized_transforming_outputs("notifications"),
                        input: nervix_models::IngestorInput::Transport(
                            nervix_models::TransportIngestorInput {
                                source: IngestorEntity::Http(HttpIngestor::Endpoint(
                                    HttpEndpointIngestor {
                                        endpoint: EndpointName::parse("ingest_http")
                                            .expect("valid identifier"),
                                        mode: nervix_models::EndpointIngestMode::NoAck,
                                        quiesce: nervix_models::IngestQuiesceMode::EndpointBuffer {
                                            max_size: "1MiB".to_string(),
                                            response:
                                                nervix_models::EndpointPauseResponse::Immediate,
                                        },
                                    },
                                )),
                                codec: CodecName::parse("event_codec").expect("valid identifier"),
                            },
                        ),
                        timestamp_source: None,
                        error_arms: nervix_models::ErrorArms::NONE,

                        filter_where: None,
                    }),
                ],
            )
            .expect("batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        assert_eq!(
            node_placement(&schedule, ModelKind::Ingestor, "http_ing")
                .single_unit()
                .assigned_nodes,
            vec![
                named::<ClusterNodeName>("node-1"),
                named::<ClusterNodeName>("node-2"),
                named::<ClusterNodeName>("node-3")
            ]
        );

        let live_nodes = [named("node-1"), named("node-2"), named("node-3")];
        for eligible in [Vec::new(), vec![named("node-2")]] {
            let mut schedule = graph
                .schedule_for_domain(
                    &domain,
                    &eligible,
                    0,
                    None,
                    &crate::registry::uniform_records(&eligible),
                )
                .assured("the fixture topology resolves");
            super::assign_server_listener_nodes(&mut schedule, &live_nodes);
            let listener = schedule
                .node(&NodeRef::new(
                    ModelKind::Ingestor,
                    named::<ModelName>("http_ing"),
                ))
                .assured("the schedule holds the fixture listener");
            assert_eq!(listener.placement.single_unit().assigned_nodes, live_nodes);
            assert!(live_nodes.iter().all(|node| listener.executes_on(node)));
            assert_eq!(
                node_placement(&schedule, ModelKind::Relay, "notifications")
                    .single_unit()
                    .assigned_nodes,
                eligible
            );
            super::assign_server_listener_nodes(&mut schedule, &live_nodes[..2]);
            assert_eq!(
                node_placement(&schedule, ModelKind::Ingestor, "http_ing")
                    .single_unit()
                    .assigned_nodes,
                live_nodes[..2]
            );
        }
    }

    #[test]
    fn schedule_removes_server_side_ingestor_placements_for_missing_nodes() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");

        registry
            .apply_batch(
                &domain,
                vec![
                    schema("event_schema"),
                    wire_schema("event_wire"),
                    codec("event_codec", "event_schema"),
                    vhost("public", &["events.example.com"]),
                    endpoint(
                        "ingest_ws",
                        "public",
                        "/ws",
                        nervix_models::EndpointType::Websockets,
                    ),
                    relay("notifications", "event_schema"),
                    Model::Ingestor(CreateIngestor {
                        labels: Default::default(),
                        memory_request: None,
                        name: IngestorName::parse("ws_ing").expect("valid identifier"),
                        output_routes: unparametrized_transforming_outputs("notifications"),
                        input: nervix_models::IngestorInput::Transport(
                            nervix_models::TransportIngestorInput {
                                source: IngestorEntity::Websockets(WebsocketsIngestor::Endpoint(
                                    WebsocketsEndpointIngestor {
                                        endpoint: EndpointName::parse("ingest_ws")
                                            .expect("valid identifier"),
                                        mode: nervix_models::EndpointIngestMode::NoAck,
                                        quiesce: nervix_models::IngestQuiesceMode::EndpointBuffer {
                                            max_size: "1MiB".to_string(),
                                            response:
                                                nervix_models::EndpointPauseResponse::Immediate,
                                        },
                                    },
                                )),
                                codec: CodecName::parse("event_codec").expect("valid identifier"),
                            },
                        ),
                        timestamp_source: None,
                        error_arms: nervix_models::ErrorArms::NONE,

                        filter_where: None,
                    }),
                ],
            )
            .expect("batch should succeed");

        let graph = registry
            .active_graph(&domain)
            .expect("graph should be installed");
        let initial_schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-2").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");
        let reduced_schedule = graph
            .schedule_for_domain(
                &domain,
                &[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ],
                0,
                None,
                &crate::registry::uniform_records(&[
                    ClusterNodeName::parse("node-1").expect("valid name"),
                    ClusterNodeName::parse("node-3").expect("valid name"),
                ]),
            )
            .assured("the fixture topology resolves");

        assert_eq!(
            node_placement(&initial_schedule, ModelKind::Ingestor, "ws_ing")
                .single_unit()
                .assigned_nodes,
            vec![
                named::<ClusterNodeName>("node-1"),
                named::<ClusterNodeName>("node-2"),
                named::<ClusterNodeName>("node-3")
            ]
        );
        assert_eq!(
            node_placement(&reduced_schedule, ModelKind::Ingestor, "ws_ing")
                .single_unit()
                .assigned_nodes,
            vec![
                named::<ClusterNodeName>("node-1"),
                named::<ClusterNodeName>("node-3")
            ]
        );
    }
}
