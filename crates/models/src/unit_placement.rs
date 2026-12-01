//! Where the units of a domain's nodes run, apart from the Models that declare the nodes.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The placement and state lifetime of one unit, the placement of a node and of a
//!   domain, the committed record of one unit with its generation, and the recorded ownership
//!   transitions and resets.
//! - **Depends on.** Node, unit and cluster-node identities, a scheduled node's declaration, and the
//!   WASM state generations a transition carries.
//! - **Must not know.** How a placement is decided, how it is applied to a node, or how state moves
//!   between owners.
//!
//! This is replicated control-plane state, which belongs to consensus rather than to the
//! vocabulary: the crate root names that contradiction.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU64,
};

use meticulous::OptionExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::AsRefStr;

use crate::{
    BranchKeyFingerprint, ClusterNodeName, CommandExecutionReference, Model, NodeRef, NodeUnitRef,
    PlacementGroup, ResolvedParametrization, Unit, WasmSavedStateRejection, WasmStateGeneration,
    WasmStateGenerations, WasmStateRecoveries, WasmStateRecoveryAdmission,
    WasmStateRecoveryOutcome, WasmStateReset, WasmStateResetPhase, WasmStateResetReason,
    WasmStateResetScope,
};

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Serialize,
    Deserialize,
    AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum OwnershipStateComponent {
    BranchAggregated,
    BranchLifecycle,
    Deduplicator,
    KafkaOffsets,
    MaterializedRelay,
    WasmProcessor,
    WindowProcessor,
    Inferencer,
}

impl OwnershipStateComponent {
    /// Whether a backup archive carries this component's state. Branch-aggregated metrics are
    /// never archived: a restored entity starts its metrics afresh.
    pub fn is_archived(self) -> bool {
        match self {
            Self::BranchAggregated => false,
            Self::BranchLifecycle
            | Self::Deduplicator
            | Self::KafkaOffsets
            | Self::MaterializedRelay
            | Self::WasmProcessor
            | Self::WindowProcessor
            | Self::Inferencer => true,
        }
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Serialize,
    Deserialize,
    AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum OwnershipStateRecoveryOutcome {
    Complete,
    Unverified,
    Reset,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Serialize,
    Deserialize,
    AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum OwnershipStateResetCause {
    MissingCheckpoint,
    InvalidCheckpoint,
    ConflictingCheckpoint,
    ExpiredBranchMetadata,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize,
)]
pub struct OwnershipStateReset {
    pub component: OwnershipStateComponent,
    pub cause: OwnershipStateResetCause,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct OwnershipTransition {
    pub id: String,
    pub source: ClusterNodeName,
    pub destination: ClusterNodeName,
    pub state_recovery: OwnershipStateRecoveryOutcome,
    pub resets: Vec<OwnershipStateReset>,
}

/// Placement, ownership transition and guest-state lifetime of one execution unit: where the unit
/// is, which cluster nodes keep its replicas and what is recorded about its state.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ScheduledUnit {
    pub primary_node: Option<ClusterNodeName>,
    pub assigned_nodes: Vec<ClusterNodeName>,
    pub ownership_transition: Option<OwnershipTransition>,
    /// Present only for a WASM processor. Every unit owns its own branch generations.
    pub wasm_state_generations: Option<WasmStateGenerations>,
    pub wasm_state_reset: Option<WasmStateReset>,
    pub wasm_state_recoveries: Option<WasmStateRecoveries>,
}

impl ScheduledUnit {
    pub fn is_primary_on(&self, node: &ClusterNodeName) -> bool {
        self.primary_node
            .as_ref()
            .is_some_and(|primary| primary == node)
            || (self.primary_node.is_none() && self.assigned_nodes.contains(node))
    }

    pub fn execution_node(&self) -> Option<&ClusterNodeName> {
        self.primary_node
            .as_ref()
            .or(match self.assigned_nodes.as_slice() {
                [node] => Some(node),
                _ => None,
            })
    }

    pub fn replica_nodes(&self) -> Vec<&ClusterNodeName> {
        self.assigned_nodes
            .iter()
            .filter(|node| Some(*node) != self.primary_node.as_ref())
            .collect()
    }

    pub fn is_assigned_to(&self, node: &ClusterNodeName) -> bool {
        self.assigned_nodes.iter().any(|assigned| assigned == node)
    }

    /// Whether `other` gives this unit the same primary owner and the same replicas.
    pub fn has_same_assignment_as(&self, other: &Self) -> bool {
        self.primary_node == other.primary_node && self.assigned_nodes == other.assigned_nodes
    }

    /// Every cluster node this unit is assigned to, its owner included.
    pub fn nodes(&self) -> BTreeSet<ClusterNodeName> {
        let mut nodes = BTreeSet::new();
        nodes.extend(self.primary_node.iter().cloned());
        nodes.extend(self.assigned_nodes.iter().cloned());
        nodes
    }

    /// The unit of a node configured by `config`, before any cluster node runs it.
    pub fn unplaced(config: &Model) -> Self {
        let (wasm_state_generations, wasm_state_recoveries) = match config {
            Model::WasmProcessor(_) => (
                Some(WasmStateGenerations::first()),
                Some(WasmStateRecoveries::empty()),
            ),
            _ => (None, None),
        };
        Self {
            primary_node: None,
            assigned_nodes: Vec::new(),
            ownership_transition: None,
            wasm_state_generations,
            wasm_state_reset: None,
            wasm_state_recoveries,
        }
    }
}

/// How often one committed record has been written, starting at one for the write that created it.
///
/// A change states the generation of every record it read, and is refused once one of them was
/// written again. A record that is removed and created afresh starts over, so a generation names a
/// write of one record only together with the generation of the Models it was created beside.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RecordGeneration(NonZeroU64);

impl RecordGeneration {
    /// The generation of a record's first write.
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    pub const fn new(number: NonZeroU64) -> Self {
        Self(number)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// The generation the next write of this record leaves.
    pub fn next(self) -> Self {
        Self(
            self.0
                .checked_add(1)
                .assured("one record is written fewer than 2^64 times in the life of a cluster"),
        )
    }

    /// The generation a write leaves of a record that was last written at `current`, or that did
    /// not exist.
    pub fn after(current: Option<Self>) -> Self {
        match current {
            Some(current) => current.next(),
            None => Self::FIRST,
        }
    }
}

impl fmt::Display for RecordGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The committed record of one unit: where the unit is now, under a generation that rises with
/// every write of the record.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct UnitRecord {
    pub generation: RecordGeneration,
    pub actual: ScheduledUnit,
}

/// Where the units of one node run, in unit order. A node nothing schedules has no units.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodePlacement {
    pub units: BTreeMap<Unit, ScheduledUnit>,
}

/// The placement of every node nothing schedules.
static NO_UNITS: NodePlacement = NodePlacement {
    units: BTreeMap::new(),
};

impl NodePlacement {
    /// The unplaced `units` of a node configured by `config`.
    pub fn unplaced(config: &Model, units: impl IntoIterator<Item = Unit>) -> Self {
        Self {
            units: units
                .into_iter()
                .map(|unit| (unit, ScheduledUnit::unplaced(config)))
                .collect(),
        }
    }

    /// Whether this node is scheduled as instance units.
    pub fn is_instanced(&self) -> bool {
        self.units
            .keys()
            .any(|unit| matches!(unit.kind(), crate::UnitKind::Instance(_)))
    }

    /// Whether this node is scheduled as several partition units.
    pub fn is_partitioned(&self) -> bool {
        self.units
            .keys()
            .any(|unit| matches!(unit.kind(), crate::UnitKind::Partition(_)))
    }

    /// The placement of `unit`, when this node is scheduled as it.
    pub fn unit(&self, unit: Unit) -> Option<&ScheduledUnit> {
        self.units.get(&unit)
    }

    /// Places `unit` on `assigned`, with `primary` owning its state. A unit this node is not
    /// scheduled as is left alone and reported as not placed.
    pub fn place_unit(
        &mut self,
        unit: Unit,
        primary: Option<ClusterNodeName>,
        assigned: Vec<ClusterNodeName>,
    ) -> bool {
        let Some(scheduled) = self.units.get_mut(&unit) else {
            return false;
        };
        scheduled.primary_node = primary;
        scheduled.assigned_nodes = assigned;
        true
    }

    /// Places every unit of this node on `assigned`, with `primary` owning its state.
    pub fn place_every_unit(
        &mut self,
        primary: Option<ClusterNodeName>,
        assigned: Vec<ClusterNodeName>,
    ) {
        for unit in self.units.values_mut() {
            unit.primary_node = primary.clone();
            unit.assigned_nodes = assigned.clone();
        }
    }

    /// Records `transition` as the ownership move of every unit of this node.
    pub fn record_ownership_transition_of_every_unit(&mut self, transition: &OwnershipTransition) {
        for unit in self.units.values_mut() {
            unit.ownership_transition = Some(transition.clone());
        }
    }

    /// The unit of a node with exactly one execution unit, regardless of its unit kind.
    pub fn single_unit(&self) -> &ScheduledUnit {
        self.sole_unit()
            .assured("this operation selects a node with exactly one execution unit")
    }

    /// The unit of a node with exactly one execution unit, mutably.
    pub fn single_unit_mut(&mut self) -> &mut ScheduledUnit {
        self.sole_unit_mut()
            .assured("this operation selects a node with exactly one execution unit")
    }

    /// The one execution unit of a node, or `None` when its units have distinct placements.
    pub fn sole_unit(&self) -> Option<&ScheduledUnit> {
        match self.units.len() {
            1 => self.units.values().next(),
            _ => None,
        }
    }

    /// The one execution unit of a node, mutably, or `None` for several units.
    pub fn sole_unit_mut(&mut self) -> Option<&mut ScheduledUnit> {
        match self.units.len() {
            1 => self.units.values_mut().next(),
            _ => None,
        }
    }

    /// The units of this node assigned to `node_id`, as their primary or a replica, in unit order.
    pub fn units_assigned_to(&self, node_id: &ClusterNodeName) -> Vec<Unit> {
        let mut units = Vec::new();
        for (unit, scheduled) in &self.units {
            if scheduled.is_assigned_to(node_id) {
                units.push(*unit);
            }
        }
        units
    }

    /// Whether any unit of this node is assigned to `node_id`, as its primary or a replica.
    pub fn is_assigned_to(&self, node_id: &ClusterNodeName) -> bool {
        self.units.values().any(|unit| unit.is_assigned_to(node_id))
    }

    /// Whether any unit of this node is primary on `node_id`.
    pub fn is_primary_on(&self, node_id: &ClusterNodeName) -> bool {
        self.units.values().any(|unit| unit.is_primary_on(node_id))
    }

    /// The one node a single-unit node is assigned to, when it is assigned to exactly one. `None`
    /// for a node scheduled as several units.
    pub fn assigned_single_node(&self) -> Option<&ClusterNodeName> {
        match self.sole_unit()?.assigned_nodes.as_slice() {
            [node_id] => Some(node_id),
            _ => None,
        }
    }

    /// The primary of a single-unit node. `None` for a node scheduled as several units.
    pub fn primary_node(&self) -> Option<&ClusterNodeName> {
        self.sole_unit()?.primary_node.as_ref()
    }

    /// The replicas of a single-unit node. Empty for a node scheduled as several units.
    pub fn replica_nodes(&self) -> Vec<&ClusterNodeName> {
        match self.sole_unit() {
            Some(unit) => unit.replica_nodes(),
            None => Vec::new(),
        }
    }

    /// True when `other` gives every unit of this node the same primary owner and the same replica
    /// set. A schedule difference that fails this check is an assignment change, which activates
    /// narrowly instead of rebuilding the domain.
    pub fn has_same_assignment_as(&self, other: &Self) -> bool {
        self.units
            .iter()
            .map(|(key, unit)| (key, &unit.primary_node, &unit.assigned_nodes))
            .eq(other
                .units
                .iter()
                .map(|(key, unit)| (key, &unit.primary_node, &unit.assigned_nodes)))
    }

    /// The guest-state generation of every branch, when this is a WASM processor's placement.
    pub fn wasm_state_generations(&self) -> Option<&WasmStateGenerations> {
        self.sole_unit()?.wasm_state_generations.as_ref()
    }

    /// The latest coordinated guest-state reset this WASM processor published.
    pub fn wasm_state_reset(&self) -> Option<&WasmStateReset> {
        self.sole_unit()?.wasm_state_reset.as_ref()
    }

    /// The recovery attempts this WASM processor's refused guest-state lifetimes have spent.
    pub fn wasm_state_recoveries(&self) -> Option<&WasmStateRecoveries> {
        self.sole_unit()?.wasm_state_recoveries.as_ref()
    }

    /// The concrete units selected by one reset of a node of `parametrization`, in unit order.
    pub fn units_for_wasm_state_scope(
        &self,
        scope: &WasmStateResetScope,
        parametrization: Option<&ResolvedParametrization>,
    ) -> Vec<Unit> {
        self.units
            .keys()
            .copied()
            .filter(|unit| scope.selects_unit(*unit, parametrization))
            .collect()
    }

    /// Decide what the refused `generation` of `scope` is entitled to, recording an admitted
    /// attempt so that a restart, a leader change, or another owner reads the same decision. `unit`
    /// is the unit the refused lifetime belongs to.
    ///
    /// Returns `None` when that unit holds no WASM guest state, and therefore nothing that could
    /// have been refused.
    pub fn admit_wasm_state_recovery(
        &mut self,
        scope: WasmStateResetScope,
        generation: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
        unit: Unit,
    ) -> Option<WasmStateRecoveryAdmission> {
        let recoveries = self.units.get_mut(&unit)?.wasm_state_recoveries.as_mut()?;
        let request = scope.recovery_request(generation);
        Some(recoveries.admit(scope, generation, rejection, request))
    }

    /// Record what the admitted recovery attempt of `scope` in `unit` achieved.
    ///
    /// Returns `false` when that unit holds no unresolved attempt for `scope` under `request`.
    pub fn settle_wasm_state_recovery(
        &mut self,
        scope: &WasmStateResetScope,
        request: &CommandExecutionReference,
        outcome: WasmStateRecoveryOutcome,
        unit: Unit,
    ) -> bool {
        let Some(unit) = self.units.get_mut(&unit) else {
            return false;
        };
        let Some(recoveries) = unit.wasm_state_recoveries.as_mut() else {
            return false;
        };
        recoveries.settle(scope, request, outcome)
    }

    /// Start a new guest-state lifetime for every branch of this WASM processor, including branches
    /// that exist only as persisted snapshots. Every other kind of node has no guest state, a relay
    /// scheduled as partitions included.
    pub fn begin_wasm_state_generation(&mut self) {
        for unit in self.units.values_mut() {
            if let Some(generations) = unit.wasm_state_generations.as_mut() {
                generations.begin_every_branch();
            }
        }
    }

    /// Start a new guest-state lifetime only for the unit whose owner state is replaced.
    pub fn begin_wasm_unit_state_generation(&mut self, identity: Unit) {
        if let Some(unit) = self.units.get_mut(&identity)
            && let Some(generations) = unit.wasm_state_generations.as_mut()
        {
            generations.begin_every_branch();
        }
    }

    /// Start a new guest-state lifetime for one branch of a WASM processor of `parametrization`,
    /// leaving every other branch in the lifetime it has.
    pub fn begin_wasm_branch_state_generation(
        &mut self,
        branch: BranchKeyFingerprint,
        parametrization: Option<&ResolvedParametrization>,
    ) {
        let selected =
            self.units_for_wasm_state_scope(&WasmStateResetScope::Branch(branch), parametrization);
        for identity in selected {
            if let Some(unit) = self.units.get_mut(&identity)
                && let Some(generations) = unit.wasm_state_generations.as_mut()
            {
                generations.begin_branch(branch);
            }
        }
    }

    /// Start or resume the coordinated reset identified by `request` of a node of
    /// `parametrization`.
    ///
    /// Returns `false` when this node has no WASM guest state or when this exact request and scope
    /// are already published. A caller validates a reused request with a different scope before
    /// invoking this method.
    pub fn begin_wasm_state_reset(
        &mut self,
        request: CommandExecutionReference,
        scope: WasmStateResetScope,
        reason: WasmStateResetReason,
        parametrization: Option<&ResolvedParametrization>,
    ) -> bool {
        let selected = self.units_for_wasm_state_scope(&scope, parametrization);
        let mut began = false;
        for identity in selected {
            let unit = self
                .units
                .get_mut(&identity)
                .verified("the selected unit belongs to this node");
            let Some(generations) = unit.wasm_state_generations.as_mut() else {
                continue;
            };
            if unit
                .wasm_state_reset
                .as_ref()
                .is_some_and(|reset| reset.request() == &request && reset.scope() == &scope)
            {
                continue;
            }
            generations.begin_reset(&scope);
            unit.wasm_state_reset =
                Some(WasmStateReset::publishing(request.clone(), scope, reason));
            began = true;
        }
        began
    }

    /// Mark the initial checkpoint of this exact reset durable and ready for runtime admission.
    pub fn complete_wasm_state_reset(&mut self, request: &CommandExecutionReference) -> bool {
        let mut completed = false;
        for unit in self.units.values_mut() {
            let Some(reset) = unit.wasm_state_reset.as_mut() else {
                continue;
            };
            if reset.request() != request || reset.phase() == WasmStateResetPhase::Ready {
                continue;
            }
            reset.mark_ready();
            completed = true;
        }
        completed
    }
}

impl NodePlacement {
    /// Continue the guest-state lifetimes `existing` published for this same node.
    ///
    /// A generation belongs to the pinned module binding it was published for. When this node binds
    /// a different resource version or file than it did, which `rebound` says, the lifetimes
    /// continue from `existing` and every branch then starts a new one, so no snapshot saved under
    /// the previous binding can attach to this one. Every execution unit continues only the
    /// lifetimes of its matching unit; a newly declared unit keeps its own initial lifetimes.
    pub fn continue_wasm_state_generations_of(&mut self, existing: &Self, rebound: bool) {
        for (identity, unit) in &mut self.units {
            let Some(existing_unit) = existing.units.get(identity) else {
                continue;
            };
            let Some(existing_generations) = existing_unit.wasm_state_generations.as_ref() else {
                continue;
            };
            let mut generations = existing_generations.clone();
            if rebound {
                generations.begin_every_branch();
            }
            unit.wasm_state_generations = Some(generations);
            unit.wasm_state_reset = if rebound {
                None
            } else {
                existing_unit.wasm_state_reset.clone()
            };
            // A recovery attempt belongs to its unit's admitted lifetime. A changed binding
            // restarts that lifetime, so its preceding attempts no longer name a refusal.
            unit.wasm_state_recoveries = match rebound {
                true => Some(WasmStateRecoveries::empty()),
                false => existing_unit.wasm_state_recoveries.clone(),
            };
        }
    }
}

/// Where every unit of a domain runs. A node nothing schedules, such as a schema, has no units.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainPlacement {
    /// Every node that has units. A node without units has no entry, so two placements that place
    /// the same units are equal.
    nodes: BTreeMap<NodeRef, NodePlacement>,
}

impl DomainPlacement {
    /// Where the units of `node` run.
    pub fn of(&self, node: &NodeRef) -> &NodePlacement {
        match self.nodes.get(node) {
            Some(placement) => placement,
            None => &NO_UNITS,
        }
    }

    /// Where the units of `node` run, to place them elsewhere. `None` for a node without units.
    pub fn of_mut(&mut self, node: &NodeRef) -> Option<&mut NodePlacement> {
        self.nodes.get_mut(node)
    }

    /// Where each node that has units runs them, in node order.
    pub fn nodes(&self) -> impl Iterator<Item = (&NodeRef, &NodePlacement)> {
        self.nodes.iter()
    }

    /// Where each node that has units runs them, to place them elsewhere, in node order.
    pub fn nodes_mut(&mut self) -> impl Iterator<Item = (&NodeRef, &mut NodePlacement)> {
        self.nodes.iter_mut()
    }

    /// Gives `node` exactly the units of `placement`.
    pub fn place(&mut self, node: NodeRef, placement: NodePlacement) {
        if placement.units.is_empty() {
            self.nodes.remove(&node);
        } else {
            self.nodes.insert(node, placement);
        }
    }

    /// Where the units of `node` run, taken out of this placement.
    pub fn take(&mut self, node: &NodeRef) -> NodePlacement {
        self.nodes.remove(node).unwrap_or_default()
    }

    /// The placement of `unit`, when the domain schedules it.
    pub fn unit(&self, unit: &NodeUnitRef) -> Option<&ScheduledUnit> {
        self.of(&unit.node).unit(unit.unit)
    }

    /// The placement of `unit`, to change it, when the domain schedules it.
    pub fn unit_mut(&mut self, unit: &NodeUnitRef) -> Option<&mut ScheduledUnit> {
        self.nodes.get_mut(&unit.node)?.units.get_mut(&unit.unit)
    }

    /// Schedules `unit` as `placed`, replacing where it ran.
    pub fn place_unit(&mut self, unit: &NodeUnitRef, placed: ScheduledUnit) {
        self.nodes
            .entry(unit.node.clone())
            .or_default()
            .units
            .insert(unit.unit, placed);
    }

    /// Stops scheduling `unit`.
    pub fn remove_unit(&mut self, unit: &NodeUnitRef) {
        let Some(placement) = self.nodes.get_mut(&unit.node) else {
            return;
        };
        placement.units.remove(&unit.unit);
        if placement.units.is_empty() {
            self.nodes.remove(&unit.node);
        }
    }

    /// Every unit of the domain, by node and then in unit order.
    pub fn units(&self) -> impl Iterator<Item = (NodeUnitRef, &ScheduledUnit)> {
        self.nodes.iter().flat_map(|(node, placement)| {
            placement
                .units
                .iter()
                .map(|(unit, scheduled)| (NodeUnitRef::new(node.clone(), *unit), scheduled))
        })
    }

    /// The units whose state this cluster node is responsible for archiving.
    pub fn primary_units_on(&self, node: &ClusterNodeName) -> Vec<NodeUnitRef> {
        let mut units = Vec::new();
        for (unit, scheduled) in self.units() {
            if scheduled.primary_node.as_ref() == Some(node) {
                units.push(unit);
            }
        }
        units
    }

    /// The cluster node the units of a hard colocation group run on: the primary of its first
    /// member, which every writer gives the other members too. `None` for a group without members
    /// and for one no node runs yet.
    pub fn group_primary(&self, group: &PlacementGroup) -> Option<&ClusterNodeName> {
        let first = group.members.first()?;
        self.unit(first)?.primary_node.as_ref()
    }
}

impl FromIterator<(NodeUnitRef, ScheduledUnit)> for DomainPlacement {
    fn from_iter<I: IntoIterator<Item = (NodeUnitRef, ScheduledUnit)>>(units: I) -> Self {
        let mut placement = Self::default();
        for (unit, scheduled) in units {
            placement.place_unit(&unit, scheduled);
        }
        placement
    }
}
