//! Relay admission boundaries for an entity-scoped pause.
//!
//! Layer: decisions.
//!
//! - **Owns.** Pure derivation of the relay gates required by a scheduled entity scope, of what a
//!   change holds beside the units it moves, of the cluster nodes a planned move's gate engages, of
//!   the order in which a gate engages its cluster nodes, and of when a moved ingestor drains.
//! - **Depends on.** Scheduled Models, what a change does to them and to their schedule, the
//!   vocabulary's one answer to which relays a Model reads rows from and writes rows into, how rows
//!   travel through one schedule, and their typed node identities.
//! - **Must not know.** Runtime tasks, gate leases, cluster coordination or persistence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use ahash::HashSet;
use meticulous::OptionExt as _;
use nervix_models::{
    BranchCoverage, ClusterNodeName, DomainSchedule, EntityGateTargets, ImpactGateBoundary,
    ImpactNodeCoverage, Model, ModelKind, NodeRef, NodeUnitRef, PlacedNode, RelayName,
    ScheduledDomain, ScheduledNode, ScheduledUnit, Unit,
};

use super::{
    entity_hold_order::{EntityHoldOrder, HeldRows, MovedIngestorTurn},
    graph::is_schedulable_model,
    mutation::QuiescePlan,
    record_carriers::RecordCarriers,
    schedule_delta::ScheduleDelta,
    swap_stop_order::RecordFlow,
    unit_placement::units_exchange_rows,
    validation::parametrization::model_parametrization,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct EntityGatePlan {
    targets: EntityGateTargets,
    relays: Vec<RelayName>,
}

impl EntityGatePlan {
    /// The gate that a change of the models holds itself in the running domain, beside the gate of
    /// the units it moves. `current` is the schedule that runs and `desired` the one that the change
    /// leaves. `definitions` says what the change does to the graph nodes and `schedule` what it does
    /// to the schedule. `moved` names the units that it hands over, which
    /// [`Self::for_ownership_handoff`] holds.
    ///
    /// A change that moves units, and neither replaces nor drops a graph node, holds nothing here.
    /// The gate of the move waits for the rows of those units alone, while this one empties every
    /// relay it closes for all of its readers. A reader that stays where it is can take a long time
    /// over the rows it has queued.
    ///
    /// Beside anything that the change replaces, this gate holds the reassigned units too. What a
    /// moved one still has may have to pass a relay that this gate closes, so it has to drain first.
    /// It holds them beside a drop as well. A dropped reader ends with the rows it has queued, so it
    /// takes them in before that, as in every other pause of a relay it reads.
    pub(crate) fn beside_planned_moves(
        current: Option<&ScheduledDomain>,
        desired: Option<&ScheduledDomain>,
        definitions: Option<&QuiescePlan>,
        schedule: &ScheduleDelta,
        moved: &BTreeSet<NodeUnitRef>,
    ) -> Self {
        let mut affected = BTreeSet::new();
        let mut changed = BTreeSet::new();
        if let Some(definitions) = definitions
            && definitions.level().requires_entity_pause()
        {
            affected.extend(definitions.affected_entities().iter().cloned());
            for change in definitions.changed() {
                if change.level.requires_entity_pause() {
                    changed.insert(change.node.clone());
                }
            }
        }
        if affected.is_empty() && schedule.only_moves(moved) && !drops_graph_node(current, desired)
        {
            return Self::default();
        }
        let rescheduled = schedule.entity_gate_entities();
        affected.extend(rescheduled.iter().cloned());
        changed.extend(rescheduled);
        if affected.is_empty() {
            return Self::default();
        }
        Self::for_model_change(current.map(|current| &current.schedule), affected, changed)
    }

    pub(crate) fn for_model_change(
        current: Option<&DomainSchedule>,
        affected_entities: impl IntoIterator<Item = NodeRef>,
        changed_entities: impl IntoIterator<Item = NodeRef>,
    ) -> Self {
        let affected_entities = BTreeSet::from_iter(affected_entities);
        let affected = affected_entities.iter().cloned().collect::<Vec<_>>();
        let changed = BTreeSet::from_iter(changed_entities);
        let relays = match current {
            Some(schedule) => model_change_relays_for_schedule(schedule, &affected, &changed),
            None => Vec::new(),
        };
        Self {
            targets: EntityGateTargets::Entities(affected_entities.into_iter().collect()),
            relays,
        }
    }

    /// The gate of the planned move of `moved_units` that the change from `current` to `desired`
    /// makes. It holds the moved units and the other members of their placement groups, as far as
    /// `current` runs their nodes.
    pub(crate) fn for_ownership_handoff(
        current: Option<&ScheduledDomain>,
        desired: Option<&ScheduledDomain>,
        moved_units: impl IntoIterator<Item = NodeUnitRef>,
    ) -> Self {
        let mut affected = BTreeSet::from_iter(moved_units);
        // A new intake layout consumes every former unit, including units absent from the target.
        // Those sources must remain frozen until all target primaries and replicas hold their cut.
        if let (Some(current), Some(desired)) = (current, desired) {
            let layouts = affected
                .iter()
                .map(|unit| unit.node.clone())
                .collect::<BTreeSet<_>>();
            for identity in layouts {
                if identity.kind != ModelKind::Ingestor {
                    continue;
                }
                if let (Some(before), Some(after)) =
                    (current.node(&identity), desired.node(&identity))
                    && before
                        .placement
                        .units
                        .keys()
                        .ne(after.placement.units.keys())
                {
                    affected.extend(
                        before
                            .placement
                            .units
                            .keys()
                            .map(|unit| NodeUnitRef::new(identity.clone(), *unit)),
                    );
                    affected.extend(
                        after
                            .placement
                            .units
                            .keys()
                            .map(|unit| NodeUnitRef::new(identity.clone(), *unit)),
                    );
                }
            }
        }
        loop {
            let prior_len = affected.len();
            for scheduled in [current, desired].into_iter().flatten() {
                for group in &scheduled.schedule.placement_groups {
                    if group.members.iter().any(|member| affected.contains(member)) {
                        affected.extend(group.members.iter().cloned());
                    }
                }
            }
            if affected.len() == prior_len {
                break;
            }
        }
        let Some(current) = current else {
            // A domain without a schedule runs nothing a move could hold.
            return Self {
                targets: EntityGateTargets::Units(Vec::new()),
                relays: Vec::new(),
            };
        };
        // A node the change creates can join the placement group of a unit that moves. It runs
        // nothing yet, so it has nothing to drain and nothing to hand over: it stays out of the
        // hold and starts once the change is in place.
        affected.retain(|unit| current.node(&unit.node).is_some());
        let moved = affected.into_iter().collect::<Vec<_>>();
        let relays = ownership_handoff_relays(current, &moved);
        Self {
            targets: EntityGateTargets::Units(moved),
            relays,
        }
    }

    pub(crate) fn affected_entities(&self) -> Vec<NodeRef> {
        self.targets.entities()
    }

    pub(crate) fn targets(&self) -> &EntityGateTargets {
        &self.targets
    }

    pub(crate) fn relays(&self) -> &[RelayName] {
        &self.relays
    }

    /// The order in which this plan's hold closes its relays in the domain that runs `running`: an
    /// alteration's, which holds whole nodes, or a planned move's, which holds the units it moves.
    pub(crate) fn hold_order(&self, running: Option<&ScheduledDomain>) -> EntityHoldOrder {
        let Some(running) = running else {
            return EntityHoldOrder::default();
        };
        // The cluster nodes that hold what the hold waits for, of those the domain runs on now. A node
        // that only takes a unit over has no row to hand on.
        let holders = ownership_handoff_gate_participants(
            running,
            running,
            &self.affected_entities(),
            &self.relays,
        );
        let rows = if holders.len() > 1 {
            HeldRows::AcrossClusterNodes
        } else {
            HeldRows::OnOneClusterNode
        };
        match &self.targets {
            EntityGateTargets::Entities(affected) => {
                EntityHoldOrder::plan(&running.schedule, affected, &self.relays, rows)
            }
            EntityGateTargets::Units(moved) => EntityHoldOrder::plan_move(
                running,
                moved,
                &self.relays,
                rows,
                moved_ingestor_turn(running, moved),
            ),
        }
    }

    /// Where the records of the ingestors this plan holds can wait for their acknowledgement in the
    /// domain that runs `running`.
    pub(crate) fn record_carriers(&self, running: Option<&ScheduledDomain>) -> RecordCarriers {
        let Some(running) = running else {
            return RecordCarriers::default();
        };
        let mut ingestors = BTreeSet::new();
        for entity in self.affected_entities() {
            if entity.kind == ModelKind::Ingestor {
                ingestors.insert(entity);
            }
        }
        RecordCarriers::of(running, &ingestors)
    }

    /// The order in which this plan's gate engages its cluster nodes in the domain that runs
    /// `running`.
    pub(crate) fn engagement_order(
        &self,
        running: Option<&ScheduledDomain>,
    ) -> EntityGateEngagementOrder {
        let Some(running) = running else {
            return EntityGateEngagementOrder::default();
        };
        EntityGateEngagementOrder::of(running, &self.relays)
    }

    pub(crate) fn from_commit_plan(plan: nervix_models::TransactionEntityGatePlan) -> Self {
        Self {
            targets: plan.targets,
            relays: plan.relays,
        }
    }
}

/// When a planned move of `moved` drains its ingestors, in the domain that runs `running`.
///
/// A frozen node takes no more rows in. Where a moved node on another cluster node than a moved
/// ingestor can hold the ingestor's records, every moved ingestor drains first, until everything it
/// read is finished, so no such node freezes before them. Each later phase also has every
/// participant hand on what it holds before any of them freezes, since the rows of such a move pass
/// between cluster nodes. One participant that runs all of them reads them as one part, which
/// drains only once the records are finished.
///
/// A relay hands a record on as soon as its readers take it, so a moved relay counts only where a
/// record can wait in one of its units until another one has taken the record's key over.
fn moved_ingestor_turn(running: &ScheduledDomain, moved: &[NodeUnitRef]) -> MovedIngestorTurn {
    let mut ingestors = BTreeSet::new();
    for unit in moved {
        if unit.node.kind == ModelKind::Ingestor {
            ingestors.insert(unit.node.clone());
        }
    }
    if ingestors.is_empty() {
        return MovedIngestorTurn::WithTheHold;
    }
    let unanswered = RecordFlow::of(&running.schedule).unanswered_rows_of(&ingestors);
    let mut participants = BTreeSet::new();
    let mut a_moved_node_can_hold_records = false;
    for unit in moved {
        let Some(placed) = running.node(&unit.node) else {
            continue;
        };
        let can_hold_records = if unit.node.kind == ModelKind::Relay {
            let relay = RelayName::from(&unit.node.identifier);
            unanswered.relays.contains(&relay)
                && running.schedule.units_wait_for_moved_keys(placed.node)
        } else {
            unanswered.holders.contains(&unit.node)
        };
        if can_hold_records {
            a_moved_node_can_hold_records = true;
        } else if unit.node.kind != ModelKind::Ingestor {
            continue;
        }
        match placed.unit_execution_node(unit.unit) {
            Some(cluster_node) => {
                participants.insert(cluster_node.clone());
            }
            None => participants.extend(placed.execution_nodes()),
        }
    }
    if a_moved_node_can_hold_records && participants.len() > 1 {
        MovedIngestorTurn::BeforeAnyNodeFreezes
    } else {
        MovedIngestorTurn::WithTheHold
    }
}

pub(crate) fn scheduled_impact_coverage(node: &ScheduledNode) -> ImpactNodeCoverage {
    let identity = node.identity();
    if !is_schedulable_model(node.config.as_ref()) {
        return ImpactNodeCoverage::configuration(identity);
    }
    let declared_parametrizer = match node.config.as_ref() {
        Model::Relay(relay) => relay.parametrization.parametrizer(),
        model => model_parametrization(model).and_then(|selection| selection.parametrizer_ref()),
    };
    let branches = match declared_parametrizer {
        Some(parametrizer) => BranchCoverage::AllOfParametrizer {
            parametrizer: parametrizer.clone(),
        },
        None if node.resolved_parametrization.is_some()
            && matches!(node.kind(), ModelKind::Emitter | ModelKind::Reingestor) =>
        {
            BranchCoverage::All
        }
        None => BranchCoverage::Unparametrized,
    };
    ImpactNodeCoverage::execution(identity, branches)
}

pub(crate) fn gate_boundary(
    schedule: &DomainSchedule,
    relay: &RelayName,
) -> Option<ImpactGateBoundary> {
    let node = schedule
        .nodes
        .get(&NodeRef::new(ModelKind::Relay, relay.clone()))?;
    let coverage = scheduled_impact_coverage(node);
    Some(ImpactGateBoundary {
        relay: relay.clone(),
        branches: coverage
            .branches
            .assured("a scheduled relay is an execution node with explicit branch coverage"),
    })
}

pub(crate) fn entity_pause_relays_for_schedule(
    schedule: &DomainSchedule,
    affected_entities: &[NodeRef],
) -> Vec<RelayName> {
    let mut relays = Vec::new();
    for entity in affected_entities {
        if entity.kind == ModelKind::Relay {
            relays.push(RelayName::from(&entity.identifier));
            continue;
        }
        let Some(node) = schedule.nodes.get(entity) else {
            continue;
        };
        relays.extend(node.config.relay_access().intake().cloned());
    }
    relays.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    relays.dedup();
    relays
}

/// Whether `desired` no longer holds a graph node that `current` runs.
fn drops_graph_node(current: Option<&ScheduledDomain>, desired: Option<&ScheduledDomain>) -> bool {
    let Some(current) = current else {
        return false;
    };
    for node in current.schedule.nodes.keys() {
        if !node.kind.is_schedulable() {
            continue;
        }
        match desired {
            Some(desired) if desired.schedule.nodes.contains_key(node) => {}
            Some(_) | None => return true,
        }
    }
    false
}

/// The relays a planned move of the units `moved` names holds in the domain that runs `current`:
/// every relay those units take their work from, and every relay the move moves, except one that can
/// stay open.
///
/// A relay can stay open when only moved units write into it, whichever way they write it, and its
/// rows never leave one cluster node. What its writers still hold, a record their own error arm
/// sends included, then reaches the moved units that read it inside that node, whose drain counts
/// every step of the way. No node's drain sees a row that is on its way from another node, so a
/// relay whose rows pass between two closes once the moved units that write into it have drained.
///
/// A node the move leaves in place can read such a relay too, and carry its rows on into one the
/// move holds. Once that one is closed the node takes nothing more in, and the relay it reads can
/// hand nothing on to its moved reader either. So the move holds that relay as well, and empties it
/// before it closes the one further down.
///
/// Nor does a relay stay open that leads records straight to a moved node in which they can wait for
/// a moved unit of another partition. It has to be empty before the first of those units stops for its
/// copy, and only a closed relay stays empty.
pub(crate) fn ownership_handoff_relays(
    current: &ScheduledDomain,
    moved: &[NodeUnitRef],
) -> Vec<RelayName> {
    let mut nodes = moved
        .iter()
        .map(|unit| unit.node.clone())
        .collect::<Vec<_>>();
    nodes.sort();
    nodes.dedup();
    let planned = PlannedMove::new(current, moved);
    let flow = RecordFlow::of(&current.schedule);
    let awaiting = EntityHoldOrder::relays_awaiting_moved_units(&current.schedule, &flow, moved);
    let relays = entity_pause_relays_for_schedule(&current.schedule, &nodes);
    let mut held = Vec::new();
    for relay in &relays {
        if awaiting.contains(relay) || !planned.leaves_open(relay) {
            held.push(relay.clone());
        }
    }
    loop {
        let carried = flow.relays_carried_into(&held, |node, relay| planned.stays(node, relay));
        let closed = held.iter().collect::<BTreeSet<_>>();
        let mut widened = Vec::new();
        for relay in &relays {
            if closed.contains(relay) || carried.contains(relay) {
                widened.push(relay.clone());
            }
        }
        if widened.len() == held.len() {
            return held;
        }
        held = widened;
    }
}

/// The units one planned move moves, in the domain that runs them, with the graph nodes on both
/// sides of every relay of that domain.
struct PlannedMove<'a> {
    current: &'a ScheduledDomain,
    moved: BTreeSet<&'a NodeUnitRef>,
    neighbors: BTreeMap<&'a RelayName, RelayNeighbors<'a>>,
}

#[derive(Default)]
struct RelayNeighbors<'a> {
    writers: Vec<PlacedNode<'a>>,
    readers: Vec<PlacedNode<'a>>,
    /// Whether the move takes a generator that samples the relay. It goes on producing for as long
    /// as the relay is open.
    sampled_by_moved: bool,
}

impl<'a> PlannedMove<'a> {
    fn new(current: &'a ScheduledDomain, moved: &'a [NodeUnitRef]) -> Self {
        let mut planned = Self {
            current,
            moved: moved.iter().collect(),
            neighbors: BTreeMap::new(),
        };
        for node in current.nodes() {
            let access = node.node.config.relay_access();
            for relay in access.sampled() {
                if planned.moves_any_unit(&node) {
                    planned.neighbors(relay).sampled_by_moved = true;
                }
            }
            let written = access.writes.iter().map(|write| write.relay);
            for relay in written.collect::<BTreeSet<_>>() {
                planned.neighbors(relay).writers.push(node);
            }
            for relay in access.record_inputs {
                planned.neighbors(relay).readers.push(node);
            }
        }
        planned
    }

    fn neighbors(&mut self, relay: &'a RelayName) -> &mut RelayNeighbors<'a> {
        self.neighbors.entry(relay).or_default()
    }

    /// Whether `relay` can stay open, as [`ownership_handoff_relays`] says. Each unit of the relay
    /// decides on its own, since a partition exchanges rows with the same partition alone.
    fn leaves_open(&self, relay: &RelayName) -> bool {
        let identity = NodeRef::new(ModelKind::Relay, relay);
        let (Some(placed), Some(neighbors)) =
            (self.current.node(&identity), self.neighbors.get(relay))
        else {
            return false;
        };
        if neighbors.sampled_by_moved {
            return false;
        }
        for unit in placed.placement.units.keys() {
            if !self.leaves_unit_open(&placed, neighbors, *unit) {
                return false;
            }
        }
        true
    }

    /// Whether only moved units write into `unit` of `relay`, on the one cluster node that runs it
    /// and every moved unit that reads it. A unit the move neither moves nor reads decides nothing,
    /// and one nothing writes into is held, since nothing waits for it.
    fn leaves_unit_open(
        &self,
        relay: &PlacedNode<'a>,
        neighbors: &RelayNeighbors<'a>,
        unit: Unit,
    ) -> bool {
        if !self.concerns(relay, neighbors, unit) {
            return true;
        }
        let mut hosts = BTreeSet::new();
        hosts.extend(relay.unit_execution_node(unit));
        for reader in &neighbors.readers {
            for read_by in self.moved_units_reading(reader, unit) {
                hosts.extend(reader.unit_execution_node(read_by));
            }
        }
        let mut written = false;
        for writer in &neighbors.writers {
            for written_by in writer.placement.units.keys() {
                if !units_exchange_rows(writer, *written_by, unit) {
                    continue;
                }
                if !self.moves(&writer.identity(), *written_by) {
                    return false;
                }
                written = true;
                hosts.extend(writer.unit_execution_node(*written_by));
            }
        }
        written && hosts.len() <= 1
    }

    /// Whether the move moves `unit` of `relay` or a unit that reads it.
    fn concerns(&self, relay: &PlacedNode<'a>, neighbors: &RelayNeighbors<'a>, unit: Unit) -> bool {
        if self.moves(&relay.identity(), unit) {
            return true;
        }
        for reader in &neighbors.readers {
            if !self.moved_units_reading(reader, unit).is_empty() {
                return true;
            }
        }
        false
    }

    /// The moved units of `reader` that read `unit` of a relay `reader` reads.
    fn moved_units_reading(&self, reader: &PlacedNode<'a>, unit: Unit) -> Vec<Unit> {
        let identity = reader.identity();
        let mut reading = Vec::new();
        for read_by in reader.placement.units.keys() {
            if self.moves(&identity, *read_by) && units_exchange_rows(reader, *read_by, unit) {
                reading.push(*read_by);
            }
        }
        reading
    }

    /// Whether a unit of `node` that the move leaves in place takes rows from a unit of `relay` the
    /// move concerns.
    fn stays(&self, node: &NodeRef, relay: &RelayName) -> bool {
        let identity = NodeRef::new(ModelKind::Relay, relay);
        let (Some(reader), Some(placed), Some(neighbors)) = (
            self.current.node(node),
            self.current.node(&identity),
            self.neighbors.get(relay),
        ) else {
            return false;
        };
        for read_from in placed.placement.units.keys() {
            if !self.concerns(&placed, neighbors, *read_from) {
                continue;
            }
            for unit in reader.placement.units.keys() {
                if !self.moves(node, *unit) && units_exchange_rows(&reader, *unit, *read_from) {
                    return true;
                }
            }
        }
        false
    }

    fn moves(&self, node: &NodeRef, unit: Unit) -> bool {
        self.moved.contains(&NodeUnitRef::new(node.clone(), unit))
    }

    fn moves_any_unit(&self, node: &PlacedNode<'_>) -> bool {
        let identity = node.identity();
        node.placement
            .units
            .keys()
            .any(|unit| self.moves(&identity, *unit))
    }
}

/// The nodes an ownership-handoff gate holds: every node on which the base or the target schedule
/// runs an affected entity, a relay the hold drains, or an entity that writes rows into one of the
/// gated relays in whichever way. The hold drains the gated relays and every other relay an
/// affected entity reads, which only affected entities write and the hold leaves open so the work
/// on them can drain. Only those nodes can admit work into the moved scope, hold work it must
/// drain, or run it once the handoff activates, so no other node has anything for the gate to hold.
///
/// Another node can still hold records a moved ingestor admitted, which the gate waits for through
/// the ingestor's acknowledgements. [`EntityGatePlan::record_carriers`] names those nodes; they are
/// asked to deliver the records, never to hold the gate.
pub(crate) fn ownership_handoff_gate_participants(
    base: &ScheduledDomain,
    target: &ScheduledDomain,
    affected_entities: &[NodeRef],
    relays: &[RelayName],
) -> BTreeSet<ClusterNodeName> {
    let affected = affected_entities.iter().cloned().collect::<HashSet<_>>();
    let gated_relays = relays.iter().cloned().collect::<HashSet<_>>();
    let mut drained_relays = gated_relays.clone();
    drained_relays.extend(entity_pause_relays_for_schedule(
        &base.schedule,
        affected_entities,
    ));
    let mut participants = BTreeSet::new();
    for scheduled in [base, target] {
        for placed in scheduled.nodes() {
            let identity = placed.identity();
            let is_affected = affected.contains(&identity);
            let is_drained_relay = identity.kind == ModelKind::Relay
                && drained_relays.contains(&RelayName::from(&identity.identifier));
            let mut writes_gated_relay = false;
            for write in placed.node.config.relay_access().writes {
                if gated_relays.contains(write.relay) {
                    writes_gated_relay = true;
                }
            }
            if is_affected || is_drained_relay || writes_gated_relay {
                participants.extend(placed.execution_nodes());
            }
        }
    }
    participants
}

/// The order in which a gate engages the cluster nodes that hold it.
///
/// A cluster node engages by closing its gates and waiting until no batch keeps a permit of one of
/// them. A graph node that sends a batch to the owner of a relay unit on another cluster node keeps
/// its own cluster node's permit until the owner admits the batch, and the owner admits the batches
/// of one sender one after another, each once the one before has entered the relay. Once the owner's
/// gate is closed, an earlier batch can wait at that gate, and the sender's next batch behind it with
/// the permit. Were the owner to engage first, the sender's cluster node would wait for that batch,
/// and the batch for the gate, until the hold's deadline. So each cluster node that hands batches to
/// the owner of a relay the gate closes engages before that owner, while what it still sends can
/// enter the relay.
///
/// The committed schedule does not name every such cluster node. One that is behind runs what an
/// earlier revision placed there, and one that installed a revision can still run an ingestor the
/// revision dropped, until the hostname it answers passes to another domain. Batches go to owners
/// only, so every cluster node that runs none of the relays engages before the owners.
///
/// Owners that hand batches to each other, directly or through others, cannot each go after the
/// others. Once every owner still to go waits for another, one of them goes first: the first by name
/// that only such owners hand batches to, so an owner outside them still goes before the one it
/// hands batches to. The cluster nodes nothing orders keep name order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct EntityGateEngagementOrder {
    /// For each relay, the cluster nodes that run its units, each with the other cluster nodes that
    /// hand those units batches.
    senders: BTreeMap<RelayName, BTreeMap<ClusterNodeName, BTreeSet<ClusterNodeName>>>,
}

impl EntityGateEngagementOrder {
    /// The order of a gate that closes some of `relays` in the domain that runs `running`. A unit of
    /// a graph node hands batches to a unit of a relay it writes into, in whichever way, when rows
    /// can pass between the two and they run on different cluster nodes.
    pub(crate) fn of(running: &ScheduledDomain, relays: &[RelayName]) -> Self {
        let closed = relays.iter().collect::<BTreeSet<_>>();
        let mut order = Self::default();
        for relay in &closed {
            let Some(owner) = running.node(&NodeRef::new(ModelKind::Relay, *relay)) else {
                continue;
            };
            for unit in owner.placement.units.keys() {
                if let Some(owned_on) = owner.unit_execution_node(*unit) {
                    order.record_owner(relay, owned_on);
                }
            }
        }
        for writer in running.nodes() {
            for write in writer.node.config.relay_access().writes {
                if !closed.contains(write.relay) {
                    continue;
                }
                let Some(owner) = running.node(&NodeRef::new(ModelKind::Relay, write.relay)) else {
                    continue;
                };
                order.record_writer(&writer, &owner, write.relay);
            }
        }
        order
    }

    /// `nodes`, in the order a gate that closes `relays` engages them: first the ones that run none
    /// of those relays, by name, then each other one after every one of them that hands it batches
    /// of those relays, unless it hands batches to that one in turn, directly or through others, and
    /// otherwise by name.
    pub(crate) fn arrange(
        &self,
        nodes: &BTreeSet<ClusterNodeName>,
        relays: &[RelayName],
    ) -> Vec<ClusterNodeName> {
        let mut waiting = self.owners_among(nodes, relays);
        let mut order = Vec::with_capacity(nodes.len());
        for node in nodes {
            if !waiting.contains(node) {
                order.push(node.clone());
            }
        }
        let handoffs = self.handoffs_among(nodes, relays);
        while let Some(first) = waiting.first().copied() {
            // Some waiting owner always qualifies: one no other hands batches to, or else one of
            // several that hand batches to each other. Name order only stands in for it.
            let next = handoffs.next(&waiting).unwrap_or(first);
            waiting.remove(next);
            order.push(next.clone());
        }
        order
    }

    /// Records each cluster node a unit of `writer` runs on that hands batches of `relay` to a unit
    /// of `owner`, the relay's scheduled node, on another cluster node.
    fn record_writer(
        &mut self,
        writer: &PlacedNode<'_>,
        owner: &PlacedNode<'_>,
        relay: &RelayName,
    ) {
        for (written_by, scheduled) in &writer.placement.units {
            let sent_from = Self::sending_nodes(writer, scheduled);
            for unit in owner.placement.units.keys() {
                if !units_exchange_rows(writer, *written_by, *unit) {
                    continue;
                }
                let Some(owned_on) = owner.unit_execution_node(*unit) else {
                    continue;
                };
                for sender in &sent_from {
                    self.record(relay, sender, owned_on);
                }
            }
        }
    }

    /// The cluster nodes a unit of `writer`, placed as `scheduled`, sends batches from: each one it
    /// is assigned to, for a graph node that runs on every cluster node, and otherwise the one it
    /// executes on. A unit not placed yet sends nothing.
    fn sending_nodes(writer: &PlacedNode<'_>, scheduled: &ScheduledUnit) -> Vec<ClusterNodeName> {
        if writer.node.executes_on_every_cluster_node() {
            return scheduled.assigned_nodes.clone();
        }
        let Some(node) = scheduled.execution_node() else {
            return Vec::new();
        };
        vec![node.clone()]
    }

    /// Records that `sender` hands batches of `relay` to the unit of it `owner` runs, unless the two
    /// are one cluster node.
    fn record(&mut self, relay: &RelayName, sender: &ClusterNodeName, owner: &ClusterNodeName) {
        if sender == owner {
            return;
        }
        self.record_owner(relay, owner).insert(sender.clone());
    }

    /// Records that `owner` runs a unit of `relay`, and returns the other cluster nodes that hand
    /// batches to the units of it `owner` runs.
    fn record_owner(
        &mut self,
        relay: &RelayName,
        owner: &ClusterNodeName,
    ) -> &mut BTreeSet<ClusterNodeName> {
        self.senders
            .entry(relay.clone())
            .or_default()
            .entry(owner.clone())
            .or_default()
    }

    /// The ones of `nodes` that run a unit of one of `relays`.
    fn owners_among<'n>(
        &self,
        nodes: &'n BTreeSet<ClusterNodeName>,
        relays: &[RelayName],
    ) -> BTreeSet<&'n ClusterNodeName> {
        let mut among = BTreeSet::new();
        for relay in relays {
            let Some(owners) = self.senders.get(relay) else {
                continue;
            };
            for owner in owners.keys() {
                if let Some(owner) = nodes.get(owner) {
                    among.insert(owner);
                }
            }
        }
        among
    }

    /// Which of `nodes` hand batches of one of `relays` to which others of them.
    fn handoffs_among<'n>(
        &self,
        nodes: &'n BTreeSet<ClusterNodeName>,
        relays: &[RelayName],
    ) -> EngagementHandoffs<'n> {
        let mut handoffs = EngagementHandoffs::default();
        for relay in relays {
            let Some(owners) = self.senders.get(relay) else {
                continue;
            };
            for (owner, senders) in owners {
                let Some(owner) = nodes.get(owner) else {
                    continue;
                };
                for sender in senders {
                    if let Some(sender) = nodes.get(sender) {
                        handoffs.insert(sender, owner);
                    }
                }
            }
        }
        handoffs
    }
}

#[cfg(test)]
impl EntityGateEngagementOrder {
    /// An order in which each `(relay, sender, owner)` hands batches of `relay` from `sender` to
    /// the unit of it `owner` runs, for a test of what carries an order out.
    pub(crate) fn handing<'a>(
        handoffs: impl IntoIterator<Item = (&'a RelayName, &'a ClusterNodeName, &'a ClusterNodeName)>,
    ) -> Self {
        let mut order = Self::default();
        for (relay, sender, owner) in handoffs {
            order.record(relay, sender, owner);
        }
        order
    }
}

/// Which cluster nodes of one engagement hand batches to which others of it.
#[derive(Debug, Default)]
struct EngagementHandoffs<'n> {
    /// For each cluster node, the others that hand it batches.
    senders: BTreeMap<&'n ClusterNodeName, BTreeSet<&'n ClusterNodeName>>,
    /// For each cluster node, the others it hands batches to.
    owners: BTreeMap<&'n ClusterNodeName, BTreeSet<&'n ClusterNodeName>>,
}

impl<'n> EngagementHandoffs<'n> {
    fn insert(&mut self, sender: &'n ClusterNodeName, owner: &'n ClusterNodeName) {
        self.senders.entry(owner).or_default().insert(sender);
        self.owners.entry(sender).or_default().insert(owner);
    }

    /// The one of `waiting` that engages next: the first by name that none of the others hands
    /// batches to. When each of them waits for another, some of them hand batches to each other,
    /// and the first by name goes that hands batches, directly or through others of `waiting`, to
    /// each one of `waiting` that hands it batches.
    fn next(&self, waiting: &BTreeSet<&'n ClusterNodeName>) -> Option<&'n ClusterNodeName> {
        let unhanded = waiting
            .iter()
            .find(|&&node| !self.is_handed_batches_by_any(node, waiting));
        if let Some(&node) = unhanded {
            return Some(node);
        }
        let in_a_loop = waiting
            .iter()
            .find(|&&node| self.reaches_its_senders(node, waiting));
        in_a_loop.copied()
    }

    /// Whether one of `waiting` hands `node` batches.
    fn is_handed_batches_by_any(
        &self,
        node: &ClusterNodeName,
        waiting: &BTreeSet<&'n ClusterNodeName>,
    ) -> bool {
        let Some(senders) = self.senders.get(node) else {
            return false;
        };
        !senders.is_disjoint(waiting)
    }

    /// Whether `node` hands batches, directly or through others of `waiting`, to each one of
    /// `waiting` that hands it batches.
    fn reaches_its_senders(
        &self,
        node: &'n ClusterNodeName,
        waiting: &BTreeSet<&'n ClusterNodeName>,
    ) -> bool {
        let mut unreached = BTreeSet::new();
        if let Some(senders) = self.senders.get(node) {
            for sender in senders {
                if waiting.contains(sender) {
                    unreached.insert(*sender);
                }
            }
        }
        let mut seen = BTreeSet::from([node]);
        let mut frontier = vec![node];
        while !unreached.is_empty() {
            let Some(current) = frontier.pop() else {
                return false;
            };
            let Some(owners) = self.owners.get(current) else {
                continue;
            };
            for owner in owners {
                if waiting.contains(owner) && seen.insert(*owner) {
                    unreached.remove(owner);
                    frontier.push(*owner);
                }
            }
        }
        true
    }
}

fn model_change_relays_for_schedule(
    schedule: &DomainSchedule,
    affected_entities: &[NodeRef],
    changed_entities: &BTreeSet<NodeRef>,
) -> Vec<RelayName> {
    let mut relays = Vec::new();
    let mut sampled_by_affected = BTreeSet::new();
    for entity in affected_entities {
        if changed_entities.contains(entity) && entity.kind == ModelKind::Relay {
            relays.push(RelayName::from(&entity.identifier));
        }
        if entity.kind == ModelKind::Relay {
            continue;
        }
        let Some(node) = schedule.nodes.get(entity) else {
            continue;
        };
        let access = node.config.relay_access();
        sampled_by_affected.extend(access.sampled());
        relays.extend(access.intake().cloned());
    }
    relays.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    relays.dedup();

    // A relay only the affected nodes write into stays open: they stop writing once they drained,
    // and what they still hold has to reach it first. A relay nothing writes into is held, since
    // nothing waits for it, and a relay an affected generator samples is held too, since a
    // generator goes on producing for as long as that relay stays open.
    let producers = relay_producers(schedule, affected_entities);
    let mut held = Vec::new();
    for relay in &relays {
        if sampled_by_affected.contains(relay) {
            held.push(relay.clone());
            continue;
        }
        match producers.get(relay) {
            Some(RelayProducers::OnlyAffected) => {}
            Some(RelayProducers::External) | None => held.push(relay.clone()),
        }
    }
    // A relay whose rows travel on into a held one is held too. It closes once the nodes that write
    // into it have drained, so the nodes that read it can drain before the hold closes what they
    // deliver into.
    let flow = RecordFlow::of(schedule);
    let leading = flow.relays_leading_into(&held);
    relays.retain(|relay| leading.contains(relay));
    relays
}

/// Who writes rows into a relay, seen from the nodes a change affects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayProducers {
    /// Every node that writes into the relay is affected.
    OnlyAffected,
    /// A node the change leaves alone writes into the relay too.
    External,
}

/// The producers of every relay a node of `schedule` writes rows into, in whichever way it writes
/// them. A relay nothing writes into has no entry.
fn relay_producers<'schedule>(
    schedule: &'schedule DomainSchedule,
    affected_entities: &[NodeRef],
) -> BTreeMap<&'schedule RelayName, RelayProducers> {
    let affected = affected_entities.iter().collect::<BTreeSet<_>>();
    let mut producers = BTreeMap::new();
    for node in schedule.nodes.values() {
        let is_affected = affected.contains(&node.identity());
        for write in node.config.relay_access().writes {
            if is_affected {
                producers
                    .entry(write.relay)
                    .or_insert(RelayProducers::OnlyAffected);
            } else {
                producers.insert(write.relay, RelayProducers::External);
            }
        }
    }
    producers
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        DomainName, EndpointIngestMode, HttpEndpointIngestor, HttpIngestor, IngestQuiesceMode,
        IngestorEntity, IngestorInput, ModelName, NodeSchedule, ParametrizerPartitionEpoch,
        PlacementGroup, ResolvedParametrizerPartitions, SchemaFingerprint,
    };
    use nonzero_ext::nonzero;

    use super::{
        super::entity_hold_order::{EntityHoldDrain, EntityHoldPhase},
        *,
    };
    use crate::registry::test_fixtures::{
        example_graph_models, followed_topic, ingestor, ingestor_statement, junction, named, relay,
        single_units, units_named,
    };

    fn placed_on(model: Model, nodes: &[&str]) -> NodeSchedule {
        let nodes = nodes
            .iter()
            .map(|node| named::<ClusterNodeName>(node))
            .collect::<Vec<_>>();
        let primary = nodes.first().cloned();
        NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32])).placed_on(primary, nodes)
    }

    /// An HTTP endpoint ingestor writing to `into`. It runs on every node it is assigned to.
    fn listener_ingestor(name: &str, into: &str) -> Model {
        let mut statement = ingestor_statement(name, into, "codec", "client", &[]);
        let IngestorInput::Transport(transport) = &mut statement.input else {
            panic!("the fixture ingestor reads a transport");
        };
        transport.source = IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
            endpoint: named("public_http"),
            mode: EndpointIngestMode::NoAck,
            quiesce: IngestQuiesceMode::EndpointBuffer {
                max_size: "1MiB".to_string(),
                response: nervix_models::EndpointPauseResponse::Immediate,
            },
        }));
        Model::Ingestor(statement)
    }

    /// A handoff that moves the junction `moved` from node-3 to node-4. node-1 runs the relays it
    /// reads and writes, and node-2 runs a junction of its own between relays the handoff does not
    /// touch, beside the scheduled nodes in `extra`.
    fn bystander_handoff(extra: Vec<NodeSchedule>) -> (ScheduledDomain, ScheduledDomain) {
        let mut nodes = vec![
            placed_on(relay("input", "event_schema"), &["node-1"]),
            placed_on(relay("output", "event_schema"), &["node-1"]),
            placed_on(junction("moved", &["input"], "output"), &["node-3"]),
            placed_on(relay("side_input", "event_schema"), &["node-2"]),
            placed_on(relay("side_output", "event_schema"), &["node-2"]),
            placed_on(
                junction("side", &["side_input"], "side_output"),
                &["node-2"],
            ),
        ];
        nodes.extend(extra);
        let base = ScheduledDomain::new(named::<DomainName>("default"), nodes, Vec::new());
        let mut target = base.clone();
        target
            .placement
            .of_mut(&NodeRef::new(
                ModelKind::Junction,
                named::<ModelName>("moved"),
            ))
            .assured("the base schedule runs the moved junction")
            .place_every_unit(Some(named("node-4")), vec![named("node-4")]);
        (base, target)
    }

    #[test]
    fn ownership_participants_are_the_nodes_that_run_the_moved_scope_before_or_after_it_moves() {
        let (base, target) = bystander_handoff(Vec::new());
        let moved = [NodeRef::new(
            ModelKind::Junction,
            named::<ModelName>("moved"),
        )];
        let relays = ownership_handoff_relays(&base, &single_units(&moved));
        assert_eq!(relays, [named::<RelayName>("input")]);

        let participants = ownership_handoff_gate_participants(&base, &target, &moved, &relays);

        assert_eq!(
            participants,
            BTreeSet::from(["node-1", "node-3", "node-4"].map(named::<ClusterNodeName>)),
            "the owner of the fenced relay, the former owner and the destination hold the gate, \
             and node-2 runs none of the moved scope"
        );
    }

    #[test]
    fn ownership_participants_include_every_node_a_listener_writing_a_fenced_relay_runs_on() {
        let every_node = ["node-1", "node-2", "node-3", "node-4"];
        let (base, target) = bystander_handoff(vec![placed_on(
            listener_ingestor("listener", "input"),
            &every_node,
        )]);
        let moved = [NodeRef::new(
            ModelKind::Junction,
            named::<ModelName>("moved"),
        )];
        let relays = ownership_handoff_relays(&base, &single_units(&moved));
        assert_eq!(relays, [named::<RelayName>("input")]);

        let participants = ownership_handoff_gate_participants(&base, &target, &moved, &relays);

        assert_eq!(
            participants,
            BTreeSet::from(every_node.map(named::<ClusterNodeName>)),
            "a listener that writes the fenced relay can admit work on every node it runs on"
        );
    }

    #[test]
    fn model_scope_gates_only_external_admission_without_widening_to_ingestors() {
        let changed = NodeRef::new(ModelKind::Junction, named::<ModelName>("changed"));
        let middle = NodeRef::new(ModelKind::Relay, named::<ModelName>("middle"));
        let downstream = NodeRef::new(ModelKind::Junction, named::<ModelName>("downstream"));
        let output = NodeRef::new(ModelKind::Relay, named::<ModelName>("output"));
        let source = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
        let shared_output_source = NodeRef::new(
            ModelKind::Ingestor,
            named::<ModelName>("shared_output_source"),
        );
        let schedule = ScheduledDomain::new(
            named::<DomainName>("default"),
            [
                NodeSchedule::new(
                    relay("input", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("middle", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("output", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    ingestor("source", "input", "codec", "client"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    ingestor("shared_output_source", "output", "codec", "client"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("changed", &["input"], "middle"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("downstream", &["middle"], "output"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
            ],
            Vec::new(),
        );

        let plan = EntityGatePlan::for_model_change(
            Some(&schedule.schedule),
            [
                changed.clone(),
                middle.clone(),
                downstream.clone(),
                output.clone(),
            ],
            [changed.clone()],
        );

        assert_eq!(
            plan.affected_entities()
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([changed, middle, downstream, output])
        );
        assert!(!plan.affected_entities().contains(&source));
        assert!(!plan.affected_entities().contains(&shared_output_source));
        assert_eq!(plan.relays(), &[named::<RelayName>("input")]);
    }

    #[test]
    fn ownership_scope_expands_every_transitive_required_placement_group() {
        let first = NodeRef::new(ModelKind::Junction, named::<ModelName>("first"));
        let second = NodeRef::new(ModelKind::Junction, named::<ModelName>("second"));
        let third = NodeRef::new(ModelKind::Junction, named::<ModelName>("third"));
        let schedule = ScheduledDomain::new(
            named::<DomainName>("default"),
            [
                NodeSchedule::new(
                    relay("input", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("middle", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("output", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("terminal", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("first", &["input"], "middle"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("second", &["middle"], "output"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("third", &["output"], "terminal"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
            ],
            vec![
                PlacementGroup {
                    members: vec![first.clone(), second.clone()]
                        .into_iter()
                        .map(|node| {
                            nervix_models::NodeUnitRef::new(node, nervix_models::Unit::SINGLE)
                        })
                        .collect(),
                },
                PlacementGroup {
                    members: vec![second.clone(), third.clone()]
                        .into_iter()
                        .map(|node| {
                            nervix_models::NodeUnitRef::new(node, nervix_models::Unit::SINGLE)
                        })
                        .collect(),
                },
            ],
        );

        let plan = EntityGatePlan::for_ownership_handoff(
            Some(&schedule),
            Some(&schedule),
            [NodeUnitRef::new(first.clone(), nervix_models::Unit::SINGLE)],
        );

        assert_eq!(plan.affected_entities(), &[first, second, third]);
        assert_eq!(plan.relays(), &[named::<RelayName>("input")]);
    }

    /// The base of every schedule below: `changed` reads `input`, `reader` reads `aside`, and the
    /// change replaces both.
    const GATED_GRAPH: &str = "
        CREATE UNPACED DOMAIN gates;
        CREATE SCHEMA rec ( k STRING, v I64 );
        CREATE SCHEMA rec_key ( k STRING );
        CREATE RELAY input SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY second_input SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY elsewhere SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
        CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
    ";

    /// The relays an alteration of `changed` and of the reader of `aside` holds, when the graph
    /// also runs `nodes`.
    fn held_by_changing_both(case: &str, changed: ModelKind, nodes: &str) -> Vec<RelayName> {
        let (domain, models) = example_graph_models(case, &format!("{GATED_GRAPH}{nodes}"));
        let schedule = ScheduledDomain::new(
            domain,
            models
                .into_iter()
                .map(|model| NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))),
            Vec::new(),
        );
        let entities = [
            NodeRef::new(changed, named::<ModelName>("changed")),
            NodeRef::new(ModelKind::Junction, named::<ModelName>("reader")),
        ];
        let plan =
            EntityGatePlan::for_model_change(Some(&schedule.schedule), entities.clone(), entities);
        plan.relays().to_vec()
    }

    #[test]
    fn a_relay_only_changed_nodes_write_into_stays_open_however_they_write_it() {
        let input: RelayName = named("input");
        for (way, nodes) in [
            (
                "a route",
                "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                   TO aside INHERIT ALL FLUSH IMMEDIATE;",
            ),
            (
                "a route's error arm",
                "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                   TO other INHERIT ALL FLUSH IMMEDIATE
                   ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;",
            ),
            (
                "the node's own error arm",
                "CREATE JUNCTION changed FROM input FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
                   ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                   TO other INHERIT ALL FLUSH IMMEDIATE;",
            ),
        ] {
            assert_eq!(
                held_by_changing_both(way, ModelKind::Junction, nodes),
                std::slice::from_ref(&input),
                "{way}: what the changed node still holds reaches the relay before the change"
            );
        }
        let emitter = "CREATE CLIENT CONSUMER EMITTER changed FROM input TO SCHEMA rec
                         MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                         INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
                         ON REJECTED ERROR SEND TO aside SET k = input.k, v = input.v;";
        assert_eq!(
            held_by_changing_both("an emitter's error arm", ModelKind::Emitter, emitter),
            std::slice::from_ref(&input),
        );
        let correlator = "CREATE CORRELATOR changed LEFT FROM input RIGHT FROM second_input
                            CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
                            MATCH EARLIEST MAX TIME 30s
                            ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                            TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;";
        assert_eq!(
            held_by_changing_both("a correlation timeout", ModelKind::Correlator, correlator),
            [input, named("second_input")],
        );
    }

    /// One way a node writes into `aside`.
    struct WriteIntoAside {
        way: &'static str,
        kind: ModelKind,
        /// The node, named `{name}`, which takes its rows from `{from}`.
        node: &'static str,
        /// Besides `{from}`, the relays the node takes its rows from.
        also_reads: &'static [&'static str],
    }

    impl WriteIntoAside {
        fn named(&self, name: &str, from: &str) -> String {
            self.node.replace("{name}", name).replace("{from}", from)
        }
    }

    /// Every way a node writes into `aside` in the tests below.
    const WRITES_INTO_ASIDE: [WriteIntoAside; 5] = [
        WriteIntoAside {
            way: "a route",
            kind: ModelKind::Junction,
            node: "CREATE JUNCTION {name} FROM {from} UNPARAMETRIZED
                     TO aside INHERIT ALL FLUSH IMMEDIATE;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "a route's error arm",
            kind: ModelKind::Junction,
            node: "CREATE JUNCTION {name} FROM {from} UNPARAMETRIZED
                     TO other INHERIT ALL FLUSH IMMEDIATE
                     ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "the node's own error arm",
            kind: ModelKind::Junction,
            node: "CREATE JUNCTION {name} FROM {from} FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
                     ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                     TO other INHERIT ALL FLUSH IMMEDIATE;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "an emitter's error arm",
            kind: ModelKind::Emitter,
            node: "CREATE CLIENT CONSUMER EMITTER {name} FROM {from} TO SCHEMA rec
                     MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                     INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
                     ON REJECTED ERROR SEND TO aside SET k = input.k, v = input.v;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "a correlation timeout",
            kind: ModelKind::Correlator,
            node: "CREATE CORRELATOR {name} LEFT FROM {from} RIGHT FROM second_input
                     CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
                     MATCH EARLIEST MAX TIME 30s
                     ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                     TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;",
            also_reads: &["second_input"],
        },
    ];

    /// A domain that runs `GATED_GRAPH` and `nodes`, every node of it on node-1 but those
    /// `elsewhere` names, which run on node-2, and the same domain once a planned move has taken the
    /// single units of `moved` to node-4, with the gate of that move.
    fn move_onto_node_4(
        case: &str,
        nodes: &str,
        elsewhere: &[&str],
        moved: &[NodeRef],
    ) -> (ScheduledDomain, ScheduledDomain, EntityGatePlan) {
        let (domain, models) = example_graph_models(case, &format!("{GATED_GRAPH}{nodes}"));
        let elsewhere = elsewhere.iter().copied().collect::<BTreeSet<_>>();
        let mut scheduled = Vec::new();
        for model in models {
            let name = model.node_ref().identifier;
            let node = if elsewhere.contains(name.as_str()) {
                "node-2"
            } else {
                "node-1"
            };
            scheduled.push(placed_on(model, &[node]));
        }
        let base = ScheduledDomain::new(domain, scheduled, Vec::new());
        let mut target = base.clone();
        let mut units = Vec::new();
        for entity in moved {
            target
                .placement
                .of_mut(entity)
                .assured("the base schedule runs every moved node")
                .place_every_unit(Some(named("node-4")), vec![named("node-4")]);
            units.push(NodeUnitRef::new(
                entity.clone(),
                nervix_models::Unit::SINGLE,
            ));
        }
        let gate = EntityGatePlan::for_ownership_handoff(Some(&base), Some(&target), units);
        (base, target, gate)
    }

    /// The creation of `created` brings the running `input`, on node-1, and `elsewhere`, on node-2,
    /// together in one placement group, so it moves `elsewhere` to node-1. The domain before and
    /// after it, with the gate of that move.
    fn creation_that_moves_elsewhere(
        created: Model,
    ) -> (ScheduledDomain, ScheduledDomain, EntityGatePlan) {
        let (domain, models) = example_graph_models("a creation that moves", GATED_GRAPH);
        let [input, elsewhere] = ["input", "elsewhere"]
            .map(|name| NodeRef::new(ModelKind::Relay, named::<ModelName>(name)));
        let mut running = Vec::new();
        for model in models {
            let node = if model.node_ref() == elsewhere {
                "node-2"
            } else {
                "node-1"
            };
            running.push(placed_on(model, &[node]));
        }
        let created = placed_on(created, &["node-1"]);
        let mut members = vec![
            NodeUnitRef::new(input, nervix_models::Unit::SINGLE),
            NodeUnitRef::new(elsewhere.clone(), nervix_models::Unit::SINGLE),
        ];
        for unit in created.placement.units.keys() {
            members.push(NodeUnitRef::new(created.node.identity(), *unit));
        }
        let base = ScheduledDomain::new(domain.clone(), running.clone(), Vec::new());
        running.push(created);
        let mut target = ScheduledDomain::new(domain, running, vec![PlacementGroup { members }]);
        target
            .placement
            .of_mut(&elsewhere)
            .assured("the target schedule runs every relay of the graph")
            .place_every_unit(Some(named("node-1")), vec![named("node-1")]);
        let gate = EntityGatePlan::for_ownership_handoff(
            Some(&base),
            Some(&target),
            [NodeUnitRef::new(elsewhere, nervix_models::Unit::SINGLE)],
        );
        (base, target, gate)
    }

    /// The created node joins the placement group of the unit its creation moves. It runs nothing
    /// yet, so the move holds the group's running members alone, closes everything at once and
    /// asks the nodes that run them. Those are two cluster nodes, so each hands on what it holds
    /// before any of them settles.
    #[test]
    fn a_move_holds_nothing_of_a_node_the_running_graph_lacks() {
        for created in [
            ingestor("created", "input", "codec", "client"),
            junction("created", &["input"], "elsewhere"),
            relay("created", "rec"),
        ] {
            let kind = created.kind().as_str();

            let (base, target, gate) = creation_that_moves_elsewhere(created);

            let running = ["elsewhere", "input"].map(|name| {
                NodeUnitRef::new(
                    NodeRef::new(ModelKind::Relay, named::<ModelName>(name)),
                    nervix_models::Unit::SINGLE,
                )
            });
            assert_eq!(
                gate.targets(),
                &EntityGateTargets::Units(running.to_vec()),
                "{kind}: the hold covers the running members of the group"
            );
            assert_eq!(
                gate.relays(),
                ["elsewhere", "input"].map(named::<RelayName>),
                "{kind}: the hold fences relays that run"
            );
            assert_eq!(
                gate.hold_order(Some(&base)),
                EntityHoldOrder::of_phases(Vec::new(), EntityHoldDrain::EmptiedOnceHandedOn),
                "{kind}: no running node has to drain before a relay closes"
            );
            let participants = ownership_handoff_gate_participants(
                &base,
                &target,
                &gate.affected_entities(),
                gate.relays(),
            );
            assert_eq!(
                participants,
                BTreeSet::from(["node-1", "node-2"].map(named::<ClusterNodeName>)),
                "{kind}: the nodes that run the moved group before or after the move hold it"
            );
        }
    }

    #[test]
    fn a_move_leaves_open_a_relay_only_moved_nodes_write_into_however_they_write_it() {
        for write in WRITES_INTO_ASIDE {
            let moved = [
                NodeRef::new(write.kind, named::<ModelName>("changed")),
                NodeRef::new(ModelKind::Junction, named::<ModelName>("reader")),
            ];
            let mut held = vec![named::<RelayName>("input")];
            held.extend(
                write
                    .also_reads
                    .iter()
                    .map(|relay| named::<RelayName>(relay)),
            );

            let (_, _, gate) =
                move_onto_node_4(write.way, &write.named("changed", "input"), &[], &moved);

            assert_eq!(
                gate.relays(),
                held,
                "{}: what the moved node still holds reaches `aside` before the move",
                write.way
            );
        }
    }

    /// The moved `changed` still holds rows for `aside`, and the moved `reader` freezes on the node
    /// it runs on. The rows pass between two nodes when one of `changed`, `aside` and `reader` runs
    /// apart from the others, so the move holds `aside` too and drains `changed` before it closes.
    #[test]
    fn a_move_holds_a_relay_between_moved_nodes_whose_rows_pass_between_cluster_nodes() {
        for write in WRITES_INTO_ASIDE {
            for apart in ["changed", "aside", "reader"] {
                let case = format!("{}, {apart} apart", write.way);
                let changed = NodeRef::new(write.kind, named::<ModelName>("changed"));
                let moved = [
                    changed.clone(),
                    NodeRef::new(ModelKind::Junction, named::<ModelName>("reader")),
                ];
                let mut read_by_changed = vec![named::<RelayName>("input")];
                read_by_changed.extend(
                    write
                        .also_reads
                        .iter()
                        .map(|relay| named::<RelayName>(relay)),
                );
                let mut held = vec![named::<RelayName>("aside")];
                held.extend(read_by_changed.iter().cloned());

                let (base, target, gate) =
                    move_onto_node_4(&case, &write.named("changed", "input"), &[apart], &moved);

                assert_eq!(gate.relays(), held, "{case}");
                assert_eq!(
                    gate.hold_order(Some(&base)),
                    EntityHoldOrder::of_phases(
                        vec![EntityHoldPhase::new(
                            read_by_changed,
                            EntityGateTargets::Units(single_units(&[changed])),
                            EntityHoldDrain::EmptiedOnceHandedOn,
                        )],
                        EntityHoldDrain::EmptiedOnceHandedOn,
                    ),
                    "{case}: what `changed` holds reaches `aside` before the move closes it"
                );
                let participants = ownership_handoff_gate_participants(
                    &base,
                    &target,
                    &gate.affected_entities(),
                    gate.relays(),
                );
                assert_eq!(
                    participants,
                    BTreeSet::from(["node-1", "node-2", "node-4"].map(named::<ClusterNodeName>)),
                    "{case}: node-2 runs `{apart}`, so it hands on what it has for `reader`"
                );
            }
        }
    }

    /// The moved generator samples a relay that only the moved `feeder` writes into, all on one
    /// cluster node. A generator makes new records for as long as that relay is open, so the move
    /// closes it, once `feeder` has drained.
    #[test]
    fn a_move_holds_the_relay_a_moved_generator_samples_though_only_moved_nodes_write_into_it() {
        let (domain, models) = example_graph_models(
            "sampled",
            "
            CREATE UNPACED DOMAIN sampled;
            CREATE SCHEMA rec ( k STRING, v I64 );
            CREATE RELAY input SCHEMA rec UNPARAMETRIZED;
            CREATE RELAY sampled SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
             TIMESTAMP;
            CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
            CREATE JUNCTION feeder FROM input UNPARAMETRIZED
              TO sampled INHERIT ALL FLUSH IMMEDIATE;
            CREATE GENERATOR synth USING MATERIALIZED STATE sampled EACH 1s UNPARAMETRIZED
              TO result SET k = relay_state.sampled.k, v = relay_state.sampled.v FLUSH IMMEDIATE;
            ",
        );
        let nodes = models
            .into_iter()
            .map(|model| placed_on(model, &["node-1"]));
        let base = ScheduledDomain::new(domain, nodes, Vec::new());
        let feeder = NodeRef::new(ModelKind::Junction, named::<ModelName>("feeder"));
        let synth = NodeRef::new(ModelKind::Generator, named::<ModelName>("synth"));

        let gate = EntityGatePlan::for_ownership_handoff(
            Some(&base),
            Some(&base),
            single_units(&[feeder.clone(), synth]),
        );

        assert_eq!(gate.relays(), ["input", "sampled"].map(named::<RelayName>));
        assert_eq!(
            gate.hold_order(Some(&base)),
            EntityHoldOrder::of_phases(
                vec![EntityHoldPhase::new(
                    vec![named("input")],
                    EntityGateTargets::Units(single_units(&[feeder])),
                    EntityHoldDrain::Emptied,
                )],
                EntityHoldDrain::Emptied,
            ),
            "one cluster node runs everything the move holds"
        );
    }

    /// Changing a parametrizer's partition count affects every node that writes into, reads or
    /// samples its relays. A generator still goes on sampling for as long as the relay it samples
    /// stays open, so the count change must hold that relay too — closing it only after every
    /// writer of it has drained, while relays strictly downstream of the generator stay open.
    #[test]
    fn a_count_change_holds_the_relay_a_generator_samples_and_drains_its_writers_first() {
        let (domain, models) = example_graph_models(
            "repartition_sampled",
            "
            CREATE UNPACED DOMAIN repartition_sampled;
            CREATE SCHEMA rec ( tenant STRING, seq I64 );
            CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, seq integer );
            CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
            CREATE SCHEMA tenant_key ( tenant STRING );
            CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4
              MAX BRANCHES 1024 EVICT LRU;
            CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
            CREATE RELAY events SCHEMA rec PARAMETRIZED BY by_tenant
              WITH MATERIALIZED STATE LAST BY TIMESTAMP;
            CREATE RELAY samples SCHEMA rec PARAMETRIZED BY by_tenant;
            CREATE VHOST edge repartition.example.com;
            CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
            CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
              ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
              TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
              FLUSH IMMEDIATE;
            CREATE JUNCTION feeder FROM incoming PARAMETRIZED BY by_tenant
              TO events INHERIT ALL FLUSH IMMEDIATE;
            CREATE GENERATOR sampler USING MATERIALIZED STATE events EACH 200ms
              PARAMETRIZED BY by_tenant
              TO samples SET tenant = relay_state.events.tenant, seq = relay_state.events.seq
              FLUSH IMMEDIATE;
            ",
        );
        let nodes = models
            .into_iter()
            .map(|model| placed_on(model, &["node-1"]));
        let base = ScheduledDomain::new(domain, nodes, Vec::new());
        let source = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
        let feeder = NodeRef::new(ModelKind::Junction, named::<ModelName>("feeder"));
        let sampler = NodeRef::new(ModelKind::Generator, named::<ModelName>("sampler"));
        let incoming_node = NodeRef::new(ModelKind::Relay, named::<ModelName>("incoming"));
        let events_node = NodeRef::new(ModelKind::Relay, named::<ModelName>("events"));
        let samples_node = NodeRef::new(ModelKind::Relay, named::<ModelName>("samples"));
        let affected = vec![
            source.clone(),
            feeder.clone(),
            sampler,
            incoming_node,
            events_node,
            samples_node,
        ];

        let plan =
            EntityGatePlan::for_model_change(Some(&base.schedule), affected.clone(), affected);

        assert_eq!(
            plan.relays(),
            ["events", "incoming"].map(named::<RelayName>),
            "the sampled relay and the relay feeding it are held, while `samples` stays open so \
             the generator can flush"
        );
        assert_eq!(
            plan.hold_order(Some(&base)),
            EntityHoldOrder::of_phases(
                vec![
                    EntityHoldPhase::new(
                        Vec::new(),
                        EntityGateTargets::Entities(vec![source]),
                        EntityHoldDrain::Acknowledged,
                    ),
                    EntityHoldPhase::new(
                        vec![named("incoming")],
                        EntityGateTargets::Entities(vec![feeder]),
                        EntityHoldDrain::Emptied,
                    ),
                ],
                EntityHoldDrain::Emptied,
            ),
            "the ingestor and `feeder` drain before `events` closes under the whole hold"
        );
    }

    /// Altering a generator together with the sole writer of its sampled relay follows the same
    /// rule: the relay stays open until the writer drains, then closes so the generator pauses.
    #[test]
    fn an_alteration_of_a_generator_and_its_sole_writer_holds_the_sampled_relay_after_the_writer_drains()
     {
        let (domain, models) = example_graph_models(
            "alter_sampled",
            "
            CREATE UNPACED DOMAIN alter_sampled;
            CREATE SCHEMA rec ( k STRING, v I64 );
            CREATE RELAY input SCHEMA rec UNPARAMETRIZED;
            CREATE RELAY sampled SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
             TIMESTAMP;
            CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
            CREATE JUNCTION feeder FROM input UNPARAMETRIZED
              TO sampled INHERIT ALL FLUSH IMMEDIATE;
            CREATE GENERATOR synth USING MATERIALIZED STATE sampled EACH 1s UNPARAMETRIZED
              TO result SET k = relay_state.sampled.k, v = relay_state.sampled.v FLUSH IMMEDIATE;
            ",
        );
        let nodes = models.into_iter().map(|model| {
            let host = if model.kind() == ModelKind::Junction {
                "node-1"
            } else {
                "node-2"
            };
            placed_on(model, &[host])
        });
        let base = ScheduledDomain::new(domain, nodes, Vec::new());
        let feeder = NodeRef::new(ModelKind::Junction, named::<ModelName>("feeder"));
        let synth = NodeRef::new(ModelKind::Generator, named::<ModelName>("synth"));
        let affected = vec![feeder.clone(), synth];

        let plan =
            EntityGatePlan::for_model_change(Some(&base.schedule), affected.clone(), affected);

        assert_eq!(plan.relays(), ["input", "sampled"].map(named::<RelayName>));
        assert_eq!(
            plan.hold_order(Some(&base)),
            EntityHoldOrder::of_phases(
                vec![EntityHoldPhase::new(
                    vec![named("input")],
                    EntityGateTargets::Entities(vec![feeder]),
                    EntityHoldDrain::EmptiedOnceHandedOn,
                )],
                EntityHoldDrain::Emptied,
            ),
            "`feeder` drains across cluster nodes before `sampled` closes"
        );
    }

    /// A chain whose graph nodes run as partitions 0 and 1 each. `changed` and `reader` read and
    /// write `aside` partition by partition, so only the partitions a move moves decide whether its
    /// rows pass between cluster nodes.
    const PARTITIONED_CHAIN: &str = "
        CREATE UNPACED DOMAIN partitions;
        CREATE SCHEMA rec ( k STRING, v I64 );
        CREATE SCHEMA rec_key ( k STRING );
        CREATE PARAMETRIZER by_key SCHEMA rec_key TTL 5m PARTITIONS 2 MAX BRANCHES 16 EVICT LRU;
        CREATE RELAY input SCHEMA rec PARAMETRIZED BY by_key;
        CREATE RELAY aside SCHEMA rec PARAMETRIZED BY by_key;
        CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_key;
        CREATE JUNCTION changed FROM input PARAMETRIZED BY by_key
          TO aside INHERIT ALL FLUSH IMMEDIATE;
        CREATE JUNCTION reader FROM aside PARAMETRIZED BY by_key
          TO result INHERIT ALL FLUSH IMMEDIATE;
    ";

    /// Partition `index` of the node `name` of `PARTITIONED_CHAIN`.
    fn chain_partition(name: &str, index: u32) -> NodeUnitRef {
        let kind = if matches!(name, "changed" | "reader") {
            ModelKind::Junction
        } else {
            ModelKind::Relay
        };
        NodeUnitRef::new(
            NodeRef::new(kind, named::<ModelName>(name)),
            nervix_models::Unit::partition(index),
        )
    }

    /// `PARTITIONED_CHAIN`, with every partition 0 on node-1 and every partition 1 on node-2, but
    /// the units `elsewhere` names on node-3.
    fn partitioned_chain(case: &str, elsewhere: &[(&str, u32)]) -> ScheduledDomain {
        let (domain, models) = example_graph_models(case, PARTITIONED_CHAIN);
        let mut scheduled = Vec::new();
        for model in models {
            let divided = matches!(model.kind(), ModelKind::Junction | ModelKind::Relay);
            let mut node = NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]));
            if divided {
                node = node.with_units(&[0, 1].map(nervix_models::Unit::partition));
            }
            scheduled.push(node);
        }
        let mut base = ScheduledDomain::new(domain, scheduled, Vec::new());
        for name in ["input", "aside", "result", "changed", "reader"] {
            for (index, home) in [(0, "node-1"), (1, "node-2")] {
                let node: ClusterNodeName = if elsewhere.contains(&(name, index)) {
                    named("node-3")
                } else {
                    named(home)
                };
                let placed = base.placement.unit_mut(&chain_partition(name, index));
                let placed = placed.assured("the chain schedules both partitions of every node");
                placed.primary_node = Some(node.clone());
                placed.assigned_nodes = vec![node];
            }
        }
        base
    }

    /// The relays a move of `moved` holds in [`partitioned_chain`].
    fn held_by_moving_partitions(
        case: &str,
        elsewhere: &[(&str, u32)],
        moved: &[(&str, u32)],
    ) -> Vec<RelayName> {
        let base = partitioned_chain(case, elsewhere);
        let units = moved
            .iter()
            .map(|(name, index)| chain_partition(name, *index));
        EntityGatePlan::for_ownership_handoff(Some(&base), Some(&base), units)
            .relays()
            .to_vec()
    }

    #[test]
    fn a_move_of_partitions_follows_the_rows_of_those_partitions_alone() {
        let input: RelayName = named("input");
        let both = [named::<RelayName>("aside"), input.clone()];
        let zero = [("changed", 0), ("reader", 0)];

        assert_eq!(
            held_by_moving_partitions("one node runs partition 0", &[], &zero),
            std::slice::from_ref(&input),
            "partition 1 runs on another node and exchanges no row with partition 0"
        );
        assert_eq!(
            held_by_moving_partitions("the reader apart", &[("reader", 0)], &zero),
            both,
            "the rows of partition 0 pass from node-1 to node-3"
        );
        assert_eq!(
            held_by_moving_partitions(
                "a reader without its writer",
                &[],
                &[("changed", 0), ("reader", 0), ("reader", 1)],
            ),
            both,
            "partition 1 of `changed` stays and goes on writing to the moved partition 1 of \
             `reader`"
        );
    }

    #[test]
    fn a_move_holds_a_relay_a_node_it_leaves_alone_writes_into_however_it_writes_it() {
        for write in WRITES_INTO_ASIDE {
            let nodes = format!(
                "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                   TO aside INHERIT ALL FLUSH IMMEDIATE;
                 {}",
                write.named("kept", "elsewhere")
            );
            let moved = [
                NodeRef::new(ModelKind::Junction, named::<ModelName>("changed")),
                NodeRef::new(ModelKind::Junction, named::<ModelName>("reader")),
            ];

            let (base, target, gate) = move_onto_node_4(write.way, &nodes, &["kept"], &moved);

            assert_eq!(
                gate.relays(),
                ["aside", "input"].map(named::<RelayName>),
                "{}: the move holds back the rows the node it leaves alone sends to `aside`",
                write.way
            );
            let participants = ownership_handoff_gate_participants(
                &base,
                &target,
                &gate.affected_entities(),
                gate.relays(),
            );
            assert_eq!(
                participants,
                BTreeSet::from(["node-1", "node-2", "node-4"].map(named::<ClusterNodeName>)),
                "{}: node-2 runs `kept`, which writes into the held `aside`",
                write.way
            );
        }
    }

    #[test]
    fn a_relay_another_node_writes_into_through_its_own_error_arm_is_held() {
        let nodes = "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                       TO aside INHERIT ALL FLUSH IMMEDIATE;
                     CREATE JUNCTION kept FROM elsewhere FILTER WHERE 10 / input.v > 0
                       UNPARAMETRIZED
                       ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                       TO other INHERIT ALL FLUSH IMMEDIATE;";

        assert_eq!(
            held_by_changing_both("another node's own arm", ModelKind::Junction, nodes),
            [named::<RelayName>("aside"), named("input")],
            "the change holds back the rows the node it leaves alone sends to the relay"
        );
    }

    /// Where a moved node on another cluster node than a moved ingestor can hold the ingestor's
    /// records, the ingestor drains first, until everything it read is finished, so that node never
    /// freezes while one of the records is still on its way to it. One cluster node that runs both
    /// drains them as one part, and a moved node that takes none of the records gives the ingestor no
    /// such phase.
    #[test]
    fn a_moved_ingestor_drains_before_a_moved_node_elsewhere_that_can_hold_its_records_freezes() {
        struct Case {
            case: &'static str,
            /// `changed`, which `input` or `elsewhere` feeds.
            changed: &'static str,
            elsewhere: &'static [&'static str],
            drains_first: bool,
        }

        for Case {
            case,
            changed,
            elsewhere,
            drains_first,
        } in [
            Case {
                case: "another cluster node runs a moved reader of its rows",
                changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &["changed"],
                drains_first: true,
            },
            Case {
                case: "its own cluster node runs the moved reader",
                changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &[],
                drains_first: false,
            },
            Case {
                case: "the relay answered for each row it handed to the moved reader",
                changed: "CREATE JUNCTION changed FROM input DETACHED UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &["changed"],
                drains_first: false,
            },
            Case {
                case: "the moved node elsewhere takes none of its rows",
                changed: "CREATE JUNCTION changed FROM elsewhere UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &["changed"],
                drains_first: false,
            },
        ] {
            let source = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
            let moved = [
                source.clone(),
                NodeRef::new(ModelKind::Junction, named::<ModelName>("changed")),
            ];

            let (base, _, gate) = move_onto_node_4(
                case,
                &format!(
                    "CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
                     CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
                     CREATE VHOST edge moves.example.com;
                     CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
                     CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE
                       BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
                       TO input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
                     {changed}"
                ),
                elsewhere,
                &moved,
            );

            let order = gate.hold_order(Some(&base));
            let waits_for_its_records = order.phases().iter().any(|phase| {
                phase.drain() == EntityHoldDrain::Acknowledged
                    && phase.targets().entities().contains(&source)
            });
            if !drains_first {
                // Where its rows reach a relay the move holds, the ingestor still goes first, but
                // only to hand on what it read.
                assert!(!waits_for_its_records, "{case}: {order:?}");
                continue;
            }
            let [phase] = order.phases() else {
                panic!("{case}: {order:?} drains the ingestor in no phase of its own");
            };
            assert!(phase.relays().is_empty(), "{case}: no relay closes early");
            assert_eq!(
                phase.drain(),
                EntityHoldDrain::Acknowledged,
                "{case}: the phase lasts until everything the ingestor read is finished"
            );
            assert_eq!(
                phase.targets(),
                &EntityGateTargets::Units(vec![NodeUnitRef::new(
                    source,
                    nervix_models::Unit::SINGLE
                )]),
                "{case}"
            );
        }
    }

    /// The ingestor of the topic, whose instance `p` reads the topic's partition `p` into partition
    /// `p` of `rows`.
    const SOURCE_OF_ROWS: &str = "
        CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
        CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
        CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = 'localhost:9092' };
        CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'events'
          OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
          ON QUIESCE SUSPEND DECODE USING rec_codec
          TO rows INHERIT ALL PARAMETRIZED BY by_key SET k = message.k FLUSH IMMEDIATE;
    ";

    /// What a planned move holds, and what it waits for before the whole hold.
    struct ExpectedHold {
        relays: &'static [&'static str],
        phases: &'static [ExpectedPhase],
        whole: EntityHoldDrain,
    }

    struct ExpectedPhase {
        closes: &'static [&'static str],
        targets: &'static [(&'static str, u32)],
        drain: EntityHoldDrain,
    }

    /// The move of `moved` in a domain that runs `FOLLOWED_TOPIC` and `nodes`.
    struct FollowedMove {
        case: &'static str,
        nodes: &'static str,
        moved: &'static [(&'static str, u32)],
        /// While keys still move because the topic grew.
        growing: ExpectedHold,
        /// While none does, or while a declared count changes.
        otherwise: ExpectedHold,
    }

    impl FollowedMove {
        fn assert(&self) {
            let two = nonzero!(2u16);
            let four = nonzero!(4u16);
            let grown = ParametrizerPartitionEpoch::changed(
                None,
                ResolvedParametrizerPartitions::Inherited(two),
                ResolvedParametrizerPartitions::Inherited(four),
            );
            let declared = ParametrizerPartitionEpoch::changed(
                None,
                ResolvedParametrizerPartitions::Direct(two),
                ResolvedParametrizerPartitions::Direct(four),
            );
            let settled = grown.retired();
            for (state, epoch, expected) in [
                ("the topic grew", Some(grown), &self.growing),
                ("the topic never grew", None, &self.otherwise),
                ("every key has moved", Some(settled), &self.otherwise),
                ("a declared count grew", Some(declared), &self.otherwise),
            ] {
                let running = followed_topic(self.case, self.nodes, epoch);
                let moved = units_named(&running, self.moved);
                let gate =
                    EntityGatePlan::for_ownership_handoff(Some(&running), Some(&running), moved);
                let relays = expected
                    .relays
                    .iter()
                    .map(|relay| named::<RelayName>(relay));
                assert_eq!(
                    gate.relays(),
                    relays.collect::<Vec<_>>(),
                    "{}, {state}",
                    self.case
                );
                let phases = expected.phases.iter().map(|phase| {
                    EntityHoldPhase::new(
                        phase.closes.iter().map(|relay| named(relay)).collect(),
                        EntityGateTargets::Units(
                            units_named(&running, phase.targets).into_iter().collect(),
                        ),
                        phase.drain,
                    )
                });
                assert_eq!(
                    gate.hold_order(Some(&running)),
                    EntityHoldOrder::of_phases(phases.collect(), expected.whole),
                    "{}, {state}",
                    self.case
                );
            }
        }
    }

    /// While keys move because an external topic grew, records of a key wait in one unit of a graph
    /// node until another unit of it has taken the key over, which a frozen unit never does. So a
    /// move of both units first closes and empties whatever leads such records there, on every
    /// cluster node, and only then lets the first of them freeze. A move of one partition waits for
    /// no such record and holds no more than it does otherwise.
    #[test]
    fn a_move_empties_what_leads_to_units_that_wait_for_one_another_before_one_of_them_freezes() {
        for planned in [
            FollowedMove {
                case: "two partitions of a node others write to",
                nodes: "",
                moved: &[("changed", 1), ("changed", 2)],
                growing: ExpectedHold {
                    relays: &["input"],
                    phases: &[ExpectedPhase {
                        closes: &["input"],
                        targets: &[("changed", 1), ("changed", 2)],
                        drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                    }],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["input"],
                    phases: &[],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
            FollowedMove {
                case: "one partition of a node others write to",
                nodes: "",
                moved: &[("changed", 2)],
                growing: ExpectedHold {
                    relays: &["input"],
                    phases: &[],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["input"],
                    phases: &[],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
            FollowedMove {
                case: "one partition of everything on the way",
                nodes: "",
                moved: &[("feeder", 2), ("input", 2), ("changed", 2)],
                growing: ExpectedHold {
                    relays: &["arriving"],
                    phases: &[],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["arriving"],
                    phases: &[],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
            FollowedMove {
                case: "two partitions with everything on the way",
                nodes: "",
                moved: &[
                    ("feeder", 1),
                    ("input", 1),
                    ("changed", 1),
                    ("feeder", 2),
                    ("input", 2),
                    ("changed", 2),
                ],
                growing: ExpectedHold {
                    relays: &["arriving", "input"],
                    phases: &[
                        ExpectedPhase {
                            closes: &["arriving"],
                            targets: &[("feeder", 1), ("feeder", 2)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                        ExpectedPhase {
                            closes: &[],
                            targets: &[("feeder", 1), ("feeder", 2)],
                            drain: EntityHoldDrain::EmptiedOnceHandedOn,
                        },
                        ExpectedPhase {
                            closes: &["input"],
                            targets: &[("input", 1), ("input", 2), ("changed", 1), ("changed", 2)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                    ],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["arriving"],
                    phases: &[],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
            FollowedMove {
                case: "another moved node reads the partition the records wait in",
                nodes: "CREATE JUNCTION onlooker FROM input PARAMETRIZED BY by_key
                          TO result INHERIT ALL FLUSH IMMEDIATE;",
                moved: &[("changed", 2), ("onlooker", 1), ("reader", 1)],
                growing: ExpectedHold {
                    relays: &["aside", "input"],
                    phases: &[
                        ExpectedPhase {
                            closes: &["input"],
                            targets: &[("changed", 2), ("onlooker", 1)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                        ExpectedPhase {
                            closes: &[],
                            targets: &[("changed", 2)],
                            drain: EntityHoldDrain::EmptiedOnceHandedOn,
                        },
                    ],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["aside", "input"],
                    phases: &[ExpectedPhase {
                        closes: &["input"],
                        targets: &[("onlooker", 1)],
                        drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                    }],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
            FollowedMove {
                case: "another moved node reads a relay further up",
                nodes: "CREATE JUNCTION onlooker FROM arriving PARAMETRIZED BY by_key
                          TO result INHERIT ALL FLUSH IMMEDIATE;",
                moved: &[
                    ("feeder", 2),
                    ("changed", 2),
                    ("onlooker", 1),
                    ("reader", 1),
                ],
                growing: ExpectedHold {
                    relays: &["arriving", "aside", "input"],
                    phases: &[
                        ExpectedPhase {
                            closes: &["arriving"],
                            targets: &[("feeder", 2), ("onlooker", 1)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                        ExpectedPhase {
                            closes: &[],
                            targets: &[("feeder", 2)],
                            drain: EntityHoldDrain::EmptiedOnceHandedOn,
                        },
                        ExpectedPhase {
                            closes: &["input"],
                            targets: &[("changed", 2)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                        ExpectedPhase {
                            closes: &[],
                            targets: &[("changed", 2)],
                            drain: EntityHoldDrain::EmptiedOnceHandedOn,
                        },
                    ],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["arriving", "aside"],
                    phases: &[ExpectedPhase {
                        closes: &["arriving"],
                        targets: &[("onlooker", 1)],
                        drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                    }],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
            FollowedMove {
                case: "two partitions of a materialized relay with what writes them",
                nodes: "CREATE JUNCTION keeper FROM input PARAMETRIZED BY by_key
                          TO rows INHERIT ALL FLUSH IMMEDIATE;",
                moved: &[("keeper", 1), ("rows", 1), ("keeper", 2), ("rows", 2)],
                growing: ExpectedHold {
                    relays: &["input", "rows"],
                    phases: &[
                        ExpectedPhase {
                            closes: &["input"],
                            targets: &[("keeper", 1), ("keeper", 2)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                        ExpectedPhase {
                            closes: &[],
                            targets: &[("keeper", 1), ("keeper", 2)],
                            drain: EntityHoldDrain::EmptiedOnceHandedOn,
                        },
                        ExpectedPhase {
                            closes: &["rows"],
                            targets: &[("rows", 1), ("rows", 2)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                    ],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["input"],
                    phases: &[],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
        ] {
            planned.assert();
        }
    }

    /// While keys move because an external topic grew, a batch can wait in one unit of a
    /// materialized relay until another unit has taken over the row of one of its keys, and its
    /// source waits for the acknowledgement meanwhile. So a moved ingestor whose records travel
    /// through such a relay drains, until they are acknowledged, before a moved unit of that relay
    /// freezes on another cluster node.
    #[test]
    fn a_moved_ingestor_drains_before_a_relay_elsewhere_that_takes_rows_over_freezes() {
        for planned in [
            FollowedMove {
                case: "one instance and another partition of the relay",
                nodes: SOURCE_OF_ROWS,
                moved: &[("source", 1), ("rows", 2)],
                growing: ExpectedHold {
                    relays: &["rows"],
                    phases: &[ExpectedPhase {
                        closes: &[],
                        targets: &[("source", 1)],
                        drain: EntityHoldDrain::Acknowledged,
                    }],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &["rows"],
                    phases: &[ExpectedPhase {
                        closes: &[],
                        targets: &[("source", 1)],
                        drain: EntityHoldDrain::HandedOn,
                    }],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
            },
            FollowedMove {
                case: "two instances, each with its partition of the relay",
                nodes: SOURCE_OF_ROWS,
                moved: &[("source", 1), ("rows", 1), ("source", 2), ("rows", 2)],
                growing: ExpectedHold {
                    relays: &["rows"],
                    phases: &[
                        ExpectedPhase {
                            closes: &[],
                            targets: &[("source", 1), ("source", 2)],
                            drain: EntityHoldDrain::Acknowledged,
                        },
                        ExpectedPhase {
                            closes: &["rows"],
                            targets: &[("rows", 1), ("rows", 2)],
                            drain: EntityHoldDrain::RelaysEmptiedEverywhere,
                        },
                    ],
                    whole: EntityHoldDrain::EmptiedOnceHandedOn,
                },
                otherwise: ExpectedHold {
                    relays: &[],
                    phases: &[],
                    whole: EntityHoldDrain::Emptied,
                },
            },
            FollowedMove {
                case: "one instance with its partition of the relay",
                nodes: SOURCE_OF_ROWS,
                moved: &[("source", 2), ("rows", 2)],
                growing: ExpectedHold {
                    relays: &[],
                    phases: &[],
                    whole: EntityHoldDrain::Emptied,
                },
                otherwise: ExpectedHold {
                    relays: &[],
                    phases: &[],
                    whole: EntityHoldDrain::Emptied,
                },
            },
        ] {
            planned.assert();
        }
    }

    #[test]
    fn a_hold_names_where_the_records_of_its_ingestors_can_be_and_none_without_one() {
        let source = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
        let reader = NodeRef::new(ModelKind::Junction, named::<ModelName>("reader"));
        let nodes = [
            placed_on(relay("aside", "rec"), &["node-1"]),
            placed_on(relay("result", "rec"), &["node-1"]),
            placed_on(ingestor("source", "aside", "codec", "client"), &["node-1"]),
            placed_on(junction("reader", &["aside"], "result"), &["node-2"]),
        ];
        let running = ScheduledDomain::new(named::<DomainName>("default"), nodes, Vec::new());
        let asked = |plan: EntityGatePlan| {
            let carriers = plan.record_carriers(Some(&running));
            carriers
                .iter()
                .map(|(cluster_node, graph_nodes)| (cluster_node.clone(), graph_nodes.clone()))
                .collect::<Vec<_>>()
        };
        let on_node_2 = [(
            named::<ClusterNodeName>("node-2"),
            BTreeSet::from([
                reader.clone(),
                NodeRef::new(ModelKind::Relay, named::<ModelName>("aside")),
            ]),
        )];

        let altered = [source.clone()];
        let alteration = EntityGatePlan::for_model_change(
            Some(&running.schedule),
            altered.clone(),
            altered.clone(),
        );
        assert!(
            alteration.record_carriers(None).iter().next().is_none(),
            "a domain that runs nothing holds no record"
        );
        assert_eq!(
            asked(alteration),
            on_node_2,
            "an alteration of the ingestor"
        );
        let move_of = |node: &NodeRef| {
            let unit = NodeUnitRef::new(node.clone(), nervix_models::Unit::SINGLE);
            EntityGatePlan::for_ownership_handoff(Some(&running), Some(&running), [unit])
        };
        assert_eq!(asked(move_of(&source)), on_node_2, "a move of the ingestor");
        assert!(
            asked(move_of(&reader)).is_empty(),
            "a move of its reader alone"
        );
    }

    fn cluster_nodes(names: &[&str]) -> BTreeSet<ClusterNodeName> {
        names
            .iter()
            .map(|name| named::<ClusterNodeName>(name))
            .collect()
    }

    fn engaged(names: &[&str]) -> Vec<ClusterNodeName> {
        names
            .iter()
            .map(|name| named::<ClusterNodeName>(name))
            .collect()
    }

    /// node-1 runs `shared`, node-2 the junction `reader` that reads it, and `writer_on` the junction
    /// `writer` that writes into it.
    fn writer_into_shared(writer_on: &str) -> ScheduledDomain {
        ScheduledDomain::new(
            named::<DomainName>("default"),
            vec![
                placed_on(relay("input", "event_schema"), &["node-1"]),
                placed_on(relay("shared", "event_schema"), &["node-1"]),
                placed_on(relay("output", "event_schema"), &["node-2"]),
                placed_on(junction("writer", &["input"], "shared"), &[writer_on]),
                placed_on(junction("reader", &["shared"], "output"), &["node-2"]),
            ],
            Vec::new(),
        )
    }

    #[test]
    fn a_cluster_node_that_hands_batches_to_the_owner_of_a_closed_relay_engages_before_it() {
        let running = writer_into_shared("node-3");
        let reader = NodeRef::new(ModelKind::Junction, named::<ModelName>("reader"));
        let plan =
            EntityGatePlan::for_model_change(Some(&running.schedule), [reader.clone()], [reader]);
        let shared: RelayName = named("shared");
        assert_eq!(plan.relays(), std::slice::from_ref(&shared));
        let order = plan.engagement_order(Some(&running));
        let all = cluster_nodes(&["node-1", "node-2", "node-3"]);

        assert_eq!(
            order.arrange(&all, plan.relays()),
            engaged(&["node-2", "node-3", "node-1"]),
            "node-3 sends what `writer` writes to node-1, which owns `shared`, so node-3 engages \
             first"
        );
        assert_eq!(
            order.arrange(&all, &[]),
            engaged(&["node-1", "node-2", "node-3"]),
            "a phase that closes no relay keeps name order"
        );
        assert_eq!(
            order.arrange(&cluster_nodes(&["node-2", "node-3"]), plan.relays()),
            engaged(&["node-2", "node-3"]),
            "an owner the gate does not engage orders nothing"
        );
        assert_eq!(
            plan.engagement_order(None),
            EntityGateEngagementOrder::default(),
            "a domain that runs nothing hands nothing on"
        );
    }

    /// An ingestor that a revision dropped can go on writing into a relay of its domain on a cluster
    /// node, and nothing in the schedule places it there.
    #[test]
    fn a_cluster_node_that_runs_none_of_the_closed_relays_engages_before_their_owners() {
        let shared = [named::<RelayName>("shared")];
        let beside = writer_into_shared("node-1");
        assert_eq!(
            EntityGateEngagementOrder::of(&beside, &shared)
                .arrange(&cluster_nodes(&["node-1", "node-2", "node-3"]), &shared),
            engaged(&["node-2", "node-3", "node-1"]),
            "`writer` runs beside `shared` on node-1, yet node-2 or node-3 may still send into it"
        );
        let away = writer_into_shared("node-3");
        assert_eq!(
            EntityGateEngagementOrder::of(&away, &shared)
                .arrange(&cluster_nodes(&["node-1", "node-2"]), &shared),
            engaged(&["node-2", "node-1"]),
            "the gate does not engage the cluster node of `writer`"
        );
    }

    #[test]
    fn a_listener_hands_its_relays_owner_batches_from_every_other_cluster_node_it_runs_on() {
        let every_node = ["node-1", "node-2", "node-3", "node-4"];
        let (base, _) = bystander_handoff(vec![placed_on(
            listener_ingestor("listener", "input"),
            &every_node,
        )]);
        let input: RelayName = named("input");

        assert_eq!(
            EntityGateEngagementOrder::of(&base, std::slice::from_ref(&input))
                .arrange(&cluster_nodes(&every_node), std::slice::from_ref(&input)),
            engaged(&["node-2", "node-3", "node-4", "node-1"]),
            "the listener writes into `input` on every node, and node-1 owns `input`"
        );
    }

    #[test]
    fn only_the_partitions_a_unit_writes_into_decide_whom_it_hands_batches_to() {
        let aside: RelayName = named("aside");
        let all = cluster_nodes(&["node-1", "node-2", "node-3"]);
        let beside = partitioned_chain("every partition beside the one it writes into", &[]);
        let away = partitioned_chain("partition 0 of the writer elsewhere", &[("changed", 0)]);

        assert_eq!(
            EntityGateEngagementOrder::of(&beside, std::slice::from_ref(&aside))
                .arrange(&all, std::slice::from_ref(&aside)),
            engaged(&["node-3", "node-1", "node-2"]),
            "node-3 runs no partition of `aside`, and each partition of `changed` writes into the \
             partition of `aside` beside it"
        );
        assert_eq!(
            EntityGateEngagementOrder::of(&away, std::slice::from_ref(&aside))
                .arrange(&all, std::slice::from_ref(&aside)),
            engaged(&["node-3", "node-1", "node-2"]),
            "partition 0 of `changed` runs on node-3, which runs no partition of `aside`, and \
             partition 1 of it hands nothing to partition 0 of `aside` on node-1"
        );

        let mut across = beside;
        let moved = across.placement.unit_mut(&chain_partition("changed", 0));
        let moved = moved.assured("the chain schedules both partitions of every node");
        moved.primary_node = Some(named("node-2"));
        moved.assigned_nodes = vec![named("node-2")];
        assert_eq!(
            EntityGateEngagementOrder::of(&across, std::slice::from_ref(&aside))
                .arrange(&all, std::slice::from_ref(&aside)),
            engaged(&["node-3", "node-2", "node-1"]),
            "partition 0 of `changed` runs on node-2 and writes into partition 0 of `aside` on \
             node-1"
        );
    }

    #[test]
    fn a_chain_of_handoffs_engages_from_its_first_sender_to_its_last_owner() {
        let first: RelayName = named("first");
        let second: RelayName = named("second");
        let one = named::<ClusterNodeName>("node-1");
        let two = named::<ClusterNodeName>("node-2");
        let three = named::<ClusterNodeName>("node-3");
        let order =
            EntityGateEngagementOrder::handing([(&first, &three, &two), (&second, &two, &one)]);
        let all = cluster_nodes(&["node-1", "node-2", "node-3"]);

        assert_eq!(
            order.arrange(&all, &[first, second.clone()]),
            engaged(&["node-3", "node-2", "node-1"]),
            "node-3 hands batches of `first` to node-2, and node-2 batches of `second` to node-1"
        );
        assert_eq!(
            order.arrange(&all, std::slice::from_ref(&second)),
            engaged(&["node-2", "node-3", "node-1"]),
            "a phase that closes `second` alone engages its owner, node-1, last"
        );
    }

    /// node-1 runs `source`, and each of `relays` on the cluster node beside it. Each of `writers`
    /// is a junction from `source` into a relay, on a cluster node.
    fn handing_into(relays: &[(&str, &str)], writers: &[(&str, &str, &str)]) -> ScheduledDomain {
        let mut nodes = vec![placed_on(relay("source", "event_schema"), &["node-1"])];
        for (name, owner) in relays {
            nodes.push(placed_on(relay(name, "event_schema"), &[owner]));
        }
        for (name, into, on) in writers {
            nodes.push(placed_on(junction(name, &["source"], into), &[on]));
        }
        ScheduledDomain::new(named::<DomainName>("default"), nodes, Vec::new())
    }

    #[test]
    fn cluster_nodes_that_hand_batches_to_each_other_keep_name_order() {
        let running = handing_into(
            &[("left", "node-1"), ("right", "node-2")],
            &[
                ("to_right", "right", "node-1"),
                ("to_left", "left", "node-2"),
                ("also_to_left", "left", "node-3"),
            ],
        );
        let closed = [named::<RelayName>("left"), named("right")];

        assert_eq!(
            EntityGateEngagementOrder::of(&running, &closed)
                .arrange(&cluster_nodes(&["node-1", "node-2", "node-3"]), &closed),
            engaged(&["node-3", "node-1", "node-2"]),
            "node-3 hands batches to node-1 alone and goes first, while node-1 and node-2 hand \
             batches to each other and keep name order"
        );
    }

    #[test]
    fn an_owner_outside_cluster_nodes_that_hand_batches_to_each_other_still_engages_after_them() {
        let running = handing_into(
            &[("far", "node-1"), ("left", "node-2"), ("right", "node-3")],
            &[
                ("to_right", "right", "node-2"),
                ("to_left", "left", "node-3"),
                ("to_far", "far", "node-2"),
            ],
        );
        let closed = [named::<RelayName>("far"), named("left"), named("right")];

        assert_eq!(
            EntityGateEngagementOrder::of(&running, &closed)
                .arrange(&cluster_nodes(&["node-1", "node-2", "node-3"]), &closed),
            engaged(&["node-2", "node-1", "node-3"]),
            "node-2 and node-3 hand batches to each other, so one of them goes first: node-2, \
             which also hands batches to node-1, and not node-1, though it comes first by name"
        );
    }

    #[test]
    fn a_loop_of_handoffs_breaks_at_the_first_by_name_that_reaches_every_node_handing_it_batches() {
        let names = ["node-1", "node-2", "node-3", "node-4"].map(named::<ClusterNodeName>);
        let [one, two, three, four] = &names;
        let relays = ["first", "second", "third", "fourth", "fifth"].map(named::<RelayName>);
        let [first, second, third, fourth, fifth] = &relays;
        // node-2, node-3 and node-4 hand batches around a loop, and node-2 hands batches to node-1
        // too, which hands none back.
        let order = EntityGateEngagementOrder::handing([
            (first, two, one),
            (second, two, three),
            (third, three, two),
            (fourth, three, four),
            (fifth, four, two),
        ]);

        assert_eq!(
            order.arrange(
                &cluster_nodes(&["node-1", "node-2", "node-3", "node-4"]),
                &relays
            ),
            engaged(&["node-2", "node-1", "node-3", "node-4"]),
            "node-2 hands batches on to node-3 and node-4, which hand it batches, and to node-1, \
             which therefore goes after it though it comes first by name"
        );
    }

    #[test]
    fn a_unit_not_placed_yet_hands_nothing_on() {
        let unplaced = |model| NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]));
        let shared = [named::<RelayName>("shared")];
        let writer_unplaced = ScheduledDomain::new(
            named::<DomainName>("default"),
            vec![
                placed_on(relay("input", "event_schema"), &["node-1"]),
                placed_on(relay("shared", "event_schema"), &["node-1"]),
                unplaced(junction("writer", &["input"], "shared")),
            ],
            Vec::new(),
        );
        let relay_unplaced = ScheduledDomain::new(
            named::<DomainName>("default"),
            vec![
                placed_on(relay("input", "event_schema"), &["node-1"]),
                unplaced(relay("shared", "event_schema")),
                placed_on(junction("writer", &["input"], "shared"), &["node-3"]),
            ],
            Vec::new(),
        );

        assert_eq!(
            EntityGateEngagementOrder::of(&writer_unplaced, &shared),
            EntityGateEngagementOrder {
                senders: BTreeMap::from([(
                    named("shared"),
                    BTreeMap::from([(named("node-1"), BTreeSet::new())]),
                )]),
            },
            "`writer` runs on no cluster node yet"
        );
        assert_eq!(
            EntityGateEngagementOrder::of(&relay_unplaced, &shared),
            EntityGateEngagementOrder::default(),
            "`shared` runs on no cluster node yet"
        );
    }
}
