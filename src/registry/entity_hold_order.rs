//! The order in which a hold closes the relays it holds: an alteration's, or a planned move's.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which relays a hold closes, and which nodes or moved units have to drain, before it
//!   closes the rest, decided from the schedule the domain runs.
//! - **Depends on.** The vocabulary's schedules, how rows travel through one, and the nodes, units
//!   and relays the hold covers.
//! - **Must not know.** How a relay is closed, how a node drains, or which cluster node runs what.
//!
//! A hold keeps relays closed until the nodes it affects hold nothing, and a node empties itself by
//! delivering what it holds. A node whose rows reach a relay the hold has already closed would wait
//! for the hold while the hold waits for the node. So the hold closes relays upstream first: each one
//! after every affected node whose rows reach it has drained. A domain's graph has no loops, so that
//! order always exists.
//!
//! The same goes for a node the hold leaves in place. It can read one held relay and carry the rows on
//! into another. Once the second one is closed it takes nothing more in, so the first one never
//! empties. The second one therefore closes only after the first one has emptied.
//!
//! A planned move follows the same order for a second reason. It copies the state of each node it
//! moves, so a moved node may stop for that copy only once nothing can still reach it: every moved
//! node that feeds it has stopped, and every relay it reads is closed and empty.
//!
//! The units of one node can also wait for one another. While its partition count follows an external
//! topic that grew, one unit takes over what another one kept for a key, and the key's older records
//! wait in the other one until it has. A unit that stopped for its copy takes nothing over. So where a
//! move could wait for such a record, every held relay that leads records to the node empties before
//! the first of its moved units stops. Whatever still waits in one unit then gets what it waits for
//! from the others.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::{
    DomainSchedule, EntityGateTargets, ModelKind, NodeRef, NodeUnitRef, PlacedNode, RelayName,
    ScheduledDomain, Unit, UnitKind,
};

use super::{swap_stop_order::RecordFlow, unit_placement::units_exchange_rows};

/// The phases a hold goes through before it closes everything it holds, first to last, and when the
/// whole hold has drained after them. It has no phase when no affected node can still deliver into a
/// relay the hold closes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntityHoldOrder {
    phases: Vec<EntityHoldPhase>,
    whole: EntityHoldDrain,
}

/// When a planned move drains the ingestors it moves whose rows reach no relay it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MovedIngestorTurn {
    /// Under the whole hold, beside every other moved node.
    WithTheHold,
    /// In a phase of their own before any other, which lasts until everything they read is
    /// acknowledged, so no moved node that takes their records in freezes before them.
    BeforeAnyNodeFreezes,
}

/// One phase of a hold: what it closes, and what has to drain before the next phase closes more.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntityHoldPhase {
    relays: Vec<RelayName>,
    targets: EntityGateTargets,
    drain: EntityHoldDrain,
}

/// When the targets of a phase, or of the whole hold, have drained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntityHoldDrain {
    /// The targets hold nothing, and neither do the relays closed for them. Each cluster node finds
    /// that out about its own part.
    Emptied,
    /// Every cluster node has handed on what it held, and after that the targets and the relays closed
    /// for them hold nothing. What follows relies on that: a later phase closes what the targets
    /// deliver into, and a planned move freezes them. So no cluster node may decide it while another
    /// one can still hand a row on to it.
    EmptiedOnceHandedOn,
    /// The targets are ingestors, and everything they read has been acknowledged.
    Acknowledged,
    /// The targets are ingestors that handed on everything they read. Some of it may still wait in
    /// a moved node, which a later phase drains, so its acknowledgements settle under the whole
    /// hold.
    HandedOn,
    /// The relays the phase closed have handed on everything they accepted. The targets only say for
    /// which units a planned move closed them.
    RelaysEmptied,
    /// The relays the phase closed have handed on everything they accepted, on every cluster node, also
    /// what one cluster node handed on to another meanwhile.
    RelaysEmptiedEverywhere,
}

#[cfg(test)]
impl EntityHoldDrain {
    /// Whether the phase waits only for the relays it closed to empty.
    pub(crate) fn empties_relays(self) -> bool {
        match self {
            Self::RelaysEmptied | Self::RelaysEmptiedEverywhere => true,
            Self::Emptied | Self::EmptiedOnceHandedOn | Self::Acknowledged | Self::HandedOn => {
                false
            }
        }
    }
}

impl EntityHoldPhase {
    /// The relays this phase closes. Those the phases before it closed stay closed.
    pub(crate) fn relays(&self) -> &[RelayName] {
        &self.relays
    }

    /// The ingestors this phase suspends, or the nodes whose intake is closed by now, which have to
    /// drain before the next phase. A planned move's phase names the units it moves of them. A phase
    /// that only empties relays drains no node; a planned move's then names the moved units those
    /// relays are closed for.
    pub(crate) fn targets(&self) -> &EntityGateTargets {
        &self.targets
    }

    /// When the targets have drained.
    pub(crate) fn drain(&self) -> EntityHoldDrain {
        self.drain
    }
}

/// Where the rows a hold waits for are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeldRows {
    /// One cluster node runs every graph node or unit the hold covers, every held relay, and every
    /// graph node that writes into a held relay. It also runs every relay the covered nodes read,
    /// including relays that stay open.
    OnOneClusterNode,
    /// A row can still pass from one cluster node to another on its way to what the hold covers.
    AcrossClusterNodes,
}

impl HeldRows {
    /// When the graph nodes or units of a phase that a later phase relies on have drained.
    fn emptied(self) -> EntityHoldDrain {
        match self {
            Self::OnOneClusterNode => EntityHoldDrain::Emptied,
            Self::AcrossClusterNodes => EntityHoldDrain::EmptiedOnceHandedOn,
        }
    }

    /// When the relays a phase closes for a later one have emptied.
    fn relays_emptied(self) -> EntityHoldDrain {
        match self {
            Self::OnOneClusterNode => EntityHoldDrain::RelaysEmptied,
            Self::AcrossClusterNodes => EntityHoldDrain::RelaysEmptiedEverywhere,
        }
    }
}

impl Default for EntityHoldOrder {
    fn default() -> Self {
        Self {
            phases: Vec::new(),
            whole: EntityHoldDrain::Emptied,
        }
    }
}

/// One unit of a relay, used to order a planned move's phases per partition or unit rather than
/// per whole graph node.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RelayUnit {
    relay: RelayName,
    unit: Unit,
}

/// One step in which a planned move empties held relay units carried by staying units, drains moved
/// units whose rows reach a held relay unit, or both.
#[derive(Default)]
struct UnitClosingStep {
    emptied: BTreeSet<RelayUnit>,
    drained: BTreeSet<NodeUnitRef>,
}

/// One step in which an alteration's hold closes relays, upstream first. The next step closes more
/// once this one's nodes have drained and its relays hold nothing.
#[derive(Default)]
struct ClosingStep {
    relays: Vec<RelayName>,
    drained: Vec<NodeRef>,
}

impl EntityHoldOrder {
    /// Decides the order for a hold of the nodes `affected` names that closes `held`, in a domain
    /// that runs `existing` and has the rows the hold waits for where `rows` says.
    pub(crate) fn plan(
        existing: &DomainSchedule,
        affected: &[NodeRef],
        held: &[RelayName],
        rows: HeldRows,
    ) -> Self {
        if held.is_empty() {
            return Self::default();
        }
        let mut ingestors = Vec::new();
        let mut nodes = BTreeSet::new();
        for entity in affected {
            if entity.kind == ModelKind::Ingestor {
                ingestors.push(entity.clone());
            } else {
                nodes.insert(entity);
            }
        }
        let mut phases = Vec::new();
        // A route of an ingestor may own an admitted partial batch no relay has seen, and an
        // admitted batch stays the ingestor's until everything it causes downstream has settled.
        // Both need every relay open, so the ingestors stop and drain before any relay closes.
        if !ingestors.is_empty() {
            phases.push(EntityHoldPhase {
                relays: Vec::new(),
                targets: EntityGateTargets::Entities(ingestors),
                drain: EntityHoldDrain::Acknowledged,
            });
        }
        // A later phase closes what the nodes of a phase deliver into, or what the relays it closes
        // feed. An alteration counts everything such a relay holds for any of its readers, so both
        // kinds of phase wait alike. It stops no node for a copy, so no relay has to empty sooner for
        // units that wait for one another.
        for step in Self::upstream_first(&RecordFlow::of(existing), &nodes, held) {
            phases.push(EntityHoldPhase {
                relays: step.relays,
                targets: EntityGateTargets::Entities(step.drained),
                drain: rows.emptied(),
            });
        }
        Self {
            phases,
            whole: EntityHoldDrain::Emptied,
        }
    }

    /// Decides the order for a planned move's hold of the units `moved` names that closes `held`,
    /// in a domain that runs `running` and has the rows the hold waits for where `rows` says.
    ///
    /// A planned move can take some units of a graph node while leaving its other units in place,
    /// so each unit is ordered on its own:
    ///
    /// - A moved unit whose rows reach a relay unit the hold closes drains and freezes before that
    ///   relay unit closes, closing its own input relay units no later than its draining phase.
    /// - A staying unit that reads a relay unit the hold closes and carries rows on into another
    ///   relay unit the hold closes forces the first relay unit to close and empty in a phase of
    ///   its own before the second closes. A graph node moved in part acts as both: its moved units
    ///   drain, and its staying units empty the upstream relay units they carry from.
    /// - Where moved units of one node can wait for one another because a followed topic grew,
    ///   every held relay leading to that node also empties in a phase of its own before any of
    ///   those units freezes.
    /// - Each phase closes a relay only for the moved units that read or move the relay units
    ///   ready to close in that step, never closing a relay unit whose writers have not yet
    ///   drained. A relay unit no phase needs to close early closes with the whole hold.
    /// - The moved ingestors go first only when their rows reach a relay the move holds, or when
    ///   `ingestors` asks for it. Every other one drains under the whole hold.
    ///
    /// A moved ingestor that goes first has to hand on what it read. Where its rows can wait in a
    /// unit the move leaves in place, for a relay the move closes, nothing lets that unit deliver
    /// them later, so there the ingestor's phase lasts until everything it read is acknowledged.
    /// When `ingestors` asks for every moved ingestor to go first, their phase lasts that long too.
    ///
    /// The order names only units `running` runs: a node or unit it lacks has delivered nothing, so
    /// no phase waits for it.
    pub(super) fn plan_move(
        running: &ScheduledDomain,
        moved: &[NodeUnitRef],
        held: &[RelayName],
        rows: HeldRows,
        ingestors: MovedIngestorTurn,
    ) -> Self {
        if held.is_empty() && ingestors == MovedIngestorTurn::WithTheHold {
            return Self::default();
        }
        MoveHoldPlanner::new(running, moved, held, rows, ingestors).plan()
    }

    pub(crate) fn phases(&self) -> &[EntityHoldPhase] {
        &self.phases
    }

    /// The scopes one hold that grows takes on in turn, as a planned move's does, whose holds its
    /// record keeps and ends: after each phase, the relays and units of that phase and of every
    /// phase before it, and last the whole hold of `relays` and `targets`, which includes them all.
    /// Each scope drains as its phase does, and the whole hold as [`Self::whole`] says. A scope
    /// that repeats the one before it, drain included, is left out.
    pub(crate) fn growing_scopes(
        &self,
        relays: &[RelayName],
        targets: &EntityGateTargets,
    ) -> Vec<EntityHoldPhase> {
        let mut scopes = Vec::<EntityHoldPhase>::new();
        let mut held_relays = BTreeSet::new();
        let mut held_units = BTreeSet::new();
        let mut held_entities = BTreeSet::new();
        for phase in &self.phases {
            held_relays.extend(phase.relays.iter().cloned());
            match &phase.targets {
                EntityGateTargets::Units(units) => held_units.extend(units.iter().cloned()),
                EntityGateTargets::Entities(entities) => {
                    held_entities.extend(entities.iter().cloned());
                }
            }
            let held_targets = match targets {
                EntityGateTargets::Units(_) => {
                    EntityGateTargets::Units(held_units.iter().cloned().collect())
                }
                EntityGateTargets::Entities(_) => {
                    EntityGateTargets::Entities(held_entities.iter().cloned().collect())
                }
            };
            Self::push_growing(
                &mut scopes,
                EntityHoldPhase {
                    relays: held_relays.iter().cloned().collect(),
                    targets: held_targets,
                    drain: phase.drain,
                },
            );
        }
        let mut whole_relays = relays.to_vec();
        whole_relays.sort();
        whole_relays.dedup();
        Self::push_growing(
            &mut scopes,
            EntityHoldPhase {
                relays: whole_relays,
                targets: targets.normalized(),
                drain: self.whole,
            },
        );
        scopes
    }

    /// Appends `scope` unless it holds and drains exactly as the last scope of `scopes` does.
    fn push_growing(scopes: &mut Vec<EntityHoldPhase>, scope: EntityHoldPhase) {
        if scopes.last() != Some(&scope) {
            scopes.push(scope);
        }
    }

    /// When the whole hold has drained, once its phases have.
    pub(crate) fn whole(&self) -> EntityHoldDrain {
        self.whole
    }

    /// The relays that lead records straight to a moved node in which they can wait for one of the
    /// units `moved` names, where the hold of that move can wait for such a record: every record
    /// input of the node, and the relay itself when the node is one.
    ///
    /// The hold waits for the record when it moves the unit the record waits in, or a unit that reads
    /// a relay such records keep full. Neither is of the partition the record waits for, since a
    /// partition exchanges rows with the same partition alone. So while every moved unit on the way to
    /// the node is of one partition, the move names no relay here.
    pub(super) fn relays_awaiting_moved_units(
        existing: &DomainSchedule,
        flow: &RecordFlow<'_>,
        moved: &[NodeUnitRef],
    ) -> BTreeSet<RelayName> {
        let mut awaiting = BTreeSet::new();
        for unit in moved {
            let Some(node) = existing.nodes.get(&unit.node) else {
                continue;
            };
            if !existing.units_wait_for_moved_keys(node) {
                continue;
            }
            if unit.node.kind == ModelKind::Relay {
                awaiting.insert(RelayName::from(&unit.node.identifier));
            }
            for relay in &flow.access(&unit.node).record_inputs {
                awaiting.insert((*relay).clone());
            }
        }
        let awaited = awaiting.iter().cloned().collect::<Vec<_>>();
        let leading = flow.relays_leading_into(&awaited);
        let mut on_the_way = BTreeSet::new();
        for unit in moved {
            let Some(node) = existing.nodes.get(&unit.node) else {
                continue;
            };
            let leads_there = if unit.node.kind == ModelKind::Relay {
                leading.contains(&RelayName::from(&unit.node.identifier))
            } else {
                flow.access(&unit.node)
                    .intake()
                    .any(|relay| leading.contains(relay))
            };
            if leads_there {
                on_the_way.insert((node.partition_parametrizer(), unit.unit));
            }
        }
        if on_the_way.len() > 1 {
            awaiting
        } else {
            BTreeSet::new()
        }
    }

    /// The steps that drain every node of `affected` whose rows reach a relay of `held`, and empty
    /// every relay of `held` whose rows another node carries into a further one, each before that
    /// relay closes. What no step closes, the whole hold does.
    fn upstream_first(
        flow: &RecordFlow<'_>,
        affected: &BTreeSet<&NodeRef>,
        held: &[RelayName],
    ) -> Vec<ClosingStep> {
        let leading = flow.relays_leading_into(held);
        let held_relays = held.iter().collect::<BTreeSet<_>>();
        // The step each relay closes in: the first one after everything whose rows reach the relay
        // has drained or emptied. A relay no such rows reach closes in the first step.
        let mut closes_in = BTreeMap::<&RelayName, usize>::new();
        let mut steps = Vec::<ClosingStep>::new();
        for node in flow.upstream_first() {
            let access = flow.access(&node);
            let mut step = 0;
            for relay in access.intake() {
                if let Some(closes) = closes_in.get(relay) {
                    step = step.max(*closes);
                }
            }
            let delivers = access
                .writes
                .iter()
                .any(|write| leading.contains(write.relay));
            if delivers && affected.contains(&node) {
                Self::step(&mut steps, step).drained.push(node.clone());
                step = Self::after(step);
            } else if delivers {
                // The node stays. It passes the step on, since the rows of the affected nodes
                // upstream of it travel through it. A held relay it reads can only empty through it,
                // while what it writes into is open.
                for relay in &access.record_inputs {
                    if !held_relays.contains(*relay) {
                        continue;
                    }
                    let closes = match closes_in.get(*relay) {
                        Some(closes) => *closes,
                        None => 0,
                    };
                    let _ = Self::step(&mut steps, closes);
                    step = step.max(Self::after(closes));
                }
            }
            for write in &access.writes {
                let closes = closes_in.entry(write.relay).or_default();
                *closes = (*closes).max(step);
            }
        }
        for relay in held {
            let closes = match closes_in.get(relay) {
                Some(closes) => *closes,
                None => 0,
            };
            if let Some(step) = steps.get_mut(closes) {
                step.relays.push(relay.clone());
            }
        }
        steps
    }

    /// The step `index` of `steps`, which is at most the one after the last.
    fn step(steps: &mut Vec<ClosingStep>, index: usize) -> &mut ClosingStep {
        if steps.len() == index {
            steps.push(ClosingStep::default());
        }
        steps.get_mut(index).verified(
            "a relay closes one step after a node upstream of it drained or a relay emptied, so \
             every step before this one already has either",
        )
    }

    /// The step after `step`.
    fn after(step: usize) -> usize {
        step.checked_add(1)
            .assured("a hold has fewer steps than its schedule has nodes")
    }
}

/// Plans the phases of a planned move per running unit so that a graph node moved in part both
/// drains its moved units and empties held upstream relays carried by its staying units.
struct MoveHoldPlanner<'a> {
    running: &'a ScheduledDomain,
    flow: RecordFlow<'a>,
    moved: BTreeSet<NodeUnitRef>,
    held: BTreeSet<RelayName>,
    held_list: Vec<RelayName>,
    empties_first: BTreeSet<RelayName>,
    rows: HeldRows,
    ingestors: MovedIngestorTurn,
}

impl<'a> MoveHoldPlanner<'a> {
    fn new(
        running: &'a ScheduledDomain,
        moved: &[NodeUnitRef],
        held: &[RelayName],
        rows: HeldRows,
        ingestors: MovedIngestorTurn,
    ) -> Self {
        let mut active_moved = BTreeSet::new();
        for unit in moved {
            let Some(placed) = running.node(&unit.node) else {
                continue;
            };
            if placed.placement.units.contains_key(&unit.unit) {
                active_moved.insert(unit.clone());
            }
        }
        let held_set = held.iter().cloned().collect::<BTreeSet<_>>();
        let held_list = held_set.iter().cloned().collect();
        let flow = RecordFlow::of(&running.schedule);
        let awaiting =
            EntityHoldOrder::relays_awaiting_moved_units(&running.schedule, &flow, moved)
                .into_iter()
                .collect::<Vec<_>>();
        let empties_first = flow
            .relays_leading_into(&awaiting)
            .into_iter()
            .cloned()
            .collect();
        Self {
            running,
            flow,
            moved: active_moved,
            held: held_set,
            held_list,
            empties_first,
            rows,
            ingestors,
        }
    }

    fn plan(&self) -> EntityHoldOrder {
        let closed_in_whole = self.closed_in_whole();
        let leading = self.leading_into(&closed_in_whole);
        let mut phases = self.ingestor_phases(&closed_in_whole, &leading);
        let (steps, closes_in) = self.unit_steps(&closed_in_whole, &leading);
        let mut open = closed_in_whole;
        for (step_index, step) in steps.into_iter().enumerate() {
            self.append_emptying_phases(
                step_index,
                &step.emptied,
                &closes_in,
                &mut open,
                &mut phases,
            );
            self.append_draining_phase(&step.drained, &mut open, &mut phases);
        }
        EntityHoldOrder {
            phases,
            whole: self.rows.emptied(),
        }
    }

    /// The running units of `relay` in `self.running`.
    fn relay_units(&self, relay: &RelayName) -> Vec<Unit> {
        let identity = NodeRef::new(ModelKind::Relay, relay);
        let Some(placed) = self.running.node(&identity) else {
            return Vec::new();
        };
        placed.placement.units.keys().copied().collect()
    }

    /// Whether `member` causes `relay` to be gated when `member` is a target of a gate covering
    /// `relay` (either as `relay` itself or as a reader/sampler of `relay`).
    fn affects_relay(&self, relay: &RelayName, member: &NodeUnitRef) -> bool {
        member.node == NodeRef::new(ModelKind::Relay, relay) || self.flow.reads(&member.node, relay)
    }

    /// The units of `relay` that the runtime closes when `member` is in a gate's targets alongside
    /// `relay`, matching `Runtime::relay_partition_targets`.
    fn unit_closes_relay_units(&self, relay: &RelayName, member: &NodeUnitRef) -> Vec<Unit> {
        if !self.affects_relay(relay, member) {
            return Vec::new();
        }
        let units = self.relay_units(relay);
        match member.unit.kind() {
            UnitKind::Partition(_) if units.contains(&member.unit) => vec![member.unit],
            UnitKind::Partition(_) | UnitKind::Single | UnitKind::Instance(_) => units,
        }
    }

    /// The units of `relay` closed at runtime by a gate whose targets are `targets`.
    fn targets_close_relay_units(
        &self,
        relay: &RelayName,
        targets: &BTreeSet<NodeUnitRef>,
    ) -> BTreeSet<Unit> {
        let mut closed = BTreeSet::new();
        for member in targets {
            closed.extend(self.unit_closes_relay_units(relay, member));
        }
        closed
    }

    /// Every `(relay, unit)` that the whole move's hold closes.
    fn closed_in_whole(&self) -> BTreeSet<RelayUnit> {
        let mut closed = BTreeSet::new();
        for relay in &self.held_list {
            let units = self.targets_close_relay_units(relay, &self.moved);
            let units = if units.is_empty() {
                self.relay_units(relay)
            } else {
                units.into_iter().collect()
            };
            for unit in units {
                closed.insert(RelayUnit {
                    relay: relay.clone(),
                    unit,
                });
            }
        }
        closed
    }

    /// Whether `unit` of `placed` exchanges rows with `relay_unit`, or coordinates with other
    /// partitions of the same node while keys are still moving after a followed topic grew.
    fn unit_exchanges_with_relay(
        &self,
        placed: &PlacedNode<'_>,
        unit: Unit,
        relay_unit: Unit,
    ) -> bool {
        units_exchange_rows(placed, unit, relay_unit)
            || self.running.schedule.units_wait_for_moved_keys(placed.node)
    }

    /// Whether `unit` of `node` writes rows into any `(relay, relay_unit)` in `targets`.
    fn unit_writes_into(&self, node: &NodeRef, unit: Unit, targets: &BTreeSet<RelayUnit>) -> bool {
        let Some(placed) = self.running.node(node) else {
            return false;
        };
        let access = self.flow.access(node);
        for write in &access.writes {
            for relay_unit in self.relay_units(write.relay) {
                if !self.unit_exchanges_with_relay(&placed, unit, relay_unit) {
                    continue;
                }
                let target = RelayUnit {
                    relay: write.relay.clone(),
                    unit: relay_unit,
                };
                if targets.contains(&target) {
                    return true;
                }
            }
        }
        false
    }

    /// Adds every intake `(relay, relay_unit)` that exchanges rows with `(node, unit)` to `out`.
    fn record_intake_units(&self, node: &NodeRef, unit: Unit, out: &mut BTreeSet<RelayUnit>) {
        let Some(placed) = self.running.node(node) else {
            return;
        };
        for relay in self.flow.access(node).intake() {
            for relay_unit in self.relay_units(relay) {
                if self.unit_exchanges_with_relay(&placed, unit, relay_unit) {
                    out.insert(RelayUnit {
                        relay: relay.clone(),
                        unit: relay_unit,
                    });
                }
            }
        }
    }

    /// Every `(relay, unit)` whose rows travel on into one of `closed`, through any number of
    /// units, and `closed` itself.
    fn leading_into(&self, closed: &BTreeSet<RelayUnit>) -> BTreeSet<RelayUnit> {
        let mut leading = closed.clone();
        for node in self.flow.upstream_first().iter().rev() {
            let Some(placed) = self.running.node(node) else {
                continue;
            };
            for &unit in placed.placement.units.keys() {
                if self.unit_writes_into(node, unit, &leading) {
                    self.record_intake_units(node, unit, &mut leading);
                }
            }
        }
        leading
    }

    /// Every `(relay, unit)` whose rows can travel into `closed` through at least one staying unit.
    fn leading_through_staying(
        &self,
        closed: &BTreeSet<RelayUnit>,
        leading: &BTreeSet<RelayUnit>,
    ) -> BTreeSet<RelayUnit> {
        let mut through = BTreeSet::new();
        for node in self.flow.upstream_first().iter().rev() {
            let Some(placed) = self.running.node(node) else {
                continue;
            };
            for &unit in placed.placement.units.keys() {
                let member = NodeUnitRef::new(node.clone(), unit);
                let stays = !self.moved.contains(&member);
                let reaches_through = self.unit_writes_into(node, unit, &through);
                let enters_staying = stays && self.unit_writes_into(node, unit, leading);
                if reaches_through || enters_staying {
                    self.record_intake_units(node, unit, &mut through);
                }
            }
        }
        let _ = closed;
        through
    }

    /// The initial phases for moved ingestor units that must drain before any relay closes.
    fn ingestor_phases(
        &self,
        closed: &BTreeSet<RelayUnit>,
        leading: &BTreeSet<RelayUnit>,
    ) -> Vec<EntityHoldPhase> {
        let mut handing_on = Vec::new();
        let mut acknowledged = Vec::new();
        match self.ingestors {
            MovedIngestorTurn::BeforeAnyNodeFreezes => {
                for unit in &self.moved {
                    if unit.node.kind == ModelKind::Ingestor {
                        acknowledged.push(unit.clone());
                    }
                }
            }
            MovedIngestorTurn::WithTheHold => {
                let leading_relays = self.flow.relays_leading_into(&self.held_list);
                let waiting = self.leading_through_staying(closed, leading);
                let waiting_relays = waiting
                    .iter()
                    .map(|key| &key.relay)
                    .collect::<BTreeSet<_>>();
                for unit in &self.moved {
                    if unit.node.kind != ModelKind::Ingestor {
                        continue;
                    }
                    let writes = &self.flow.access(&unit.node).writes;
                    if !writes
                        .iter()
                        .any(|write| leading_relays.contains(write.relay))
                    {
                        continue;
                    }
                    if writes
                        .iter()
                        .any(|write| waiting_relays.contains(write.relay))
                    {
                        acknowledged.push(unit.clone());
                    } else {
                        handing_on.push(unit.clone());
                    }
                }
            }
        }
        let mut phases = Vec::new();
        for (units, drain) in [
            (handing_on, EntityHoldDrain::HandedOn),
            (acknowledged, EntityHoldDrain::Acknowledged),
        ] {
            if !units.is_empty() {
                phases.push(EntityHoldPhase {
                    relays: Vec::new(),
                    targets: EntityGateTargets::Units(units),
                    drain,
                });
            }
        }
        phases
    }

    /// The earliest step at which `(relay, unit)` can actually close on its own: either its own
    /// `closes_in` when a moved unit can close just `(relay, unit)`, or the maximum `closes_in`
    /// across all units of `relay` when every moved unit affecting `relay` closes the whole relay.
    fn effective_closes_step(
        &self,
        relay: &RelayName,
        unit: Unit,
        closes_in: &BTreeMap<RelayUnit, usize>,
    ) -> usize {
        let can_close_alone = self.moved.iter().any(|member| {
            let closed = self.unit_closes_relay_units(relay, member);
            closed.len() == 1 && closed[0] == unit
        });
        if can_close_alone {
            let key = RelayUnit {
                relay: relay.clone(),
                unit,
            };
            return closes_in.get(&key).copied().unwrap_or(0);
        }
        let mut step = 0;
        for relay_unit in self.relay_units(relay) {
            let key = RelayUnit {
                relay: relay.clone(),
                unit: relay_unit,
            };
            if let Some(&closes) = closes_in.get(&key) {
                step = step.max(closes);
            }
        }
        step
    }

    /// The unit-level steps in upstream-first order, together with the earliest step each
    /// `(relay, unit)` may close.
    fn unit_steps(
        &self,
        closed: &BTreeSet<RelayUnit>,
        leading: &BTreeSet<RelayUnit>,
    ) -> (Vec<UnitClosingStep>, BTreeMap<RelayUnit, usize>) {
        let mut closes_in = BTreeMap::<RelayUnit, usize>::new();
        let mut steps = Vec::<UnitClosingStep>::new();
        for node in self.flow.upstream_first() {
            if node.kind == ModelKind::Ingestor {
                continue;
            }
            let Some(placed) = self.running.node(&node) else {
                continue;
            };
            let access = self.flow.access(&node);
            for &unit in placed.placement.units.keys() {
                let member = NodeUnitRef::new(node.clone(), unit);
                let is_moved = self.moved.contains(&member);
                let mut step = self.intake_ready_step(&node, unit, is_moved, &closes_in);
                let delivers = self.unit_writes_into(&node, unit, leading);
                if delivers && is_moved {
                    Self::step_mut(&mut steps, step).drained.insert(member);
                    step = EntityHoldOrder::after(step);
                } else if delivers {
                    for relay in &access.record_inputs {
                        if !self.held.contains(*relay) {
                            continue;
                        }
                        for relay_unit in self.relay_units(relay) {
                            if !units_exchange_rows(&placed, unit, relay_unit) {
                                continue;
                            }
                            let key = RelayUnit {
                                relay: (*relay).clone(),
                                unit: relay_unit,
                            };
                            if !closed.contains(&key) {
                                continue;
                            }
                            let closes = self.effective_closes_step(relay, relay_unit, &closes_in);
                            Self::step_mut(&mut steps, closes).emptied.insert(key);
                            step = step.max(EntityHoldOrder::after(closes));
                        }
                    }
                }
                for write in &access.writes {
                    for relay_unit in self.relay_units(write.relay) {
                        if !self.unit_exchanges_with_relay(&placed, unit, relay_unit) {
                            continue;
                        }
                        let entry = closes_in
                            .entry(RelayUnit {
                                relay: write.relay.clone(),
                                unit: relay_unit,
                            })
                            .or_default();
                        *entry = (*entry).max(step);
                    }
                }
            }
        }
        for key in closed {
            if self.empties_first.contains(&key.relay) {
                let closes = self.effective_closes_step(&key.relay, key.unit, &closes_in);
                Self::step_mut(&mut steps, closes)
                    .emptied
                    .insert(key.clone());
            }
        }
        (steps, closes_in)
    }

    /// The earliest step at which every intake relay unit of `(node, unit)` has its upstream
    /// writers drained. A moved unit closes every relay unit its runtime gate covers, so it waits
    /// for all of those; a staying unit waits only for the intake units it exchanges rows with.
    fn intake_ready_step(
        &self,
        node: &NodeRef,
        unit: Unit,
        is_moved: bool,
        closes_in: &BTreeMap<RelayUnit, usize>,
    ) -> usize {
        let Some(placed) = self.running.node(node) else {
            return 0;
        };
        let member = NodeUnitRef::new(node.clone(), unit);
        let mut step = 0;
        for relay in self.flow.access(node).intake() {
            let units = if is_moved {
                self.unit_closes_relay_units(relay, &member)
            } else {
                self.relay_units(relay)
                    .into_iter()
                    .filter(|relay_unit| units_exchange_rows(&placed, unit, *relay_unit))
                    .collect()
            };
            for relay_unit in units {
                let key = RelayUnit {
                    relay: relay.clone(),
                    unit: relay_unit,
                };
                if let Some(&closes) = closes_in.get(&key) {
                    step = step.max(closes);
                }
            }
        }
        step
    }

    /// Appends one or more emptying phases for `emptied` at `step_index`, keeping relays together
    /// in one phase unless a shared target would prematurely close a relay unit whose `closes_in`
    /// is after `step_index`.
    fn append_emptying_phases(
        &self,
        step_index: usize,
        emptied: &BTreeSet<RelayUnit>,
        closes_in: &BTreeMap<RelayUnit, usize>,
        open: &mut BTreeSet<RelayUnit>,
        phases: &mut Vec<EntityHoldPhase>,
    ) {
        let mut by_relay = BTreeMap::<RelayName, Vec<Unit>>::new();
        for key in emptied {
            if open.contains(key) {
                by_relay
                    .entry(key.relay.clone())
                    .or_default()
                    .push(key.unit);
            }
        }
        if by_relay.is_empty() {
            return;
        }
        let mut current_relays = Vec::<RelayName>::new();
        let mut current_targets = BTreeSet::<NodeUnitRef>::new();
        for (relay, units) in by_relay {
            let relay_targets = self.emptying_targets_for(&relay, &units, step_index, closes_in);
            let mut candidate_relays = current_relays.clone();
            candidate_relays.push(relay.clone());
            let mut candidate_targets = current_targets.clone();
            candidate_targets.extend(relay_targets.iter().cloned());
            if !current_relays.is_empty()
                && !self.relays_ready_at(
                    &candidate_relays,
                    &candidate_targets,
                    step_index,
                    closes_in,
                )
            {
                self.finish_emptying_phase(
                    std::mem::take(&mut current_relays),
                    std::mem::take(&mut current_targets),
                    open,
                    phases,
                );
            }
            current_relays.push(relay);
            current_targets.extend(relay_targets);
        }
        if !current_relays.is_empty() {
            self.finish_emptying_phase(current_relays, current_targets, open, phases);
        }
    }

    /// The moved units that close `units` of `relay` at `step_index` without closing any unit of
    /// `relay` whose `closes_in` is after `step_index`. Prefers partition-scoped units so only the
    /// partitions that must empty close early.
    fn emptying_targets_for(
        &self,
        relay: &RelayName,
        units: &[Unit],
        step_index: usize,
        closes_in: &BTreeMap<RelayUnit, usize>,
    ) -> BTreeSet<NodeUnitRef> {
        let mut targets = BTreeSet::new();
        for &unit in units {
            let mut narrow = Vec::new();
            let mut broad = Vec::new();
            for member in &self.moved {
                let closed = self.unit_closes_relay_units(relay, member);
                if !closed.contains(&unit) {
                    continue;
                }
                let ready = closed.iter().all(|closed_unit| {
                    let key = RelayUnit {
                        relay: relay.clone(),
                        unit: *closed_unit,
                    };
                    closes_in.get(&key).copied().unwrap_or(0) <= step_index
                });
                if !ready {
                    continue;
                }
                if closed.len() == 1 && closed[0] == unit {
                    narrow.push(member.clone());
                } else {
                    broad.push(member.clone());
                }
            }
            if !narrow.is_empty() {
                targets.extend(narrow);
            } else {
                targets.extend(broad);
            }
        }
        targets
    }

    /// Whether closing `relays` for `targets` closes no `(relay, unit)` whose `closes_in` is after
    /// `step_index`.
    fn relays_ready_at(
        &self,
        relays: &[RelayName],
        targets: &BTreeSet<NodeUnitRef>,
        step_index: usize,
        closes_in: &BTreeMap<RelayUnit, usize>,
    ) -> bool {
        for relay in relays {
            for unit in self.targets_close_relay_units(relay, targets) {
                let key = RelayUnit {
                    relay: relay.clone(),
                    unit,
                };
                if closes_in.get(&key).copied().unwrap_or(0) > step_index {
                    return false;
                }
            }
        }
        true
    }

    fn finish_emptying_phase(
        &self,
        relays: Vec<RelayName>,
        targets: BTreeSet<NodeUnitRef>,
        open: &mut BTreeSet<RelayUnit>,
        phases: &mut Vec<EntityHoldPhase>,
    ) {
        for relay in &relays {
            for unit in self.targets_close_relay_units(relay, &targets) {
                open.remove(&RelayUnit {
                    relay: relay.clone(),
                    unit,
                });
            }
        }
        phases.push(EntityHoldPhase {
            relays,
            targets: EntityGateTargets::Units(targets.into_iter().collect()),
            drain: self.rows.relays_emptied(),
        });
    }

    /// Appends the draining phase for `drained`, closing only the held relays that still have open
    /// relay units read by `drained`.
    fn append_draining_phase(
        &self,
        drained: &BTreeSet<NodeUnitRef>,
        open: &mut BTreeSet<RelayUnit>,
        phases: &mut Vec<EntityHoldPhase>,
    ) {
        if drained.is_empty() {
            return;
        }
        let mut relays = Vec::new();
        for relay in &self.held_list {
            let closed = self.targets_close_relay_units(relay, drained);
            let closes_open = closed.iter().any(|unit| {
                open.contains(&RelayUnit {
                    relay: relay.clone(),
                    unit: *unit,
                })
            });
            if closes_open {
                for unit in closed {
                    open.remove(&RelayUnit {
                        relay: relay.clone(),
                        unit,
                    });
                }
                relays.push(relay.clone());
            }
        }
        phases.push(EntityHoldPhase {
            relays,
            targets: EntityGateTargets::Units(drained.iter().cloned().collect()),
            drain: self.rows.emptied(),
        });
    }

    fn step_mut(steps: &mut Vec<UnitClosingStep>, index: usize) -> &mut UnitClosingStep {
        if steps.len() <= index {
            steps.resize_with(
                index
                    .checked_add(1)
                    .assured("a hold has fewer steps than its schedule has units"),
                UnitClosingStep::default,
            );
        }
        steps
            .get_mut(index)
            .verified("steps was just extended to cover index so the requested step always exists")
    }
}

#[cfg(test)]
impl EntityHoldOrder {
    /// An order of exactly `phases` before a whole hold that drains until `whole`, for a test of
    /// what decides an order or carries one out.
    pub(crate) fn of_phases(phases: Vec<EntityHoldPhase>, whole: EntityHoldDrain) -> Self {
        Self { phases, whole }
    }
}

#[cfg(test)]
impl EntityHoldPhase {
    /// A phase that closes `relays` and drains `targets` until `drain`, for a test of what carries
    /// an order out.
    pub(crate) fn new(
        relays: Vec<RelayName>,
        targets: EntityGateTargets,
        drain: EntityHoldDrain,
    ) -> Self {
        Self {
            relays,
            targets,
            drain,
        }
    }
}

#[cfg(test)]
#[path = "entity_hold_order_tests.rs"]
mod tests;
