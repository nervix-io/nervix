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
    DomainSchedule, EntityGateTargets, ModelKind, NodeRef, NodeUnitRef, RelayName,
};

use super::swap_stop_order::RecordFlow;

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
    /// One cluster node runs every graph node or unit the hold covers, every relay it holds and every
    /// node that writes into one of them.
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

/// One step in which a hold closes relays, upstream first. The next step closes more once this one's
/// nodes have drained and its emptied relays hold nothing.
#[derive(Default)]
struct ClosingStep {
    relays: Vec<RelayName>,
    /// Those of the relays that empty before a node of this step drains: a node the hold leaves in
    /// place carries their rows on into a relay that closes later, or their rows lead to a moved node
    /// whose units can wait for one another.
    emptied: BTreeSet<RelayName>,
    drained: Vec<NodeRef>,
}

/// What one phase of a planned move waits for: that moved nodes drain, or that relays empty.
struct MovePhase {
    nodes: BTreeSet<NodeRef>,
    emptied: BTreeSet<RelayName>,
    drain: EntityHoldDrain,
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
        let empties_first = BTreeSet::new();
        for step in Self::upstream_first(&RecordFlow::of(existing), &nodes, held, &empties_first) {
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
    /// in a domain that runs `existing` and has the rows the hold waits for where `rows` says.
    ///
    /// It drains the nodes `plan` drains for the moved nodes, in the same phases, each narrowed to
    /// the units the move moves. Two rules keep each phase as narrow as the move's own hold, which
    /// fences a relay only for the units it moves:
    ///
    /// - A relay closes in the phase that drains the first moved node that reads it, never earlier,
    ///   so a phase closes only relays its own units read, and a relay no phase's node reads closes
    ///   with the whole hold. Every moved node whose rows reach the relay drains in an earlier phase,
    ///   since a node drains no sooner than the relays it reads close in `plan`'s order, and no reader
    ///   of it drains before it closes. Only a relay that has to empty first closes sooner, in a phase
    ///   of its own: before the hold closes one further down, or before a node drains whose moved units
    ///   can wait for one another.
    /// - The moved ingestors go first only when their rows reach a relay the move holds, or when
    ///   `ingestors` asks for it. Every other one drains under the whole hold.
    ///
    /// A moved ingestor that goes first has to hand on what it read. Where its rows can wait in a node
    /// the move leaves in place, for a relay the move closes, nothing lets that node deliver them
    /// later, so there the ingestor's phase lasts until everything it read is acknowledged. When
    /// `ingestors` asks for every moved ingestor to go first, their phase lasts that long too.
    ///
    /// The order names only nodes `existing` runs: a node it lacks has delivered nothing, so no
    /// phase waits for it.
    pub(super) fn plan_move(
        existing: &DomainSchedule,
        moved: &[NodeUnitRef],
        held: &[RelayName],
        rows: HeldRows,
        ingestors: MovedIngestorTurn,
    ) -> Self {
        if held.is_empty() && ingestors == MovedIngestorTurn::WithTheHold {
            return Self::default();
        }
        let emptied = rows.emptied();
        let flow = RecordFlow::of(existing);
        let leading = flow.relays_leading_into(held);
        let awaiting = Self::relays_awaiting_moved_units(existing, &flow, moved)
            .into_iter()
            .collect::<Vec<_>>();
        let empties_first = flow.relays_leading_into(&awaiting);
        let mut moved_ingestors = BTreeSet::new();
        let mut nodes = BTreeSet::new();
        for unit in moved {
            if unit.node.kind == ModelKind::Ingestor {
                moved_ingestors.insert(&unit.node);
            } else {
                nodes.insert(&unit.node);
            }
        }
        let moved = moved.iter().collect::<BTreeSet<_>>();
        // The moved ingestors that go first: those that only have to hand on what they read, and
        // those whose phase lasts until everything they read is acknowledged.
        let mut handing_on = BTreeSet::new();
        let mut acknowledged = BTreeSet::new();
        match ingestors {
            MovedIngestorTurn::BeforeAnyNodeFreezes => {
                for ingestor in moved_ingestors {
                    if existing.nodes.contains_key(ingestor) {
                        acknowledged.insert(ingestor.clone());
                    }
                }
            }
            MovedIngestorTurn::WithTheHold => {
                let stays = |node: &NodeRef| {
                    let Some(scheduled) = existing.nodes.get(node) else {
                        return false;
                    };
                    scheduled
                        .declared_units()
                        .into_iter()
                        .any(|unit| !moved.contains(&NodeUnitRef::new(node.clone(), unit)))
                };
                let waiting = flow.relays_leading_through(held, stays);
                for writer in flow.writers_into(&leading) {
                    if !moved_ingestors.contains(writer) {
                        continue;
                    }
                    let writes = &flow.access(writer).writes;
                    if writes.iter().any(|write| waiting.contains(write.relay)) {
                        acknowledged.insert(writer.clone());
                    } else {
                        handing_on.insert(writer.clone());
                    }
                }
            }
        }
        let mut waits = Vec::new();
        for (first, drain) in [
            (handing_on, EntityHoldDrain::HandedOn),
            (acknowledged, EntityHoldDrain::Acknowledged),
        ] {
            if !first.is_empty() {
                waits.push(MovePhase {
                    nodes: first,
                    emptied: BTreeSet::new(),
                    drain,
                });
            }
        }
        for step in Self::upstream_first(&flow, &nodes, held, &empties_first) {
            if !step.emptied.is_empty() {
                waits.push(MovePhase {
                    nodes: BTreeSet::new(),
                    emptied: step.emptied,
                    drain: rows.relays_emptied(),
                });
            }
            if !step.drained.is_empty() {
                waits.push(MovePhase {
                    nodes: step.drained.into_iter().collect(),
                    emptied: BTreeSet::new(),
                    drain: emptied,
                });
            }
        }
        let mut open = held.iter().collect::<BTreeSet<_>>();
        let mut phases = Vec::with_capacity(waits.len());
        for wait in waits {
            let mut relays = Vec::new();
            for relay in std::mem::take(&mut open) {
                let read = wait.nodes.iter().any(|node| flow.reads(node, relay));
                if read || wait.emptied.contains(relay) {
                    relays.push(relay.clone());
                } else {
                    open.insert(relay);
                }
            }
            let mut units = Vec::new();
            for unit in &moved {
                // A relay that only empties is closed for the moved units that read it, or for its
                // own moved units.
                let closed_for = wait.emptied.iter().any(|relay| {
                    unit.node == NodeRef::new(ModelKind::Relay, relay)
                        || flow.reads(&unit.node, relay)
                });
                if closed_for || wait.nodes.contains(&unit.node) {
                    units.push((*unit).clone());
                }
            }
            phases.push(EntityHoldPhase {
                relays,
                targets: EntityGateTargets::Units(units),
                drain: wait.drain,
            });
        }
        Self {
            phases,
            whole: emptied,
        }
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
    /// relay closes. A relay of `held` that `empties_first` names empties in the step it closes in,
    /// so before any node that reads it drains. What no step closes, the whole hold does.
    fn upstream_first(
        flow: &RecordFlow<'_>,
        affected: &BTreeSet<&NodeRef>,
        held: &[RelayName],
        empties_first: &BTreeSet<&RelayName>,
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
                    let emptied = &mut Self::step(&mut steps, closes).emptied;
                    emptied.insert((*relay).clone());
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
            if empties_first.contains(relay) {
                Self::step(&mut steps, closes).emptied.insert(relay.clone());
            }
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
