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

/// The phases a hold goes through before it closes everything it holds, first to last. It has
/// none when no affected node can still deliver into a relay the hold closes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct EntityHoldOrder {
    phases: Vec<EntityHoldPhase>,
}

/// When a planned move drains the ingestors it moves whose rows reach no relay it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MovedIngestorTurn {
    /// Under the whole hold, beside every other moved node.
    WithTheHold,
    /// In a phase of their own before the whole hold, which is the first to freeze a moved node
    /// that takes their records in.
    BeforeAnyNodeFreezes,
}

/// One phase of a hold: what it closes, and what has to drain before the next phase closes more.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntityHoldPhase {
    relays: Vec<RelayName>,
    targets: EntityGateTargets,
}

impl EntityHoldPhase {
    /// The relays this phase closes. Those the phases before it closed stay closed.
    pub(crate) fn relays(&self) -> &[RelayName] {
        &self.relays
    }

    /// The ingestors this phase suspends, or the nodes whose intake is closed by now, which have to
    /// drain before the next phase. A planned move's phase names the units it moves of them.
    pub(crate) fn targets(&self) -> &EntityGateTargets {
        &self.targets
    }
}

impl EntityHoldOrder {
    /// Decides the order for a hold of the nodes `affected` names that closes `held`, in a domain
    /// that runs `existing`.
    pub(crate) fn plan(
        existing: &DomainSchedule,
        affected: &[NodeRef],
        held: &[RelayName],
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
            });
        }
        phases.extend(Self::upstream_first(
            &RecordFlow::of(existing),
            &nodes,
            held,
        ));
        Self { phases }
    }

    /// Decides the order for a planned move's hold of the units `moved` names that closes `held`,
    /// in a domain that runs `existing`.
    ///
    /// It drains the nodes `plan` drains for the moved nodes, in the same phases, each narrowed to
    /// the units the move moves. Two rules keep each phase as narrow as the move's own hold, which
    /// fences a relay only for the units it moves:
    ///
    /// - A relay closes in the phase that drains the first moved node that reads it, never earlier,
    ///   so a phase closes only relays its own units read, and a relay no phase's node reads closes
    ///   with the whole hold. Every moved node whose rows reach the relay drains in an earlier phase,
    ///   since a node drains no sooner than the relays it reads close in `plan`'s order, and no reader
    ///   of it drains before it closes.
    /// - The moved ingestors drain first only when their rows reach a relay the move holds, or when
    ///   `ingestors` asks for it. Every other one drains under the whole hold.
    ///
    /// The order names only nodes `existing` runs: a node it lacks has delivered nothing, so no
    /// phase waits for it.
    pub(super) fn plan_move(
        existing: &DomainSchedule,
        moved: &[NodeUnitRef],
        held: &[RelayName],
        ingestors: MovedIngestorTurn,
    ) -> Self {
        if held.is_empty() && ingestors == MovedIngestorTurn::WithTheHold {
            return Self::default();
        }
        let flow = RecordFlow::of(existing);
        let leading = flow.relays_leading_into(held);
        let mut moved_ingestors = BTreeSet::new();
        let mut nodes = BTreeSet::new();
        for unit in moved {
            if unit.node.kind == ModelKind::Ingestor {
                moved_ingestors.insert(&unit.node);
            } else {
                nodes.insert(&unit.node);
            }
        }
        let mut drained_first = BTreeSet::new();
        match ingestors {
            MovedIngestorTurn::BeforeAnyNodeFreezes => {
                for ingestor in moved_ingestors {
                    if existing.nodes.contains_key(ingestor) {
                        drained_first.insert(ingestor.clone());
                    }
                }
            }
            MovedIngestorTurn::WithTheHold => {
                for writer in flow.writers_into(&leading) {
                    if moved_ingestors.contains(writer) {
                        drained_first.insert(writer.clone());
                    }
                }
            }
        }
        let mut drained = Vec::new();
        if !drained_first.is_empty() {
            drained.push(drained_first);
        }
        for phase in Self::upstream_first(&flow, &nodes, held) {
            drained.push(phase.targets.entities().into_iter().collect());
        }
        // Each relay the move holds closes in the first phase that drains a node reading it.
        let held = held.iter().collect::<BTreeSet<_>>();
        let mut closes_in = BTreeMap::<&RelayName, usize>::new();
        for (phase, drains) in drained.iter().enumerate() {
            for node in drains {
                for relay in flow.access(node).intake() {
                    if held.contains(relay) {
                        closes_in.entry(relay).or_insert(phase);
                    }
                }
            }
        }
        let mut phases = Vec::with_capacity(drained.len());
        for (phase, drains) in drained.iter().enumerate() {
            let mut relays = Vec::new();
            for relay in &held {
                if closes_in.get(*relay) == Some(&phase) {
                    relays.push((*relay).clone());
                }
            }
            let mut units = Vec::new();
            for unit in moved {
                if drains.contains(&unit.node) {
                    units.push(unit.clone());
                }
            }
            phases.push(EntityHoldPhase {
                relays,
                targets: EntityGateTargets::Units(units),
            });
        }
        Self { phases }
    }

    pub(crate) fn phases(&self) -> &[EntityHoldPhase] {
        &self.phases
    }

    /// The scopes one hold that grows takes on in turn, as a planned move's does, whose holds its
    /// record keeps and ends: after each phase, the relays and units of that phase and of every
    /// phase before it, and last the whole hold of `relays` and `targets`, which includes them all.
    /// A scope that adds nothing to the one before it is left out, so the last always differs from
    /// the one before.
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
            },
        );
        scopes
    }

    /// Appends `scope` unless it holds exactly what the last scope of `scopes` holds.
    fn push_growing(scopes: &mut Vec<EntityHoldPhase>, scope: EntityHoldPhase) {
        if scopes.last() != Some(&scope) {
            scopes.push(scope);
        }
    }

    /// The phases that drain every node of `affected` whose rows reach a relay of `held`, each
    /// before that relay closes. What no phase closes, the whole hold does.
    fn upstream_first(
        flow: &RecordFlow<'_>,
        affected: &BTreeSet<&NodeRef>,
        held: &[RelayName],
    ) -> Vec<EntityHoldPhase> {
        let leading = flow.relays_leading_into(held);
        // The phase each relay closes in: the first one after every affected node whose rows reach
        // the relay has drained. A relay no such node reaches closes in the first phase.
        let mut closes_in = BTreeMap::<&RelayName, usize>::new();
        let mut drained_in = Vec::<Vec<NodeRef>>::new();
        for node in flow.upstream_first() {
            let access = flow.access(&node);
            let mut phase = 0;
            for relay in access.intake() {
                if let Some(closes) = closes_in.get(relay) {
                    phase = phase.max(*closes);
                }
            }
            let delivers = access
                .writes
                .iter()
                .any(|write| leading.contains(write.relay));
            if delivers && affected.contains(&node) {
                if drained_in.len() == phase {
                    drained_in.push(Vec::new());
                }
                drained_in
                    .get_mut(phase)
                    .verified(
                        "a relay closes one phase after a node upstream of it drained, so every \
                         phase before this node's already has a node",
                    )
                    .push(node.clone());
                phase = phase
                    .checked_add(1)
                    .assured("a hold has fewer phases than its schedule has nodes");
            }
            // A node the change leaves alone passes the phase on: the rows of the affected nodes
            // upstream of it travel through it, and it takes in none while it waits to deliver.
            for write in &access.writes {
                let closes = closes_in.entry(write.relay).or_default();
                *closes = (*closes).max(phase);
            }
        }
        let mut phases = Vec::with_capacity(drained_in.len());
        for nodes in drained_in {
            let mut relays = Vec::new();
            for relay in held {
                let closes = match closes_in.get(relay) {
                    Some(closes) => *closes,
                    None => 0,
                };
                if closes == phases.len() {
                    relays.push(relay.clone());
                }
            }
            phases.push(EntityHoldPhase {
                relays,
                targets: EntityGateTargets::Entities(nodes),
            });
        }
        phases
    }
}

#[cfg(test)]
impl EntityHoldOrder {
    /// An order of exactly `phases`, for a test of what carries an order out.
    pub(crate) fn of_phases(phases: Vec<EntityHoldPhase>) -> Self {
        Self { phases }
    }
}

#[cfg(test)]
impl EntityHoldPhase {
    /// A phase that closes `relays` and drains `targets`, for a test of what carries an order out.
    pub(crate) fn new(relays: Vec<RelayName>, targets: EntityGateTargets) -> Self {
        Self { relays, targets }
    }
}

#[cfg(test)]
#[path = "entity_hold_order_tests.rs"]
mod tests;
