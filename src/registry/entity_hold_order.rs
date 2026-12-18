//! The order in which an alteration's hold closes the relays it holds.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which relays a hold closes, and which nodes have to drain, before it closes the rest,
//!   decided from the schedule the domain runs.
//! - **Depends on.** The vocabulary's schedules, how rows travel through one, and the nodes and
//!   relays the hold covers.
//! - **Must not know.** How a relay is closed, how a node drains, or which cluster node runs what.
//!
//! An alteration holds relays until the nodes it affects hold nothing, and a node empties itself by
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
use nervix_models::{DomainSchedule, EntityGateTargets, ModelKind, NodeRef, RelayName};

use super::swap_stop_order::RecordFlow;

/// The phases an alteration's hold goes through before it closes everything it holds, first to
/// last. It has none when no affected node can still deliver into a relay the hold closes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct EntityHoldOrder {
    phases: Vec<EntityHoldPhase>,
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
    /// drain before the next phase.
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

    pub(crate) fn phases(&self) -> &[EntityHoldPhase] {
        &self.phases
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
