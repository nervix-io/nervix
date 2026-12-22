//! What one partition topology publication waits for behind its closed gates, named so that the
//! running cluster can go through it with the gates open.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which graph nodes hold the work a publication's gates drain, which saved state its
//!   handoff copies on which cluster nodes and in which order, and which cluster nodes that handoff
//!   cannot do without.
//! - **Depends on.** The schedule a domain runs, the one it is to run next, and the gate plans of
//!   the change between them.
//! - **Must not know.** How a node finishes its work or copies its state, how long either takes, or
//!   when a failed publication is tried again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeName, ModelKind, NodeRef, NodeUnitRef, PlacedNode, ScheduledDomain,
};

use super::{entity_gate::EntityGatePlan, record_carriers::RecordCarriers};

/// One copy of the state a running unit saved, made on the cluster node that runs the unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnitCopy {
    pub(crate) unit: NodeUnitRef,
    pub(crate) owner: ClusterNodeName,
    /// How many units of the next schedule read the state at the same time.
    pub(crate) readers: NonZeroU32,
}

/// The copies one graph node makes in one phase. The copies of a step are made at the same time,
/// and a step begins once the one before it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CopyChain {
    pub(crate) steps: Vec<Vec<UnitCopy>>,
}

/// A part of the handoff that ends for every moved graph node before the next part begins for any
/// of them. The graph nodes go through it at the same time, each at its own pace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CopyPhase {
    pub(crate) chains: Vec<CopyChain>,
}

/// What one publication waits for: first for everything its gates drain, then for the saved state
/// its handoff copies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PublicationRehearsal {
    drained_work: RecordCarriers,
    copies: [CopyPhase; 3],
    handoff_nodes: BTreeSet<ClusterNodeName>,
}

impl PublicationRehearsal {
    /// What the publication waits for that brings the domain from `running` to `next`, when its
    /// change holds what `change_gate` names, or nothing without one, and `moved_units` are the
    /// units it hands over.
    pub(crate) fn of(
        running: &ScheduledDomain,
        next: &ScheduledDomain,
        change_gate: Option<&EntityGatePlan>,
        moved_units: impl IntoIterator<Item = NodeUnitRef>,
    ) -> Self {
        let moved_units = BTreeSet::from_iter(moved_units);
        let handoff_gate = EntityGatePlan::for_ownership_handoff(
            Some(running),
            Some(next),
            moved_units.iter().cloned(),
        );
        let mut held = BTreeSet::new();
        let mut closed = BTreeSet::new();
        for gate in [change_gate, Some(&handoff_gate)].into_iter().flatten() {
            held.extend(gate.affected_entities());
            closed.extend(gate.relays().iter().cloned());
        }

        let mut moved_by_node = BTreeMap::<NodeRef, Vec<NodeUnitRef>>::new();
        for unit in moved_units {
            moved_by_node
                .entry(unit.node.clone())
                .or_default()
                .push(unit);
        }
        // The handoff freezes and saves every unit of the regrouped ingestors, then captures the
        // state of every moved unit, and then has every receiving node take its state over.
        let mut freeze = CopyPhase::default();
        let mut capture = CopyPhase::default();
        let mut take_over = CopyPhase::default();
        let mut handoff_nodes = BTreeSet::new();
        for (graph_node, units) in moved_by_node {
            let (Some(before), Some(after)) = (running.node(&graph_node), next.node(&graph_node))
            else {
                // A graph node that only one of the schedules runs hands nothing over.
                continue;
            };
            if regroups_its_units(before, after) {
                let regrouping = Regrouping::of(before, after, &units);
                freeze.chains.push(regrouping.saves());
                capture.chains.push(regrouping.reads());
                take_over.chains.push(regrouping.transfers());
                handoff_nodes.extend(regrouping.participants());
                continue;
            }
            for unit in units {
                let (Some(owner), Some(destination)) = (
                    before.unit_execution_node(unit.unit),
                    after.unit_execution_node(unit.unit),
                ) else {
                    continue;
                };
                handoff_nodes.extend([owner.clone(), destination.clone()]);
                let copy = CopyChain {
                    steps: vec![vec![UnitCopy {
                        unit,
                        owner: owner.clone(),
                        readers: NonZeroU32::MIN,
                    }]],
                };
                capture.chains.push(copy.clone());
                take_over.chains.push(copy);
            }
        }
        Self {
            drained_work: RecordCarriers::of_drained_work(running, &held, &closed),
            copies: [freeze, capture, take_over],
            handoff_nodes,
        }
    }

    /// Where the work is that the gates drain.
    pub(crate) fn drained_work(&self) -> &RecordCarriers {
        &self.drained_work
    }

    /// The copies in the order the handoff makes them, one phase after another.
    pub(crate) fn copies(&self) -> &[CopyPhase] {
        &self.copies
    }

    /// Every cluster node that hands state over or takes it over. The handoff is refused while one
    /// of them is unavailable.
    pub(crate) fn handoff_nodes(&self) -> &BTreeSet<ClusterNodeName> {
        &self.handoff_nodes
    }
}

/// Whether the change gives an ingestor another set of units, so that each new unit takes its state
/// from all the running ones, which each need an owner to hand it over. Any other moved unit takes
/// the state of the same unit elsewhere.
fn regroups_its_units(before: PlacedNode<'_>, after: PlacedNode<'_>) -> bool {
    let running = &before.placement.units;
    before.identity().kind == ModelKind::Ingestor
        && running.keys().ne(after.placement.units.keys())
        && running.values().all(|placed| placed.primary_node.is_some())
}

/// An ingestor whose next units take their state from all its running ones.
struct Regrouping {
    /// The state of each running unit, read by all next units at the same time.
    sources: Vec<UnitCopy>,
    /// The cluster nodes that take over the state of each next unit: its owner and its replicas.
    recipients: Vec<BTreeSet<ClusterNodeName>>,
}

impl Regrouping {
    /// The ingestor that runs as `before` and hands its state to its units `next_units` of
    /// `after`.
    fn of(before: PlacedNode<'_>, after: PlacedNode<'_>, next_units: &[NodeUnitRef]) -> Self {
        let readers = u32::try_from(next_units.len())
            .assured("an ingestor is scheduled as fewer than 2^32 units");
        let readers =
            NonZeroU32::new(readers).verified("a graph node is listed with a unit it hands over");
        let mut sources = Vec::with_capacity(before.placement.units.len());
        for (unit, placed) in &before.placement.units {
            if let Some(owner) = placed.execution_node() {
                sources.push(UnitCopy {
                    unit: NodeUnitRef::new(before.identity(), *unit),
                    owner: owner.clone(),
                    readers,
                });
            }
        }
        let mut recipients = Vec::with_capacity(next_units.len());
        for unit in next_units {
            if let Some(placed) = after.placement.unit(unit.unit) {
                recipients.push(placed.nodes());
            }
        }
        Self {
            sources,
            recipients,
        }
    }

    fn participants(&self) -> BTreeSet<ClusterNodeName> {
        let mut participants = BTreeSet::new();
        for source in &self.sources {
            participants.insert(source.owner.clone());
        }
        for recipients in &self.recipients {
            participants.extend(recipients.iter().cloned());
        }
        participants
    }

    /// Every running unit saves its state at the same time.
    fn saves(&self) -> CopyChain {
        let mut saves = self.sources.clone();
        for save in &mut saves {
            save.readers = NonZeroU32::MIN;
        }
        CopyChain { steps: vec![saves] }
    }

    /// Every next unit reads the running units one after another, all of them in the same order.
    fn reads(&self) -> CopyChain {
        let mut steps = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            steps.push(vec![source.clone()]);
        }
        CopyChain { steps }
    }

    /// The recipients of a next unit take its state over one after another, and each takes that of
    /// all running units at the same time.
    fn transfers(&self) -> CopyChain {
        let mut steps = Vec::new();
        if let Some(most) = self.recipients.iter().map(BTreeSet::len).max() {
            steps.resize(most, self.sources.clone());
        }
        CopyChain { steps }
    }
}

#[cfg(test)]
#[path = "publication_rehearsal_tests.rs"]
mod tests;
