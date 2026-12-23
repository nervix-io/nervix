//! What one partition topology publication waits for behind its closed gates, named so that the
//! running cluster can go through it with the gates open.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which graph nodes hold the work a publication's gates drain, which saved state its
//!   handoff copies on which cluster nodes and in which order, which units each cluster node takes
//!   over, and which cluster nodes the handoff cannot do without.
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
use nervix_primitives::sync::Arc;

use super::{entity_gate::EntityGatePlan, record_carriers::RecordCarriers};

/// One copy of the state a running unit saved, made on the cluster node that runs the unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnitCopy {
    pub(crate) unit: NodeUnitRef,
    pub(crate) owner: ClusterNodeName,
    /// How many units of the next schedule read the state at the same time, each to write its
    /// share of it.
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

/// The state of a regrouped ingestor. Every unit of the next schedule gets a share of what each
/// running unit saved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DividedState {
    /// The running units, by the cluster node that saved their state.
    pub(crate) holders: BTreeMap<ClusterNodeName, Vec<NodeUnitRef>>,
    /// Among how many units the state of each is divided.
    pub(crate) shares: NonZeroU32,
}

/// One unit of the next schedule that a cluster node takes over, as its owner or as one of its
/// replicas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TakenOverUnit {
    pub(crate) unit: NodeUnitRef,
    pub(crate) state: TakenOverState,
}

/// Where a cluster node gets the state of a unit it takes over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TakenOverState {
    /// The same unit runs elsewhere, and its state moves as it is.
    Moved(UnitCopy),
    /// The cluster node reads the unit's share of every running unit, all at the same time, and
    /// then writes what it merged from them.
    Merged(Arc<DividedState>),
}

/// What one publication waits for: first for everything its gates drain, then for the saved state
/// its handoff captures, and then for every cluster node to take its units over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PublicationRehearsal {
    drained_work: RecordCarriers,
    copies: [CopyPhase; 2],
    taken_over: BTreeMap<ClusterNodeName, Vec<TakenOverUnit>>,
    handed_over: BTreeSet<NodeRef>,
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
        // state of every moved unit, and then has every receiving node take its units over.
        let mut freeze = CopyPhase::default();
        let mut capture = CopyPhase::default();
        let mut taken_over = BTreeMap::<ClusterNodeName, Vec<TakenOverUnit>>::new();
        let mut handed_over = BTreeSet::new();
        let mut handoff_nodes = BTreeSet::new();
        for (graph_node, units) in moved_by_node {
            let (Some(before), Some(after)) = (running.node(&graph_node), next.node(&graph_node))
            else {
                // A graph node that only one of the schedules runs hands nothing over.
                continue;
            };
            handed_over.insert(graph_node);
            if regroups_its_units(before, after) {
                let regrouping = Regrouping::of(before, after, &units);
                freeze.chains.push(regrouping.saves());
                capture.chains.push(regrouping.projections());
                handoff_nodes.extend(regrouping.participants());
                let divided = Arc::new(regrouping.divided_state());
                for Recipients { unit, nodes } in regrouping.recipients {
                    for node in nodes {
                        taken_over.entry(node).or_default().push(TakenOverUnit {
                            unit: unit.clone(),
                            state: TakenOverState::Merged(Arc::clone(&divided)),
                        });
                    }
                }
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
                let copy = UnitCopy {
                    unit: unit.clone(),
                    owner: owner.clone(),
                    readers: NonZeroU32::MIN,
                };
                capture.chains.push(CopyChain {
                    steps: vec![vec![copy.clone()]],
                });
                taken_over
                    .entry(destination.clone())
                    .or_default()
                    .push(TakenOverUnit {
                        unit,
                        state: TakenOverState::Moved(copy),
                    });
            }
        }
        Self {
            drained_work: RecordCarriers::of_drained_work(running, &held, &closed),
            copies: [freeze, capture],
            taken_over,
            handed_over,
            handoff_nodes,
        }
    }

    /// Where the work is that the gates drain.
    pub(crate) fn drained_work(&self) -> &RecordCarriers {
        &self.drained_work
    }

    /// The graph nodes `cluster_node` is asked about: those whose work the gates drain there, and
    /// on a cluster node of the handoff everything handed over. A planned move that never came to
    /// its end can still hold a graph node on a cluster node that runs no unit of it, and that
    /// cluster node takes none over meanwhile.
    pub(crate) fn asked_on(&self, cluster_node: &ClusterNodeName) -> BTreeSet<NodeRef> {
        let mut graph_nodes = match self.drained_work.on(cluster_node) {
            Some(working) => working.clone(),
            None => BTreeSet::new(),
        };
        if self.handoff_nodes.contains(cluster_node) {
            graph_nodes.extend(self.handed_over.iter().cloned());
        }
        graph_nodes
    }

    /// The copies through which the handoff captures the state, in its order, one phase after
    /// another.
    pub(crate) fn copies(&self) -> &[CopyPhase] {
        &self.copies
    }

    /// The units each cluster node takes over once all state is captured. The cluster nodes do so
    /// at the same time. Each of them takes over one unit after another and ends every unit with a
    /// record of its own.
    pub(crate) fn taken_over(&self) -> &BTreeMap<ClusterNodeName, Vec<TakenOverUnit>> {
        &self.taken_over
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
    /// The state of each running unit, divided among all next units at the same time.
    sources: Vec<UnitCopy>,
    /// Among how many next units the state of each running unit is divided.
    shares: NonZeroU32,
    recipients: Vec<Recipients>,
}

/// The cluster nodes that take over the state of one next unit: its owner and its replicas.
struct Recipients {
    unit: NodeUnitRef,
    nodes: BTreeSet<ClusterNodeName>,
}

impl Regrouping {
    /// The ingestor that runs as `before` and hands its state to its units `next_units` of
    /// `after`.
    fn of(before: PlacedNode<'_>, after: PlacedNode<'_>, next_units: &[NodeUnitRef]) -> Self {
        let shares = u32::try_from(next_units.len())
            .assured("an ingestor is scheduled as fewer than 2^32 units");
        let shares =
            NonZeroU32::new(shares).verified("a graph node is listed with a unit it hands over");
        let mut sources = Vec::with_capacity(before.placement.units.len());
        for (unit, placed) in &before.placement.units {
            if let Some(owner) = placed.execution_node() {
                sources.push(UnitCopy {
                    unit: NodeUnitRef::new(before.identity(), *unit),
                    owner: owner.clone(),
                    readers: shares,
                });
            }
        }
        let mut recipients = Vec::with_capacity(next_units.len());
        for unit in next_units {
            if let Some(placed) = after.placement.unit(unit.unit) {
                recipients.push(Recipients {
                    unit: unit.clone(),
                    nodes: placed.nodes(),
                });
            }
        }
        Self {
            sources,
            shares,
            recipients,
        }
    }

    fn participants(&self) -> BTreeSet<ClusterNodeName> {
        let mut participants = BTreeSet::new();
        for source in &self.sources {
            participants.insert(source.owner.clone());
        }
        for recipients in &self.recipients {
            participants.extend(recipients.nodes.iter().cloned());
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

    /// The state of the running units is divided one unit after another. Every next unit gets its
    /// share of one at the same time.
    fn projections(&self) -> CopyChain {
        let mut steps = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            steps.push(vec![source.clone()]);
        }
        CopyChain { steps }
    }

    /// What every cluster node reads its shares from that takes a next unit over.
    fn divided_state(&self) -> DividedState {
        let mut holders = BTreeMap::<ClusterNodeName, Vec<NodeUnitRef>>::new();
        for source in &self.sources {
            holders
                .entry(source.owner.clone())
                .or_default()
                .push(source.unit.clone());
        }
        DividedState {
            holders,
            shares: self.shares,
        }
    }
}

#[cfg(test)]
#[path = "publication_rehearsal_tests.rs"]
mod tests;
