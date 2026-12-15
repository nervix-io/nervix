//! The order in which an entity swap stops the parts it replaces.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which ingestors a swap stops before it holds any relay, and the order in which it
//!   stops the reingestors it replaces or moves, decided from the schedule whose parts it stops.
//! - **Depends on.** The vocabulary's schedules, the record inputs and outputs of their Models,
//!   and the relays the swap holds.
//! - **Must not know.** How a part stops, how a relay is held, or which cluster node runs what.
//!
//! A swap holds the input relays of every part it replaces until it ends, and a part that stops
//! delivers what it holds before it ends. A stopping part whose rows reach a relay the swap
//! already holds would wait for the swap while the swap waits for it, so the swap stops parts
//! upstream first: the ingestors whose rows reach a relay it holds before it holds any, and the
//! reingestors in the order rows flow through them, each after holding its own input relays and
//! before the holds downstream of it. A domain's graph has no loops, so that order always exists.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_models::{DomainSchedule, IngestorName, ModelKind, NodeRef, RelayName};

use crate::registry::record_flow::RecordFlow;

/// The order in which one entity swap stops the parts it replaces, so that no stopping part
/// delivers into a relay the same swap already holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SwapStopOrder {
    /// The ingestors whose rows reach a relay the swap holds. The swap stops their units before
    /// it holds any relay; every other ingestor unit it stops keeps its place under the swap's
    /// hold, so its intake ends no sooner than it has to.
    ingestors_before_holds: BTreeSet<IngestorName>,
    /// The reingestors the swap replaces or moves, in the order rows flow through them.
    reingestors: Vec<NodeRef>,
}

impl SwapStopOrder {
    /// Decides the order for a swap that stops parts of `existing`, replaces or moves the nodes
    /// `gated` names, and holds the relays `held` names.
    pub(crate) fn plan(existing: &DomainSchedule, gated: &[NodeRef], held: &[RelayName]) -> Self {
        let flow = RecordFlow::of(existing);
        let mut ingestors_before_holds = BTreeSet::new();
        for node in flow.nodes_reaching(held) {
            if node.kind == ModelKind::Ingestor {
                ingestors_before_holds.insert(IngestorName::from(&node.identifier));
            }
        }
        let gated = gated.iter().collect::<BTreeSet<_>>();
        let mut reingestors = Vec::new();
        for node in flow.upstream_first() {
            if node.kind == ModelKind::Reingestor && gated.contains(&node) {
                reingestors.push(node);
            }
        }
        Self {
            ingestors_before_holds,
            reingestors,
        }
    }

    /// Whether the swap stops the units of `ingestor` before it holds any relay, because rows the
    /// ingestor delivers reach a relay the swap holds.
    pub(crate) fn stops_before_holds(&self, ingestor: &IngestorName) -> bool {
        self.ingestors_before_holds.contains(ingestor)
    }

    /// The reingestors the swap replaces or moves, upstream first.
    pub(crate) fn reingestors(&self) -> &[NodeRef] {
        &self.reingestors
    }
}

#[cfg(test)]
#[path = "swap_stop_order_tests.rs"]
mod tests;
