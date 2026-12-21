//! The cluster nodes on which an ingestor's records can wait to be finished.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which graph nodes can hold a record of given ingestors while its acknowledgement is
//!   open, and on which cluster nodes they run.
//! - **Depends on.** The schedule a domain runs with where its units run, and how rows travel
//!   through one.
//! - **Must not know.** Which hold waits for the records, how a cluster node is asked to deliver
//!   them, or how a graph node sends on what it holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::{ClusterNodeName, ModelKind, NodeRef, ScheduledDomain};

use super::swap_stop_order::RecordFlow;

/// The cluster nodes on which a record of the ingestors a hold drains can wait for its
/// acknowledgement, each with the graph nodes that can hold one there and the relays those read it
/// from.
///
/// The hold lasts until those records are finished, and only the graph nodes that hold them can
/// finish them, so each of these cluster nodes is asked to deliver what it holds of them. Being
/// asked makes none of them a participant of the hold: it fences nothing, freezes nothing, and
/// nothing after the drain waits for it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RecordCarriers {
    graph_nodes: BTreeMap<ClusterNodeName, BTreeSet<NodeRef>>,
}

impl RecordCarriers {
    /// Where the records of `ingestors` can wait in the domain that runs `running`.
    pub(super) fn of(running: &ScheduledDomain, ingestors: &BTreeSet<NodeRef>) -> Self {
        let mut graph_nodes = BTreeMap::<ClusterNodeName, BTreeSet<NodeRef>>::new();
        if ingestors.is_empty() {
            return Self { graph_nodes };
        }
        let flow = RecordFlow::of(&running.schedule);
        let unanswered = flow.unanswered_rows_of(ingestors);
        for holder in &unanswered.holders {
            let placed = running
                .node(holder)
                .verified("a holder of rows is a node of the schedule they travel through");
            let mut delivering = BTreeSet::from([holder.clone()]);
            for relay in &flow.access(holder).record_inputs {
                if unanswered.relays.contains(relay) {
                    delivering.insert(NodeRef::new(ModelKind::Relay, *relay));
                }
            }
            for cluster_node in placed.execution_nodes() {
                graph_nodes
                    .entry(cluster_node)
                    .or_default()
                    .extend(delivering.iter().cloned());
            }
        }
        Self { graph_nodes }
    }

    /// Each cluster node to ask, with the graph nodes it is asked to deliver the rows of.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&ClusterNodeName, &BTreeSet<NodeRef>)> {
        self.graph_nodes.iter()
    }
}

#[cfg(test)]
#[path = "record_carriers_tests.rs"]
mod tests;
