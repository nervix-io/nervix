//! The edges data travels between a node of a domain's graph and the relays it reads and writes.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which edges join a node to the relays it reads and writes, and the kind of each.
//! - **Depends on.** The vocabulary's one answer to which relays a Model reads and writes, and the
//!   registry graph's nodes and edge kinds.
//! - **Must not know.** Which clause of a statement names a relay, how that clause is validated, or
//!   who reads the graph.
//!
//! No other code adds an edge that carries rows or state, so the search for a loop, the order in
//! which a change stops the parts it replaces and the relays an alteration holds all count the same
//! writers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use ahash::HashMap;
use error_stack::Report;
use nervix_models::{
    DomainName, Model, ModelIndex, ModelKind, ModelName, NodeRef, RelayAccess, RelayName,
    RelayStateRead, RelayStateReadWay, RelayWrite, RelayWriteWay,
};
use petgraph::{graph::DiGraph, prelude::NodeIndex};

use crate::registry::{
    error::RegistryError,
    graph::{ActiveNode, EdgeKind, expect_kind},
};

/// The node whose edges are added, and the Models and graph indices its references resolve in.
pub(in crate::registry) struct RelayEdgeSite<'a> {
    pub(in crate::registry) domain: &'a DomainName,
    pub(in crate::registry) identifier: &'a ModelName,
    pub(in crate::registry) models: &'a ModelIndex,
    pub(in crate::registry) indices: &'a HashMap<NodeRef, NodeIndex>,
    pub(in crate::registry) node: NodeIndex,
}

impl RelayEdgeSite<'_> {
    fn relay(&self, relay: &RelayName) -> Result<NodeIndex, Report<RegistryError>> {
        expect_kind(
            self.domain,
            self.identifier,
            self.models,
            self.indices,
            relay,
            ModelKind::Relay,
        )
    }

    /// Adds an edge for every relay `model`'s node reads and for every way it writes one.
    pub(in crate::registry) fn add_edges(
        &self,
        graph: &mut DiGraph<ActiveNode, EdgeKind>,
        model: &Model,
    ) -> Result<(), Report<RegistryError>> {
        let RelayAccess {
            record_inputs,
            acknowledgement: _,
            state_reads,
            writes,
        } = model.relay_access();
        for relay in record_inputs {
            let relay = self.relay(relay)?;
            graph.add_edge(relay, self.node, EdgeKind::RequiredBy);
            graph.add_edge(relay, self.node, EdgeKind::SendsTo);
        }
        for RelayStateRead { relay, way } in state_reads {
            let relay = self.relay(relay)?;
            match way {
                RelayStateReadWay::Dependency(_) => {
                    graph.add_edge(relay, self.node, EdgeKind::MaterializedState);
                }
                // A generator's source takes the place of an input in the graph; `data_hop_to`
                // tells the two apart.
                RelayStateReadWay::GeneratorSource => {
                    graph.add_edge(relay, self.node, EdgeKind::RequiredBy);
                    graph.add_edge(relay, self.node, EdgeKind::SendsTo);
                }
            }
        }
        for RelayWrite {
            relay,
            way,
            flush_policy: _,
            carries: _,
        } in writes
        {
            let kind = match way {
                RelayWriteWay::Route { position: _ } => EdgeKind::SendsTo,
                RelayWriteWay::RouteErrorArm { position: _ }
                | RelayWriteWay::NodeErrorArm
                | RelayWriteWay::EmitterErrorArm => EdgeKind::MessageError,
                RelayWriteWay::CorrelationTimeout => EdgeKind::CorrelationTimeout,
            };
            let relay = self.relay(relay)?;
            graph.add_edge(relay, self.node, EdgeKind::RequiredBy);
            graph.add_edge(self.node, relay, kind);
        }
        Ok(())
    }
}
