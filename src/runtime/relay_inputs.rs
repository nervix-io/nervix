//! Which relays each unit of this node's graph reads, and the end of the registrations a changed
//! unit leaves behind.
//!
//! Layer: data plane.
//! - **Owns.** The one answer to what a scheduled unit reads on this node under a revision, and the
//!   withdrawal of what it read under the revision before.
//! - **Depends on.** Execution revisions with their processor, emitter and entry-point plans, and the
//!   registrations of the relays' fan-outs.
//! - **Must not know.** How a reader takes a batch, the order in which a swap replaces its parts, or
//!   how a relay keeps what a reader has not taken.
//!
//! A registration belongs to the graph node that reads, not to one of its tasks. It lives for as long
//! as somebody holds an end of it. A change that replaces a task holds the reader's registrations
//! meanwhile, so the task that comes after it attaches to what it finds and reads on where the one
//! before it stopped, and replacing a reader withdraws nothing. Only a relay, or a unit of one, that
//! the reader no longer reads here loses its registration, and what is left in it is refused.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a swap, a restore or a drop moves the registrations of each unit it replaces \
                  once"
    )
)]

use std::collections::BTreeSet;

use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, EmitterName, ModelKind, NodeRef, NodeUnitRef,
    ReingestorName, RelayName, Unit,
};

use super::{ExecutionRevision, RelayBoundaryFanout, Runtime, relay_readers::KeptReaders};
use crate::emitter_execution_plan::EmitterInputUnits;

/// One relay a unit reads, or one unit of it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RelayInput {
    relay: RelayName,
    /// [`Unit::SINGLE`] reads the whole relay, into however many units the relay is divided.
    unit: Unit,
}

/// What one unit of a graph node reads on this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UnitInputs {
    reader: NodeRef,
    inputs: BTreeSet<RelayInput>,
}

impl UnitInputs {
    /// What `reader` reads where nothing of it runs.
    pub(super) fn none(reader: NodeRef) -> Self {
        Self {
            reader,
            inputs: BTreeSet::new(),
        }
    }

    /// What `owner` reads here under `revision`: nothing where another node runs the unit, where it
    /// holds only keys the previous partition count placed in it, or where its node reads no relay.
    pub(super) fn of(
        revision: &ExecutionRevision,
        owner: &NodeUnitRef,
        local: Option<&ClusterNodeName>,
    ) -> Self {
        let mut read = Self::none(owner.node.clone());
        let Some(node) = revision.nodes.get(&owner.node) else {
            return read;
        };
        let runs_here = match owner.node.kind {
            // A reingestor reads each of its relays whole, wherever a unit of it is placed.
            ModelKind::Reingestor => Runtime::scheduled_node_executes_locally(node, local),
            _ => Runtime::scheduled_unit_executes_locally(node, owner.unit, local),
        };
        if !runs_here || node.is_holding_unit(owner.unit) {
            return read;
        }
        match owner.node.kind {
            // A materialized relay's state task reads the relay it belongs to.
            ModelKind::Relay => {
                if node.materialized_relay {
                    read.add(&RelayName::from(&owner.node.identifier), owner.unit);
                }
            }
            ModelKind::Emitter => read.add_emitter(revision, owner),
            ModelKind::Reingestor => read.add_reingestor(revision, owner),
            _ => read.add_processor(revision, owner),
        }
        read
    }

    fn add(&mut self, relay: &RelayName, unit: Unit) {
        self.inputs.insert(RelayInput {
            relay: relay.clone(),
            unit,
        });
    }

    fn add_emitter(&mut self, revision: &ExecutionRevision, owner: &NodeUnitRef) {
        let name = EmitterName::from(&owner.node.identifier);
        let Some(plan) = revision.emitters.emitter(&name) else {
            return;
        };
        for input in &plan.inputs {
            match plan.input_units(owner.unit, input) {
                EmitterInputUnits::WholeRelay => self.add(&input.relay, Unit::SINGLE),
                EmitterInputUnits::Units(units) => {
                    for unit in units {
                        self.add(&input.relay, unit);
                    }
                }
            }
        }
    }

    fn add_reingestor(&mut self, revision: &ExecutionRevision, owner: &NodeUnitRef) {
        let name = ReingestorName::from(&owner.node.identifier);
        let Some(plan) = revision.entrypoints.reingestor(&name) else {
            return;
        };
        for input in &plan.inputs {
            self.add(&input.relay, Unit::SINGLE);
        }
    }

    fn add_processor(&mut self, revision: &ExecutionRevision, owner: &NodeUnitRef) {
        let Some(plan) = revision
            .processors
            .processor(owner.node.kind, &owner.node.identifier)
        else {
            return;
        };
        for relay in &plan.spec.input_relays {
            self.add(relay, owner.unit);
        }
    }
}

impl Runtime {
    /// Holds the registration of every reader of the domain's relays on this node, for a change that
    /// replaces some of them. A task that ends before its successor starts then leaves what it has
    /// not taken to that successor, or to the task a failed change puts back.
    ///
    /// Whoever lets go of them borrows nothing of the domain's execution: a reader that nobody
    /// started again refuses its batches then.
    pub(super) fn keep_domain_readers(&self, domain: &DomainName) -> KeptReaders {
        let mut kept = KeptReaders::default();
        if let Some(execution) = self.inner.executions.get(domain) {
            for services in execution.routing.relay_services.values() {
                services.fanout.keep_readers(&mut kept);
            }
        }
        kept
    }

    /// Ends every registration of `before` that `after` does not go on with, once the task that read
    /// through it has ended. What the reader has not taken is refused, because nothing reads it here
    /// any more.
    ///
    /// Nothing of the domain's execution may be borrowed here: a refusal runs the code of whoever
    /// waits for the acknowledgement.
    pub(super) fn withdraw_unit_inputs(
        &self,
        domain: &DomainName,
        before: &UnitInputs,
        after: &UnitInputs,
    ) {
        for input in before.inputs.difference(&after.inputs) {
            if let Some(fanout) = self.relay_fanout(domain, &input.relay) {
                fanout.withdraw_unit_reader(&before.reader, input.unit);
            }
        }
    }

    /// As [`Self::withdraw_unit_inputs`], for a unit nothing reads for any more.
    pub(super) fn withdraw_all_unit_inputs(&self, domain: &DomainName, before: &UnitInputs) {
        self.withdraw_unit_inputs(domain, before, &UnitInputs::none(before.reader.clone()));
    }

    /// Ends every registration of a unit that a drop destroyed. Its task gave back what waited for
    /// it as the task ended, and whatever still comes counts as done.
    pub(super) fn withdraw_dropped_unit_inputs(&self, domain: &DomainName, before: &UnitInputs) {
        for input in &before.inputs {
            if let Some(fanout) = self.relay_fanout(domain, &input.relay) {
                fanout.withdraw_dropped_unit_reader(&before.reader, input.unit);
            }
        }
    }

    /// This node's side of `relay`, for as long as the node declares the relay.
    pub(super) fn relay_fanout(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> Option<RelayBoundaryFanout> {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
        self.inner
            .relay_boundary_fanouts
            .get(&key)
            .map(|fanout| fanout.clone())
    }
}
