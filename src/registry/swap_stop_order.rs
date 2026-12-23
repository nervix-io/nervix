//! The order in which an entity swap holds relays and stops the parts it replaces.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which ingestors a swap stops before it holds any relay, and the order in which it then
//!   holds each relay and stops each reingestor, processor and emitter it replaces or moves, decided
//!   from the schedule whose parts it stops. How rows travel through one schedule, which every order
//!   that follows them reads.
//! - **Depends on.** The vocabulary's schedules, its one answer to which relays a Model reads and
//!   writes, and the relays the swap holds.
//! - **Must not know.** How a part stops, how a relay is held, or which cluster node runs what.
//!
//! A swap holds the input relays of every part it replaces until it ends, and a part that stops
//! delivers what it holds before it ends. A stopping part whose rows reach a relay the swap
//! already holds would wait for the swap while the swap waits for it, so the swap follows the rows:
//! it stops the ingestors whose rows reach a relay it holds before it holds any, and then goes
//! through the graph upstream first, holding each relay right before the first part that reads it
//! and stopping each part it replaces that reads relays once all of those are held. By the time a
//! relay is held, every part that writes into it has had its turn, whether it writes along a route,
//! an error arm or a correlation timeout. An emitter writes into relays along its error arms only. A
//! domain's graph has no loops, so that order always exists.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::{
    DomainSchedule, IngestorName, ModelKind, NodeRef, RelayAccess, RelayName, RowAcknowledgement,
};

/// The order in which one entity swap holds relays and stops the parts it replaces, so that no
/// stopping part delivers into a relay the same swap already holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SwapStopOrder {
    /// The ingestors whose rows reach a relay the swap holds. The swap stops their units before
    /// it holds any relay; every other ingestor unit it stops keeps its place under the swap's
    /// hold, so its intake ends no sooner than it has to.
    ingestors_before_holds: BTreeSet<IngestorName>,
    /// Every relay the swap holds, and every reingestor, processor and emitter it replaces or
    /// moves, in the order rows flow through them.
    steps: Vec<SwapStopStep>,
}

/// One step of the order in which a swap closes the graph around the parts it replaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SwapStopStep {
    /// The swap holds this relay. Every part that writes into it has had its place before.
    Hold(RelayName),
    /// The swap stops this reingestor, processor or emitter. Every relay it takes its work from is
    /// held before, and none it writes into.
    Stop(NodeRef),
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
        let mut unplaced = held.iter().collect::<BTreeSet<_>>();
        let mut steps = Vec::new();
        for node in flow.upstream_first() {
            // A part the swap leaves in place gives its input relays their place as well. What such
            // a relay still has to hand on reaches the part while the relays further down are open.
            for relay in flow.access(&node).intake() {
                if unplaced.remove(relay) {
                    steps.push(SwapStopStep::Hold(relay.clone()));
                }
            }
            if Self::orders(node.kind) && gated.contains(&node) {
                steps.push(SwapStopStep::Stop(node));
            }
        }
        // No part of the schedule reads these, so only their writers decide their place.
        for relay in unplaced {
            steps.push(SwapStopStep::Hold(relay.clone()));
        }
        Self {
            ingestors_before_holds,
            steps,
        }
    }

    /// Whether the swap stops the units of `ingestor` before it holds any relay, because rows the
    /// ingestor delivers reach a relay the swap holds.
    pub(crate) fn stops_before_holds(&self, ingestor: &IngestorName) -> bool {
        self.ingestors_before_holds.contains(ingestor)
    }

    /// Every relay the swap holds, and every reingestor, processor and emitter it replaces or
    /// moves, upstream first.
    pub(crate) fn steps(&self) -> &[SwapStopStep] {
        &self.steps
    }

    /// Whether a swap stops a part of `kind` at its place in this order: one that takes rows from
    /// relays. A source stops before the swap holds any relay, or under all of its holds.
    pub(crate) fn orders(kind: ModelKind) -> bool {
        matches!(kind, ModelKind::Reingestor | ModelKind::Emitter) || kind.is_processor()
    }
}

/// How rows travel through one schedule: the relays each node reads rows from, and every way it
/// writes rows into one, each with the relays whose rows it carries there. A read of a relay's
/// materialized state carries no rows, so it is not a record input: the node that reads state never
/// holds back the relay it reads.
pub(super) struct RecordFlow<'schedule> {
    nodes: BTreeMap<NodeRef, RelayAccess<'schedule>>,
}

/// Where rows can be in a schedule while their source still waits for their acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UnansweredRows<'schedule> {
    /// The relays the rows travel through.
    pub(super) relays: BTreeSet<&'schedule RelayName>,
    /// The nodes that read one of those relays and can hold a row of it unanswered.
    pub(super) holders: BTreeSet<NodeRef>,
}

/// What lies behind one node of a schedule: everything the rows it writes can reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Downstream<'schedule> {
    /// The relays the rows, or rows made from them, travel through.
    pub(super) relays: BTreeSet<&'schedule RelayName>,
    /// The nodes that take their work from one of those relays.
    pub(super) readers: BTreeSet<NodeRef>,
}

impl<'schedule> RecordFlow<'schedule> {
    pub(super) fn of(schedule: &'schedule DomainSchedule) -> Self {
        let mut nodes = BTreeMap::new();
        for node in schedule.nodes.values() {
            nodes.insert(node.identity(), node.config.relay_access());
        }
        Self { nodes }
    }

    /// What `node`, one of this schedule's, reads and writes.
    pub(super) fn access(&self, node: &NodeRef) -> &RelayAccess<'schedule> {
        self.nodes
            .get(node)
            .verified("every node an order of this flow names is a node of its schedule")
    }

    /// Whether `node` takes its work from `relay`. A node this schedule lacks takes none.
    pub(super) fn reads(&self, node: &NodeRef, relay: &RelayName) -> bool {
        match self.nodes.get(node) {
            Some(access) => access.intake().any(|read| read == relay),
            None => false,
        }
    }

    /// Every node that writes rows into one of `relays`, whichever way it writes them.
    pub(super) fn writers_into(&self, relays: &BTreeSet<&RelayName>) -> BTreeSet<&NodeRef> {
        let mut writers = BTreeSet::new();
        for (node, access) in &self.nodes {
            if access
                .writes
                .iter()
                .any(|write| relays.contains(write.relay))
            {
                writers.insert(node);
            }
        }
        writers
    }

    /// Every relay rows travel on from into one of `held`, through any number of nodes, and `held`
    /// itself. A node that waits to deliver takes nothing more in, so every relay it takes its work
    /// from counts, whichever rows it waits to deliver.
    pub(super) fn relays_leading_into<'a>(
        &'a self,
        held: &'a [RelayName],
    ) -> BTreeSet<&'a RelayName> {
        let mut leading = held.iter().collect::<BTreeSet<_>>();
        for node in self.upstream_first().iter().rev() {
            let access = self.access(node);
            let delivers = access
                .writes
                .iter()
                .any(|write| leading.contains(write.relay));
            if delivers {
                leading.extend(access.intake());
            }
        }
        leading
    }

    /// Every relay whose rows a node carries on into one of `held`, through any number of nodes after
    /// it, where `stays` says that the hold leaves the node in place for the rows of that relay. What
    /// such a relay still has to hand on waits behind the node once the hold closed the relay further
    /// down.
    pub(super) fn relays_carried_into<'a>(
        &'a self,
        held: &'a [RelayName],
        stays: impl Fn(&NodeRef, &RelayName) -> bool,
    ) -> BTreeSet<&'a RelayName> {
        let leading = self.relays_leading_into(held);
        let mut carried = BTreeSet::new();
        for node in self.writers_into(&leading) {
            for relay in &self.access(node).record_inputs {
                if stays(node, relay) {
                    carried.insert(*relay);
                }
            }
        }
        carried
    }

    /// Every relay a row can travel on from into one of `held` through a node that `stays`, and so
    /// can wait in that node for the relay the hold closed.
    pub(super) fn relays_leading_through<'a>(
        &'a self,
        held: &'a [RelayName],
        stays: impl Fn(&NodeRef) -> bool,
    ) -> BTreeSet<&'a RelayName> {
        let leading = self.relays_leading_into(held);
        let mut through = BTreeSet::new();
        for node in self.upstream_first().iter().rev() {
            let access = self.access(node);
            let passes_on = |relays: &BTreeSet<&RelayName>| {
                access
                    .writes
                    .iter()
                    .any(|write| relays.contains(write.relay))
            };
            if passes_on(&through) || (passes_on(&leading) && stays(node)) {
                through.extend(access.intake());
            }
        }
        through
    }

    /// Where the rows `sources` write can be while `sources` still wait for their acknowledgement:
    /// the relays they travel through, and the nodes that hold a row until they answer for it or
    /// hand on a row of their own that carries its acknowledgement.
    ///
    /// Nothing behind a `DETACHED` reader counts, since the relay answers for a row as it hands the
    /// row over, nor behind a terminal node, whose own rows answer for nothing it read. A record an
    /// error arm sends is a new row too.
    pub(super) fn unanswered_rows_of(
        &self,
        sources: &BTreeSet<NodeRef>,
    ) -> UnansweredRows<'schedule> {
        let mut relays = BTreeSet::new();
        let mut holders = BTreeSet::new();
        for node in self.upstream_first() {
            let access = self.access(&node);
            if sources.contains(&node) {
                for write in &access.writes {
                    if write.way.carries_acknowledgement_on() {
                        relays.insert(write.relay);
                    }
                }
                continue;
            }
            let hands_on = match access.acknowledgement {
                RowAcknowledgement::NoRows | RowAcknowledgement::AnsweredByRelay => continue,
                RowAcknowledgement::EndsHere => false,
                RowAcknowledgement::PassedOn => true,
            };
            if !access
                .record_inputs
                .iter()
                .any(|relay| relays.contains(relay))
            {
                continue;
            }
            holders.insert(node.clone());
            if !hands_on {
                continue;
            }
            for write in &access.writes {
                let carries = write.carries.iter().any(|relay| relays.contains(relay));
                if carries && write.way.carries_acknowledgement_on() {
                    relays.insert(write.relay);
                }
            }
        }
        UnansweredRows { relays, holders }
    }

    /// What the rows `source` writes can reach, through any number of nodes. Whatever takes its work
    /// from a relay they reach may write because of them, whichever of its inputs they came from.
    pub(super) fn downstream_of(&self, source: &NodeRef) -> Downstream<'schedule> {
        let mut relays = BTreeSet::new();
        let mut readers = BTreeSet::new();
        for node in self.upstream_first() {
            let access = self.access(&node);
            if access.intake().any(|relay| relays.contains(relay)) {
                readers.insert(node);
            } else if node != *source {
                continue;
            }
            for write in &access.writes {
                relays.insert(write.relay);
            }
        }
        Downstream { relays, readers }
    }

    /// Every node whose rows reach one of `held`: a node that delivers into one of them, and every
    /// node that delivers rows to such a node, through any number of relays and nodes.
    fn nodes_reaching(&self, held: &[RelayName]) -> BTreeSet<NodeRef> {
        /// A node that delivers into one relay, with the inputs whose rows it carries there.
        struct Writer<'a> {
            node: &'a NodeRef,
            carries: &'a [&'a RelayName],
        }

        let mut writers = BTreeMap::<&RelayName, Vec<Writer<'_>>>::new();
        for (node, access) in &self.nodes {
            for write in &access.writes {
                writers.entry(write.relay).or_default().push(Writer {
                    node,
                    carries: &write.carries,
                });
            }
        }
        let mut reached_relays = held.iter().collect::<BTreeSet<_>>();
        let mut pending = held.iter().collect::<Vec<_>>();
        let mut reaching = BTreeSet::new();
        while let Some(relay) = pending.pop() {
            let Some(relay_writers) = writers.get(relay) else {
                continue;
            };
            for writer in relay_writers {
                reaching.insert(writer.node.clone());
                for input in writer.carries {
                    if reached_relays.insert(*input) {
                        pending.push(*input);
                    }
                }
            }
        }
        reaching
    }

    /// Every node of the schedule, each after every node whose rows reach it or, for a generator,
    /// the relay it samples, and in node order where rows decide nothing.
    pub(super) fn upstream_first(&self) -> Vec<NodeRef> {
        let mut readers = BTreeMap::<&RelayName, Vec<&NodeRef>>::new();
        for (node, access) in &self.nodes {
            for relay in access.intake() {
                readers.entry(relay).or_default().push(node);
            }
        }
        let mut downstream = BTreeMap::<&NodeRef, Vec<&NodeRef>>::new();
        let mut waiting_on = self
            .nodes
            .keys()
            .map(|node| (node, 0_usize))
            .collect::<BTreeMap<_, _>>();
        // The order follows every relay a node writes into, in whichever way and whichever of its
        // inputs the rows came from: a domain's graph has no loop between nodes, so the order
        // always exists.
        for (node, access) in &self.nodes {
            for write in &access.writes {
                let Some(relay_readers) = readers.get(write.relay) else {
                    continue;
                };
                for reader in relay_readers {
                    downstream.entry(node).or_default().push(*reader);
                    let count = waiting_on
                        .get_mut(*reader)
                        .verified("every node that reads rows is a node of the same schedule");
                    *count = count
                        .checked_add(1)
                        .assured("a node waits on fewer edges than a usize counts");
                }
            }
        }
        let mut ready = BTreeSet::new();
        for (node, count) in &waiting_on {
            if *count == 0 {
                ready.insert(*node);
            }
        }
        let mut order = Vec::with_capacity(waiting_on.len());
        while order.len() < waiting_on.len() {
            let node = ready.pop_first().verified(
                "the registry refuses every loop in a domain's graph before a schedule holds it, \
                 so a node whose upstream nodes all have their place is always left",
            );
            order.push(node.clone());
            let Some(next) = downstream.get(node) else {
                continue;
            };
            for reader in next {
                let count = waiting_on
                    .get_mut(*reader)
                    .verified("every node that reads rows is a node of the same schedule");
                *count = count
                    .checked_sub(1)
                    .verified("each edge into a reader was counted once above");
                if *count == 0 {
                    ready.insert(*reader);
                }
            }
        }
        order
    }
}

#[cfg(test)]
#[path = "swap_stop_order_tests.rs"]
mod tests;
