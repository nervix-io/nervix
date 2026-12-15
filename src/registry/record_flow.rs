//! How rows travel through one domain schedule.
//!
//! Layer: decisions.
//!
//! - **Owns.** The relays each scheduled node delivers rows into, with the inputs whose rows it
//!   carries there, the relays each node reads rows from, the nodes whose rows reach a set of
//!   relays, and the order of the nodes along the rows.
//! - **Depends on.** The vocabulary's schedules and the record inputs and outputs of their Models.
//! - **Must not know.** How a part stops, how a relay is held, or which cluster node runs what.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::{CorrelationTimeoutAction, DomainSchedule, Model, NodeRef, RelayName};

use crate::registry::entity_gate::entity_input_relays;

/// How rows travel through one schedule: the relays each node delivers rows into, each with the
/// relays whose rows it carries there, and the relays each node reads rows from. A read of a
/// relay's materialized state carries no rows, so it is not a record input: the node that reads
/// state never holds back the relay it reads.
pub(in crate::registry) struct RecordFlow {
    deliveries: BTreeMap<NodeRef, Vec<Delivery>>,
    inputs: BTreeMap<NodeRef, Vec<RelayName>>,
}

/// One relay a node delivers rows into.
struct Delivery {
    relay: RelayName,
    /// The node's record inputs whose rows it carries into `relay`: every one of them along a
    /// route or an error route, and only one side's along a correlator's timeout action.
    from: Vec<RelayName>,
}

impl RecordFlow {
    pub(in crate::registry) fn of(schedule: &DomainSchedule) -> Self {
        let mut deliveries = BTreeMap::new();
        let mut inputs = BTreeMap::new();
        for node in schedule.nodes.values() {
            let model = node.config.as_ref();
            let record_inputs = record_inputs(model);
            deliveries.insert(node.identity(), deliveries_of(model, &record_inputs));
            inputs.insert(node.identity(), record_inputs);
        }
        Self { deliveries, inputs }
    }

    /// The nodes that deliver rows into each relay.
    pub(in crate::registry) fn writers(&self) -> BTreeMap<RelayName, BTreeSet<NodeRef>> {
        let mut writers = BTreeMap::<RelayName, BTreeSet<NodeRef>>::new();
        for (node, deliveries) in &self.deliveries {
            for delivery in deliveries {
                writers
                    .entry(delivery.relay.clone())
                    .or_default()
                    .insert(node.clone());
            }
        }
        writers
    }

    /// Every node whose rows reach one of `held`: a node that delivers into one of them, and every
    /// node that delivers rows to such a node, through any number of relays and nodes.
    pub(in crate::registry) fn nodes_reaching(&self, held: &[RelayName]) -> BTreeSet<NodeRef> {
        /// A node that delivers into one relay, with the inputs whose rows it carries there.
        struct Writer<'a> {
            node: &'a NodeRef,
            from: &'a [RelayName],
        }

        let mut writers = BTreeMap::<&RelayName, Vec<Writer<'_>>>::new();
        for (node, deliveries) in &self.deliveries {
            for delivery in deliveries {
                writers.entry(&delivery.relay).or_default().push(Writer {
                    node,
                    from: &delivery.from,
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
                for input in writer.from {
                    if reached_relays.insert(input) {
                        pending.push(input);
                    }
                }
            }
        }
        reaching
    }

    /// Every node of the schedule, each after every node whose rows reach it, and in node order
    /// where rows decide nothing.
    pub(in crate::registry) fn upstream_first(&self) -> Vec<NodeRef> {
        let mut readers = BTreeMap::<&RelayName, Vec<&NodeRef>>::new();
        for (node, relays) in &self.inputs {
            for relay in relays {
                readers.entry(relay).or_default().push(node);
            }
        }
        let mut downstream = BTreeMap::<&NodeRef, Vec<&NodeRef>>::new();
        let mut waiting_on = self
            .deliveries
            .keys()
            .map(|node| (node, 0_usize))
            .collect::<BTreeMap<_, _>>();
        // The order follows every relay a node delivers into, whichever of its inputs the rows
        // came from: a domain's graph has no loop between nodes, so the order always exists.
        for (node, deliveries) in &self.deliveries {
            for delivery in deliveries {
                let Some(relay_readers) = readers.get(&delivery.relay) else {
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

/// The relays `model` delivers rows into, each with the inputs whose rows reach it. Its routes,
/// the error arms of its routes and an emitter's own error arms carry rows from every input in
/// `record_inputs`; a correlator's timeout action sends only its own side's unmatched rows.
fn deliveries_of(model: &Model, record_inputs: &[RelayName]) -> Vec<Delivery> {
    let mut sources = BTreeMap::<RelayName, BTreeSet<RelayName>>::new();
    let mut deliver = |relay: &RelayName, from: &[RelayName]| {
        sources
            .entry(relay.clone())
            .or_default()
            .extend(from.iter().cloned());
    };
    if let Some(outputs) = model.output_routes() {
        for output in outputs.outputs() {
            deliver(&output.relay, record_inputs);
            for relay in output.error_arms.send_relays() {
                deliver(relay, record_inputs);
            }
        }
    }
    match model {
        Model::Emitter(emitter) => {
            for relay in emitter.error_arms.send_relays() {
                deliver(relay, record_inputs);
            }
        }
        Model::Correlator(correlator) => {
            if let CorrelationTimeoutAction::SendTo { relay } = &correlator.timeout_policy.left {
                deliver(relay, correlator.left.relays());
            }
            if let CorrelationTimeoutAction::SendTo { relay } = &correlator.timeout_policy.right {
                deliver(relay, correlator.right.relays());
            }
        }
        _ => {}
    }
    let mut deliveries = Vec::with_capacity(sources.len());
    for (relay, from) in sources {
        deliveries.push(Delivery {
            relay,
            from: from.into_iter().collect(),
        });
    }
    deliveries
}

/// The relays whose rows `model` reads. A generator reads only its source relay's materialized
/// state, so it reads no rows.
fn record_inputs(model: &Model) -> Vec<RelayName> {
    if let Model::Generator(_) = model {
        return Vec::new();
    }
    entity_input_relays(model)
}
