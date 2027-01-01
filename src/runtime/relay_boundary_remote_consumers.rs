//! The graph nodes that read a relay on other cluster nodes, and how a schedule replaces them.
//!
//! Layer: data plane.
//!
//! - **Owns.** Where one schedule runs the readers a relay has outside this cluster node, and moving
//!   what waits for them when the next schedule is installed.
//! - **Depends on.** The relay's units, the parts of its branches and their runs to other nodes.
//! - **Must not know.** How a batch travels between nodes, placement policy, or why a reader moved.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the readers of a relay on other nodes are replaced when a schedule is installed"
    )
)]

use super::{
    super::relay_unit::{ReadersElsewhere, RemoteRoute, UnplacedReaders},
    *,
};

/// The units of a relay that one of its readers takes on one cluster node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) enum ReadUnits {
    /// The relay whole, however it is divided.
    Every,
    Only(BTreeSet<Unit>),
}

impl ReadUnits {
    pub(in crate::runtime) fn one(unit: Unit) -> Self {
        Self::Only([unit].into())
    }

    fn contains(&self, unit: Unit) -> bool {
        match self {
            Self::Every => true,
            Self::Only(units) => units.contains(&unit),
        }
    }

    fn add(&mut self, more: Self) {
        match (&mut *self, more) {
            (Self::Every, _) => {}
            (Self::Only(_), Self::Every) => *self = Self::Every,
            (Self::Only(units), Self::Only(more)) => units.extend(more),
        }
    }
}

/// One graph node that reads a relay on another cluster node.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RemoteRuntimeConsumer {
    mode: AckMode,
    units: ReadUnits,
}

/// The graph nodes that read one relay outside this cluster node, as one schedule places them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::runtime) struct RemoteRuntimeConsumers {
    placed: BTreeMap<ClusterNodeName, BTreeMap<NodeRef, RemoteRuntimeConsumer>>,
    /// The readers the schedule has no cluster node for at the moment.
    unplaced: BTreeMap<NodeRef, ReadUnits>,
}

impl RemoteRuntimeConsumers {
    /// Adds the graph node `reader`, which takes `units` of the relay on `node`, or takes them
    /// nowhere while the schedule has no node for it.
    pub(in crate::runtime) fn add(
        &mut self,
        node: Option<&ClusterNodeName>,
        reader: &NodeRef,
        mode: AckMode,
        units: ReadUnits,
    ) {
        let Some(node) = node else {
            match self.unplaced.get_mut(reader) {
                Some(unplaced) => unplaced.add(units),
                None => {
                    self.unplaced.insert(reader.clone(), units);
                }
            }
            return;
        };
        let readers = match self.placed.get_mut(node) {
            Some(readers) => readers,
            None => self.placed.entry(node.clone()).or_default(),
        };
        match readers.get_mut(reader) {
            Some(consumer) => consumer.units.add(units),
            None => {
                readers.insert(reader.clone(), RemoteRuntimeConsumer { mode, units });
            }
        }
    }

    /// Where the readers of `unit` run.
    pub(in crate::runtime) fn of_unit(&self, unit: Unit) -> ReadersElsewhere {
        let mut by_node = BTreeMap::new();
        for (node, consumers) in &self.placed {
            let mut readers = BTreeMap::new();
            for (reader, consumer) in consumers {
                if consumer.units.contains(unit) {
                    readers.insert(reader.clone(), consumer.mode);
                }
            }
            if !readers.is_empty() {
                by_node.insert(node.clone(), readers);
            }
        }
        let mut unplaced = BTreeSet::new();
        for (reader, units) in &self.unplaced {
            if units.contains(unit) {
                unplaced.insert(reader.clone());
            }
        }
        ReadersElsewhere {
            by_node,
            unplaced: UnplacedReaders::Only(unplaced),
        }
    }
}

/// One relay unit some of whose readers left the node they ran on.
struct MovedReaders {
    unit: Arc<RelayUnit>,
    left: Vec<Arc<RemoteRoute>>,
}

impl RelayBoundaryServices {
    /// Installs where the relay's readers run on other cluster nodes, and sends what waited for a
    /// reader that left its node on to where that reader runs now.
    ///
    /// The caller holds the relay's gates closed and has registered the readers that run here, so
    /// nothing is stored meanwhile and every batch finds its reader wherever that one is. A batch on
    /// its way to a node a reader left is withdrawn first. That node answers at once whether it had
    /// admitted the batch, so this waits for no reader.
    pub(in crate::runtime) async fn replace_remote_runtime_consumers(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        consumers: &RemoteRuntimeConsumers,
        change: RouteChange,
    ) {
        let had_held = self.fanout.held_unplaced_len() > 0;
        let mut moved = Vec::new();
        for unit in self.fanout.units() {
            // No reader takes a unit that an earlier partition count had.
            let readers = if self.declares_unit(unit.unit()) {
                consumers.of_unit(unit.unit())
            } else {
                ReadersElsewhere {
                    by_node: BTreeMap::new(),
                    unplaced: UnplacedReaders::All,
                }
            };
            let left = unit.replace_remote_readers(readers);
            if left.is_empty() && !had_held {
                continue;
            }
            for route in &left {
                route.withdraw(change);
            }
            moved.push(MovedReaders { unit, left });
        }
        if moved.is_empty() {
            return;
        }
        // Every route was withdrawn above, so all their deliveries settle at the same time.
        for moved in &moved {
            for route in &moved.left {
                nervix_primitives::task::consume_budget().await;
                route.settled().await;
            }
        }
        let subscribers = self.subscribed_nodes(domain, relay);
        for moved in &moved {
            let remote = moved.unit.remote_readers();
            self.fanout.visit_parts(&moved.unit, |part| {
                if !moved.left.is_empty() {
                    part.reassign_forwards(&remote, &subscribers);
                }
                let runs = part.replay_held_unplaced(&remote, &subscribers);
                self.start_forwards(domain, relay, part, runs);
            });
        }
        // A run first waits for what an earlier lifetime of its branch still has for the same node,
        // so none starts before every part has been gone over.
        for moved in &moved {
            if moved.left.is_empty() {
                continue;
            }
            self.fanout.visit_parts(&moved.unit, |part| {
                self.start_forwards(domain, relay, part, part.take_idle_runs());
            });
        }
    }

    /// Sends nothing more to the graph nodes `dropped` on other cluster nodes, which a drop
    /// destroyed. A delivery under way is left alone: the node it reaches counts the share of a
    /// dropped reader as done.
    pub(in crate::runtime) fn withdraw_dropped_remote_runtime_consumers(
        &self,
        dropped: &HashSet<NodeRef>,
    ) {
        let had_held = self.fanout.held_unplaced_len() > 0;
        for unit in self.units.values() {
            unit.withdraw_dropped_remote_readers(dropped);
            if had_held {
                let remote = unit.remote_readers();
                self.fanout.visit_parts(unit, |part| {
                    let _ = part.replay_held_unplaced(&remote, &[]);
                });
            }
        }
    }
}
