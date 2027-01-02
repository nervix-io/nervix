//! What a planned move still waits for in the relays its units read, as the drain of its hold on
//! this node reads it.
//!
//! Layer: data plane.
//! - **Owns.** Which batches of those relays a moved unit still has to take in here: the ones in
//!   transit, the ones queued for the moved units, and the ones a relay admits while a drain reads.
//! - **Depends on.** The installed execution revision, the relays' transits, and the queues each
//!   unit's tasks registered with its work counters.
//! - **Must not know.** Why the move closes a relay or leaves it open, or when its hold freezes a
//!   unit.
//!
//! A batch is counted by its relay before the unit that sent it lets go of it, then by the queue of
//! the unit that reads it, then by that unit's work, each before the one before it lets go. A reading
//! takes the three in that order, so it finds a batch that moves on meanwhile further down.
//!
//! No gate stops the rows of a relay the move leaves open, on their way from one moved unit to the
//! next inside this node. A batch that leaves a unit for such a relay after the relay was read shows
//! in the relay's admission sequence, which the reading compares at its end.
//!
//! Another reader of one of these relays stays where it is, and the move takes nothing from it. So
//! its backlog does not count, however long it takes. That holds for a relay that moves itself too:
//! the reader's queue stays on the reader's node, and what the relay's next owner sends there joins
//! it behind the backlog.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "only observes installed relays and the queues their readers registered"
    ),
    nervix::context(
        observer,
        reason = "a planned move's drain reads retained transits and queues off the record path"
    )
)]

use nervix_primitives::sync::atomic::AtomicBool;

use super::*;

/// The relays the units of one planned move read on this node, or are themselves.
#[derive(Default)]
pub(super) struct MoveRelays {
    relays: BTreeMap<RelayName, MoveRelay>,
}

struct MoveRelay {
    fanout: RelayBoundaryFanout,
    /// The partitions the move's units read, or nothing when they read the whole relay.
    units: Option<BTreeSet<Unit>>,
    /// The transits of those partitions, or of the whole relay.
    transits: Vec<Arc<RelayTransit>>,
    awaited: AwaitedReaders,
}

/// Whose backlog in a relay a planned move waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AwaitedReaders {
    /// That of the moved units, each of which shows its queues with its work.
    Moved,
    /// That of every reader.
    Every,
}

/// The admission sequence of every relay of a move, as a reading found it when it began.
pub(super) struct MoveAdmissions {
    sequences: Vec<u64>,
}

impl MoveRelays {
    fn transits(&self) -> impl Iterator<Item = &Arc<RelayTransit>> {
        self.relays.values().flat_map(|relay| &relay.transits)
    }

    /// The batches these relays still have to hand on here, and those queued for every reader where the
    /// move waits for all of them.
    pub(super) fn held(&self) -> usize {
        self.relays
            .values()
            .map(|relay| match (relay.awaited, &relay.units) {
                (AwaitedReaders::Moved, _) => relay
                    .transits
                    .iter()
                    .map(|transit| transit.held())
                    .sum::<usize>(),
                (AwaitedReaders::Every, Some(units)) => {
                    relay.fanout.unit_outstanding_work_len(units)
                }
                (AwaitedReaders::Every, None) => relay.fanout.outstanding_work_len(),
            })
            .sum()
    }

    pub(super) fn admissions(&self) -> MoveAdmissions {
        MoveAdmissions {
            sequences: self
                .transits()
                .map(|transit| transit.admissions())
                .collect(),
        }
    }

    /// How many of these relays admitted a batch since `earlier` was read from them.
    pub(super) fn admitting_since(&self, earlier: &MoveAdmissions) -> usize {
        self.transits()
            .zip(&earlier.sequences)
            .filter(|(transit, sequence)| transit.admissions() != **sequence)
            .count()
    }

    /// Whether the batches `relay` queued for a moved unit are still to be counted with that unit.
    fn queues_for_moved_units(&self, relay: &RelayName) -> bool {
        self.relays
            .get(relay)
            .is_some_and(|relay| relay.awaited == AwaitedReaders::Moved)
    }

    /// Hands what wakes a drain of these relays to `transits` and `fanouts`.
    pub(super) fn observe_with(
        self,
        transits: &mut Vec<Arc<RelayTransit>>,
        fanouts: &mut Vec<RelayBoundaryFanout>,
    ) {
        for relay in self.relays.into_values() {
            transits.extend(relay.transits);
            fanouts.push(relay.fanout);
        }
    }
}

impl Runtime {
    /// The relays a planned move's hold of the units `targets` names waits for in `domain`: those it
    /// closed, which `held` names, every other one those units read, and those that move themselves.
    pub(super) fn move_relays(
        &self,
        domain: &DomainName,
        held: &[RelayName],
        targets: &EntityGateTargets,
        revision: Option<&ExecutionRevision>,
    ) -> MoveRelays {
        let mut waited_for = self.closed_move_relays(domain, held, targets, revision);
        let mut open = self.entity_pause_relays(domain, targets);
        for entity in targets.entities() {
            if entity.kind == ModelKind::Relay {
                open.push(RelayName::from(&entity.identifier));
            }
        }
        for relay in open {
            if waited_for.relays.contains_key(&relay) {
                continue;
            }
            let state = self.move_relay(domain, &relay, targets, revision, AwaitedReaders::Moved);
            waited_for.relays.extend(state.map(|state| (relay, state)));
        }
        waited_for
    }

    /// The relays a planned move's hold of the units `targets` names closed, which `held` names.
    pub(super) fn closed_move_relays(
        &self,
        domain: &DomainName,
        held: &[RelayName],
        targets: &EntityGateTargets,
        revision: Option<&ExecutionRevision>,
    ) -> MoveRelays {
        // The relays the moved units read, and those that move themselves.
        let read = self.entity_pause_relays(domain, targets);
        let read = read.into_iter().collect::<BTreeSet<_>>();
        let mut closed = MoveRelays::default();
        for relay in held {
            // A relay that this node's revision connects with no unit of the move has to be empty for
            // every reader: nobody here would show what is left in it.
            let awaited = if read.contains(relay) {
                AwaitedReaders::Moved
            } else {
                AwaitedReaders::Every
            };
            let state = self.move_relay(domain, relay, targets, revision, awaited);
            let state = state.map(|state| (relay.clone(), state));
            closed.relays.extend(state);
        }
        closed
    }

    /// `relay` as this node runs it, or nothing when it does not.
    fn move_relay(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        targets: &EntityGateTargets,
        revision: Option<&ExecutionRevision>,
        awaited: AwaitedReaders,
    ) -> Option<MoveRelay> {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
        let fanout = self.inner.relay_boundary_fanouts.get(&key)?.value().clone();
        let units = Self::relay_partition_targets(revision, relay, targets);
        Some(MoveRelay {
            transits: fanout.transits(units.as_ref()),
            fanout,
            units,
            awaited,
        })
    }

    /// The batches `relays` queued for the graph nodes of `units`, which have not taken them.
    pub(super) fn queued_for_moved_units(
        &self,
        domain: &DomainName,
        units: &[NodeUnitRef],
        relays: &MoveRelays,
    ) -> usize {
        units
            .iter()
            .filter_map(|unit| {
                let node = unit.node.clone().in_domain(domain);
                let key = DomainNodeUnitRef::new(node, unit.unit);
                self.inner.node_quiesce_counters.get(&key)
            })
            .map(|counters| counters.queued_from(relays))
            .sum()
    }
}

/// The relay queues a graph node's tasks read on this node, published for the drain of a planned
/// move. One task reads a unit's relays, and a second one for as long as a change replaces the first.
#[derive(Debug)]
pub(super) struct QuiesceInputs {
    readers: ArcSwap<Vec<Arc<ReaderQueues>>>,
}

impl Default for QuiesceInputs {
    fn default() -> Self {
        Self {
            readers: ArcSwap::from_pointee(Vec::new()),
        }
    }
}

/// The relay queues one task of a graph node reads.
#[derive(Debug)]
struct ReaderQueues {
    queues: Vec<ReaderQueue>,
    /// This task has stopped assigning the unit's waiting batches to branches. A local
    /// replacement reads them through the same registrations.
    retains_waiting_input: AtomicBool,
}

#[derive(Debug)]
struct ReaderQueue {
    relay: RelayName,
    backlog: ReaderBacklog,
}

/// The queues one task of a graph node reads, registered with the node's work counters for as long
/// as the task holds them.
pub(in crate::runtime) struct NodeQuiesceInputs {
    counters: Arc<NodeQuiesceCounters>,
    reader: Arc<ReaderQueues>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a graph node's task registers its queues once as it starts, and removes them as \
                  it ends"
    )
)]
impl NodeQuiesceInputs {
    pub(in crate::runtime) fn register(
        counters: Arc<NodeQuiesceCounters>,
        queues: impl IntoIterator<Item = (RelayName, ReaderBacklog)>,
    ) -> Self {
        let queues = queues
            .into_iter()
            .map(|(relay, backlog)| ReaderQueue { relay, backlog })
            .collect();
        let reader = Arc::new(ReaderQueues {
            queues,
            retains_waiting_input: AtomicBool::new(false),
        });
        counters.inputs.readers.rcu(|readers| {
            let mut next = Vec::clone(readers);
            next.push(reader.clone());
            next
        });
        Self { counters, reader }
    }

    pub(in crate::runtime) fn retain_waiting_input(&self, retain: bool) {
        // The task changes this only between visits to its waiting queue. Announce the change to
        // the drain even if no count of the unit's actual work changed.
        let _changed = NodeQuiesceWorkGuard::begin(self.counters.clone());
        self.reader
            .retains_waiting_input
            .store(retain, Ordering::Release);
    }

    pub(in crate::runtime) fn retains_waiting_input(&self) -> bool {
        self.reader.retains_waiting_input.load(Ordering::Acquire)
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a graph node's task registers its queues once as it starts, and removes them as \
                  it ends"
    )
)]
impl Drop for NodeQuiesceInputs {
    fn drop(&mut self) {
        self.counters.inputs.readers.rcu(|readers| {
            let mut next = Vec::clone(readers);
            next.retain(|reader| !Arc::ptr_eq(reader, &self.reader));
            next
        });
    }
}

impl NodeQuiesceCounters {
    /// Whether a relay handed this graph node a batch that the node has not taken. The node counts a
    /// batch among its work before it takes it, so a reading of this and then of that work misses
    /// none.
    pub(in crate::runtime) fn has_unread_batches(&self) -> bool {
        for reader in self.inputs.readers.load().iter() {
            for queue in &reader.queues {
                if queue.backlog.len() > 0 {
                    return true;
                }
            }
        }
        false
    }

    /// The batches `relays` queued for this graph node and it has not taken. The node counts a batch
    /// among its work before it takes it, so a reading of this count and then of that work misses
    /// none.
    fn queued_from(&self, relays: &MoveRelays) -> usize {
        let mut queued = Vec::new();
        for reader in self.inputs.readers.load().iter() {
            for queue in &reader.queues {
                if relays.queues_for_moved_units(&queue.relay) {
                    queued.push(queue.backlog.len());
                }
            }
        }
        queued.iter().sum()
    }

    /// The batches every relay this unit reads has queued for it and it has not taken. A reading of
    /// this count and then of the unit's work misses none, as with a planned move's.
    pub(in crate::runtime) fn queued(&self) -> usize {
        self.queued_for_drain(false)
    }

    /// The batches a swap still needs the unit to take. A compatible replacement can read the
    /// waiting queue once its predecessor confirmed that it leaves that queue alone.
    pub(in crate::runtime) fn queued_for_handoff(&self) -> usize {
        self.queued_for_drain(true)
    }

    fn queued_for_drain(&self, allow_retention: bool) -> usize {
        let mut queued = 0;
        for reader in self.inputs.readers.load().iter() {
            let retained = allow_retention && reader.retains_waiting_input.load(Ordering::Acquire);
            for queue in &reader.queues {
                queued += if retained {
                    queue.backlog.len_for_branch_tasks()
                } else {
                    queue.backlog.len()
                };
            }
        }
        queued
    }
}
