//! Measurements of the memory retained by graph state on one node.
//!
//! Layer: data plane.
//! - **Owns.** Combining the resident allocations reported by state holders.
//! - **Depends on.** The sizes measured by state owners and Arrow allocation identities.
//! - **Must not know.** How processors advance, when data is saved, or how a report is sent.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::BTreeMap, fmt};

use arch_into::ArchInto as _;
use meticulous::OptionExt as _;
use nervix_execution::{Executor, HeldLine, HeldMemory};
use nervix_models::{
    DomainName, DomainNodeRef, DomainNodeUnitRef, HeldMemoryHolder, HeldMemoryReport, NodeUnitRef,
    ResidentStateMemory, Unit,
};
use nervix_primitives::sync::{Arc, StdArc, StdWeak, blocking::Mutex};

use crate::runtime_schema::{ArrowBackings, DistinctBackings, RuntimeRecordBatch};

/// The backing of the columns that one holder of state keeps, each distinct allocation once.
#[derive(Debug, Clone, Default)]
pub(super) struct StateColumns {
    /// Behind the input rows it keeps by reference.
    input: ArrowBackings,
    /// Behind the columns that belong to it. One that shows part of its input has the backing of
    /// that input.
    owned: ArrowBackings,
}

impl StateColumns {
    pub(super) fn include_input(&mut self, batch: &RuntimeRecordBatch) {
        self.input.include_batch(batch.batch());
    }

    pub(super) fn include_argument_batch(&mut self, batch: &RuntimeRecordBatch) {
        self.owned.include_batch(batch.batch());
    }

    fn is_empty(&self) -> bool {
        self.input.is_empty() && self.owned.is_empty()
    }

    /// What `columns` add to what the current holder of `distinct` keeps. Input counts first, so
    /// that an owned column that shows part of it adds nothing.
    fn count<'a>(
        columns: impl Iterator<Item = &'a Self> + Clone,
        distinct: &mut DistinctBackings<'a>,
    ) -> ResidentStateMemory {
        let shared_input_bytes = distinct.add(columns.clone().map(|columns| &columns.input));
        let private_bytes = distinct.add(columns.map(|columns| &columns.owned));
        ResidentStateMemory {
            private_bytes,
            shared_input_bytes,
        }
    }
}

/// One observation of private storage and of the columns kept beside it.
#[derive(Debug, Clone, Default)]
pub(super) struct StateMemoryMeasure {
    private_bytes: u64,
    /// The columns this observation visited itself.
    visited: StateColumns,
    /// Columns that were measured before: by a publication as it was made, or by an observation
    /// that became part of this one.
    measured: Vec<Arc<StateColumns>>,
    /// What the measured copy counts against the limit of its statement, by a rule of its own.
    counted_against_limit: Option<u64>,
}

impl StateMemoryMeasure {
    pub(super) fn add_private(&mut self, bytes: u64) {
        self.private_bytes = self
            .private_bytes
            .checked_add(bytes)
            .assured("live private state fits the address space");
    }

    /// States that the copy counts `bytes` against the limit of its statement, which can be more
    /// than it keeps. Without this the limit counts the copy's private storage alone.
    pub(super) fn count_against_limit(&mut self, bytes: u64) {
        self.counted_against_limit = Some(bytes);
    }

    pub(super) fn include_input(&mut self, batch: &RuntimeRecordBatch) {
        self.visited.include_input(batch);
    }

    /// Includes columns that never change and were measured before, without visiting a row again.
    pub(super) fn include_measured(&mut self, columns: Arc<StateColumns>) {
        self.measured.push(columns);
    }

    /// Makes `other` part of this observation. Its columns stay in the sets they were measured in,
    /// and [`StateColumns::count`] counts what several sets share once.
    fn absorb(&mut self, other: Self) {
        self.add_private(other.private_bytes);
        if !other.visited.is_empty() {
            self.measured.push(Arc::new(other.visited));
        }
        self.measured.extend(other.measured);
    }

    pub(super) fn report(&self) -> ResidentStateMemory {
        let columns = StateColumns::count(self.columns(), &mut DistinctBackings::default());
        self.beside(columns)
    }

    fn columns(&self) -> impl Iterator<Item = &StateColumns> + Clone {
        std::iter::once(&self.visited).chain(self.measured.iter().map(|columns| &**columns))
    }

    /// `columns` with the private storage of this observation.
    fn beside(&self, columns: ResidentStateMemory) -> ResidentStateMemory {
        ResidentStateMemory {
            private_bytes: columns
                .private_bytes
                .checked_add(self.private_bytes)
                .assured("live private state fits the address space"),
            ..columns
        }
    }
}

/// The bytes in the allocated slots of an addressable collection.
pub(super) fn slots<T>(capacity: usize) -> u64 {
    capacity
        .checked_mul(std::mem::size_of::<T>())
        .assured("allocated state slots fit the address space")
        .arch_into()
}

/// Acquire the state line when binding a state owner, before it starts accepting input.
pub(super) fn line(executor: &Executor) -> HeldLine {
    executor.held_memory().line(HeldMemoryHolder::State)
}

/// Read handles to immutable state publications, registered and retired with state owners.
/// A reading copies the read handles and releases the registry before it visits any publication.
#[derive(Debug, Clone, Default)]
pub(super) struct StateMemoryObservations(StdArc<Mutex<StateMemorySources>>);

#[derive(Debug, Default)]
struct StateMemorySources {
    next: u64,
    sources: BTreeMap<u64, StdArc<StateMemorySource>>,
}

type MeasureState = dyn Fn(&mut StateMemoryMeasure) + Send + Sync;

/// What one registered reading covers of the memory its unit keeps for state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StateReading {
    /// The state one running copy of the unit keeps, which a declared limit on state applies to.
    Kept,
    /// What a branch holds for its next step beside that state.
    Waiting,
    /// An immutable copy that a save or a reader keeps for as long as it lasts.
    Captured,
}

struct StateMemorySource {
    unit: DomainNodeUnitRef,
    reading: StateReading,
    measure: Box<MeasureState>,
}

/// Registers readings of what one unit of a graph node keeps as state on this node.
#[derive(Debug, Clone)]
pub(super) struct UnitStateObservations {
    observations: StateMemoryObservations,
    unit: DomainNodeUnitRef,
}

impl UnitStateObservations {
    /// Register a cold read of the current publication of one owner, or of one separately kept
    /// immutable copy, for as long as the returned registration lives. The owner changes its
    /// publication without revisiting the registry.
    pub(super) fn observe(
        &self,
        reading: StateReading,
        measure: impl Fn(&mut StateMemoryMeasure) + Send + Sync + 'static,
    ) -> ObserveStateMemory {
        self.observations.register(StateMemorySource {
            unit: self.unit.clone(),
            reading,
            measure: Box::new(measure),
        })
    }
}

/// What the copies of one unit that run on this node take of a limit on their state, each counted
/// on its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct StateCopies {
    pub(super) copies: u64,
    pub(super) bytes: u64,
    /// What the copy that takes the most takes.
    pub(super) fullest_bytes: u64,
}

impl StateCopies {
    fn include(&mut self, copy: &StateMemoryMeasure) {
        let bytes = copy.counted_against_limit.unwrap_or(copy.private_bytes);
        self.copies = self
            .copies
            .checked_add(1)
            .assured("a node runs fewer than 2^64 copies of a unit");
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .assured("what the copies of one unit count fits u64");
        self.fullest_bytes = self.fullest_bytes.max(bytes);
    }
}

/// What the holders of one unit's state measured at one reading.
#[derive(Debug, Default)]
struct MeasuredUnit {
    /// Its state and what its branches hold for their next step. None once no owner of its state is
    /// left, and only a copy outlasts it.
    live: Option<StateMemoryMeasure>,
    /// The immutable copies that saves and readers keep.
    captured: StateMemoryMeasure,
    copies: StateCopies,
}

impl MeasuredUnit {
    fn include(&mut self, reading: StateReading, measured: StateMemoryMeasure) {
        match reading {
            StateReading::Kept => {
                self.copies.include(&measured);
                self.live.get_or_insert_default().absorb(measured);
            }
            StateReading::Waiting => self.live.get_or_insert_default().absorb(measured),
            StateReading::Captured => self.captured.absorb(measured),
        }
    }
}

/// The state of one unit on this node at one reading.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct UnitState {
    columns: ResidentStateMemory,
    copies: StateCopies,
}

impl UnitState {
    /// Whether the unit's state holds anything beyond the allocations its account counts.
    pub(super) fn keeps_columns(&self) -> bool {
        self.columns != ResidentStateMemory::default()
    }

    /// What the unit's state holds beyond the allocations its account counts: the columns it
    /// computed, and the input rows it keeps by reference, each distinct allocation once. Copies
    /// that saves and readers keep are part of it.
    pub(super) fn columns(&self) -> ResidentStateMemory {
        self.columns
    }

    /// What the running copies take of a limit on their state.
    pub(super) fn copies(&self) -> StateCopies {
        self.copies
    }
}

/// The state of every unit on this node at one reading.
#[derive(Debug, Clone, Default)]
pub(super) struct NodeState {
    domains: BTreeMap<DomainName, BTreeMap<NodeUnitRef, UnitState>>,
    /// What the units of each graph node keep as state between them, without the copies that saves
    /// and readers keep beside it. A graph node of which only such a copy is left keeps no state.
    graph_nodes: BTreeMap<DomainNodeRef, ResidentStateMemory>,
    /// The bytes behind the columns that all units keep, each distinct allocation once.
    column_bytes: u64,
}

impl NodeState {
    /// Adds what `units`, the units of `node` on this server, measured. An allocation that several
    /// of them keep counts for each of them, and once for the graph node.
    fn include<'reading>(
        &mut self,
        node: &DomainNodeRef,
        units: &'reading BTreeMap<Unit, MeasuredUnit>,
        distinct: &mut DistinctBackings<'reading>,
    ) {
        struct LiveUnit<'reading> {
            measured: &'reading StateMemoryMeasure,
            columns: ResidentStateMemory,
        }

        let states = self.domains.entry(node.domain.clone()).or_default();
        let mut live_units = Vec::with_capacity(units.len());
        for (unit, unit_measured) in units {
            distinct.next_holder();
            let mut columns = ResidentStateMemory::default();
            if let Some(measured) = &unit_measured.live {
                columns = StateColumns::count(measured.columns(), distinct);
                live_units.push(LiveUnit { measured, columns });
            }
            // Of a copy only what the unit no longer keeps itself is left to count.
            let captured = StateColumns::count(unit_measured.captured.columns(), distinct);
            let state = UnitState {
                columns: columns
                    .checked_add(captured)
                    .assured("live allocations fit the address space"),
                copies: unit_measured.copies,
            };
            states.insert(NodeUnitRef::new(node.node.clone(), *unit), state);
        }

        let mut state = match live_units.as_slice() {
            [] => return,
            [only] => only.columns,
            several => {
                distinct.next_holder();
                let columns = several.iter().flat_map(|unit| unit.measured.columns());
                StateColumns::count(columns, distinct)
            }
        };
        for unit in &live_units {
            state = unit.measured.beside(state);
        }
        self.graph_nodes.insert(node.clone(), state);
    }

    /// The domains that keep state on this node.
    pub(super) fn domains(&self) -> impl Iterator<Item = &DomainName> {
        self.domains.keys()
    }

    /// The state of each unit of `domain`. None when the domain keeps none here.
    pub(super) fn of_domain(
        &self,
        domain: &DomainName,
    ) -> Option<&BTreeMap<NodeUnitRef, UnitState>> {
        self.domains.get(domain)
    }

    /// What the node holds in `held`. Its line for state also shows the columns the state keeps,
    /// each distinct allocation of the node once, which the total counts with the batches they
    /// arrived in.
    pub(super) fn report(&self, held: &HeldMemory) -> HeldMemoryReport {
        let mut report = held.report();
        let state = &mut report.lines[HeldMemoryHolder::State.index()];
        state.bytes = state
            .bytes
            .checked_add(self.column_bytes)
            .assured("resident state fits in node memory");
        report
    }

    /// What the units of each graph node that has state here keep between them.
    pub(super) fn into_graph_nodes(self) -> BTreeMap<DomainNodeRef, ResidentStateMemory> {
        self.graph_nodes
    }
}

impl fmt::Debug for StateMemorySource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateMemorySource")
            .field("unit", &self.unit)
            .field("reading", &self.reading)
            .finish_non_exhaustive()
    }
}

/// The lifecycle of one measurement. The registration holds only a weak link to the registry.
#[derive(Debug)]
pub(super) struct ObserveStateMemory {
    sources: StdWeak<Mutex<StateMemorySources>>,
    id: u64,
}

impl Drop for ObserveStateMemory {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one node's state observation registry",
            bound = "one map removal; the removed reader drops after the guard",
            reason = "retire the read handle when its state owner or snapshot ends"
        )
    )]
    fn drop(&mut self) {
        if let Some(sources) = self.sources.upgrade() {
            // Drop the source outside the lock. It can be the last reference to a snapshot
            // whose lifetime is registered here too.
            let retired = sources.lock().remove(self.id);
            drop(retired);
        }
    }
}

impl StateMemorySources {
    fn remove(&mut self, id: u64) -> Option<StdArc<StateMemorySource>> {
        self.sources.remove(&id)
    }
}

impl StateMemoryObservations {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one node's state observation registry",
            bound = "one map insertion under a synchronous guard",
            reason = "install a reader for the lifetime of a state owner or capture"
        )
    )]
    fn register(&self, source: StateMemorySource) -> ObserveStateMemory {
        let source = StdArc::new(source);
        let mut sources = self.0.lock();
        let id = sources.next;
        sources.next = id.checked_add(1).assured("fewer than 2^64 state lifetimes");
        sources.sources.insert(id, source);
        ObserveStateMemory {
            sources: StdArc::downgrade(&self.0),
            id,
        }
    }

    /// The state of every unit on this node, read from its current publications. Each is visited
    /// once, however many figures are worked out from the reading.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "collects current state measurements for reporting"),
        nervix::dispatch(reason = "each registered reader measures one immutable publication")
    )]
    pub(super) fn read(&self) -> NodeState {
        // The registry is released before any publication is visited.
        let sources: Vec<_> = self.0.lock().sources.values().cloned().collect();
        let mut graph_nodes = BTreeMap::<&DomainNodeRef, BTreeMap<Unit, MeasuredUnit>>::new();
        for source in &sources {
            let mut measured = StateMemoryMeasure::default();
            (source.measure)(&mut measured);
            let DomainNodeUnitRef { entity, unit } = &source.unit;
            graph_nodes
                .entry(entity)
                .or_default()
                .entry(*unit)
                .or_default()
                .include(source.reading, measured);
        }
        let mut state = NodeState::default();
        let mut distinct = DistinctBackings::default();
        for (node, units) in &graph_nodes {
            state.include(node, units, &mut distinct);
        }
        state.column_bytes = distinct.bytes();
        state
    }
}

impl super::Runtime {
    /// Where the owners of the state of `unit` on this node register what they keep.
    pub(super) fn unit_state_observations(&self, unit: DomainNodeUnitRef) -> UnitStateObservations {
        UnitStateObservations {
            observations: self.inner.state_memory.clone(),
            unit,
        }
    }

    /// The line the state of `unit` counts in, which its owner takes before it accepts input.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a state owner takes the line of its unit once, as it is opened"
        )
    )]
    pub(super) fn state_line(&self, unit: &DomainNodeUnitRef) -> HeldLine {
        self.unit_memory(unit).line(HeldMemoryHolder::State)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
