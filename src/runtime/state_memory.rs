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
use nervix_models::{DomainNodeRef, HeldMemoryHolder, HeldMemoryReport, ResidentStateMemory};
use nervix_primitives::sync::{StdArc, StdWeak, blocking::Mutex};

use crate::runtime_schema::{ArrowBackings, RuntimeRecordBatch};

/// One observation of private storage and the distinct backing of retained input rows.
#[derive(Debug, Clone, Default)]
pub(super) struct StateMemoryMeasure {
    private_bytes: u64,
    input: ArrowBackings,
    owned_columns: ArrowBackings,
}

impl StateMemoryMeasure {
    pub(super) fn add_private(&mut self, bytes: u64) {
        self.private_bytes = self
            .private_bytes
            .checked_add(bytes)
            .assured("live private state fits the address space");
    }

    pub(super) fn include_input(&mut self, batch: &RuntimeRecordBatch) {
        self.input.include_batch(batch.batch());
    }

    pub(super) fn include_argument_batch(&mut self, batch: &RuntimeRecordBatch) {
        self.owned_columns.include_batch(batch.batch());
    }

    pub(super) fn include(&mut self, other: &Self) {
        self.add_private(other.private_bytes);
        self.input.extend(&other.input);
        self.owned_columns.extend(&other.owned_columns);
    }

    pub(super) fn report(&self) -> ResidentStateMemory {
        let computed = self.owned_columns.bytes_outside(&self.input);
        ResidentStateMemory {
            private_bytes: self
                .private_bytes
                .checked_add(computed)
                .assured("live private state fits the address space"),
            shared_input_bytes: self.input.bytes(),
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
/// A scrape copies the read handles and releases the registry before it visits any publication.
#[derive(Debug, Clone, Default)]
pub(crate) struct StateMemoryObservations(StdArc<Mutex<StateMemorySources>>);

#[derive(Debug, Default)]
struct StateMemorySources {
    next: u64,
    sources: BTreeMap<u64, StdArc<StateMemorySource>>,
}

type MeasureState = dyn Fn(&mut StateMemoryMeasure) + Send + Sync;

struct StateMemorySource {
    node: Option<DomainNodeRef>,
    measure: Box<MeasureState>,
}

impl fmt::Debug for StateMemorySource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateMemorySource")
            .field("node", &self.node)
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
    /// Register a cold read of the current publication of one owner or one separately retained
    /// immutable copy. The owner changes its publication without revisiting this registry.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one node's state observation registry",
            bound = "one map insertion under a synchronous guard",
            reason = "install a reader for the lifetime of a state owner or capture"
        )
    )]
    pub(super) fn observe(
        &self,
        node: Option<DomainNodeRef>,
        measure: impl Fn(&mut StateMemoryMeasure) + Send + Sync + 'static,
    ) -> ObserveStateMemory {
        let mut sources = self.0.lock();
        let id = sources.next;
        sources.next = id.checked_add(1).assured("fewer than 2^64 state lifetimes");
        sources.sources.insert(
            id,
            StdArc::new(StateMemorySource {
                node,
                measure: Box::new(measure),
            }),
        );
        ObserveStateMemory {
            sources: StdArc::downgrade(&self.0),
            id,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "collects current state measurements for reporting")
    )]
    pub(crate) fn sample(
        &self,
        held: &HeldMemory,
    ) -> (
        HeldMemoryReport,
        BTreeMap<DomainNodeRef, ResidentStateMemory>,
    ) {
        let sources: Vec<_> = self.0.lock().sources.values().cloned().collect();
        let mut nodes = BTreeMap::<DomainNodeRef, StateMemoryMeasure>::new();
        let mut resident = StateMemoryMeasure::default();
        for source in sources {
            match &source.node {
                Some(node) => (source.measure)(nodes.entry(node.clone()).or_default()),
                None => (source.measure)(&mut resident),
            }
        }
        for measure in nodes.values() {
            resident.input.extend(&measure.input);
            resident.owned_columns.extend(&measure.owned_columns);
        }
        let columns = resident.report();
        let mut report = held.report();
        let state = &mut report.lines[HeldMemoryHolder::State.index()];
        state.bytes = state
            .bytes
            .checked_add(columns.private_bytes)
            .and_then(|bytes| bytes.checked_add(columns.shared_input_bytes))
            .assured("resident state fits in node memory");
        let nodes = nodes
            .into_iter()
            .map(|(node, memory)| (node, memory.report()))
            .collect();
        (report, nodes)
    }
}

impl super::Runtime {
    /// A collector can retain these handles without keeping the runtime that owns it alive.
    pub(crate) fn state_memory_observations(&self) -> StateMemoryObservations {
        self.inner.state_memory.clone()
    }

    pub(crate) fn held_memory_report(&self) -> HeldMemoryReport {
        self.inner
            .state_memory
            .sample(self.executor().held_memory())
            .0
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
