//! What each unit of a domain holds on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which account a holder of the runtime counts in, and one reading of what every unit
//!   of a domain holds, with its limits and the buffers of its connector.
//! - **Depends on.** The accounts of the node's held memory, the node's executor, the readings of
//!   kept state, the tallies of guests and model sessions, and the installed revisions.
//! - **Must not know.** What a holder holds or when, whether work is admitted, or how a figure is
//!   shown.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_execution::{Executor, HeldAccount, HeldMemory};
use nervix_models::{
    BufferName, DomainName, DomainNodeRef, DomainNodeUnitRef, DomainUnitHoldings, HeldMemoryReport,
    LimitedResource, LimitedUse, MeasuredMemory, ModelKind, NodeHoldings, NodeRef, NodeUnitRef,
    PhysicalHoldings, PhysicalMemoryId, ResidentStateMemory, Unit, UnitHoldings,
};
use nervix_primitives::sync::Arc;

use super::{
    RemoteDispatcher, Runtime,
    inferencer::LoadedModels,
    state_memory::{StateCopies, UnitState},
    wasm_processor::WasmGuestUnit,
};
use crate::{memory_accounts::DomainAccounts, registry::ExecutionRevision};

mod connector_buffers;
use connector_buffers::ConnectorReading;

/// The domains that a reading of the node's memory shows unit by unit.
#[derive(Debug, Clone, Copy)]
pub(crate) enum SampledDomains<'a> {
    None,
    One(&'a DomainName),
    All,
}

impl SampledDomains<'_> {
    fn include(self, domain: &DomainName) -> bool {
        match self {
            Self::None => false,
            Self::One(sampled) => sampled == domain,
            Self::All => true,
        }
    }
}

/// What this node's graphs hold, as one reading found it.
#[derive(Debug, Clone)]
pub(crate) struct HeldMemorySample {
    /// What the graphs of all domains hold together.
    pub(crate) node: HeldMemoryReport,
    /// What each sampled domain holds, unit by unit. A domain that runs nothing on the node and
    /// holds nothing there is left out.
    pub(crate) domains: BTreeMap<DomainName, DomainUnitHoldings>,
    /// What the units of each graph node keep as state, whichever domains were sampled.
    pub(crate) states: BTreeMap<DomainNodeRef, ResidentStateMemory>,
}

impl Runtime {
    /// Where what one unit of a graph node holds counts, whichever copy of the unit holds it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder takes the account it counts in once, as it is bound"
        )
    )]
    pub(crate) fn unit_memory(&self, unit: &DomainNodeUnitRef) -> HeldMemory {
        let member = NodeUnitRef::new(unit.entity.node.clone(), unit.unit);
        self.inner
            .memory_accounts
            .of_unit(&unit.entity.domain, &member)
    }

    /// Where what the connector of `unit` keeps in its buffer `buffer` counts. The figure of the
    /// unit includes its buffers.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder takes the account it counts in once, as it is bound"
        )
    )]
    pub(super) fn buffer_memory(&self, unit: &DomainNodeUnitRef, buffer: BufferName) -> HeldMemory {
        let member = NodeUnitRef::new(unit.entity.node.clone(), unit.unit);
        self.inner
            .memory_accounts
            .of_buffer(&unit.entity.domain, &member, buffer)
    }

    /// Where what the graph nodes of `domain` hold together counts.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder takes the account it counts in once, as it is bound"
        )
    )]
    pub(super) fn domain_memory(&self, domain: &DomainName) -> HeldMemory {
        self.inner.memory_accounts.of_domain(domain)
    }

    /// The node's loaded models, counting the sessions that `domain`'s inferencers load for the
    /// domain: they share them, so a session belongs to no one inferencer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder takes the account it counts in once, as it is bound"
        )
    )]
    pub(super) fn models_of(&self, domain: &DomainName) -> LoadedModels {
        self.inner
            .loaded_models
            .counting_in(&self.domain_memory(domain))
    }

    /// The node's executor for what a unit takes outside its admitted work, such as the state it
    /// opens: what it reserves counts for the unit, and it is admitted as the node's own work is,
    /// also while a quiesce holds the unit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder takes the account it counts in once, as it is bound"
        )
    )]
    pub(crate) fn executor_for_unit(&self, unit: &DomainNodeUnitRef) -> Executor {
        self.executor().counting_for(&self.unit_memory(unit))
    }

    /// What this node's graphs hold now: all of them together, and each unit of the `sampled`
    /// domains. The holders go on while they are read, so a batch that changes hands meanwhile can
    /// show for both holders or for neither, and the next reading has it right.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a report or a scrape reads what each unit on the node holds"
        )
    )]
    pub(crate) fn sample_held_memory(&self, sampled: SampledDomains<'_>) -> HeldMemorySample {
        let state = self.inner.state_memory.read();
        let mut accounts = self
            .inner
            .memory_accounts
            .read(|domain| sampled.include(domain));
        let mut revisions = self.running_revisions(sampled);

        let mut names: BTreeSet<DomainName> = accounts.keys().cloned().collect();
        names.extend(revisions.keys().cloned());
        names.extend(
            state
                .domains()
                .filter(|domain| sampled.include(domain))
                .cloned(),
        );
        let mut domains = BTreeMap::new();
        for domain in names {
            let reading = DomainReading {
                runtime: self,
                domain: &domain,
                revision: revisions.remove(&domain),
                accounts: accounts.remove(&domain).unwrap_or_default(),
                state: state.of_domain(&domain),
            };
            let holdings = reading.holdings();
            if !holdings.is_absent() {
                domains.insert(domain, holdings);
            }
        }
        HeldMemorySample {
            node: state.report(self.executor().held_memory()),
            domains,
            states: state.into_graph_nodes(),
        }
    }

    /// What this node's graphs hold now, all of them together.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(crate) fn held_memory_report(&self) -> HeldMemoryReport {
        self.sample_held_memory(SampledDomains::None).node
    }

    /// The connector buffers of the requested local graph node or unit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "connector inspection reads only the requested units"
        )
    )]
    pub(super) fn describe_connector_buffers(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        unit: Option<Unit>,
    ) -> Vec<String> {
        let revision = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Vec::new();
            };
            if execution.passive_only {
                return Vec::new();
            }
            execution.revision.clone()
        };
        let Some(scheduled) = revision.nodes.get(node) else {
            return Vec::new();
        };
        let dispatch = self.inner.remote_dispatcher.load_full();
        let local = dispatch.as_deref().map(RemoteDispatcher::local_node_id);
        let reading = ConnectorReading {
            runtime: self,
            domain,
            revision: &revision,
        };
        let mut shared_clients = BTreeMap::new();
        let mut holdings = NodeHoldings::NOTHING;
        let mut read_unit = |unit| {
            if Self::scheduled_unit_executes_locally(scheduled, unit, local) {
                let unit = NodeUnitRef::new(node.clone(), unit);
                let buffers = reading.buffers(&unit, &mut shared_clients, |buffer| {
                    let account = self
                        .inner
                        .memory_accounts
                        .read_buffer(domain, &unit, buffer);
                    match account {
                        Some(account) => account.total_bytes(),
                        None => 0,
                    }
                });
                holdings.absorb(&NodeHoldings {
                    buffers,
                    ..NodeHoldings::NOTHING
                });
            }
        };
        match unit {
            Some(unit) => read_unit(unit),
            None => scheduled.units.keys().copied().for_each(read_unit),
        }
        holdings.buffers.iter().map(ToString::to_string).collect()
    }

    /// The revision of each `sampled` domain that runs on this node. The execution of a stopped
    /// domain runs nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a report or a scrape finds the revisions whose units it lists"
        )
    )]
    fn running_revisions(
        &self,
        sampled: SampledDomains<'_>,
    ) -> BTreeMap<DomainName, Arc<ExecutionRevision>> {
        let mut revisions = BTreeMap::new();
        match sampled {
            SampledDomains::None => {}
            SampledDomains::One(domain) => {
                if let Some(execution) = self.inner.executions.get(domain)
                    && !execution.passive_only
                {
                    revisions.insert(domain.clone(), execution.revision.clone());
                }
            }
            SampledDomains::All => {
                for execution in self.inner.executions.iter() {
                    if !execution.passive_only {
                        revisions.insert(execution.key().clone(), execution.revision.clone());
                    }
                }
            }
        }
        revisions
    }
}

/// What one reading found out about a domain, from which the figures of its units follow.
struct DomainReading<'a> {
    runtime: &'a Runtime,
    domain: &'a DomainName,
    /// Absent when nothing of the domain runs on the node.
    revision: Option<Arc<ExecutionRevision>>,
    accounts: DomainAccounts,
    /// Absent when no unit of the domain keeps state on the node.
    state: Option<&'a BTreeMap<NodeUnitRef, UnitState>>,
}

impl DomainReading<'_> {
    fn holdings(&self) -> DomainUnitHoldings {
        let running = self.running_units();
        let limits = self.processor_limits();
        let mut listed = running.clone();
        listed.extend(self.holding_units());

        let mut measured = MeasuredMemory::Exactly(self.accounts.total_bytes());
        let mut units = Vec::with_capacity(listed.len());
        let mut shared_clients = BTreeMap::new();
        let connectors = self.revision.as_deref().map(|revision| ConnectorReading {
            runtime: self.runtime,
            domain: self.domain,
            revision,
        });
        for unit in listed {
            let mut holdings = self.held_by(&unit);
            // A unit that no longer runs here still shows what it holds. Its limits and the buffers
            // of its connector ended with it.
            if running.contains(&unit) {
                if let Some(limits) = limits.get(&unit.node) {
                    holdings.limited = self.limited_use(&unit, limits);
                }
                if let Some(connectors) = &connectors {
                    holdings.buffers = connectors.buffers(&unit, &mut shared_clients, |buffer| {
                        self.counted_in(&unit, buffer)
                    });
                }
            }
            if holdings.has_unknown_buffer() {
                measured = measured.with_a_gap();
            }
            units.push(UnitHoldings {
                unit,
                memory: PhysicalMemoryId::HostRam,
                holdings,
            });
        }
        // Everything a graph holds today is in the RAM of its server.
        DomainUnitHoldings {
            memories: vec![PhysicalHoldings {
                memory: PhysicalMemoryId::HostRam,
                measured,
            }],
            units,
        }
    }

    /// The units that the installed revision runs on this node.
    fn running_units(&self) -> BTreeSet<NodeUnitRef> {
        let mut units = BTreeSet::new();
        let Some(revision) = &self.revision else {
            return units;
        };
        let dispatcher = self.runtime.inner.remote_dispatcher.load_full();
        let local = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        for (node, scheduled) in &revision.nodes {
            // Schemas, clients and the like run no unit of their own.
            if !node.kind.is_schedulable() {
                continue;
            }
            for unit in scheduled.units.keys() {
                if Runtime::scheduled_unit_executes_locally(scheduled, *unit, local) {
                    units.insert(NodeUnitRef::new(node.clone(), *unit));
                }
            }
        }
        units
    }

    /// The units that hold anything, whether they still run here or not. A buffer that a unit
    /// brought in and others keep counts for the domain, and shows for those who keep it.
    fn holding_units(&self) -> BTreeSet<NodeUnitRef> {
        let mut units = BTreeSet::new();
        for (unit, accounts) in &self.accounts.units {
            let held = accounts.all();
            if held.own_bytes > 0 || held.shared_bytes > 0 {
                units.insert(unit.clone());
            }
        }
        for (unit, state) in self.state.into_iter().flatten() {
            if state.keeps_columns() {
                units.insert(unit.clone());
            }
        }
        units
    }

    /// What `unit` holds alone and by reference: what its accounts count, the columns its state
    /// keeps, and the model sessions it shares with other inferencers of the domain.
    fn held_by(&self, unit: &NodeUnitRef) -> NodeHoldings {
        let fit = "a unit holds fewer than 2^64 bytes";
        let mut held = match self.accounts.units.get(unit) {
            Some(accounts) => accounts.all(),
            None => HeldAccount::default(),
        };
        if let Some(state) = self.state.and_then(|states| states.get(unit)) {
            let columns = state.columns();
            held = held.plus(HeldAccount {
                own_bytes: columns.private_bytes,
                shared_bytes: columns.shared_input_bytes,
                claimed_bytes: 0,
            });
        }
        if unit.node.kind == ModelKind::Inferencer {
            let sessions = self
                .runtime
                .inferencer_session_totals(&self.addressed(unit));
            held.shared_bytes = held.shared_bytes.checked_add(sessions.bytes).assured(fit);
        }
        NodeHoldings {
            own_bytes: held.own_bytes,
            shared_bytes: held.shared_bytes,
            limited: Vec::new(),
            buffers: Vec::new(),
        }
    }

    /// The limits that the running copies of each processor enforce.
    fn processor_limits(&self) -> BTreeMap<NodeRef, BTreeMap<LimitedResource, u64>> {
        let mut limits = BTreeMap::new();
        let Some(revision) = &self.revision else {
            return limits;
        };
        for processor in &revision.processors.processors {
            let spec = &processor.spec;
            let declared = spec.operation.memory_limits();
            if !declared.is_empty() {
                limits.insert(NodeRef::new(spec.kind, spec.processor.clone()), declared);
            }
        }
        limits
    }

    /// How the running copies of `unit` use each resource that `limits` bounds.
    fn limited_use(
        &self,
        unit: &NodeUnitRef,
        limits: &BTreeMap<LimitedResource, u64>,
    ) -> Vec<LimitedUse> {
        let mut limited = Vec::with_capacity(limits.len());
        for (resource, limit_bytes) in limits {
            let used = |copies, used_bytes, fullest_bytes| LimitedUse {
                resource: *resource,
                limit_bytes: *limit_bytes,
                copies,
                used_bytes,
                fullest_bytes,
            };
            limited.push(match resource {
                LimitedResource::WindowState | LimitedResource::CarriedState => {
                    let state = match self.state.and_then(|states| states.get(unit)) {
                        Some(state) => state.copies(),
                        None => StateCopies::default(),
                    };
                    used(state.copies, state.bytes, state.fullest_bytes)
                }
                LimitedResource::GuestMemory => {
                    let guests = self.guests(unit);
                    let memory = guests.linear_memory;
                    used(guests.guests, memory.bytes, memory.fullest_bytes)
                }
                LimitedResource::GuestTables => {
                    let guests = self.guests(unit);
                    let tables = guests.tables;
                    used(guests.guests, tables.bytes, tables.fullest_bytes)
                }
            });
        }
        limited
    }

    fn guests(&self, unit: &NodeUnitRef) -> nervix_wasm::GuestFigures {
        self.runtime.live_wasm_guests(&WasmGuestUnit {
            domain: self.domain.clone(),
            processor: unit.node.identifier.clone(),
            unit: unit.unit,
        })
    }

    /// The bytes that the connector of `unit` counts in its buffer `buffer`. One that it has yet to
    /// open counts none.
    fn counted_in(&self, unit: &NodeUnitRef, buffer: BufferName) -> u64 {
        let account = self
            .accounts
            .units
            .get(unit)
            .and_then(|accounts| accounts.buffers.get(&buffer));
        match account {
            Some(held) => held
                .own_bytes
                .checked_add(held.shared_bytes)
                .assured("a connector's buffer holds fewer than 2^64 bytes"),
            None => 0,
        }
    }

    fn addressed(&self, unit: &NodeUnitRef) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::new(self.domain.clone(), unit.node.clone()),
            unit.unit,
        )
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
