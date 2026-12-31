//! Ruby access to the independently retained memory report of a domain's graph.
//!
//! Layer: edges.
//! - **Owns.** Read-only Ruby views of what a graph and each of its graph nodes hold on every
//!   server, beside what is planned for them.
//! - **Depends on.** The shared host view and Magnus.
//! - **Must not know.** Command text, or how a figure is measured or planned.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a domain's memory report to Ruby")
)]

use magnus::{DataTypeFunctions, Error, RArray, RModule, Ruby, TypedData, method, prelude::*};
use meticulous::ResultExt as _;
use nervix_client_host as host;

use crate::{
    enums,
    memory_warnings::{CrowdedParametrizer, MemoryRoom, PlannedMemory},
};

/// The memory of a domain's graph on every server, beside what is planned for it.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::DomainMemory", free_immediately)]
pub(crate) struct DomainMemory {
    owner: host::DomainMemory,
}

impl DomainMemory {
    pub(crate) fn new(owner: host::DomainMemory) -> Self {
        Self { owner }
    }

    fn totals(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || MemoryTotal::all_of(self.owner.totals()))
    }

    fn servers(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(self.owner.servers().iter().map(|server| ServerMemory {
                server: server.clone(),
            }))
        })
    }

    fn graph_nodes(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .graph_nodes()
                    .iter()
                    .map(|node| GraphNodeMemory { node: node.clone() }),
            )
        })
    }

    fn branches(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(self.owner.branches().iter().map(|branches| LiveBranches {
                branches: branches.clone(),
            }))
        })
    }

    fn crowded(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.owner
                    .crowded()
                    .iter()
                    .cloned()
                    .map(CrowdedParametrizer::new),
            )
        })
    }
}

/// What is held in one class of physical memory.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::MemoryTotal", free_immediately)]
struct MemoryTotal {
    total: host::MemoryTotal,
}

impl MemoryTotal {
    fn all_of(totals: &[host::MemoryTotal]) -> RArray {
        let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
        ruby.ary_from_iter(totals.iter().map(|total| Self { total: *total }))
    }

    fn memory_class(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::PhysicalMemoryClass::code(self.total.memory_class())
        })
    }

    fn held(&self) -> Result<MeasuredMemory, Error> {
        crate::errors::guarded_value(None, || MeasuredMemory {
            measured: self.total.held(),
        })
    }
}

/// Bytes the servers measured, only a part of what is held when `at_least` is true.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::MeasuredMemory", free_immediately)]
struct MeasuredMemory {
    measured: host::MeasuredMemory,
}

impl MeasuredMemory {
    fn bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.measured.bytes())
    }

    fn at_least(&self) -> Result<bool, Error> {
        crate::errors::guarded_value(None, || self.measured.at_least())
    }
}

/// A server that runs a part of the graph or holds something for it.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::ServerMemory", free_immediately)]
struct ServerMemory {
    server: host::ServerMemory,
}

impl ServerMemory {
    fn server(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.server.server())
    }

    fn reading(&self) -> Result<Option<ServerReading>, Error> {
        crate::errors::guarded_value(None, || {
            self.server.reading().map(|reading| ServerReading {
                reading: reading.clone(),
            })
        })
    }

    fn unavailable(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.server.unavailable())
    }
}

/// What a server measured of its own memory and of the domain's.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::ServerReading", free_immediately)]
struct ServerReading {
    reading: host::ServerReading,
}

impl ServerReading {
    fn held_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.reading.held_bytes())
    }

    fn data_limit_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.reading.data_limit_bytes())
    }

    fn room(&self) -> Result<MemoryRoom, Error> {
        crate::errors::guarded_value(None, || MemoryRoom::new(self.reading.room().clone()))
    }

    fn memories(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.reading
                    .memories()
                    .iter()
                    .map(|held| HeldInMemory { held: held.clone() }),
            )
        })
    }
}

/// What the domain holds in one physical memory of a server, every allocation once.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::HeldInMemory", free_immediately)]
struct HeldInMemory {
    held: host::HeldInMemory,
}

impl HeldInMemory {
    fn memory(&self) -> Result<PhysicalMemory, Error> {
        crate::errors::guarded_value(None, || PhysicalMemory {
            memory: self.held.memory().clone(),
        })
    }

    fn held(&self) -> Result<MeasuredMemory, Error> {
        crate::errors::guarded_value(None, || MeasuredMemory {
            measured: self.held.held(),
        })
    }
}

/// One physical memory of a server: its RAM, or the memory of one of its GPUs.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::PhysicalMemory", free_immediately)]
struct PhysicalMemory {
    memory: host::PhysicalMemory,
}

impl PhysicalMemory {
    fn memory_class(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::PhysicalMemoryClass::code(self.memory.memory_class())
        })
    }

    fn gpu(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.memory.gpu())
    }

    fn gpu_instance(&self) -> Result<Option<u32>, Error> {
        crate::errors::guarded_value(None, || self.memory.gpu_instance())
    }
}

/// A graph node over all of its servers.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::GraphNodeMemory", free_immediately)]
struct GraphNodeMemory {
    node: host::GraphNodeMemory,
}

impl GraphNodeMemory {
    fn entity_kind(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.node.entity_kind())
    }

    fn entity(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.node.entity())
    }

    fn plan(&self) -> Result<Option<GraphNodePlan>, Error> {
        crate::errors::guarded_value(None, || {
            self.node.plan().map(|plan| GraphNodePlan { plan: *plan })
        })
    }

    fn totals(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || MemoryTotal::all_of(self.node.totals()))
    }

    fn servers(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.node
                    .servers()
                    .iter()
                    .map(|on_server| GraphNodeOnServer {
                        on_server: on_server.clone(),
                    }),
            )
        })
    }
}

/// What is planned for a graph node.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::GraphNodePlan", free_immediately)]
struct GraphNodePlan {
    plan: host::GraphNodePlan,
}

impl GraphNodePlan {
    fn request_bytes(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.plan.request_bytes())
    }

    fn planned(&self) -> Result<PlannedMemory, Error> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.plan.planned()))
    }

    fn basis(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::PlanBasis::code(self.plan.basis()))
    }

    fn maximum(&self) -> Result<PlannedMemory, Error> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.plan.maximum()))
    }
}

/// A graph node on one server.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::GraphNodeOnServer", free_immediately)]
struct GraphNodeOnServer {
    on_server: host::GraphNodeOnServer,
}

impl GraphNodeOnServer {
    fn server(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.on_server.server())
    }

    fn planned(&self) -> Result<Option<PlannedMemory>, Error> {
        crate::errors::guarded_value(None, || self.on_server.planned().map(PlannedMemory::new))
    }

    /// `nil` when the server gave no answer, and an empty array for a measured nothing.
    fn holdings(&self) -> Result<Option<RArray>, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            self.on_server.holdings().map(|holdings| {
                ruby.ary_from_iter(holdings.iter().map(|holdings| GraphNodeHoldings {
                    holdings: holdings.clone(),
                }))
            })
        })
    }
}

/// What a graph node holds in one physical memory of a server.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::GraphNodeHoldings", free_immediately)]
struct GraphNodeHoldings {
    holdings: host::GraphNodeHoldings,
}

impl GraphNodeHoldings {
    fn memory(&self) -> Result<PhysicalMemory, Error> {
        crate::errors::guarded_value(None, || PhysicalMemory {
            memory: self.holdings.memory().clone(),
        })
    }

    fn held(&self) -> Result<MeasuredMemory, Error> {
        crate::errors::guarded_value(None, || MeasuredMemory {
            measured: self.holdings.held(),
        })
    }

    fn own_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.holdings.own_bytes())
    }

    fn shared_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.holdings.shared_bytes())
    }

    fn limits(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(self.holdings.limits().iter().map(|limited| LimitedUse {
                limited: limited.clone(),
            }))
        })
    }

    fn buffers(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.holdings
                    .buffers()
                    .iter()
                    .map(|buffer| ConnectorBuffer {
                        buffer: buffer.clone(),
                    }),
            )
        })
    }
}

/// A limit of a graph node beside what the copies that run now use of it.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::LimitedUse", free_immediately)]
struct LimitedUse {
    limited: host::LimitedUse,
}

impl LimitedUse {
    fn resource(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::LimitedResource::code(self.limited.resource())
        })
    }

    fn limit_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.limited.limit_bytes())
    }

    fn copies(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.limited.copies())
    }

    fn used_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.limited.used_bytes())
    }

    fn fullest_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.limited.fullest_bytes())
    }
}

/// A buffer between an external system and an ingestor or emitter.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::ConnectorBuffer", free_immediately)]
struct ConnectorBuffer {
    buffer: host::ConnectorBuffer,
}

impl ConnectorBuffer {
    fn connector(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.buffer.connector())
    }

    fn entity(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.buffer.entity())
    }

    fn buffer(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.buffer.buffer())
    }

    fn held_bytes(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.buffer.held_bytes())
    }

    fn bounded_by(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.buffer.bounded_by())
    }

    fn accounting(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.buffer.accounting())
    }

    fn declared_bound(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.buffer.declared_bound())
    }

    fn owner(&self) -> Result<String, Error> {
        crate::errors::guarded_value(None, || self.buffer.owners().kind().to_string())
    }

    fn owner_count(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.buffer.owners().count())
    }

    fn shared_client(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || {
            self.buffer.owners().client().map(|name| name.as_str())
        })
    }

    fn limits(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(
                self.buffer
                    .limits()
                    .iter()
                    .map(|limit| ConnectorBufferLimit { limit: *limit }),
            )
        })
    }
}

/// A connector buffer's configured limit in its declared unit and scope.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::ConnectorBufferLimit", free_immediately)]
struct ConnectorBufferLimit {
    limit: host::ConnectorBufferLimit,
}

impl ConnectorBufferLimit {
    fn amount(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.limit.amount)
    }

    fn unit(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.limit.unit.as_ref())
    }

    fn scope(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.limit.scope.as_ref())
    }

    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let limit = crate::class(ruby, module, "ConnectorBufferLimit")?;
        limit.define_method("amount", method!(ConnectorBufferLimit::amount, 0))?;
        limit.define_method("unit", method!(ConnectorBufferLimit::unit, 0))?;
        limit.define_method("scope", method!(ConnectorBufferLimit::scope, 0))?;
        Ok(())
    }
}

/// The branches that live under a parametrizer beside the most it allows.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::LiveBranches", free_immediately)]
struct LiveBranches {
    branches: host::LiveBranches,
}

impl LiveBranches {
    fn parametrizer(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.branches.parametrizer())
    }

    fn max_branches(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.branches.max_branches())
    }

    /// `nil` while the domain is stopped and runs no branches.
    fn counted(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.branches.counted())
    }

    fn uncounted(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            ruby.ary_from_iter(self.branches.uncounted().iter().map(|partitions| {
                UncountedPartitions {
                    partitions: partitions.clone(),
                }
            }))
        })
    }
}

/// Partitions whose branches nobody counted, for one reason.
#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::UncountedPartitions", free_immediately)]
struct UncountedPartitions {
    partitions: host::UncountedPartitions,
}

impl UncountedPartitions {
    fn reason(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::UncountedReason::code(self.partitions.reason())
        })
    }

    fn partitions(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.partitions.partitions())
    }

    fn server(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.partitions.server())
    }

    fn detail(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.partitions.detail())
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    DomainMemory::register(ruby, module)?;
    MemoryTotal::register(ruby, module)?;
    MeasuredMemory::register(ruby, module)?;
    ServerMemory::register(ruby, module)?;
    ServerReading::register(ruby, module)?;
    HeldInMemory::register(ruby, module)?;
    PhysicalMemory::register(ruby, module)?;
    GraphNodeMemory::register(ruby, module)?;
    GraphNodePlan::register(ruby, module)?;
    GraphNodeOnServer::register(ruby, module)?;
    GraphNodeHoldings::register(ruby, module)?;
    LimitedUse::register(ruby, module)?;
    ConnectorBuffer::register(ruby, module)?;
    ConnectorBufferLimit::register(ruby, module)?;
    LiveBranches::register(ruby, module)?;
    UncountedPartitions::register(ruby, module)?;
    Ok(())
}

impl DomainMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let memory = crate::class(ruby, module, "DomainMemory")?;
        memory.define_method("totals", method!(DomainMemory::totals, 0))?;
        memory.define_method("servers", method!(DomainMemory::servers, 0))?;
        memory.define_method("graph_nodes", method!(DomainMemory::graph_nodes, 0))?;
        memory.define_method("branches", method!(DomainMemory::branches, 0))?;
        memory.define_method("crowded", method!(DomainMemory::crowded, 0))?;
        Ok(())
    }
}

impl MemoryTotal {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let total = crate::class(ruby, module, "MemoryTotal")?;
        total.define_method("memory_class", method!(MemoryTotal::memory_class, 0))?;
        total.define_method("held", method!(MemoryTotal::held, 0))?;
        Ok(())
    }
}

impl MeasuredMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let measured = crate::class(ruby, module, "MeasuredMemory")?;
        measured.define_method("bytes", method!(MeasuredMemory::bytes, 0))?;
        measured.define_method("at_least", method!(MeasuredMemory::at_least, 0))?;
        Ok(())
    }
}

impl ServerMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let server = crate::class(ruby, module, "ServerMemory")?;
        server.define_method("server", method!(ServerMemory::server, 0))?;
        server.define_method("reading", method!(ServerMemory::reading, 0))?;
        server.define_method("unavailable", method!(ServerMemory::unavailable, 0))?;
        Ok(())
    }
}

impl ServerReading {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let reading = crate::class(ruby, module, "ServerReading")?;
        reading.define_method("held_bytes", method!(ServerReading::held_bytes, 0))?;
        reading.define_method(
            "data_limit_bytes",
            method!(ServerReading::data_limit_bytes, 0),
        )?;
        reading.define_method("room", method!(ServerReading::room, 0))?;
        reading.define_method("memories", method!(ServerReading::memories, 0))?;
        Ok(())
    }
}

impl HeldInMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let held = crate::class(ruby, module, "HeldInMemory")?;
        held.define_method("memory", method!(HeldInMemory::memory, 0))?;
        held.define_method("held", method!(HeldInMemory::held, 0))?;
        Ok(())
    }
}

impl PhysicalMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let memory = crate::class(ruby, module, "PhysicalMemory")?;
        memory.define_method("memory_class", method!(PhysicalMemory::memory_class, 0))?;
        memory.define_method("gpu", method!(PhysicalMemory::gpu, 0))?;
        memory.define_method("gpu_instance", method!(PhysicalMemory::gpu_instance, 0))?;
        Ok(())
    }
}

impl GraphNodeMemory {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let node = crate::class(ruby, module, "GraphNodeMemory")?;
        node.define_method("entity_kind", method!(GraphNodeMemory::entity_kind, 0))?;
        node.define_method("entity", method!(GraphNodeMemory::entity, 0))?;
        node.define_method("plan", method!(GraphNodeMemory::plan, 0))?;
        node.define_method("totals", method!(GraphNodeMemory::totals, 0))?;
        node.define_method("servers", method!(GraphNodeMemory::servers, 0))?;
        Ok(())
    }
}

impl GraphNodePlan {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let plan = crate::class(ruby, module, "GraphNodePlan")?;
        plan.define_method("request_bytes", method!(GraphNodePlan::request_bytes, 0))?;
        plan.define_method("planned", method!(GraphNodePlan::planned, 0))?;
        plan.define_method("basis", method!(GraphNodePlan::basis, 0))?;
        plan.define_method("maximum", method!(GraphNodePlan::maximum, 0))?;
        Ok(())
    }
}

impl GraphNodeOnServer {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let on_server = crate::class(ruby, module, "GraphNodeOnServer")?;
        on_server.define_method("server", method!(GraphNodeOnServer::server, 0))?;
        on_server.define_method("planned", method!(GraphNodeOnServer::planned, 0))?;
        on_server.define_method("holdings", method!(GraphNodeOnServer::holdings, 0))?;
        Ok(())
    }
}

impl GraphNodeHoldings {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let holdings = crate::class(ruby, module, "GraphNodeHoldings")?;
        holdings.define_method("memory", method!(GraphNodeHoldings::memory, 0))?;
        holdings.define_method("held", method!(GraphNodeHoldings::held, 0))?;
        holdings.define_method("own_bytes", method!(GraphNodeHoldings::own_bytes, 0))?;
        holdings.define_method("shared_bytes", method!(GraphNodeHoldings::shared_bytes, 0))?;
        holdings.define_method("limits", method!(GraphNodeHoldings::limits, 0))?;
        holdings.define_method("buffers", method!(GraphNodeHoldings::buffers, 0))?;
        Ok(())
    }
}

impl LimitedUse {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let limited = crate::class(ruby, module, "LimitedUse")?;
        limited.define_method("resource", method!(LimitedUse::resource, 0))?;
        limited.define_method("limit_bytes", method!(LimitedUse::limit_bytes, 0))?;
        limited.define_method("copies", method!(LimitedUse::copies, 0))?;
        limited.define_method("used_bytes", method!(LimitedUse::used_bytes, 0))?;
        limited.define_method("fullest_bytes", method!(LimitedUse::fullest_bytes, 0))?;
        Ok(())
    }
}

impl ConnectorBuffer {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let buffer = crate::class(ruby, module, "ConnectorBuffer")?;
        buffer.define_method("connector", method!(ConnectorBuffer::connector, 0))?;
        buffer.define_method("entity", method!(ConnectorBuffer::entity, 0))?;
        buffer.define_method("buffer", method!(ConnectorBuffer::buffer, 0))?;
        buffer.define_method("held_bytes", method!(ConnectorBuffer::held_bytes, 0))?;
        buffer.define_method("bounded_by", method!(ConnectorBuffer::bounded_by, 0))?;
        buffer.define_method("accounting", method!(ConnectorBuffer::accounting, 0))?;
        buffer.define_method(
            "declared_bound",
            method!(ConnectorBuffer::declared_bound, 0),
        )?;
        buffer.define_method("owner", method!(ConnectorBuffer::owner, 0))?;
        buffer.define_method("owner_count", method!(ConnectorBuffer::owner_count, 0))?;
        buffer.define_method("shared_client", method!(ConnectorBuffer::shared_client, 0))?;
        buffer.define_method("limits", method!(ConnectorBuffer::limits, 0))?;
        Ok(())
    }
}

impl LiveBranches {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let branches = crate::class(ruby, module, "LiveBranches")?;
        branches.define_method("parametrizer", method!(LiveBranches::parametrizer, 0))?;
        branches.define_method("max_branches", method!(LiveBranches::max_branches, 0))?;
        branches.define_method("counted", method!(LiveBranches::counted, 0))?;
        branches.define_method("uncounted", method!(LiveBranches::uncounted, 0))?;
        Ok(())
    }
}

impl UncountedPartitions {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let partitions = crate::class(ruby, module, "UncountedPartitions")?;
        partitions.define_method("reason", method!(UncountedPartitions::reason, 0))?;
        partitions.define_method("partitions", method!(UncountedPartitions::partitions, 0))?;
        partitions.define_method("server", method!(UncountedPartitions::server, 0))?;
        partitions.define_method("detail", method!(UncountedPartitions::detail, 0))?;
        Ok(())
    }
}
