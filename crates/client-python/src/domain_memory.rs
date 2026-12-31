//! Python access to the independently retained memory report of a domain's graph.
//!
//! Layer: edges.
//! - **Owns.** Read-only Python views of what a graph and each of its graph nodes hold on every
//!   server, beside what is planned for them.
//! - **Depends on.** The shared host view and PyO3.
//! - **Must not know.** Command text, or how a figure is measured or planned.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a domain's memory report to Python")
)]

use nervix_client_host as host;
use pyo3::prelude::*;

use crate::{
    enums::{LimitedResource, PhysicalMemoryClass, PlanBasis, UncountedReason},
    memory_warnings::{CrowdedParametrizer, MemoryRoom, PlannedMemory},
};

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<DomainMemory>()?;
    module.add_class::<MemoryTotal>()?;
    module.add_class::<MeasuredMemory>()?;
    module.add_class::<ServerMemory>()?;
    module.add_class::<ServerReading>()?;
    module.add_class::<HeldInMemory>()?;
    module.add_class::<PhysicalMemory>()?;
    module.add_class::<GraphNodeMemory>()?;
    module.add_class::<GraphNodePlan>()?;
    module.add_class::<GraphNodeOnServer>()?;
    module.add_class::<GraphNodeHoldings>()?;
    module.add_class::<LimitedUse>()?;
    module.add_class::<ConnectorBuffer>()?;
    module.add_class::<ConnectorBufferLimit>()?;
    module.add_class::<LiveBranches>()?;
    module.add_class::<UncountedPartitions>()
}

/// The memory of a domain's graph on every server, beside what is planned for it.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct DomainMemory {
    owner: host::DomainMemory,
}

impl DomainMemory {
    pub(crate) fn new(owner: host::DomainMemory) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl DomainMemory {
    /// What the domain holds on all of its servers together in each class of memory, RAM first.
    #[getter]
    fn totals(&self) -> PyResult<Vec<MemoryTotal>> {
        crate::errors::guarded_value(None, || MemoryTotal::all_of(self.owner.totals()))
    }

    /// Every server that runs a part of the graph or holds something for it, in name order.
    #[getter]
    fn servers(&self) -> PyResult<Vec<ServerMemory>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .servers()
                .iter()
                .map(|server| ServerMemory {
                    server: server.clone(),
                })
                .collect()
        })
    }

    /// Every graph node with a plan, in the order the graph is planned, and then every other one a
    /// server holds something for.
    #[getter]
    fn graph_nodes(&self) -> PyResult<Vec<GraphNodeMemory>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .graph_nodes()
                .iter()
                .map(|node| GraphNodeMemory { node: node.clone() })
                .collect()
        })
    }

    /// The live branches of each parametrizer, in name order.
    #[getter]
    fn branches(&self) -> PyResult<Vec<LiveBranches>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .branches()
                .iter()
                .map(|branches| LiveBranches {
                    branches: branches.clone(),
                })
                .collect()
        })
    }

    /// The parametrizers whose input has more partitions than `MAX BRANCHES`, in name order.
    #[getter]
    fn crowded(&self) -> PyResult<Vec<CrowdedParametrizer>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .crowded()
                .iter()
                .cloned()
                .map(CrowdedParametrizer::new)
                .collect()
        })
    }
}

/// What is held in one class of physical memory.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct MemoryTotal {
    total: host::MemoryTotal,
}

impl MemoryTotal {
    fn all_of(totals: &[host::MemoryTotal]) -> Vec<Self> {
        totals.iter().map(|total| Self { total: *total }).collect()
    }
}

#[pymethods]
impl MemoryTotal {
    #[getter]
    fn memory_class(&self) -> PyResult<PhysicalMemoryClass> {
        crate::errors::guarded_value(None, || self.total.memory_class().into())
    }

    #[getter]
    fn held(&self) -> PyResult<MeasuredMemory> {
        crate::errors::guarded_value(None, || MeasuredMemory {
            measured: self.total.held(),
        })
    }
}

/// Bytes the servers measured, only a part of what is held when `at_least` is true.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct MeasuredMemory {
    measured: host::MeasuredMemory,
}

#[pymethods]
impl MeasuredMemory {
    #[getter]
    fn bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.measured.bytes())
    }

    #[getter]
    fn at_least(&self) -> PyResult<bool> {
        crate::errors::guarded_value(None, || self.measured.at_least())
    }
}

/// A server that runs a part of the graph or holds something for it.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct ServerMemory {
    server: host::ServerMemory,
}

#[pymethods]
impl ServerMemory {
    #[getter]
    fn server(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.server.server())
    }

    /// What the server answered, or `None` when it gave no answer.
    #[getter]
    fn reading(&self) -> PyResult<Option<ServerReading>> {
        crate::errors::guarded_value(None, || {
            self.server.reading().map(|reading| ServerReading {
                reading: reading.clone(),
            })
        })
    }

    /// Why the server gave no answer, or `None` when it did.
    #[getter]
    fn unavailable(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.server.unavailable())
    }
}

/// What a server measured of its own memory and of the domain's.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct ServerReading {
    reading: host::ServerReading,
}

#[pymethods]
impl ServerReading {
    /// What the server holds for all of its domains together.
    #[getter]
    fn held_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.reading.held_bytes())
    }

    /// The limit on what the server's graphs hold.
    #[getter]
    fn data_limit_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.reading.data_limit_bytes())
    }

    #[getter]
    fn room(&self) -> PyResult<MemoryRoom> {
        crate::errors::guarded_value(None, || MemoryRoom::new(self.reading.room().clone()))
    }

    /// What this domain holds in each memory of the server, its RAM first.
    #[getter]
    fn memories(&self) -> PyResult<Vec<HeldInMemory>> {
        crate::errors::guarded_value(None, || {
            self.reading
                .memories()
                .iter()
                .map(|held| HeldInMemory { held: held.clone() })
                .collect()
        })
    }
}

/// What the domain holds in one physical memory of a server, every allocation once.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct HeldInMemory {
    held: host::HeldInMemory,
}

#[pymethods]
impl HeldInMemory {
    #[getter]
    fn memory(&self) -> PyResult<PhysicalMemory> {
        crate::errors::guarded_value(None, || PhysicalMemory {
            memory: self.held.memory().clone(),
        })
    }

    #[getter]
    fn held(&self) -> PyResult<MeasuredMemory> {
        crate::errors::guarded_value(None, || MeasuredMemory {
            measured: self.held.held(),
        })
    }
}

/// One physical memory of a server: its RAM, or the memory of one of its GPUs.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct PhysicalMemory {
    memory: host::PhysicalMemory,
}

#[pymethods]
impl PhysicalMemory {
    #[getter]
    fn memory_class(&self) -> PyResult<PhysicalMemoryClass> {
        crate::errors::guarded_value(None, || self.memory.memory_class().into())
    }

    /// The identifier of the GPU, or `None` for the RAM of the server.
    #[getter]
    fn gpu(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.memory.gpu())
    }

    /// The number of the instance when the GPU is divided into instances with memory of their own.
    #[getter]
    fn gpu_instance(&self) -> PyResult<Option<u32>> {
        crate::errors::guarded_value(None, || self.memory.gpu_instance())
    }
}

/// A graph node over all of its servers.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct GraphNodeMemory {
    node: host::GraphNodeMemory,
}

#[pymethods]
impl GraphNodeMemory {
    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.node.entity_kind())
    }

    #[getter]
    fn entity(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.node.entity())
    }

    /// What is planned for the graph node, or `None` when nothing is.
    #[getter]
    fn plan(&self) -> PyResult<Option<GraphNodePlan>> {
        crate::errors::guarded_value(None, || {
            self.node.plan().map(|plan| GraphNodePlan { plan: *plan })
        })
    }

    /// What the graph node holds on its servers together in each class of memory, RAM first.
    #[getter]
    fn totals(&self) -> PyResult<Vec<MemoryTotal>> {
        crate::errors::guarded_value(None, || MemoryTotal::all_of(self.node.totals()))
    }

    /// Every server that runs a part of the graph node or holds something for it, in name order.
    #[getter]
    fn servers(&self) -> PyResult<Vec<GraphNodeOnServer>> {
        crate::errors::guarded_value(None, || {
            self.node
                .servers()
                .iter()
                .map(|on_server| GraphNodeOnServer {
                    on_server: on_server.clone(),
                })
                .collect()
        })
    }
}

/// What is planned for a graph node.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct GraphNodePlan {
    plan: host::GraphNodePlan,
}

#[pymethods]
impl GraphNodePlan {
    /// The `MEMORY REQUEST` of each copy the graph node runs, or `None` when it declares none.
    #[getter]
    fn request_bytes(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.plan.request_bytes())
    }

    /// What is planned for all copies the graph node can run.
    #[getter]
    fn planned(&self) -> PyResult<PlannedMemory> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.plan.planned()))
    }

    #[getter]
    fn basis(&self) -> PyResult<PlanBasis> {
        crate::errors::guarded_value(None, || self.plan.basis().into())
    }

    /// The most all of those copies can hold by the limits the graph declares.
    #[getter]
    fn maximum(&self) -> PyResult<PlannedMemory> {
        crate::errors::guarded_value(None, || PlannedMemory::new(self.plan.maximum()))
    }
}

/// A graph node on one server.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct GraphNodeOnServer {
    on_server: host::GraphNodeOnServer,
}

#[pymethods]
impl GraphNodeOnServer {
    #[getter]
    fn server(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.on_server.server())
    }

    /// What is planned for the part of the graph node the server runs, or `None` when it is to run
    /// none, and keeps a replica or only still holds something.
    #[getter]
    fn planned(&self) -> PyResult<Option<PlannedMemory>> {
        crate::errors::guarded_value(None, || self.on_server.planned().map(PlannedMemory::new))
    }

    /// What the graph node holds in each memory of the server, its RAM first, or `None` when the
    /// server gave no answer. An empty list is a measured nothing.
    #[getter]
    fn holdings(&self) -> PyResult<Option<Vec<GraphNodeHoldings>>> {
        crate::errors::guarded_value(None, || {
            self.on_server.holdings().map(|holdings| {
                holdings
                    .iter()
                    .map(|holdings| GraphNodeHoldings {
                        holdings: holdings.clone(),
                    })
                    .collect()
            })
        })
    }
}

/// What a graph node holds in one physical memory of a server.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct GraphNodeHoldings {
    holdings: host::GraphNodeHoldings,
}

#[pymethods]
impl GraphNodeHoldings {
    #[getter]
    fn memory(&self) -> PyResult<PhysicalMemory> {
        crate::errors::guarded_value(None, || PhysicalMemory {
            memory: self.holdings.memory().clone(),
        })
    }

    /// Everything the graph node holds there, its own memory and what it shares.
    #[getter]
    fn held(&self) -> PyResult<MeasuredMemory> {
        crate::errors::guarded_value(None, || MeasuredMemory {
            measured: self.holdings.held(),
        })
    }

    /// The memory only this graph node holds.
    #[getter]
    fn own_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.holdings.own_bytes())
    }

    /// The messages the graph node holds by reference, which the domain counts once.
    #[getter]
    fn shared_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.holdings.shared_bytes())
    }

    #[getter]
    fn limits(&self) -> PyResult<Vec<LimitedUse>> {
        crate::errors::guarded_value(None, || {
            self.holdings
                .limits()
                .iter()
                .map(|limited| LimitedUse {
                    limited: limited.clone(),
                })
                .collect()
        })
    }

    #[getter]
    fn buffers(&self) -> PyResult<Vec<ConnectorBuffer>> {
        crate::errors::guarded_value(None, || {
            self.holdings
                .buffers()
                .iter()
                .map(|buffer| ConnectorBuffer {
                    buffer: buffer.clone(),
                })
                .collect()
        })
    }
}

/// A limit of a graph node beside what the copies that run now use of it.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct LimitedUse {
    limited: host::LimitedUse,
}

#[pymethods]
impl LimitedUse {
    #[getter]
    fn resource(&self) -> PyResult<LimitedResource> {
        crate::errors::guarded_value(None, || self.limited.resource().into())
    }

    /// The most one copy may use.
    #[getter]
    fn limit_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.limited.limit_bytes())
    }

    /// The copies that run now, one for each branch or one for the whole graph node.
    #[getter]
    fn copies(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.limited.copies())
    }

    /// What all of these copies use together.
    #[getter]
    fn used_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.limited.used_bytes())
    }

    /// What the fullest of them uses.
    #[getter]
    fn fullest_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.limited.fullest_bytes())
    }
}

/// A buffer between an external system and an ingestor or emitter.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct ConnectorBuffer {
    buffer: host::ConnectorBuffer,
}

#[pymethods]
impl ConnectorBuffer {
    #[getter]
    fn connector(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.buffer.connector())
    }

    #[getter]
    fn entity(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.buffer.entity())
    }

    #[getter]
    fn buffer(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.buffer.buffer())
    }

    /// The bytes in the buffer, or `None` when nobody measures it.
    #[getter]
    fn held_bytes(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.buffer.held_bytes())
    }

    /// What bounds a buffer nobody measures, in words, or `None` for a measured one.
    #[getter]
    fn bounded_by(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.buffer.bounded_by())
    }

    #[getter]
    fn accounting(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.buffer.accounting())
    }

    #[getter]
    fn declared_bound(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.buffer.declared_bound())
    }

    #[getter]
    fn owner(&self) -> PyResult<String> {
        crate::errors::guarded_value(None, || self.buffer.owners().kind().to_string())
    }

    #[getter]
    fn owner_count(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.buffer.owners().count())
    }

    #[getter]
    fn shared_client(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || {
            self.buffer.owners().client().map(|name| name.as_str())
        })
    }

    #[getter]
    fn limits(&self) -> PyResult<Vec<ConnectorBufferLimit>> {
        crate::errors::guarded_value(None, || {
            self.buffer
                .limits()
                .iter()
                .map(|limit| ConnectorBufferLimit { limit: *limit })
                .collect()
        })
    }
}

/// A connector buffer's configured limit in its declared unit and scope.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct ConnectorBufferLimit {
    limit: host::ConnectorBufferLimit,
}

#[pymethods]
impl ConnectorBufferLimit {
    #[getter]
    fn amount(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.limit.amount)
    }

    #[getter]
    fn unit(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.limit.unit.as_ref())
    }

    #[getter]
    fn scope(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.limit.scope.as_ref())
    }
}

/// The branches that live under a parametrizer beside the most it allows.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct LiveBranches {
    branches: host::LiveBranches,
}

#[pymethods]
impl LiveBranches {
    #[getter]
    fn parametrizer(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.branches.parametrizer())
    }

    #[getter]
    fn max_branches(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.branches.max_branches())
    }

    /// The branches that were counted, or `None` while the domain is stopped and runs none.
    #[getter]
    fn counted(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.branches.counted())
    }

    #[getter]
    fn uncounted(&self) -> PyResult<Vec<UncountedPartitions>> {
        crate::errors::guarded_value(None, || {
            self.branches
                .uncounted()
                .iter()
                .map(|partitions| UncountedPartitions {
                    partitions: partitions.clone(),
                })
                .collect()
        })
    }
}

/// Partitions whose branches nobody counted, for one reason.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct UncountedPartitions {
    partitions: host::UncountedPartitions,
}

#[pymethods]
impl UncountedPartitions {
    #[getter]
    fn reason(&self) -> PyResult<UncountedReason> {
        crate::errors::guarded_value(None, || self.partitions.reason().into())
    }

    #[getter]
    fn partitions(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.partitions.partitions())
    }

    /// The server they are on, or `None` when they have none.
    #[getter]
    fn server(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.partitions.server())
    }

    /// Why that server gave no answer, in words, or `None` for every other reason.
    #[getter]
    fn detail(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.partitions.detail())
    }
}
