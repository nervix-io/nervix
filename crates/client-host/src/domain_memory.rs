//! Independently retained host access to the memory of a domain's graph: what each graph node asks
//! for, may hold and holds, on every server.
//!
//! Layer: edges.
//! - **Owns.** The report retained apart from its outcome, indexed access to its totals, servers,
//!   graph nodes and live branches, and the enumerations a host reads them with, with their stable
//!   values.
//! - **Depends on.** The verified vocabulary of a domain's memory, which works out every figure that
//!   follows from others, and the host views of planned memory and of a server's room.
//! - **Must not know.** Command text, how a figure is measured or any host language.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns retained domain memory host handles")
)]

use nervix_primitives::sync::Arc;

use crate::memory_warnings::{CrowdedParametrizer, MemoryRoom, PlanBasis, PlannedMemory};

/// A class of physical memory, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum PhysicalMemoryClass {
    /// The RAM of a server.
    Host = 1,
    /// The memory a GPU has of its own.
    Gpu = 2,
}

impl From<nervix_models::PhysicalMemoryClass> for PhysicalMemoryClass {
    fn from(class: nervix_models::PhysicalMemoryClass) -> Self {
        match class {
            nervix_models::PhysicalMemoryClass::Host => Self::Host,
            nervix_models::PhysicalMemoryClass::Gpu => Self::Gpu,
        }
    }
}

/// What a limit of a graph node applies to, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum LimitedResource {
    /// The state of a window, which `MAX STATE SIZE` limits.
    WindowState = 1,
    /// The state an inferencer carries from message to message, which its `STATE SCHEMA` sizes.
    CarriedState = 2,
    /// The linear memory of a WASM guest, which `MAX MEMORY` limits.
    GuestMemory = 3,
    /// The tables of a WASM guest, which `MAX TABLE ELEMENTS` limits.
    GuestTables = 4,
}

impl From<nervix_models::LimitedResource> for LimitedResource {
    fn from(resource: nervix_models::LimitedResource) -> Self {
        match resource {
            nervix_models::LimitedResource::WindowState => Self::WindowState,
            nervix_models::LimitedResource::CarriedState => Self::CarriedState,
            nervix_models::LimitedResource::GuestMemory => Self::GuestMemory,
            nervix_models::LimitedResource::GuestTables => Self::GuestTables,
        }
    }
}

/// Why nobody counted the branches of some partitions, with the stable values every host binding
/// reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum UncountedReason {
    /// No server runs them.
    WithoutServer = 1,
    /// The server that runs them gave no answer.
    Unanswered = 2,
    /// The server that is to run them has yet to install them.
    NotInstalled = 3,
}

/// Bytes the servers measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MeasuredMemory {
    measured: nervix_models::MeasuredMemory,
}

impl MeasuredMemory {
    fn new(measured: nervix_models::MeasuredMemory) -> Self {
        Self { measured }
    }

    pub fn bytes(&self) -> u64 {
        self.measured.known_bytes()
    }

    /// Whether something the figure stands for was not measured, so that more than
    /// [`bytes`](Self::bytes) can be held.
    pub fn at_least(&self) -> bool {
        self.measured.is_partial()
    }
}

/// What is held in one class of physical memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryTotal {
    class: PhysicalMemoryClass,
    held: MeasuredMemory,
}

impl MemoryTotal {
    fn all_of(
        totals: std::collections::BTreeMap<
            nervix_models::PhysicalMemoryClass,
            nervix_models::MeasuredMemory,
        >,
    ) -> Vec<Self> {
        totals
            .into_iter()
            .map(|(class, held)| Self {
                class: class.into(),
                held: MeasuredMemory::new(held),
            })
            .collect()
    }

    pub fn memory_class(&self) -> PhysicalMemoryClass {
        self.class
    }

    pub fn held(&self) -> MeasuredMemory {
        self.held
    }
}

/// One physical memory of a server: its RAM, or the memory of one of its GPUs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalMemory {
    memory: nervix_models::PhysicalMemoryId,
    /// The identifier of the GPU as its driver writes it.
    gpu: Option<String>,
}

impl PhysicalMemory {
    fn new(memory: nervix_models::PhysicalMemoryId) -> Self {
        let gpu = match memory {
            nervix_models::PhysicalMemoryId::HostRam => None,
            nervix_models::PhysicalMemoryId::Gpu(gpu)
            | nervix_models::PhysicalMemoryId::GpuInstance { gpu, instance: _ } => {
                Some(gpu.to_string())
            }
        };
        Self { memory, gpu }
    }

    pub fn memory_class(&self) -> PhysicalMemoryClass {
        self.memory.class().into()
    }

    /// The identifier of the GPU, or `None` for the RAM of the server.
    pub fn gpu(&self) -> Option<&str> {
        self.gpu.as_deref()
    }

    /// The number of the instance when the GPU is divided into instances with memory of their own.
    pub fn gpu_instance(&self) -> Option<u32> {
        match self.memory {
            nervix_models::PhysicalMemoryId::GpuInstance { gpu: _, instance } => Some(instance),
            nervix_models::PhysicalMemoryId::HostRam | nervix_models::PhysicalMemoryId::Gpu(_) => {
                None
            }
        }
    }
}

/// What the domain holds in one physical memory of a server, every allocation once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldInMemory {
    memory: PhysicalMemory,
    held: MeasuredMemory,
}

impl HeldInMemory {
    pub fn memory(&self) -> &PhysicalMemory {
        &self.memory
    }

    pub fn held(&self) -> MeasuredMemory {
        self.held
    }
}

/// What a server measured of its own memory and of the domain's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerReading {
    held_bytes: u64,
    data_limit_bytes: u64,
    room: MemoryRoom,
    memories: Vec<HeldInMemory>,
}

impl ServerReading {
    /// What the server holds for all of its domains together.
    pub fn held_bytes(&self) -> u64 {
        self.held_bytes
    }

    /// The limit on what the server's graphs hold.
    pub fn data_limit_bytes(&self) -> u64 {
        self.data_limit_bytes
    }

    /// The room the server has for more memory.
    pub fn room(&self) -> &MemoryRoom {
        &self.room
    }

    /// What this domain holds in each memory of the server, its RAM first.
    pub fn memories(&self) -> &[HeldInMemory] {
        &self.memories
    }
}

/// A server that runs a part of the graph or holds something for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerMemory {
    server: nervix_models::ClusterNodeName,
    answer: ServerAnswer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ServerAnswer {
    Reading(ServerReading),
    Unavailable { reason: String },
}

impl ServerMemory {
    fn new(
        server: &nervix_models::ClusterNodeName,
        memory: &nervix_models::ServerDomainMemory,
    ) -> Self {
        let answer = match memory {
            nervix_models::ServerDomainMemory::Reported { node, holdings } => {
                let mut memories = Vec::new();
                for held in &holdings.memories {
                    memories.push(HeldInMemory {
                        memory: PhysicalMemory::new(held.memory),
                        held: MeasuredMemory::new(held.measured),
                    });
                }
                ServerAnswer::Reading(ServerReading {
                    held_bytes: node.held.total_bytes,
                    data_limit_bytes: node.data_limit_bytes.get(),
                    room: MemoryRoom::new(node.room()),
                    memories,
                })
            }
            // Each graph node it keeps a replica of lists it as a server without holdings.
            nervix_models::ServerDomainMemory::Unavailable {
                reason,
                replicas: _,
            } => ServerAnswer::Unavailable {
                reason: reason.clone(),
            },
        };
        Self {
            server: server.clone(),
            answer,
        }
    }

    pub fn server(&self) -> &str {
        self.server.as_str()
    }

    /// What the server answered, or `None` when it gave no answer.
    pub fn reading(&self) -> Option<&ServerReading> {
        match &self.answer {
            ServerAnswer::Reading(reading) => Some(reading),
            ServerAnswer::Unavailable { reason: _ } => None,
        }
    }

    /// Why the server gave no answer, or `None` when it did.
    pub fn unavailable(&self) -> Option<&str> {
        match &self.answer {
            ServerAnswer::Reading(_) => None,
            ServerAnswer::Unavailable { reason } => Some(reason),
        }
    }
}

/// What is planned for a graph node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphNodePlan {
    request_bytes: Option<u64>,
    planned: PlannedMemory,
    basis: PlanBasis,
    maximum: PlannedMemory,
}

impl GraphNodePlan {
    fn new(plan: &nervix_models::NodeMemoryPlan) -> Self {
        Self {
            request_bytes: plan.request().map(|request| request.bytes().get()),
            planned: PlannedMemory::new(plan.planned()),
            basis: plan.basis().into(),
            maximum: PlannedMemory::new(plan.maximum()),
        }
    }

    /// The `MEMORY REQUEST` of each copy the graph node runs, or `None` when it declares none.
    pub fn request_bytes(&self) -> Option<u64> {
        self.request_bytes
    }

    /// What is planned for all copies the graph node can run.
    pub fn planned(&self) -> PlannedMemory {
        self.planned
    }

    pub fn basis(&self) -> PlanBasis {
        self.basis
    }

    /// The most all of those copies can hold by the limits the graph declares.
    pub fn maximum(&self) -> PlannedMemory {
        self.maximum
    }
}

/// A limit of a graph node beside what the copies that run now use of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitedUse {
    limited: nervix_models::LimitedUse,
}

impl LimitedUse {
    pub fn resource(&self) -> LimitedResource {
        self.limited.resource.into()
    }

    /// The most one copy may use.
    pub fn limit_bytes(&self) -> u64 {
        self.limited.limit_bytes
    }

    /// The copies that run now, one for each branch or one for the whole graph node.
    pub fn copies(&self) -> u64 {
        self.limited.copies
    }

    /// What all of these copies use together.
    pub fn used_bytes(&self) -> u64 {
        self.limited.used_bytes
    }

    /// What the fullest of them uses.
    pub fn fullest_bytes(&self) -> u64 {
        self.limited.fullest_bytes
    }
}

/// A buffer between an external system and an ingestor or emitter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectorBuffer {
    buffer: nervix_models::BufferMemory,
}

impl ConnectorBuffer {
    /// The connector as Plexus names it, such as `PULSAR`.
    pub fn connector(&self) -> &str {
        &self.buffer.connector
    }

    /// The connector's entity as Plexus names it, such as `TOPIC`.
    pub fn entity(&self) -> &str {
        &self.buffer.entity
    }

    /// The name of the buffer, such as `receive_queue`.
    pub fn buffer(&self) -> &str {
        &self.buffer.buffer
    }

    /// The bytes in the buffer, or `None` when nobody measures it.
    pub fn held_bytes(&self) -> Option<u64> {
        self.buffer.measurement.bytes()
    }

    /// What bounds a buffer nobody measures, in words. A bound is no measurement, and some count
    /// messages rather than bytes. `None` for a measured buffer.
    pub fn bounded_by(&self) -> Option<&str> {
        matches!(
            self.buffer.measurement,
            nervix_models::BufferMeasurement::Unknown
        )
        .then_some(self.declared_bound())
    }

    /// How the bytes in the buffer are accounted for.
    pub fn accounting(&self) -> &'static str {
        self.buffer.measurement.state()
    }

    /// The declared bound, including conditions a numeric limit does not express.
    pub fn declared_bound(&self) -> &str {
        &self.buffer.bound
    }

    /// The buffer's physical owner and its observed count on the reporting server.
    pub fn owners(&self) -> &nervix_models::BufferOwners {
        &self.buffer.owners
    }

    /// Configured quantities in their original units and scopes.
    pub fn limits(&self) -> &[nervix_models::BufferLimit] {
        &self.buffer.limits
    }
}

/// What a graph node holds in one physical memory of a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeHoldings {
    memory: PhysicalMemory,
    held: MeasuredMemory,
    own_bytes: u64,
    shared_bytes: u64,
    limits: Vec<LimitedUse>,
    buffers: Vec<ConnectorBuffer>,
}

impl GraphNodeHoldings {
    fn new(held: &nervix_models::GraphNodeHoldings) -> Self {
        let mut limits = Vec::new();
        for limited in &held.holdings.limited {
            limits.push(LimitedUse {
                limited: limited.clone(),
            });
        }
        let mut buffers = Vec::new();
        for buffer in &held.holdings.buffers {
            buffers.push(ConnectorBuffer {
                buffer: buffer.clone(),
            });
        }
        Self {
            memory: PhysicalMemory::new(held.memory),
            held: MeasuredMemory::new(held.holdings.measured()),
            own_bytes: held.holdings.own_bytes,
            shared_bytes: held.holdings.shared_bytes,
            limits,
            buffers,
        }
    }

    pub fn memory(&self) -> &PhysicalMemory {
        &self.memory
    }

    /// Everything the graph node holds there, its own memory and what it shares.
    pub fn held(&self) -> MeasuredMemory {
        self.held
    }

    /// The memory only this graph node holds.
    pub fn own_bytes(&self) -> u64 {
        self.own_bytes
    }

    /// The messages the graph node holds by reference. Every graph node that holds one shows its
    /// bytes here, while the server and the domain count them once.
    pub fn shared_bytes(&self) -> u64 {
        self.shared_bytes
    }

    /// Each limit the graph node's statement declares, beside its use.
    pub fn limits(&self) -> &[LimitedUse] {
        &self.limits
    }

    /// The buffers of the graph node's connector. The bytes of a measured one are a part of
    /// [`own_bytes`](Self::own_bytes).
    pub fn buffers(&self) -> &[ConnectorBuffer] {
        &self.buffers
    }
}

/// A graph node on one server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeOnServer {
    server: nervix_models::ClusterNodeName,
    planned: Option<PlannedMemory>,
    holdings: Option<Vec<GraphNodeHoldings>>,
}

impl GraphNodeOnServer {
    fn new(
        server: &nervix_models::ClusterNodeName,
        on_server: &nervix_models::GraphNodeOnServer<'_>,
    ) -> Self {
        let holdings = match &on_server.held {
            nervix_models::HeldOnServer::Reported(rows) => {
                let mut holdings = Vec::new();
                for row in rows {
                    holdings.push(GraphNodeHoldings::new(row));
                }
                Some(holdings)
            }
            nervix_models::HeldOnServer::NotKnown => None,
        };
        Self {
            server: server.clone(),
            planned: on_server.planned.map(PlannedMemory::new),
            holdings,
        }
    }

    pub fn server(&self) -> &str {
        self.server.as_str()
    }

    /// What is planned for the units the server runs, or `None` when it is to run none, and keeps a
    /// replica or only still holds something.
    pub fn planned(&self) -> Option<PlannedMemory> {
        self.planned
    }

    /// What the graph node holds in each memory of the server, its RAM first, or `None` when the
    /// server gave no answer. An empty list is a measured nothing.
    pub fn holdings(&self) -> Option<&[GraphNodeHoldings]> {
        self.holdings.as_deref()
    }
}

/// A graph node over all of its servers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeMemory {
    node: nervix_models::NodeRef,
    plan: Option<GraphNodePlan>,
    totals: Vec<MemoryTotal>,
    servers: Vec<GraphNodeOnServer>,
}

impl GraphNodeMemory {
    fn new(memory: &nervix_models::GraphNodeMemory<'_>) -> Self {
        let mut servers = Vec::new();
        for (server, on_server) in &memory.servers {
            servers.push(GraphNodeOnServer::new(server, on_server));
        }
        Self {
            node: memory.node.clone(),
            plan: memory.plan.map(GraphNodePlan::new),
            totals: MemoryTotal::all_of(memory.totals()),
            servers,
        }
    }

    /// The graph node's kind, as Plexus names it, such as `DEDUPLICATOR`.
    pub fn entity_kind(&self) -> &'static str {
        self.node.kind.keyword_phrase()
    }

    pub fn entity(&self) -> &str {
        self.node.identifier.as_str()
    }

    /// `None` for a graph node that nothing is planned for, such as a parametrizer, and for one that
    /// has left the graph while a server still holds something for it.
    pub fn plan(&self) -> Option<&GraphNodePlan> {
        self.plan.as_ref()
    }

    /// What the graph node holds on its servers together in each class of memory, RAM first.
    pub fn totals(&self) -> &[MemoryTotal] {
        &self.totals
    }

    /// Every server that runs a part of the graph node or holds something for it, in name order.
    pub fn servers(&self) -> &[GraphNodeOnServer] {
        &self.servers
    }
}

/// Partitions whose branches nobody counted, for one reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UncountedPartitions {
    uncounted: nervix_models::UncountedPartitions,
}

impl UncountedPartitions {
    pub fn reason(&self) -> UncountedReason {
        match &self.uncounted.because {
            nervix_models::Uncounted::WithoutServer => UncountedReason::WithoutServer,
            nervix_models::Uncounted::Unanswered { .. } => UncountedReason::Unanswered,
            nervix_models::Uncounted::NotInstalled { .. } => UncountedReason::NotInstalled,
        }
    }

    pub fn partitions(&self) -> u64 {
        self.uncounted.partitions.get()
    }

    /// The server they are on, or `None` when they have none.
    pub fn server(&self) -> Option<&str> {
        match &self.uncounted.because {
            nervix_models::Uncounted::WithoutServer => None,
            nervix_models::Uncounted::Unanswered { server, reason: _ }
            | nervix_models::Uncounted::NotInstalled { server } => Some(server.as_str()),
        }
    }

    /// Why that server gave no answer, in words. `None` for every other reason.
    pub fn detail(&self) -> Option<&str> {
        match &self.uncounted.because {
            nervix_models::Uncounted::Unanswered { server: _, reason } => Some(reason),
            nervix_models::Uncounted::WithoutServer
            | nervix_models::Uncounted::NotInstalled { server: _ } => None,
        }
    }
}

/// The branches that live under a parametrizer beside the most it allows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveBranches {
    parametrizer: nervix_models::ParametrizerName,
    max_branches: u64,
    counted: Option<u64>,
    uncounted: Vec<UncountedPartitions>,
}

impl LiveBranches {
    fn new(branches: &nervix_models::LiveBranches) -> Self {
        let mut of_partitions = Vec::new();
        let counted = match &branches.count {
            nervix_models::LiveBranchCount::Stopped => None,
            nervix_models::LiveBranchCount::Running { counted, uncounted } => {
                for uncounted in uncounted {
                    of_partitions.push(UncountedPartitions {
                        uncounted: uncounted.clone(),
                    });
                }
                Some(*counted)
            }
        };
        Self {
            parametrizer: branches.parametrizer.clone(),
            max_branches: branches.max_branches.get(),
            counted,
            uncounted: of_partitions,
        }
    }

    pub fn parametrizer(&self) -> &str {
        self.parametrizer.as_str()
    }

    pub fn max_branches(&self) -> u64 {
        self.max_branches
    }

    /// The branches of every partition that was counted, or `None` while the domain is stopped and
    /// runs none.
    pub fn counted(&self) -> Option<u64> {
        self.counted
    }

    /// The partitions nobody counted. While there are any, more branches can live than
    /// [`counted`](Self::counted).
    pub fn uncounted(&self) -> &[UncountedPartitions] {
        &self.uncounted
    }
}

/// The memory of a domain's graph on every server, beside what is planned for it.
#[derive(Debug, Clone)]
pub struct DomainMemory {
    captured: Arc<CapturedDomainMemory>,
}

/// The report in the order its text has, which host indexes address.
#[derive(Debug)]
struct CapturedDomainMemory {
    totals: Vec<MemoryTotal>,
    servers: Vec<ServerMemory>,
    graph_nodes: Vec<GraphNodeMemory>,
    branches: Vec<LiveBranches>,
    crowded: Vec<CrowdedParametrizer>,
}

impl DomainMemory {
    pub(crate) fn new(memory: &nervix_models::DomainMemory) -> Self {
        let mut servers = Vec::new();
        for (server, on_server) in &memory.servers {
            servers.push(ServerMemory::new(server, on_server));
        }
        let graph_nodes = memory
            .graph_nodes()
            .iter()
            .map(GraphNodeMemory::new)
            .collect();
        let branches = memory.branches.iter().map(LiveBranches::new).collect();
        let crowded = memory
            .crowded
            .iter()
            .cloned()
            .map(CrowdedParametrizer::new)
            .collect();
        Self {
            captured: Arc::new(CapturedDomainMemory {
                totals: MemoryTotal::all_of(memory.totals()),
                servers,
                graph_nodes,
                branches,
                crowded,
            }),
        }
    }

    /// What the domain holds on all of its servers together in each class of memory, RAM first.
    pub fn totals(&self) -> &[MemoryTotal] {
        &self.captured.totals
    }

    /// Every server that runs a part of the graph or holds something for it, in name order.
    pub fn servers(&self) -> &[ServerMemory] {
        &self.captured.servers
    }

    /// Every graph node with a plan, in the order the graph is planned, and then every other one a
    /// server holds something for.
    pub fn graph_nodes(&self) -> &[GraphNodeMemory] {
        &self.captured.graph_nodes
    }

    /// The live branches of each parametrizer, in name order.
    pub fn branches(&self) -> &[LiveBranches] {
        &self.captured.branches
    }

    /// The parametrizers whose input has more partitions than `MAX BRANCHES`, in name order.
    pub fn crowded(&self) -> &[CrowdedParametrizer] {
        &self.captured.crowded
    }
}
