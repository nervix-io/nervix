//! What a domain's graph holds in memory now, on each server and on all of them, beside what is
//! planned for it.
//!
//! Layer: vocabulary.
//! - **Owns.** What a unit and a graph node hold in one physical memory of a server, with the limits
//!   and the connector buffers in it, what the domain holds there, how much of either was measured,
//!   the branches that live in the domain, and the figures that follow for a graph node, a server
//!   and the cluster.
//! - **Depends on.** Node, parametrizer and server names, physical memories, the memory plan of a
//!   graph node and the memory reading of a server.
//! - **Must not know.** How bytes are counted, which holders share an allocation, how a server is
//!   asked, or which statement shows the report.
//!
//! A report keeps what each server answered and the plans the answers stand beside. Every figure
//! that follows from those is worked out when it is read, so a report cannot contradict itself. A
//! measured figure never stands in for a planned one or the reverse: each has a type of its own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU64,
};

use meticulous::OptionExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::Serialize;

use crate::{
    BufferCounting, ByteSize, ClusterNodeName, ConnectorKind, CrowdedParametrizer, DeclaredBounds,
    EmitterEntityCapabilities, EmitterEntityKind, IngestorEntityCapabilities, IngestorEntityKind,
    NodeMemoryPlan, NodeMemoryReading, NodeRef, NodeUnitRef, ParametrizerName, PhysicalMemoryClass,
    PhysicalMemoryId, PlannedMemory,
};

mod text;

pub use text::DomainMemoryLine;

/// Bytes that were measured.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MeasuredMemory {
    /// Everything the figure stands for was measured.
    Exactly(u64),
    /// Something the figure stands for was not measured, so there is this much or more.
    AtLeast(u64),
}

impl MeasuredMemory {
    pub const NOTHING: Self = Self::Exactly(0);

    /// The bytes that were measured.
    pub const fn known_bytes(self) -> u64 {
        match self {
            Self::Exactly(bytes) | Self::AtLeast(bytes) => bytes,
        }
    }

    /// Whether the measured bytes are only a part of what the figure stands for.
    pub const fn is_partial(self) -> bool {
        match self {
            Self::Exactly(_) => false,
            Self::AtLeast(_) => true,
        }
    }

    pub fn plus(self, other: Self) -> Self {
        let bytes = self
            .known_bytes()
            .checked_add(other.known_bytes())
            .assured("the servers of a cluster hold fewer than 2^64 bytes in all");
        if self.is_partial() || other.is_partial() {
            Self::AtLeast(bytes)
        } else {
            Self::Exactly(bytes)
        }
    }

    /// This figure with something it stands for left out.
    pub fn with_a_gap(self) -> Self {
        Self::AtLeast(self.known_bytes())
    }
}

impl fmt::Display for MeasuredMemory {
    /// The figure for a person who compares it with a plan or a limit. A long one is rounded up,
    /// and one that is only a part is rounded down, so that it stays one.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exactly(bytes) => ByteSize(*bytes).rounded_up().fmt(formatter),
            Self::AtLeast(bytes) => {
                write!(formatter, "at least {}", ByteSize(*bytes).rounded_down())
            }
        }
    }
}

/// A part of what a graph node holds that has a limit of its own in each running copy.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum LimitedResource {
    /// The rows a window retains and what it keeps to aggregate them, by its `MAX STATE SIZE`.
    WindowState,
    /// The tensors an inferencer carries from message to message, by the shapes it declares.
    CarriedState,
    /// The linear memory of a WASM guest, by its `MAX MEMORY`.
    GuestMemory,
    /// The tables of a WASM guest, by its `MAX TABLE ELEMENTS`.
    GuestTables,
}

impl LimitedResource {
    /// The name a metric label gives the resource. State has one name whatever keeps it, because
    /// the kind of the graph node already tells what the state is.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WindowState | Self::CarriedState => "state",
            Self::GuestMemory => "guest_memory",
            Self::GuestTables => "guest_tables",
        }
    }
}

/// How the running copies of a graph node on one server use a resource that each has a limit for.
/// The copies take what the graph node itself counts against the limit. A window also sets room
/// aside there, so it can take more than it holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct LimitedUse {
    pub resource: LimitedResource,
    /// The most one running copy may take of it.
    pub limit_bytes: u64,
    /// How many copies run now.
    pub copies: u64,
    /// What all of them take.
    pub used_bytes: u64,
    /// What the fullest of them takes, which is the figure to hold against the limit.
    pub fullest_bytes: u64,
}

impl LimitedUse {
    /// Adds what other copies of the same graph node use of the same resource.
    fn absorb(&mut self, other: &Self) {
        let fit = "the running copies of a graph node hold fewer than 2^64 bytes in all";
        self.copies = self.copies.checked_add(other.copies).assured(fit);
        self.used_bytes = self.used_bytes.checked_add(other.used_bytes).assured(fit);
        self.fullest_bytes = self.fullest_bytes.max(other.fullest_bytes);
        self.limit_bytes = self.limit_bytes.max(other.limit_bytes);
    }
}

/// What is known about the bytes in one connector buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum BufferMeasurement {
    /// Nervix counts them. A buffer that holds nothing counts zero.
    Measured { bytes: u64 },
    /// No owner reports a byte measurement for this buffer.
    Unknown,
    /// The bytes count for the ingestor or emitter as a whole.
    IncludedInNode,
    /// The listener belongs to the physical server and serves more than one domain.
    SharedListener,
    /// The buffer holds only control information or durable data outside this memory report.
    NoData,
}

impl BufferMeasurement {
    pub const fn state(self) -> &'static str {
        match self {
            Self::Measured { .. } => "measured",
            Self::Unknown => "unknown",
            Self::IncludedInNode => "included_in_node",
            Self::SharedListener => "shared_listener",
            Self::NoData => "no_graph_data",
        }
    }

    pub const fn bytes(self) -> Option<u64> {
        match self {
            Self::Measured { bytes } => Some(bytes),
            _ => None,
        }
    }
}

/// Which live instances can hold a connector buffer on the servers being reported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum BufferOwners {
    Independent {
        kind: crate::BufferOwner,
        count: Option<u64>,
    },
    SharedClient {
        client: crate::ClientName,
        pools: Option<u64>,
    },
}

impl BufferOwners {
    pub fn kind(&self) -> crate::BufferOwner {
        match self {
            Self::Independent { kind, .. } => *kind,
            Self::SharedClient { .. } => crate::BufferOwner::ClientPool,
        }
    }

    pub fn count(&self) -> Option<u64> {
        match self {
            Self::Independent { count, .. } => *count,
            Self::SharedClient { pools, .. } => *pools,
        }
    }

    pub fn client(&self) -> Option<&crate::ClientName> {
        match self {
            Self::Independent { .. } => None,
            Self::SharedClient { client, .. } => Some(client),
        }
    }
}

/// Numeric observations and limits for one declared buffer.
pub struct BufferReading {
    pub bytes: u64,
    pub owners: BufferOwners,
    pub limits: Vec<crate::BufferLimit>,
}

/// A buffer an ingestor's or emitter's connector keeps between its external system and the graph.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct BufferMemory {
    /// The connector and its entity, as every rendering and metric label names them.
    pub connector: String,
    pub entity: String,
    /// The name the entity's declaration gives the buffer.
    pub buffer: String,
    pub measurement: BufferMeasurement,
    /// What limits the buffer, including conditional bounds that have no current number.
    pub bound: String,
    pub owners: BufferOwners,
    pub limits: Vec<crate::BufferLimit>,
}

impl BufferMemory {
    /// What is known about the buffers of an ingestor's connector.
    pub fn of_ingestor(
        kind: IngestorEntityKind,
        read: impl FnMut(&crate::DeclaredBuffer) -> BufferReading,
    ) -> Vec<Self> {
        let bounds = IngestorEntityCapabilities::of(kind).bounds;
        Self::of_entity(kind.connector(), kind.entity_keyword(), &bounds, read)
    }

    /// What is known about the buffers of an emitter's connector.
    pub fn of_emitter(
        kind: EmitterEntityKind,
        read: impl FnMut(&crate::DeclaredBuffer) -> BufferReading,
    ) -> Vec<Self> {
        let bounds = EmitterEntityCapabilities::of(kind).bounds;
        Self::of_entity(kind.connector(), kind.entity_keyword(), &bounds, read)
    }

    /// Every declared buffer, in the order data passes through it. Accounting states say whether
    /// the bytes can be read here, are included elsewhere or hold no graph data.
    fn of_entity(
        connector: ConnectorKind,
        entity: &str,
        bounds: &DeclaredBounds,
        mut read: impl FnMut(&crate::DeclaredBuffer) -> BufferReading,
    ) -> Vec<Self> {
        let mut buffers: Vec<BufferMemory> = Vec::new();
        for declared in bounds.buffers {
            let BufferReading {
                bytes,
                owners,
                limits,
            } = read(declared);
            let bound = declared.bound.capacity_in_words();
            // A declaration can describe several limits on the same storage. Read its bytes and
            // owner count once, and retain each separate quantity.
            if let Some(buffer) = buffers
                .iter_mut()
                .find(|buffer| buffer.buffer == declared.name.as_str())
            {
                for limit in limits {
                    if !buffer.limits.contains(&limit) {
                        buffer.limits.push(limit);
                    }
                }
                if buffer.bound != bound {
                    buffer.bound.push_str(" and ");
                    buffer.bound.push_str(&bound);
                }
                continue;
            }
            let measurement = match declared.counting {
                BufferCounting::Measured => BufferMeasurement::Measured { bytes },
                BufferCounting::Unknown => BufferMeasurement::Unknown,
                BufferCounting::WithHolder => BufferMeasurement::IncludedInNode,
                BufferCounting::SharedListener => BufferMeasurement::SharedListener,
                BufferCounting::NoData => BufferMeasurement::NoData,
            };
            buffers.push(Self {
                connector: connector.to_string(),
                entity: entity.to_owned(),
                buffer: declared.name.to_string(),
                measurement,
                bound,
                owners,
                limits,
            });
        }
        buffers
    }

    fn is_same_buffer(&self, other: &Self) -> bool {
        self.connector == other.connector
            && self.entity == other.entity
            && self.buffer == other.buffer
            && self.owners.client() == other.owners.client()
            && self.owners.kind() == other.owners.kind()
    }

    /// Adds what the same buffer of another unit holds. Together they are known only when both are.
    fn absorb(&mut self, other: &Self, same_server: bool) {
        match (&mut self.owners, &other.owners) {
            (
                BufferOwners::Independent { kind, count },
                BufferOwners::Independent { count: more, .. },
            ) => {
                *count = count.zip(*more).map(|(count, more)| {
                    if same_server && *kind == crate::BufferOwner::Listener {
                        count.max(more)
                    } else {
                        count
                            .checked_add(more)
                            .assured("a report has fewer than 2^64 owners")
                    }
                });
            }
            (
                BufferOwners::SharedClient { pools, .. },
                BufferOwners::SharedClient { pools: more, .. },
            ) => {
                if same_server {
                    return;
                }
                *pools = pools.zip(*more).map(|(pools, more)| {
                    pools
                        .checked_add(more)
                        .assured("a report has fewer than 2^64 pools")
                });
            }
            _ => {}
        }
        self.limits.retain(|limit| other.limits.contains(limit));
        self.measurement = match (&self.measurement, &other.measurement) {
            (
                BufferMeasurement::Measured { bytes },
                BufferMeasurement::Measured { bytes: others },
            ) => BufferMeasurement::Measured {
                bytes: bytes
                    .checked_add(*others)
                    .assured("the buffers of one connector hold fewer than 2^64 bytes in all"),
            },
            (BufferMeasurement::Unknown, _) | (_, BufferMeasurement::Unknown) => {
                BufferMeasurement::Unknown
            }
            (BufferMeasurement::Measured { bytes }, _)
            | (_, BufferMeasurement::Measured { bytes }) => {
                BufferMeasurement::Measured { bytes: *bytes }
            }
            (BufferMeasurement::IncludedInNode, _) | (_, BufferMeasurement::IncludedInNode) => {
                BufferMeasurement::IncludedInNode
            }
            (BufferMeasurement::SharedListener, _) | (_, BufferMeasurement::SharedListener) => {
                BufferMeasurement::SharedListener
            }
            (BufferMeasurement::NoData, BufferMeasurement::NoData) => BufferMeasurement::NoData,
        };
    }

    const fn is_unknown(&self) -> bool {
        matches!(self.measurement, BufferMeasurement::Unknown)
    }
}

/// What a graph node holds: its own memory, and memory it keeps that others may keep too.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct NodeHoldings {
    /// What nothing else holds: its running parts, its private state, the buffers of its connector
    /// that are counted, and the room its work has reserved.
    pub own_bytes: u64,
    /// What it keeps by reference, such as the batches it has yet to pass on and the rows its state
    /// retains. Every graph node that keeps the same memory counts all of it, the last one
    /// included, and the server counts it once.
    pub shared_bytes: u64,
    /// Each resource with a limit of its own, once, in order of the resources.
    pub limited: Vec<LimitedUse>,
    /// Every buffer of its connector that takes memory for this domain, in the declared order.
    pub buffers: Vec<BufferMemory>,
}

impl NodeHoldings {
    pub const NOTHING: Self = Self {
        own_bytes: 0,
        shared_bytes: 0,
        limited: Vec::new(),
        buffers: Vec::new(),
    };

    /// Everything it holds, by reference or alone.
    pub fn measured(&self) -> MeasuredMemory {
        let bytes = self
            .own_bytes
            .checked_add(self.shared_bytes)
            .assured("what a graph node keeps in memory is fewer than 2^64 bytes");
        if self.has_unknown_buffer() {
            MeasuredMemory::AtLeast(bytes)
        } else {
            MeasuredMemory::Exactly(bytes)
        }
    }

    /// Whether some of what it holds was not measured.
    pub fn has_unknown_buffer(&self) -> bool {
        self.buffers.iter().any(BufferMemory::is_unknown)
    }

    /// Adds what other units of the same graph node hold. A limit and a buffer appear once however
    /// many units have them, the limits still in order.
    pub fn absorb(&mut self, other: &Self) {
        self.absorb_on(other, true);
    }

    fn absorb_on(&mut self, other: &Self, same_server: bool) {
        let fit = "what a graph node keeps in memory is fewer than 2^64 bytes";
        self.own_bytes = self.own_bytes.checked_add(other.own_bytes).assured(fit);
        self.shared_bytes = self
            .shared_bytes
            .checked_add(other.shared_bytes)
            .assured(fit);
        for limited in &other.limited {
            let place = self
                .limited
                .binary_search_by_key(&limited.resource, |known| known.resource);
            match place {
                Ok(known) => self.limited[known].absorb(limited),
                Err(missing) => self.limited.insert(missing, limited.clone()),
            }
        }
        // An entity declares a handful of buffers, however many units of it run.
        for buffer in &other.buffers {
            let known = self
                .buffers
                .iter_mut()
                .find(|known| known.is_same_buffer(buffer));
            match known {
                Some(known) => known.absorb(buffer, same_server),
                None => self.buffers.push(buffer.clone()),
            }
        }
    }
}

/// What a graph node holds in one physical memory of a server, all of its units there together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct GraphNodeHoldings {
    pub node: NodeRef,
    pub memory: PhysicalMemoryId,
    pub holdings: NodeHoldings,
}

/// What a domain holds in one physical memory of a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct PhysicalHoldings {
    pub memory: PhysicalMemoryId,
    /// Every allocation once, however many graph nodes keep it.
    pub measured: MeasuredMemory,
}

/// What a domain holds on one server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct DomainHoldings {
    /// In order of the memories: the server's RAM, and each device memory the domain uses.
    pub memories: Vec<PhysicalHoldings>,
    /// Every graph node that runs a unit on the server or still holds something there, in order of
    /// the nodes and then of the memories.
    pub nodes: Vec<GraphNodeHoldings>,
}

impl DomainHoldings {
    /// What a server holds for a domain that has nothing there.
    pub fn nothing() -> Self {
        Self {
            memories: vec![PhysicalHoldings {
                memory: PhysicalMemoryId::HostRam,
                measured: MeasuredMemory::NOTHING,
            }],
            nodes: Vec::new(),
        }
    }
}

/// What one unit of a graph node holds in one physical memory of a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitHoldings {
    pub unit: NodeUnitRef,
    pub memory: PhysicalMemoryId,
    pub holdings: NodeHoldings,
}

/// What a domain holds on one server, unit by unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainUnitHoldings {
    /// In order of the memories: the server's RAM, and each device memory the domain uses.
    pub memories: Vec<PhysicalHoldings>,
    /// Every unit that runs on the server or still holds something there.
    pub units: Vec<UnitHoldings>,
}

impl DomainUnitHoldings {
    /// Whether the server runs no unit of the domain and holds nothing for it.
    pub fn is_absent(&self) -> bool {
        let holds_nothing = self
            .memories
            .iter()
            .all(|memory| memory.measured == MeasuredMemory::NOTHING);
        self.units.is_empty() && holds_nothing
    }

    /// The same with the units of each graph node added up.
    pub fn by_graph_node(&self) -> DomainHoldings {
        let mut nodes: BTreeMap<&NodeRef, BTreeMap<PhysicalMemoryId, NodeHoldings>> =
            BTreeMap::new();
        for held in &self.units {
            nodes
                .entry(&held.unit.node)
                .or_default()
                .entry(held.memory)
                .or_insert(NodeHoldings::NOTHING)
                .absorb(&held.holdings);
        }
        let mut rows = Vec::with_capacity(nodes.len());
        for (node, memories) in nodes {
            for (memory, holdings) in memories {
                rows.push(GraphNodeHoldings {
                    node: node.clone(),
                    memory,
                    holdings,
                });
            }
        }
        DomainHoldings {
            memories: self.memories.clone(),
            nodes: rows,
        }
    }
}

/// The branches that live under one parametrizer, beside the most it declares.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LiveBranches {
    pub parametrizer: ParametrizerName,
    pub max_branches: NonZeroU64,
    pub count: LiveBranchCount,
}

/// How many branches live under a parametrizer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum LiveBranchCount {
    /// No branch runs while the domain is stopped.
    Stopped,
    Running {
        /// The branches of every partition whose owner counted them.
        counted: u64,
        /// Why nobody counted the others, each reason once with how many partitions it stands for,
        /// in order of the reasons.
        uncounted: Vec<UncountedPartitions>,
    },
}

/// Partitions whose branches nobody counted, for one reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UncountedPartitions {
    pub because: Uncounted,
    pub partitions: NonZeroU64,
}

/// Why nobody counted the branches of a partition.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub enum Uncounted {
    /// No server runs the partition.
    WithoutServer,
    /// The server that runs the partition gave no answer.
    Unanswered {
        server: ClusterNodeName,
        reason: String,
    },
    /// The server that runs the partition has yet to install it as the committed schedule has it.
    NotInstalled { server: ClusterNodeName },
}

/// What one server answered for a domain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum ServerDomainMemory {
    Reported {
        /// What the server holds for all domains together, and the room it has left.
        node: NodeMemoryReading,
        holdings: DomainHoldings,
    },
    /// The server gave no answer, although it runs a part of the graph or may hold something for
    /// it. What it answered before is not kept, so nothing here says what it holds.
    Unavailable {
        reason: String,
        /// The graph nodes whose rows it keeps in memory as a replica. A plan names the servers
        /// that run a graph node and no replica, so only this says that theirs is missing too.
        replicas: BTreeSet<NodeRef>,
    },
}

/// The memory of a domain's graph: what is planned for it and what it holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DomainMemory {
    /// The plan of every graph node, in the order the graph is planned.
    pub plans: Vec<NodeMemoryPlan>,
    /// Every parametrizer whose partitions are more than the branches it allows.
    pub crowded: Vec<CrowdedParametrizer>,
    /// In order of the parametrizers' names.
    pub branches: Vec<LiveBranches>,
    /// Every server that runs a part of the graph or holds something for it.
    pub servers: BTreeMap<ClusterNodeName, ServerDomainMemory>,
}

/// A graph node over every server, as a report shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeMemory<'memory> {
    pub node: &'memory NodeRef,
    /// Absent for a node nothing is planned for, such as a parametrizer, and for one that has left
    /// the graph while a server still holds something for it.
    pub plan: Option<&'memory NodeMemoryPlan>,
    /// Every server that runs a unit of it, holds something for it, or keeps a replica of it and
    /// gave no answer.
    pub servers: BTreeMap<&'memory ClusterNodeName, GraphNodeOnServer<'memory>>,
}

/// A graph node on one server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeOnServer<'memory> {
    /// What is planned for the units the server runs. Absent where no plan names the server.
    pub planned: Option<PlannedMemory>,
    pub held: HeldOnServer<'memory>,
}

/// What a graph node holds on one server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldOnServer<'memory> {
    /// In each physical memory it holds something in, its RAM first.
    Reported(Vec<&'memory GraphNodeHoldings>),
    /// The server gave no answer.
    NotKnown,
}

impl HeldOnServer<'_> {
    /// What the node holds there in each class of physical memory. None when the server gave no
    /// answer.
    pub fn by_class(&self) -> Option<BTreeMap<PhysicalMemoryClass, NodeHoldings>> {
        let Self::Reported(rows) = self else {
            return None;
        };
        let mut held = BTreeMap::new();
        for row in rows {
            held.entry(row.memory.class())
                .or_insert(NodeHoldings::NOTHING)
                .absorb(&row.holdings);
        }
        Some(held)
    }
}

impl GraphNodeMemory<'_> {
    /// What the node holds on the servers that answered, for each class of physical memory. None
    /// when it has servers and none of them did. A node that no server runs holds nothing.
    pub fn held(&self) -> Option<BTreeMap<PhysicalMemoryClass, NodeHoldings>> {
        let mut held = BTreeMap::new();
        let mut is_known = self.servers.is_empty();
        for on_server in self.servers.values() {
            let Some(there) = on_server.held.by_class() else {
                continue;
            };
            is_known = true;
            for (class, holdings) in there {
                held.entry(class)
                    .or_insert(NodeHoldings::NOTHING)
                    .absorb_on(&holdings, false);
            }
        }
        is_known.then_some(held)
    }

    /// What the node holds on its servers between them, for each class of physical memory. While a
    /// server gave no answer, every class may hold more than this.
    pub fn totals(&self) -> BTreeMap<PhysicalMemoryClass, MeasuredMemory> {
        let mut totals = BTreeMap::from([(PhysicalMemoryClass::Host, MeasuredMemory::NOTHING)]);
        for (class, holdings) in self.held().unwrap_or_default() {
            totals.insert(class, holdings.measured());
        }
        if self.has_unknown_server() {
            for total in totals.values_mut() {
                *total = total.with_a_gap();
            }
        }
        totals
    }

    /// Whether a server that has a part of the node gave no answer.
    pub fn has_unknown_server(&self) -> bool {
        self.servers
            .values()
            .any(|on_server| on_server.held == HeldOnServer::NotKnown)
    }
}

/// Upper bounds on the figures a reader can add together from a server report. Buffer owner counts
/// have their own range, independent of the amount of memory in the report.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MeasuredSum {
    figures: u64,
    buffer_owners: u64,
}

impl MeasuredSum {
    /// Adds what one server holds and tells whether it fits. The sum stays as it was when it does
    /// not.
    #[must_use]
    pub fn admits(&mut self, holdings: &DomainHoldings) -> bool {
        match self.with(holdings) {
            Some(sum) => {
                *self = sum;
                true
            }
            None => false,
        }
    }

    fn with(mut self, holdings: &DomainHoldings) -> Option<Self> {
        for held in &holdings.memories {
            self.figures = self.figures.checked_add(held.measured.known_bytes())?;
        }
        for row in &holdings.nodes {
            let of_node = &row.holdings;
            self.figures = self.figures.checked_add(of_node.own_bytes)?;
            self.figures = self.figures.checked_add(of_node.shared_bytes)?;
            for limited in &of_node.limited {
                self.figures = self.figures.checked_add(limited.copies)?;
                self.figures = self.figures.checked_add(limited.used_bytes)?;
            }
            for buffer in &of_node.buffers {
                if let BufferMeasurement::Measured { bytes } = buffer.measurement {
                    self.figures = self.figures.checked_add(bytes)?;
                }
                if let Some(owners) = buffer.owners.count() {
                    self.buffer_owners = self.buffer_owners.checked_add(owners)?;
                }
            }
        }
        Some(self)
    }
}

impl DomainMemory {
    /// Whether the figures of the servers add up, whichever of them a reader puts together.
    pub fn adds_up(&self) -> bool {
        let mut sum = MeasuredSum::default();
        for memory in self.servers.values() {
            if let ServerDomainMemory::Reported { node: _, holdings } = memory
                && !sum.admits(holdings)
            {
                return false;
            }
        }
        true
    }

    /// What is planned for each server that runs a part of the graph, all of its units there
    /// together.
    pub fn planned_on_servers(&self) -> BTreeMap<&ClusterNodeName, PlannedMemory> {
        let mut planned = BTreeMap::new();
        for plan in &self.plans {
            let servers: BTreeSet<&ClusterNodeName> = plan.servers().collect();
            for server in servers {
                let on_server = planned.entry(server).or_insert(PlannedMemory::NOTHING);
                *on_server = on_server.plus(plan.planned_on(server));
            }
        }
        planned
    }

    /// Every graph node that is planned, in the order of the plans, and then every other one a
    /// server holds something for.
    pub fn graph_nodes(&self) -> Vec<GraphNodeMemory<'_>> {
        let mut held = self.held_by_graph_node();
        let mut nodes = Vec::with_capacity(self.plans.len());
        for plan in &self.plans {
            let held = held.remove(plan.node()).unwrap_or_default();
            nodes.push(self.planned_node(plan, held));
        }
        for (node, held) in held {
            let mut servers = BTreeMap::new();
            for (server, held) in held {
                servers.insert(
                    server,
                    GraphNodeOnServer {
                        planned: None,
                        held,
                    },
                );
            }
            nodes.push(GraphNodeMemory {
                node,
                plan: None,
                servers,
            });
        }
        nodes
    }

    /// The servers that hold something for each graph node, or keep a replica of it and gave no
    /// answer.
    fn held_by_graph_node(
        &self,
    ) -> BTreeMap<&NodeRef, BTreeMap<&ClusterNodeName, HeldOnServer<'_>>> {
        let mut held: BTreeMap<&NodeRef, BTreeMap<&ClusterNodeName, HeldOnServer<'_>>> =
            BTreeMap::new();
        for (server, memory) in &self.servers {
            match memory {
                ServerDomainMemory::Reported { node: _, holdings } => {
                    let mut rows: BTreeMap<&NodeRef, Vec<&GraphNodeHoldings>> = BTreeMap::new();
                    for row in &holdings.nodes {
                        rows.entry(&row.node).or_default().push(row);
                    }
                    for (node, rows) in rows {
                        let on_servers = held.entry(node).or_default();
                        on_servers.insert(server, HeldOnServer::Reported(rows));
                    }
                }
                ServerDomainMemory::Unavailable {
                    reason: _,
                    replicas,
                } => {
                    for node in replicas {
                        let on_servers = held.entry(node).or_default();
                        on_servers.insert(server, HeldOnServer::NotKnown);
                    }
                }
            }
        }
        held
    }

    fn planned_node<'memory>(
        &'memory self,
        plan: &'memory NodeMemoryPlan,
        mut held: BTreeMap<&'memory ClusterNodeName, HeldOnServer<'memory>>,
    ) -> GraphNodeMemory<'memory> {
        let planned_servers: BTreeSet<&ClusterNodeName> = plan.servers().collect();
        let mut servers = BTreeMap::new();
        for server in planned_servers {
            let on_server = match (held.remove(server), self.servers.get(server)) {
                (Some(held), _) => held,
                // It answered and named nothing it holds for the node.
                (None, Some(ServerDomainMemory::Reported { .. })) => {
                    HeldOnServer::Reported(Vec::new())
                }
                (None, Some(ServerDomainMemory::Unavailable { .. }) | None) => {
                    HeldOnServer::NotKnown
                }
            };
            servers.insert(
                server,
                GraphNodeOnServer {
                    planned: Some(plan.planned_on(server)),
                    held: on_server,
                },
            );
        }
        // Another server may hold something for the node too: a replica, or one that ran it before.
        for (server, held) in held {
            servers.insert(
                server,
                GraphNodeOnServer {
                    planned: None,
                    held,
                },
            );
        }
        GraphNodeMemory {
            node: plan.node(),
            plan: Some(plan),
            servers,
        }
    }

    /// What the servers that answered hold for the domain between them, for each class of physical
    /// memory. Memory on one server is never the same memory as on another, so they add up. While a
    /// server gave no answer, every class may hold more than this.
    pub fn totals(&self) -> BTreeMap<PhysicalMemoryClass, MeasuredMemory> {
        let mut totals = BTreeMap::from([(PhysicalMemoryClass::Host, MeasuredMemory::NOTHING)]);
        let mut unanswered = false;
        for memory in self.servers.values() {
            match memory {
                ServerDomainMemory::Reported { node: _, holdings } => {
                    for held in &holdings.memories {
                        let total = totals
                            .entry(held.memory.class())
                            .or_insert(MeasuredMemory::NOTHING);
                        *total = total.plus(held.measured);
                    }
                }
                ServerDomainMemory::Unavailable { .. } => unanswered = true,
            }
        }
        if unanswered {
            for total in totals.values_mut() {
                *total = total.with_a_gap();
            }
        }
        totals
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
