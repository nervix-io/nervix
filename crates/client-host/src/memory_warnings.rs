//! Independently retained host access to what a change is warned about: memory planned for it that
//! its servers lack the room for, or that cannot be placed yet.
//!
//! Layer: edges.
//! - **Owns.** The warnings retained apart from their outcome, indexed access to the servers, graph
//!   nodes and parametrizers they name, and the enumerations a host reads them with, with their
//!   stable values.
//! - **Depends on.** The verified vocabulary of planned memory.
//! - **Must not know.** Command text, how a figure is calculated or any host language.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns retained memory warning host handles")
)]

use nervix_primitives::sync::Arc;

/// What a planned figure stands on, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum PlanBasis {
    /// The `MEMORY REQUEST` the graph node declares.
    Request = 1,
    /// The most the graph node can hold by the limits its graph declares.
    Maximum = 2,
}

impl From<nervix_models::PlanBasis> for PlanBasis {
    fn from(basis: nervix_models::PlanBasis) -> Self {
        match basis {
            nervix_models::PlanBasis::Request => Self::Request,
            nervix_models::PlanBasis::Maximum => Self::Maximum,
        }
    }
}

/// What bounds the room a server has for more memory, with the stable values every host binding
/// reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum MemoryRoomBound {
    /// Data, the limit on what the server's graphs hold.
    Data = 1,
    /// The RAM the operating system reports as available on the whole server.
    AvailableRam = 2,
    /// The memory limit of a control group.
    ControlGroup = 3,
}

impl From<&nervix_models::MemoryRoomBound> for MemoryRoomBound {
    fn from(bound: &nervix_models::MemoryRoomBound) -> Self {
        match bound {
            nervix_models::MemoryRoomBound::Data => Self::Data,
            nervix_models::MemoryRoomBound::AvailableRam => Self::AvailableRam,
            nervix_models::MemoryRoomBound::ControlGroup(_) => Self::ControlGroup,
        }
    }
}

/// An amount of memory a graph is planned to need.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlannedMemory {
    planned: nervix_models::PlannedMemory,
}

impl PlannedMemory {
    pub(crate) fn new(planned: nervix_models::PlannedMemory) -> Self {
        Self { planned }
    }

    pub fn bytes(&self) -> u64 {
        self.planned.known_bytes()
    }

    /// Whether something the figure counts has no size limit, so that it can be more than
    /// [`bytes`](Self::bytes).
    pub fn at_least(&self) -> bool {
        self.planned.is_partial()
    }
}

/// The room a server had for more memory when it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryRoom {
    room: nervix_models::MemoryRoom,
}

impl MemoryRoom {
    pub(crate) fn new(room: nervix_models::MemoryRoom) -> Self {
        Self { room }
    }

    pub fn bytes(&self) -> u64 {
        self.room.bytes
    }

    pub fn bound(&self) -> MemoryRoomBound {
        MemoryRoomBound::from(&self.room.bound)
    }

    /// The path of the control group that bounds the room. `None` for every other bound.
    pub fn control_group(&self) -> Option<&str> {
        match &self.room.bound {
            nervix_models::MemoryRoomBound::ControlGroup(group) => Some(&group.path),
            nervix_models::MemoryRoomBound::Data | nervix_models::MemoryRoomBound::AvailableRam => {
                None
            }
        }
    }

    /// Whether the server read every figure its room depends on. A figure it could not read may
    /// bound the room more tightly.
    pub fn is_complete(&self) -> bool {
        self.room.is_complete()
    }
}

/// A graph node the change adds to a server that lacks the room.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeShortfall {
    shortfall: nervix_models::NodeShortfall,
}

impl NodeShortfall {
    /// The graph node's kind, as Plexus names it, such as `DEDUPLICATOR`.
    pub fn entity_kind(&self) -> &'static str {
        self.shortfall.node.kind.keyword_phrase()
    }

    pub fn entity(&self) -> &str {
        self.shortfall.node.identifier.as_str()
    }

    /// How many of the graph node's partitions or instances the change adds to the server. A graph
    /// node that runs as one unit counts as one.
    pub fn units(&self) -> u64 {
        self.shortfall.units.get()
    }

    /// What these units are planned to hold together.
    pub fn planned(&self) -> PlannedMemory {
        PlannedMemory::new(self.shortfall.planned)
    }

    pub fn basis(&self) -> PlanBasis {
        self.shortfall.basis.into()
    }

    /// Another server that has the room and that the graph node's placement rules allow, when there
    /// is one.
    pub fn elsewhere(&self) -> Option<&str> {
        self.shortfall
            .elsewhere
            .as_ref()
            .map(nervix_models::ClusterNodeName::as_str)
    }
}

/// A server that lacks the room for what the change adds to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerShortfall {
    server: nervix_models::ClusterNodeName,
    room: MemoryRoom,
    planned: PlannedMemory,
    short_by: PlannedMemory,
    nodes: Vec<NodeShortfall>,
}

impl ServerShortfall {
    fn new(shortfall: &nervix_models::ServerShortfall) -> Self {
        let mut nodes = Vec::new();
        for node in &shortfall.nodes {
            nodes.push(NodeShortfall {
                shortfall: node.clone(),
            });
        }
        let short_by = shortfall
            .short_by()
            .unwrap_or(nervix_models::PlannedMemory::NOTHING);
        Self {
            server: shortfall.server.clone(),
            room: MemoryRoom::new(shortfall.room.clone()),
            planned: PlannedMemory::new(shortfall.planned()),
            short_by: PlannedMemory::new(short_by),
            nodes,
        }
    }

    pub fn server(&self) -> &str {
        self.server.as_str()
    }

    pub fn room(&self) -> &MemoryRoom {
        &self.room
    }

    /// What the change adds to the server in all.
    pub fn planned(&self) -> PlannedMemory {
        self.planned
    }

    /// How much more that is than the server has room for.
    pub fn short_by(&self) -> PlannedMemory {
        self.short_by
    }

    /// Everything the change adds to the server, ordered by kind and name.
    pub fn nodes(&self) -> &[NodeShortfall] {
        &self.nodes
    }
}

/// A graph node that is planned before its input has reported how many partitions it has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwaitingMemory {
    awaiting: nervix_models::AwaitingMemory,
}

impl AwaitingMemory {
    /// The graph node's kind, as Plexus names it, such as `INGESTOR`.
    pub fn entity_kind(&self) -> &'static str {
        self.awaiting.node.kind.keyword_phrase()
    }

    pub fn entity(&self) -> &str {
        self.awaiting.node.identifier.as_str()
    }

    /// What is planned for the graph node in all. What one partition of it is planned to hold is not
    /// known yet.
    pub fn planned(&self) -> PlannedMemory {
        PlannedMemory::new(self.awaiting.planned)
    }

    pub fn basis(&self) -> PlanBasis {
        self.awaiting.basis.into()
    }
}

/// A parametrizer whose input has more partitions than `MAX BRANCHES`. Every partition holds at
/// least one branch, so the parametrizer can hold more than `MAX BRANCHES` of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrowdedParametrizer {
    crowded: nervix_models::CrowdedParametrizer,
}

impl CrowdedParametrizer {
    pub(crate) fn new(crowded: nervix_models::CrowdedParametrizer) -> Self {
        Self { crowded }
    }

    pub fn parametrizer(&self) -> &str {
        self.crowded.parametrizer.as_str()
    }

    pub fn partitions(&self) -> u32 {
        self.crowded.partitions.get().into()
    }

    pub fn max_branches(&self) -> u64 {
        self.crowded.max_branches.get()
    }
}

/// What a change is warned about. No warning refuses the change.
#[derive(Debug, Clone)]
pub struct MemoryWarnings {
    captured: Arc<CapturedMemoryWarnings>,
}

/// The warnings in the order the command raised them, which host indexes address.
#[derive(Debug)]
struct CapturedMemoryWarnings {
    shortfalls: Vec<ServerShortfall>,
    awaiting: Vec<AwaitingMemory>,
    crowded: Vec<CrowdedParametrizer>,
}

impl MemoryWarnings {
    pub(crate) fn new(warnings: &nervix_models::MemoryWarnings) -> Self {
        let shortfalls = warnings
            .shortfalls
            .iter()
            .map(ServerShortfall::new)
            .collect();
        let awaiting = warnings
            .awaiting
            .iter()
            .map(|awaiting| AwaitingMemory {
                awaiting: awaiting.clone(),
            })
            .collect();
        let crowded = warnings
            .crowded
            .iter()
            .cloned()
            .map(CrowdedParametrizer::new)
            .collect();
        Self {
            captured: Arc::new(CapturedMemoryWarnings {
                shortfalls,
                awaiting,
                crowded,
            }),
        }
    }

    /// The servers that lack the room for what the change adds to them, in name order. A command
    /// that makes several changes warns of each in turn, so a server can be listed more than once.
    pub fn shortfalls(&self) -> &[ServerShortfall] {
        &self.captured.shortfalls
    }

    /// The graph nodes whose number of partitions is not known yet, ordered by kind and name.
    pub fn awaiting(&self) -> &[AwaitingMemory] {
        &self.captured.awaiting
    }

    /// The parametrizers whose input has more partitions than `MAX BRANCHES`, in name order.
    pub fn crowded(&self) -> &[CrowdedParametrizer] {
        &self.captured.crowded
    }
}
