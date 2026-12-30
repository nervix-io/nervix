//! What the nodes of a graph are planned to hold in memory before they run.
//!
//! Layer: vocabulary.
//! - **Owns.** The limits a node's statement sets on what it holds, how often a unit holds each of
//!   them, the figures that follow for a unit, a node and a server, and the warnings those figures
//!   raise.
//! - **Depends on.** Node, parametrizer and server names, unit identities, the memory a node
//!   requests and the room of a memory reading.
//! - **Must not know.** Which clause of a Model sets a limit, how a server is chosen, or where a
//!   reading comes from.
//!
//! A plan is arithmetic over declared limits: nothing is reserved or allocated from it. Every
//! figure that follows from another one is worked out here when it is read, so a stored plan cannot
//! contradict itself.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::{NonZeroU16, NonZeroU64},
};

use error_stack::Report;
use meticulous::OptionExt as _;
use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize,
    rancor::{Fallible, Source},
};
use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;

pub use self::text::NodeMemoryPlanText;
use crate::{
    ByteSize, ClusterNodeName, MemoryRequest, MemoryRoom, NodeRef, ParametrizerName, RelayName,
    Unit, UnitKind,
};

mod text;

/// A number of bytes a plan arrives at.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(from = "PlannedBytes", into = "PlannedBytes")]
pub enum PlannedMemory {
    /// Everything counted has a declared size.
    Exactly(u64),
    /// Something counted has no declared limit, or the sum is past what 64 bits hold.
    AtLeast(u64),
}

impl PlannedMemory {
    pub const NOTHING: Self = Self::Exactly(0);

    /// The bytes that are known to be planned.
    pub const fn known_bytes(self) -> u64 {
        match self {
            Self::Exactly(bytes) | Self::AtLeast(bytes) => bytes,
        }
    }

    /// Whether the known bytes are only a part of what is planned.
    pub const fn is_partial(self) -> bool {
        match self {
            Self::Exactly(_) => false,
            Self::AtLeast(_) => true,
        }
    }

    pub fn plus(self, other: Self) -> Self {
        let Some(bytes) = self.known_bytes().checked_add(other.known_bytes()) else {
            return Self::AtLeast(u64::MAX);
        };
        self.with_bytes(bytes, other.is_partial())
    }

    /// This figure at least once, while nobody knows how many times more. Nothing stays nothing,
    /// however often it is held.
    fn at_least_once(self) -> Self {
        if self == Self::NOTHING {
            return Self::NOTHING;
        }
        self.plus(Self::AtLeast(0))
    }

    /// This figure for each of `copies`. None at all hold nothing, whatever one could hold.
    pub fn times(self, copies: u64) -> Self {
        if copies == 0 {
            return Self::NOTHING;
        }
        let Some(bytes) = self.known_bytes().checked_mul(copies) else {
            return Self::AtLeast(u64::MAX);
        };
        self.with_bytes(bytes, false)
    }

    /// How much of this figure is left over beside `room`, when its known bytes alone take more
    /// than that. A figure whose known bytes fit is never short, whatever else it is planned with.
    pub fn beyond(self, room: u64) -> Option<Self> {
        let bytes = self.known_bytes().checked_sub(room)?;
        if bytes == 0 {
            return None;
        }
        Some(self.with_bytes(bytes, false))
    }

    fn with_bytes(self, bytes: u64, partial: bool) -> Self {
        if partial || self.is_partial() {
            Self::AtLeast(bytes)
        } else {
            Self::Exactly(bytes)
        }
    }
}

impl fmt::Display for PlannedMemory {
    /// The figure for a person who compares it with the room of a server. A long one is rounded up,
    /// and a lower bound down, so that it stays one.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exactly(bytes) => ByteSize(*bytes).rounded_up().fmt(formatter),
            Self::AtLeast(bytes) => {
                write!(formatter, "at least {}", ByteSize(*bytes).rounded_down())
            }
        }
    }
}

/// A planned figure as serde carries it.
#[derive(Serialize, Deserialize)]
struct PlannedBytes {
    bytes: u64,
    at_least: bool,
}

impl From<PlannedMemory> for PlannedBytes {
    fn from(planned: PlannedMemory) -> Self {
        Self {
            bytes: planned.known_bytes(),
            at_least: planned.is_partial(),
        }
    }
}

impl From<PlannedBytes> for PlannedMemory {
    fn from(planned: PlannedBytes) -> Self {
        if planned.at_least {
            Self::AtLeast(planned.bytes)
        } else {
            Self::Exactly(planned.bytes)
        }
    }
}

/// Something a graph node holds in memory between the batches it works on.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PlannedHoldingKind {
    /// Rows a route holds until its flush sends them to `relay`, in as many buffers as fill side by
    /// side. Its limit is for one buffer.
    RouteOutput {
        relay: RelayName,
        buffers: NonZeroU64,
    },
    /// Records the error arms of a route or of an emitter hold until its flush sends them to
    /// `relay`, in a buffer for each `SEND TO` they write. Its limit is for one buffer.
    ErrorOutput {
        relay: RelayName,
        buffers: NonZeroU64,
    },
    /// Rows of `relay` an input collects until the node takes them.
    CollectedInput { relay: RelayName },
    /// Input a processor holds until the state is there that a `REQUIRED WAIT` of it names.
    WaitingInput,
    /// Records an emitter holds until its flush sends them.
    Emission,
    /// The rows an emitter made its records from, which its error arms can still read.
    EmittedRows,
    /// The batches a relay keeps for its consumers, as many as its `CAPACITY`. Its limit is for one
    /// batch.
    RelayBatches { capacity: NonZeroU64 },
    /// The newest row a materialized relay keeps.
    MaterializedRow,
    /// The keys a deduplicator remembers.
    RememberedKeys,
    /// The key of each row a reorderer holds, which says when the row's turn comes. The rows
    /// themselves wait in the buffers of its routes.
    OrderingKeys,
    /// The records a correlator holds until their partner arrives.
    WaitingRecords,
    /// The rows a window retains, with what it keeps to aggregate them.
    WindowState,
    /// The tensors an inferencer carries from message to message.
    CarriedState,
    /// The linear memory of a WASM guest.
    GuestMemory,
    /// The tables of a WASM guest, with as many elements as `MAX TABLE ELEMENTS` allows. Its limit
    /// is for one element.
    GuestTables { elements: u64 },
    /// The saves of a WASM guest's state. Its limit is for one save.
    GuestSaves { saves: NonZeroU64 },
    /// Input that still has rows a WASM guest has not decided.
    UndecidedInput,
    /// The input an ingestor keeps while its domain or relay is paused.
    PausedInput,
    /// The rows of a hash map.
    HashMapRows,
}

impl PlannedHoldingKind {
    /// How many pieces the holding consists of. Its limit is for one of them.
    pub const fn pieces(&self) -> u64 {
        match self {
            Self::RouteOutput { relay: _, buffers } | Self::ErrorOutput { relay: _, buffers } => {
                buffers.get()
            }
            Self::RelayBatches { capacity } => capacity.get(),
            Self::GuestTables { elements } => *elements,
            Self::GuestSaves { saves } => saves.get(),
            Self::CollectedInput { relay: _ }
            | Self::WaitingInput
            | Self::Emission
            | Self::EmittedRows
            | Self::MaterializedRow
            | Self::RememberedKeys
            | Self::OrderingKeys
            | Self::WaitingRecords
            | Self::WindowState
            | Self::CarriedState
            | Self::GuestMemory
            | Self::UndecidedInput
            | Self::PausedInput
            | Self::HashMapRows => 1,
        }
    }
}

/// How often one unit holds a holding.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HeldPer {
    /// Once, whatever the unit serves.
    Unit,
    /// Once for each branch of `parametrizer` the unit serves.
    Branch { parametrizer: ParametrizerName },
    /// Once for each partition of `parametrizer` the unit reads, whatever branches it has.
    Partition { parametrizer: ParametrizerName },
}

/// Why no declared limit bounds a holding.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum UnlimitedHolding {
    /// `FLUSH IMMEDIATE` passes on what a batch brings, whatever its size.
    FlushImmediate,
    /// `COLLECT FOR` is written without `MAX BATCH SIZE`.
    CollectWithoutMaxBatchSize,
    /// The window is written without `MAX STATE SIZE`.
    WithoutMaxStateSize,
    /// `writer` writes batches of any size into the relay.
    WrittenWithoutLimit { writer: NodeRef },
    /// The statement has no clause that limits it.
    NoLimitToDeclare,
}

/// The most one piece of a holding takes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HoldingLimit {
    /// The declared limits add up to this many bytes.
    Bytes(u64),
    /// It can take more than any declared limit says. `known_bytes` is what the declared limits
    /// come to all the same, such as the largest batch of a relay's other writers.
    Unlimited {
        known_bytes: u64,
        because: UnlimitedHolding,
    },
}

impl HoldingLimit {
    pub const fn memory(&self) -> PlannedMemory {
        match self {
            Self::Bytes(bytes) => PlannedMemory::Exactly(*bytes),
            Self::Unlimited {
                known_bytes,
                because: _,
            } => PlannedMemory::AtLeast(*known_bytes),
        }
    }
}

/// One thing a graph node holds, with its limit.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PlannedHolding {
    pub kind: PlannedHoldingKind,
    pub per: HeldPer,
    pub limit: HoldingLimit,
}

impl PlannedHolding {
    /// The most a unit holds of it each time it holds it: all of its pieces.
    pub fn maximum(&self) -> PlannedMemory {
        self.limit.memory().times(self.kind.pieces())
    }
}

/// How many copies of a graph node run in one of its units. A memory request is for one of them.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct RunningCopies {
    /// One copy runs for each branch the unit serves of each of these parametrizers.
    pub parametrizers: BTreeSet<ParametrizerName>,
    /// One copy runs outside every branch.
    pub outside_branches: bool,
}

/// Consecutive units of one graph node.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum PlannedUnitRange {
    /// The one unit of a node nothing divides.
    Single,
    /// The partitions `first` through `last`, both included.
    Partitions { first: u32, last: u32 },
    /// The instances `first` through `last`, both included.
    Instances { first: u64, last: u64 },
}

impl PlannedUnitRange {
    /// The range that holds `unit` alone.
    pub fn of(unit: Unit) -> Self {
        match unit.kind() {
            UnitKind::Single => Self::Single,
            UnitKind::Partition(index) => Self::Partitions {
                first: index,
                last: index,
            },
            UnitKind::Instance(index) => Self::Instances {
                first: index,
                last: index,
            },
        }
    }

    /// This range with `unit` added, when `unit` comes right after its last one.
    pub fn followed_by(self, unit: Unit) -> Option<Self> {
        match (self, unit.kind()) {
            (Self::Partitions { first, last }, UnitKind::Partition(index))
                if last.checked_add(1) == Some(index) =>
            {
                Some(Self::Partitions { first, last: index })
            }
            (Self::Instances { first, last }, UnitKind::Instance(index))
                if last.checked_add(1) == Some(index) =>
            {
                Some(Self::Instances { first, last: index })
            }
            _ => None,
        }
    }

    /// Whether `unit` is one of the range.
    pub fn contains(self, unit: Unit) -> bool {
        match (self, unit.kind()) {
            (Self::Single, UnitKind::Single) => true,
            (Self::Partitions { first, last }, UnitKind::Partition(index)) => {
                (first..=last).contains(&index)
            }
            (Self::Instances { first, last }, UnitKind::Instance(index)) => {
                (first..=last).contains(&index)
            }
            _ => false,
        }
    }

    /// Whether the range holds a single unit.
    pub const fn is_one_unit(self) -> bool {
        match self {
            Self::Single => true,
            Self::Partitions { first, last } => first == last,
            Self::Instances { first, last } => first == last,
        }
    }

    /// How many units the range holds, unless it ends before it starts or 64 bits do not count
    /// them.
    fn checked_count(self) -> Option<NonZeroU64> {
        let further = match self {
            Self::Single => 0,
            Self::Partitions { first, last } => u64::from(last.checked_sub(first)?),
            Self::Instances { first, last } => last.checked_sub(first)?,
        };
        NonZeroU64::MIN.checked_add(further)
    }
}

impl fmt::Display for PlannedUnitRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Single => formatter.write_str("its one unit"),
            Self::Partitions { first, last } if first == last => {
                write!(formatter, "partition {first}")
            }
            Self::Partitions { first, last } => write!(formatter, "partitions {first}-{last}"),
            Self::Instances { first, last } if first == last => {
                write!(formatter, "instance {first}")
            }
            Self::Instances { first, last } => write!(formatter, "instances {first}-{last}"),
        }
    }
}

/// How many units of a range one server runs.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct UnitsOnServer {
    pub units: NonZeroU64,
    /// How many of them the change brings to the server or plans more memory for than before.
    pub added: u64,
}

/// Consecutive units that serve as many branches and read as many partitions, so each of them is
/// planned alike.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PlannedUnitRun {
    pub range: PlannedUnitRange,
    /// The most branches one of these units serves of each parametrizer the node works with. An
    /// emitter instance that no partition is dealt to serves none.
    pub branches: BTreeMap<ParametrizerName, u64>,
    /// How many partitions one of these units reads of each parametrizer the node holds something
    /// for each partition of. An emitter instance that no partition is dealt to reads none.
    pub partitions: BTreeMap<ParametrizerName, u64>,
    /// The servers that run these units. Several of them run the same unit when it is one that
    /// every server runs.
    pub servers: BTreeMap<ClusterNodeName, UnitsOnServer>,
}

impl PlannedUnitRun {
    /// The units these servers run between them, counting a unit once for each server it runs on,
    /// unless 64 bits do not count them.
    fn checked_placed(&self) -> Option<u64> {
        let mut placed = 0_u64;
        for on_server in self.servers.values() {
            placed = placed.checked_add(on_server.units.get())?;
        }
        Some(placed)
    }

    /// Why a plan refuses these units, when it does.
    fn refusal(&self, node: &NodeRef) -> Option<MemoryPlanError> {
        if self.range.checked_count().is_none() || self.checked_placed().is_none() {
            return Some(MemoryPlanError::UncountableUnits {
                node: node.clone(),
                range: self.range,
            });
        }
        for (server, on_server) in &self.servers {
            if on_server.added > on_server.units.get() {
                return Some(MemoryPlanError::MoreAddedThanPlaced {
                    node: node.clone(),
                    server: server.clone(),
                });
            }
        }
        None
    }

    /// What one of these units serves.
    fn served(&self) -> ServedParametrizers<'_> {
        ServedParametrizers {
            branches: &self.branches,
            partitions: Some(&self.partitions),
        }
    }

    /// How many units the range holds.
    fn count(&self) -> u64 {
        self.range
            .checked_count()
            .assured("a plan is built only over ranges it can count")
            .get()
    }

    fn placed(&self) -> u64 {
        self.checked_placed()
            .assured("a plan is built only over units it can count")
    }

    /// How many of these units no server runs.
    pub fn unplaced(&self) -> u64 {
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a unit that every server runs is placed more often than the range counts it, and \
             then none is left without a server",
            self.count().saturating_sub(self.placed())
        )
    }

    /// How many units are planned for: every one of the range, and one for each server when every
    /// server runs the same unit.
    pub fn planned_units(&self) -> u64 {
        self.count().max(self.placed())
    }
}

/// The units a graph node is planned as.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PlannedUnits {
    /// The units the schedule holds, in order. A run ends only where the share of one of the node's
    /// parametrizers changes, so the runs are few however many units there are.
    Scheduled { runs: Vec<PlannedUnitRun> },
    /// Which partitions and branches each unit serves is known only once the input reports how many
    /// partitions it has. Until then only the branches all of them serve together are known: each
    /// parametrizer's `MAX BRANCHES`.
    AwaitingPartitions {
        /// How many units the node runs as, when its statement fixes that.
        units: Option<NonZeroU64>,
        branches: BTreeMap<ParametrizerName, u64>,
    },
}

/// What units serve of the parametrizers a plan counts by.
struct ServedParametrizers<'plan> {
    branches: &'plan BTreeMap<ParametrizerName, u64>,
    /// Absent while the input has yet to report how many there are.
    partitions: Option<&'plan BTreeMap<ParametrizerName, u64>>,
}

/// What units hold or are requested, apart by how often it counts.
struct UnitMemory {
    /// Once for each unit, whatever it serves.
    once: PlannedMemory,
    /// For all the branches and all the partitions served.
    for_served: PlannedMemory,
}

impl UnitMemory {
    /// What one unit comes to that serves all of it.
    fn of_one_unit(&self) -> PlannedMemory {
        self.once.plus(self.for_served)
    }

    /// What `units` units come to that serve it between them. While their number is not known, what
    /// each of them holds once is counted for one, and there may be more.
    fn of_units(&self, units: Option<NonZeroU64>) -> PlannedMemory {
        let once = match units {
            Some(units) => self.once.times(units.get()),
            None => self.once.at_least_once(),
        };
        once.plus(self.for_served)
    }
}

/// Why the parts of a plan do not describe one.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MemoryPlanError {
    #[error(
        "the memory plan of {} '{}' names parametrizer '{parametrizer}' without its branches",
        .node.kind.keyword_phrase(), .node.identifier
    )]
    BranchesMissing {
        node: NodeRef,
        parametrizer: ParametrizerName,
    },
    #[error(
        "the memory plan of {} '{}' names parametrizer '{parametrizer}' without its partitions",
        .node.kind.keyword_phrase(), .node.identifier
    )]
    PartitionsMissing {
        node: NodeRef,
        parametrizer: ParametrizerName,
    },
    #[error(
        "the memory plan of {} '{}' cannot count {range}",
        .node.kind.keyword_phrase(), .node.identifier
    )]
    UncountableUnits {
        node: NodeRef,
        range: PlannedUnitRange,
    },
    #[error(
        "the memory plan of {} '{}' adds more units to server '{server}' than run there",
        .node.kind.keyword_phrase(), .node.identifier
    )]
    MoreAddedThanPlaced {
        node: NodeRef,
        server: ClusterNodeName,
    },
}

/// What a node's planned memory is taken from.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum PlanBasis {
    /// The `MEMORY REQUEST` its statement writes.
    Request,
    /// The most its declared limits let it hold.
    Maximum,
}

/// The parts a graph node's memory plan is built from.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct NodeMemoryPlanParts {
    pub node: NodeRef,
    /// What the statement writes for one running copy, when it writes it.
    pub request: Option<MemoryRequest>,
    pub copies: RunningCopies,
    pub holdings: Vec<PlannedHolding>,
    pub units: PlannedUnits,
}

/// The memory one graph node is planned to hold. Its serde and archived forms are decoded through
/// [`NodeMemoryPlan::new`], so a decoded plan defines every figure below too.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Archive, RkyvSerialize)]
#[serde(try_from = "NodeMemoryPlanParts")]
pub struct NodeMemoryPlan {
    parts: NodeMemoryPlanParts,
}

impl TryFrom<NodeMemoryPlanParts> for NodeMemoryPlan {
    type Error = Report<MemoryPlanError>;

    fn try_from(parts: NodeMemoryPlanParts) -> Result<Self, Self::Error> {
        Self::new(parts)
    }
}

impl<D> RkyvDeserialize<NodeMemoryPlan, D> for ArchivedNodeMemoryPlan
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<NodeMemoryPlan, D::Error> {
        let parts: NodeMemoryPlanParts = self.parts.deserialize(deserializer)?;
        NodeMemoryPlan::new(parts).map_err(|report| D::Error::new(report.into_error()))
    }
}

impl NodeMemoryPlanParts {
    /// Why these parts describe no plan, when they do not. Every unit of a plan can be counted and
    /// gives the branches and the partitions of every parametrizer the plan counts by them, so each
    /// of its figures is defined.
    fn refusal(&self) -> Option<MemoryPlanError> {
        match &self.units {
            PlannedUnits::Scheduled { runs } => {
                for run in runs {
                    if let Some(refusal) = run.refusal(&self.node) {
                        return Some(refusal);
                    }
                    if let Some(refusal) = self.branches_refusal(&run.branches) {
                        return Some(refusal);
                    }
                    if let Some(refusal) = self.partitions_refusal(&run.partitions) {
                        return Some(refusal);
                    }
                }
                None
            }
            PlannedUnits::AwaitingPartitions { units: _, branches } => {
                self.branches_refusal(branches)
            }
        }
    }

    /// The first parametrizer the parts name whose branches `branches` leaves out.
    fn branches_refusal(
        &self,
        branches: &BTreeMap<ParametrizerName, u64>,
    ) -> Option<MemoryPlanError> {
        let mut named = self.copies.parametrizers.iter().collect::<BTreeSet<_>>();
        for holding in &self.holdings {
            if let HeldPer::Branch { parametrizer } = &holding.per {
                named.insert(parametrizer);
            }
        }
        for parametrizer in named {
            if !branches.contains_key(parametrizer) {
                return Some(MemoryPlanError::BranchesMissing {
                    node: self.node.clone(),
                    parametrizer: parametrizer.clone(),
                });
            }
        }
        None
    }

    /// The first parametrizer a holding counts the partitions of that `partitions` leaves out.
    fn partitions_refusal(
        &self,
        partitions: &BTreeMap<ParametrizerName, u64>,
    ) -> Option<MemoryPlanError> {
        for holding in &self.holdings {
            if let HeldPer::Partition { parametrizer } = &holding.per
                && !partitions.contains_key(parametrizer)
            {
                return Some(MemoryPlanError::PartitionsMissing {
                    node: self.node.clone(),
                    parametrizer: parametrizer.clone(),
                });
            }
        }
        None
    }
}

impl NodeMemoryPlan {
    /// The plan `parts` describe.
    pub fn new(parts: NodeMemoryPlanParts) -> error_stack::Result<Self, MemoryPlanError> {
        match parts.refusal() {
            Some(refusal) => Err(Report::new(refusal)),
            None => Ok(Self { parts }),
        }
    }

    /// The parts to build a plan that differs from this one.
    pub fn into_parts(self) -> NodeMemoryPlanParts {
        self.parts
    }

    pub const fn node(&self) -> &NodeRef {
        &self.parts.node
    }

    /// What the statement writes for one running copy, when it writes it.
    pub const fn request(&self) -> Option<MemoryRequest> {
        self.parts.request
    }

    pub const fn copies(&self) -> &RunningCopies {
        &self.parts.copies
    }

    pub fn holdings(&self) -> &[PlannedHolding] {
        &self.parts.holdings
    }

    pub const fn units(&self) -> &PlannedUnits {
        &self.parts.units
    }

    pub const fn basis(&self) -> PlanBasis {
        match self.parts.request {
            Some(_) => PlanBasis::Request,
            None => PlanBasis::Maximum,
        }
    }

    /// The most units hold that serve `served`, as far as declared limits say.
    fn held(&self, served: &ServedParametrizers<'_>) -> UnitMemory {
        let mut held = UnitMemory {
            once: PlannedMemory::NOTHING,
            for_served: PlannedMemory::NOTHING,
        };
        for holding in &self.parts.holdings {
            let maximum = holding.maximum();
            match &holding.per {
                HeldPer::Unit => held.once = held.once.plus(maximum),
                HeldPer::Branch { parametrizer } => {
                    let of_branches =
                        maximum.times(Self::branches_of(served.branches, parametrizer));
                    held.for_served = held.for_served.plus(of_branches);
                }
                HeldPer::Partition { parametrizer } => {
                    let of_partitions = match served.partitions {
                        Some(partitions) => {
                            maximum.times(Self::partitions_of(partitions, parametrizer))
                        }
                        // A parametrizer has at least one partition.
                        None => maximum.at_least_once(),
                    };
                    held.for_served = held.for_served.plus(of_partitions);
                }
            }
        }
        held
    }

    /// What `request` comes to for every copy of the node that runs for `branches`.
    fn requested(
        &self,
        request: MemoryRequest,
        branches: &BTreeMap<ParametrizerName, u64>,
    ) -> UnitMemory {
        let one_copy = PlannedMemory::Exactly(request.bytes().get());
        let once = if self.parts.copies.outside_branches {
            one_copy
        } else {
            PlannedMemory::NOTHING
        };
        let mut for_served = PlannedMemory::NOTHING;
        for parametrizer in &self.parts.copies.parametrizers {
            let of_branches = one_copy.times(Self::branches_of(branches, parametrizer));
            for_served = for_served.plus(of_branches);
        }
        UnitMemory { once, for_served }
    }

    /// What is planned for units that serve `served`: the request of each of the node's copies, or
    /// the most they hold when the statement writes none.
    fn planned_with(&self, served: &ServedParametrizers<'_>) -> UnitMemory {
        match self.parts.request {
            Some(request) => self.requested(request, served.branches),
            None => self.held(served),
        }
    }

    /// What `memory` comes to over all of the node's units.
    fn over_units(&self, memory: impl Fn(&ServedParametrizers<'_>) -> UnitMemory) -> PlannedMemory {
        match &self.parts.units {
            PlannedUnits::Scheduled { runs } => {
                let mut total = PlannedMemory::NOTHING;
                for run in runs {
                    let of_unit = memory(&run.served()).of_one_unit();
                    total = total.plus(of_unit.times(run.planned_units()));
                }
                total
            }
            PlannedUnits::AwaitingPartitions { units, branches } => {
                let served = ServedParametrizers {
                    branches,
                    partitions: None,
                };
                memory(&served).of_units(*units)
            }
        }
    }

    /// The most one unit of `run`, a run of this plan, holds as far as declared limits say.
    pub fn unit_maximum(&self, run: &PlannedUnitRun) -> PlannedMemory {
        self.held(&run.served()).of_one_unit()
    }

    /// What is planned for one unit of `run`, a run of this plan.
    pub fn unit_planned(&self, run: &PlannedUnitRun) -> PlannedMemory {
        self.planned_with(&run.served()).of_one_unit()
    }

    /// What is planned for `unit`, when that is known. While the branches it serves are not, it is
    /// known only for a request that does not depend on them.
    pub fn planned_for(&self, unit: Unit) -> Option<PlannedMemory> {
        match &self.parts.units {
            PlannedUnits::Scheduled { runs } => {
                // The runs are few, however many units there are: a run ends only where the share
                // of one of the node's parametrizers changes.
                let run = runs.iter().find(|run| run.range.contains(unit))?;
                Some(self.unit_planned(run))
            }
            PlannedUnits::AwaitingPartitions {
                units: _,
                branches: _,
            } => {
                let request = self.parts.request?;
                if !self.parts.copies.parametrizers.is_empty() {
                    return None;
                }
                Some(self.requested(request, &BTreeMap::new()).of_one_unit())
            }
        }
    }

    /// The most the whole node holds, over all of its units.
    pub fn maximum(&self) -> PlannedMemory {
        self.over_units(|served| self.held(served))
    }

    /// What is planned for the whole node, over all of its units.
    pub fn planned(&self) -> PlannedMemory {
        self.over_units(|served| self.planned_with(served))
    }

    /// What is planned for the units of this node a change brings to `server` or plans more memory
    /// for there.
    pub fn added_to(&self, server: &ClusterNodeName) -> AddedUnits {
        let mut added = AddedUnits::default();
        let PlannedUnits::Scheduled { runs } = &self.parts.units else {
            return added;
        };
        for run in runs {
            let Some(on_server) = run.servers.get(server) else {
                continue;
            };
            if on_server.added == 0 {
                continue;
            }
            let of_units = self.unit_planned(run).times(on_server.added);
            added.planned = added.planned.plus(of_units);
            added.units = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "an operator reads how many units a change adds, and a number past u64::MAX reads \
                 as the most the report can say",
                added.units.saturating_add(on_server.added)
            );
        }
        added
    }

    /// The servers that run a unit of this node. One that runs units of several runs comes more than
    /// once.
    pub fn servers(&self) -> impl Iterator<Item = &ClusterNodeName> {
        let runs = match &self.parts.units {
            PlannedUnits::Scheduled { runs } => runs.as_slice(),
            PlannedUnits::AwaitingPartitions {
                units: _,
                branches: _,
            } => &[],
        };
        runs.iter().flat_map(|run| run.servers.keys())
    }

    /// What is planned for every unit of this node that runs on `server`.
    pub fn planned_on(&self, server: &ClusterNodeName) -> PlannedMemory {
        let mut planned = PlannedMemory::NOTHING;
        let PlannedUnits::Scheduled { runs } = &self.parts.units else {
            return planned;
        };
        for run in runs {
            if let Some(on_server) = run.servers.get(server) {
                let of_units = self.unit_planned(run).times(on_server.units.get());
                planned = planned.plus(of_units);
            }
        }
        planned
    }

    /// The branches of `parametrizer` among `branches`. A node works only with parametrizers its
    /// units are planned for.
    fn branches_of(
        branches: &BTreeMap<ParametrizerName, u64>,
        parametrizer: &ParametrizerName,
    ) -> u64 {
        *branches
            .get(parametrizer)
            .assured("a plan is built only with the branches of every parametrizer it names")
    }

    /// The partitions of `parametrizer` among `partitions`.
    fn partitions_of(
        partitions: &BTreeMap<ParametrizerName, u64>,
        parametrizer: &ParametrizerName,
    ) -> u64 {
        *partitions
            .get(parametrizer)
            .assured("a plan is built only with the partitions of every parametrizer it holds by")
    }
}

impl Serialize for NodeMemoryPlan {
    /// The plan, with every figure that follows from it.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Run<'plan> {
            range: PlannedUnitRange,
            branches: &'plan BTreeMap<ParametrizerName, u64>,
            partitions: &'plan BTreeMap<ParametrizerName, u64>,
            planned_for_each: PlannedMemory,
            maximum_for_each: PlannedMemory,
            servers: &'plan BTreeMap<ClusterNodeName, UnitsOnServer>,
            unplaced: u64,
        }
        #[derive(Serialize)]
        enum Units<'plan> {
            Scheduled {
                runs: Vec<Run<'plan>>,
            },
            AwaitingPartitions {
                units: Option<NonZeroU64>,
                branches: &'plan BTreeMap<ParametrizerName, u64>,
            },
        }
        #[derive(Serialize)]
        struct Projection<'plan> {
            node: &'plan NodeRef,
            basis: PlanBasis,
            planned: PlannedMemory,
            maximum: PlannedMemory,
            request: Option<MemoryRequest>,
            copies: &'plan RunningCopies,
            holdings: &'plan [PlannedHolding],
            units: Units<'plan>,
        }
        let units = match &self.parts.units {
            PlannedUnits::Scheduled { runs } => Units::Scheduled {
                runs: runs
                    .iter()
                    .map(|run| Run {
                        range: run.range,
                        branches: &run.branches,
                        partitions: &run.partitions,
                        planned_for_each: self.unit_planned(run),
                        maximum_for_each: self.unit_maximum(run),
                        servers: &run.servers,
                        unplaced: run.unplaced(),
                    })
                    .collect(),
            },
            PlannedUnits::AwaitingPartitions { units, branches } => Units::AwaitingPartitions {
                units: *units,
                branches,
            },
        };
        Projection {
            node: &self.parts.node,
            basis: self.basis(),
            planned: self.planned(),
            maximum: self.maximum(),
            request: self.parts.request,
            copies: &self.parts.copies,
            holdings: &self.parts.holdings,
            units,
        }
        .serialize(serializer)
    }
}

/// The units of one node a change adds to a server, and what is planned for them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddedUnits {
    pub units: u64,
    pub planned: PlannedMemory,
}

impl Default for AddedUnits {
    fn default() -> Self {
        Self {
            units: 0,
            planned: PlannedMemory::NOTHING,
        }
    }
}

/// The room a plan was compared with on one server.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PlannedServerRoom {
    /// What the server's reading left for more.
    Read(MemoryRoom),
    /// The server gave no reading of its current run.
    NotRead {
        /// Why, as the node that asked it describes it.
        reason: String,
    },
}

impl PlannedServerRoom {
    /// How much more `planned` is than the server has room for, when its room is known and that is
    /// not enough.
    pub fn lacks(&self, planned: PlannedMemory) -> Option<PlannedMemory> {
        match self {
            Self::Read(room) => planned.beyond(room.bytes),
            Self::NotRead { reason: _ } => None,
        }
    }

    /// The room once the server holds what is `planned` for it, as far as that is known.
    fn once_holding(&self, planned: PlannedMemory) -> Self {
        let Self::Read(room) = self else {
            return self.clone();
        };
        let bytes = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a server that is planned to hold more than it has room for has nothing left",
            room.bytes.saturating_sub(planned.known_bytes())
        );
        Self::Read(MemoryRoom {
            bytes,
            ..room.clone()
        })
    }
}

/// What a change comes to on one server, beside the room the server had when it was planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AssessedServer<'assessment> {
    pub server: &'assessment ClusterNodeName,
    pub room: &'assessment PlannedServerRoom,
    pub planned: PlannedMemory,
}

impl AssessedServer<'_> {
    /// How much more is planned for the server than it has room for.
    pub fn short_by(&self) -> Option<PlannedMemory> {
        self.room.lacks(self.planned)
    }
}

/// The plan of one node a change adds, plans otherwise than before or brings to another server.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AssessedNode {
    pub plan: NodeMemoryPlan,
    /// For a server without the room for what the change adds of the node there, another server its
    /// placement rules allow that has it.
    pub elsewhere: BTreeMap<ClusterNodeName, ClusterNodeName>,
}

/// A parametrizer whose input has more partitions than its `MAX BRANCHES`. Every partition holds at
/// least one branch, so the parametrizer holds as many as it has partitions.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CrowdedParametrizer {
    pub parametrizer: ParametrizerName,
    pub partitions: NonZeroU16,
    pub max_branches: NonZeroU64,
}

/// What a change is planned to add to the memory of its servers, and the room they had when it was
/// planned.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[serde(from = "MemoryAssessmentParts")]
pub struct MemoryAssessment {
    /// Every node the change adds, plans otherwise than before or brings to another server, in
    /// order.
    pub nodes: Vec<AssessedNode>,
    /// The room of every server a unit can run on.
    pub servers: BTreeMap<ClusterNodeName, PlannedServerRoom>,
    pub crowded: Vec<CrowdedParametrizer>,
}

/// What serde reads of an assessment: everything it writes but the figures that follow from it.
#[derive(Deserialize)]
struct MemoryAssessmentParts {
    nodes: Vec<AssessedNode>,
    servers: BTreeMap<ClusterNodeName, AssessedServerParts>,
    crowded: Vec<CrowdedParametrizer>,
}

#[derive(Deserialize)]
struct AssessedServerParts {
    room: PlannedServerRoom,
}

impl From<MemoryAssessmentParts> for MemoryAssessment {
    fn from(parts: MemoryAssessmentParts) -> Self {
        let MemoryAssessmentParts {
            nodes,
            servers,
            crowded,
        } = parts;
        Self {
            nodes,
            servers: servers
                .into_iter()
                .map(|(server, AssessedServerParts { room })| (server, room))
                .collect(),
            crowded,
        }
    }
}

impl Serialize for MemoryAssessment {
    /// The assessment, with what it comes to on each server.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Server<'assessment> {
            room: &'assessment PlannedServerRoom,
            planned: PlannedMemory,
            short_by: Option<PlannedMemory>,
        }
        #[derive(Serialize)]
        struct Projection<'assessment> {
            nodes: &'assessment [AssessedNode],
            servers: BTreeMap<&'assessment ClusterNodeName, Server<'assessment>>,
            crowded: &'assessment [CrowdedParametrizer],
        }
        let mut servers = BTreeMap::new();
        for assessed in self.on_servers() {
            servers.insert(
                assessed.server,
                Server {
                    room: assessed.room,
                    planned: assessed.planned,
                    short_by: assessed.short_by(),
                },
            );
        }
        Projection {
            nodes: &self.nodes,
            servers,
            crowded: &self.crowded,
        }
        .serialize(serializer)
    }
}

impl MemoryAssessment {
    /// Whether the change plans memory for no graph node and crowds no parametrizer, so there is
    /// nothing to show of it but the servers' room.
    pub fn plans_nothing(&self) -> bool {
        self.nodes.is_empty() && self.crowded.is_empty()
    }

    /// What the change comes to on each server it was planned for, in order.
    pub fn on_servers(&self) -> Vec<AssessedServer<'_>> {
        self.servers
            .iter()
            .map(|(server, room)| AssessedServer {
                server,
                room,
                planned: self.planned_for(server),
            })
            .collect()
    }

    /// What the change is planned to add to `server` in all.
    pub fn planned_for(&self, server: &ClusterNodeName) -> PlannedMemory {
        let mut planned = PlannedMemory::NOTHING;
        for node in &self.nodes {
            planned = planned.plus(node.plan.added_to(server).planned);
        }
        planned
    }

    /// The room each server has left for a change planned after this one, once it holds what this
    /// one is planned to add.
    pub fn rooms_left(&self) -> BTreeMap<ClusterNodeName, PlannedServerRoom> {
        let mut left = BTreeMap::new();
        for (server, room) in &self.servers {
            left.insert(server.clone(), room.once_holding(self.planned_for(server)));
        }
        left
    }

    /// What the change adds to `server`: every node with a unit it brings there or plans more
    /// memory for.
    fn added_to(&self, server: &ClusterNodeName) -> Vec<NodeShortfall> {
        let mut nodes = Vec::new();
        for AssessedNode { plan, elsewhere } in &self.nodes {
            let added = plan.added_to(server);
            let Some(units) = NonZeroU64::new(added.units) else {
                continue;
            };
            nodes.push(NodeShortfall {
                node: plan.parts.node.clone(),
                units,
                planned: added.planned,
                basis: plan.basis(),
                elsewhere: elsewhere.get(server).cloned(),
            });
        }
        nodes
    }

    /// What the operator is warned about before the change runs.
    pub fn warnings(&self) -> MemoryWarnings {
        let mut shortfalls = Vec::new();
        for (server, room) in &self.servers {
            let PlannedServerRoom::Read(room) = room else {
                continue;
            };
            let shortfall = ServerShortfall {
                server: server.clone(),
                room: room.clone(),
                nodes: self.added_to(server),
            };
            if shortfall.short_by().is_some() {
                shortfalls.push(shortfall);
            }
        }
        let mut awaiting = Vec::new();
        for AssessedNode { plan, elsewhere: _ } in &self.nodes {
            let PlannedUnits::AwaitingPartitions { .. } = plan.parts.units else {
                continue;
            };
            let planned = plan.planned();
            // A relay nothing writes to holds nothing, however many partitions it gets.
            if planned == PlannedMemory::NOTHING {
                continue;
            }
            awaiting.push(AwaitingMemory {
                node: plan.parts.node.clone(),
                planned,
                basis: plan.basis(),
            });
        }
        MemoryWarnings {
            shortfalls,
            awaiting,
            crowded: self.crowded.clone(),
        }
    }
}

/// What a change adds to one server of one node.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct NodeShortfall {
    pub node: NodeRef,
    /// How many of the node's units are added.
    pub units: NonZeroU64,
    pub planned: PlannedMemory,
    pub basis: PlanBasis,
    /// Another server with room for it that its placement rules allow, when there is one.
    pub elsewhere: Option<ClusterNodeName>,
}

/// A server that lacks the room for what a change adds to it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ServerShortfall {
    pub server: ClusterNodeName,
    pub room: MemoryRoom,
    /// Everything the change adds to the server.
    pub nodes: Vec<NodeShortfall>,
}

impl Serialize for ServerShortfall {
    /// The shortfall, with what the change adds in all and how much more that is than the room.
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Projection<'shortfall> {
            server: &'shortfall ClusterNodeName,
            room: &'shortfall MemoryRoom,
            planned: PlannedMemory,
            short_by: Option<PlannedMemory>,
            nodes: &'shortfall [NodeShortfall],
        }
        Projection {
            server: &self.server,
            room: &self.room,
            planned: self.planned(),
            short_by: self.short_by(),
            nodes: &self.nodes,
        }
        .serialize(serializer)
    }
}

impl ServerShortfall {
    /// What the change adds to the server in all.
    pub fn planned(&self) -> PlannedMemory {
        let mut planned = PlannedMemory::NOTHING;
        for node in &self.nodes {
            planned = planned.plus(node.planned);
        }
        planned
    }

    /// How much more that is than the server has room for.
    pub fn short_by(&self) -> Option<PlannedMemory> {
        self.planned().beyond(self.room.bytes)
    }
}

/// A node that is planned before its input has reported how many partitions it has.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct AwaitingMemory {
    pub node: NodeRef,
    /// What is planned for the node in all. What one partition is planned to hold is not known.
    pub planned: PlannedMemory,
    pub basis: PlanBasis,
}

/// What an operator is warned about when a change is planned. No warning refuses the change.
///
/// A command that makes several changes, one after the other, warns of each of them in turn, so a
/// server that two of them do not fit on is listed twice.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct MemoryWarnings {
    /// The servers that lack the room for what a change adds to them, in order.
    pub shortfalls: Vec<ServerShortfall>,
    /// The nodes whose number of partitions is not known yet, in order.
    pub awaiting: Vec<AwaitingMemory>,
    /// The parametrizers whose input has more partitions than `MAX BRANCHES`, in order.
    pub crowded: Vec<CrowdedParametrizer>,
}

impl MemoryWarnings {
    pub fn is_empty(&self) -> bool {
        self.shortfalls.is_empty() && self.awaiting.is_empty() && self.crowded.is_empty()
    }

    /// Adds what a later change of the same command is warned about.
    pub fn append(&mut self, later: &Self) {
        self.shortfalls.extend(later.shortfalls.iter().cloned());
        self.awaiting.extend(later.awaiting.iter().cloned());
        self.crowded.extend(later.crowded.iter().cloned());
    }
}

#[cfg(test)]
mod tests;
