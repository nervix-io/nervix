//! Independently retained host access to the typed report of a `SYNC`: how the statement ended, how
//! far each partition came, and which states have no saved form.
//!
//! Layer: edges.
//! - **Owns.** The report retained apart from its outcome, indexed access to its partitions and its
//!   unsaved states, and the enumerations a host reads them with, with their stable values.
//! - **Depends on.** The verified report vocabulary and the unit kinds an inspection shows.
//! - **Must not know.** Command text, how a partition is saved or copied, or any host language.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the retained sync report's host handle")
)]

use std::{collections::BTreeSet, time::Duration};

use nervix_models::{
    ClusterNodeName, DomainName, ModelKind, ModelName, NodeRef, SyncCancellation, SyncReplicas,
    SyncTarget, SyncedPartition, Unit,
};
use nervix_primitives::sync::Arc;

use crate::inspection::{InspectionUnitKind, unit_index};

/// The safety a `SYNC` asked for: where the state of every partition had to be, with the stable
/// values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum SyncLevel {
    /// On the disk of the server that runs the partition.
    DurableToOwner = 1,
    /// On the disk of the server that runs the partition, and on the disks of as many replicas as
    /// the statement named.
    DurableToReplicas = 2,
    /// On the disk of the server that runs the partition, and on the disks of as many replicas as
    /// the cluster keeps of every partition.
    DurableToAllReplicas = 3,
    /// On as many replicas as the statement named, at least in memory.
    InMemoryToReplicas = 4,
    /// On as many replicas as the cluster keeps of every partition, at least in memory.
    InMemoryToAllReplicas = 5,
}

impl From<nervix_models::SyncLevel> for SyncLevel {
    fn from(level: nervix_models::SyncLevel) -> Self {
        use nervix_models::SyncLevel::{Durable, InMemory};

        match level {
            Durable(SyncTarget::Owner) => Self::DurableToOwner,
            Durable(SyncTarget::Replicas(SyncReplicas::Count(_))) => Self::DurableToReplicas,
            Durable(SyncTarget::Replicas(SyncReplicas::All)) => Self::DurableToAllReplicas,
            InMemory(SyncReplicas::Count(_)) => Self::InMemoryToReplicas,
            InMemory(SyncReplicas::All) => Self::InMemoryToAllReplicas,
        }
    }
}

/// How a `SYNC` ended, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum SyncEnding {
    /// Every partition reached the level.
    Reached = 1,
    /// `CANCEL` from any session, or the interruption of the one that waited, called it off.
    CancelledByRequest = 2,
    /// Its own `CANCEL AFTER` passed.
    CancelledByLimit = 3,
    /// The domain began to stop, which never waits for a `SYNC`.
    CancelledByStop = 4,
    /// The server that ran it no longer leads the cluster, and the new leader does not go on with
    /// it.
    CancelledByLeadershipLoss = 5,
    /// A partition can no longer reach the level, so it ended without waiting for the others.
    Failed = 6,
}

impl From<nervix_models::SyncEnding> for SyncEnding {
    fn from(ending: nervix_models::SyncEnding) -> Self {
        use nervix_models::SyncEnding::{Cancelled, Failed, Reached};

        match ending {
            Reached => Self::Reached,
            Cancelled(SyncCancellation::Requested) => Self::CancelledByRequest,
            Cancelled(SyncCancellation::Limit { .. }) => Self::CancelledByLimit,
            Cancelled(SyncCancellation::DomainStopped) => Self::CancelledByStop,
            Cancelled(SyncCancellation::LeadershipLost) => Self::CancelledByLeadershipLoss,
            Failed => Self::Failed,
        }
    }
}

/// Whether one partition reached the level, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum PartitionSyncOutcome {
    /// Everything the partition held at the request is where the level asks for it.
    Reached = 1,
    /// The statement ended while the partition still waited.
    Cancelled = 2,
    /// The partition can no longer reach the level for what it held at the request.
    Failed = 3,
}

/// What a cancelled partition was waiting for, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum SyncWaitKind {
    /// A server to run it: none did.
    NoOwner = 1,
    /// The server that runs it, which had not begun to save it: it took the partition over, started
    /// it, handed it to another server, was being replaced by one, or could not be reached.
    Owner = 2,
    /// The server that runs it, which was saving some of its states.
    Save = 3,
    /// Memory or a free worker on the server that runs it, to save some of its states with.
    Capacity = 4,
    /// More servers to keep a copy: the cluster has fewer than the level asks for.
    Servers = 5,
    /// Replicas that had not confirmed their copies yet.
    Replicas = 6,
}

/// Why a partition can no longer reach the level, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum SyncFailure {
    /// The server that ran the partition was lost. The copy that took its place may lack what
    /// changed before the request.
    OwnerLost = 1,
    /// The server that runs the partition could not save its state.
    SaveFailed = 2,
}

impl From<nervix_models::SyncFailure> for SyncFailure {
    fn from(failure: nervix_models::SyncFailure) -> Self {
        match failure {
            nervix_models::SyncFailure::OwnerLost => Self::OwnerLost,
            nervix_models::SyncFailure::SaveFailed => Self::SaveFailed,
        }
    }
}

/// A state a graph node keeps, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum OwnershipStateComponent {
    /// The metrics a graph node aggregates over its branches.
    BranchAggregated = 1,
    /// The branches a graph node has, which name the branches whose own states it keeps.
    BranchLifecycle = 2,
    /// The keys a deduplicator has seen within its time.
    Deduplicator = 3,
    /// The positions a Kafka topic ingestor has read, which the domain keeps.
    KafkaOffsets = 4,
    /// The rows of a relay's materialized state.
    MaterializedRelay = 5,
    /// What a WASM processor's guest saved.
    WasmProcessor = 6,
    /// The windows a window processor has open.
    WindowProcessor = 7,
    /// The tensors an inferencer carries from one message to the next.
    Inferencer = 8,
    /// Rows a reorderer holds until their release time.
    ReordererRows = 9,
    /// Records a correlator holds until their partner arrives.
    CorrelatorRecords = 10,
    /// Messages a `REQUIRED WAIT` retains until their state is present.
    RequiredWaitMessages = 11,
    /// Records an emitter has not completed at its completion point: the publish confirmation, or
    /// the commit.
    EmitterUncommittedRecords = 12,
    /// Rows an Iceberg emitter staged for its next commit.
    IcebergStagedRows = 13,
    /// What an ingestor's `RATE LIMIT` still allows.
    RateLimitAllowances = 14,
}

impl From<nervix_models::OwnershipStateComponent> for OwnershipStateComponent {
    fn from(state: nervix_models::OwnershipStateComponent) -> Self {
        use nervix_models::OwnershipStateComponent as State;

        match state {
            State::BranchAggregated => Self::BranchAggregated,
            State::BranchLifecycle => Self::BranchLifecycle,
            State::Deduplicator => Self::Deduplicator,
            State::KafkaOffsets => Self::KafkaOffsets,
            State::MaterializedRelay => Self::MaterializedRelay,
            State::WasmProcessor => Self::WasmProcessor,
            State::WindowProcessor => Self::WindowProcessor,
            State::Inferencer => Self::Inferencer,
            State::ReordererRows => Self::ReordererRows,
            State::CorrelatorRecords => Self::CorrelatorRecords,
            State::RequiredWaitMessages => Self::RequiredWaitMessages,
            State::EmitterUncommittedRecords => Self::EmitterUncommittedRecords,
            State::IcebergStagedRows => Self::IcebergStagedRows,
            State::RateLimitAllowances => Self::RateLimitAllowances,
        }
    }
}

/// The states in the order the report lists them, which host indexes address.
fn listed(
    states: &BTreeSet<nervix_models::OwnershipStateComponent>,
) -> Vec<OwnershipStateComponent> {
    states.iter().copied().map(Into::into).collect()
}

/// What a partition was waiting for when its `SYNC` ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncWait {
    subject: WaitSubject,
}

/// What each kind of wait names.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WaitSubject {
    NoOwner,
    Owner,
    Save(Vec<OwnershipStateComponent>),
    Capacity(Vec<OwnershipStateComponent>),
    Servers(u32),
    Replicas(Vec<ClusterNodeName>),
}

impl From<&nervix_models::SyncWait> for SyncWait {
    fn from(wait: &nervix_models::SyncWait) -> Self {
        let subject = match wait {
            nervix_models::SyncWait::NoOwner => WaitSubject::NoOwner,
            nervix_models::SyncWait::Owner => WaitSubject::Owner,
            nervix_models::SyncWait::Save { states } => WaitSubject::Save(listed(states)),
            nervix_models::SyncWait::Capacity { states } => WaitSubject::Capacity(listed(states)),
            nervix_models::SyncWait::Servers { assigned } => WaitSubject::Servers(*assigned),
            nervix_models::SyncWait::Replicas { nodes } => {
                WaitSubject::Replicas(nodes.iter().cloned().collect())
            }
        };
        Self { subject }
    }
}

impl SyncWait {
    pub fn kind(&self) -> SyncWaitKind {
        match &self.subject {
            WaitSubject::NoOwner => SyncWaitKind::NoOwner,
            WaitSubject::Owner => SyncWaitKind::Owner,
            WaitSubject::Save(_) => SyncWaitKind::Save,
            WaitSubject::Capacity(_) => SyncWaitKind::Capacity,
            WaitSubject::Servers(_) => SyncWaitKind::Servers,
            WaitSubject::Replicas(_) => SyncWaitKind::Replicas,
        }
    }

    /// The states that still had to be saved, at least one and in the order
    /// [`OwnershipStateComponent`] declares them. `None` unless the partition waited for a save or
    /// for the capacity to save with.
    pub fn states(&self) -> Option<&[OwnershipStateComponent]> {
        match &self.subject {
            WaitSubject::Save(states) | WaitSubject::Capacity(states) => Some(states),
            WaitSubject::NoOwner
            | WaitSubject::Owner
            | WaitSubject::Servers(_)
            | WaitSubject::Replicas(_) => None,
        }
    }

    /// How many servers keep a copy of the partition, fewer than the level asks for. `None` unless
    /// the partition waited for more of them.
    pub fn assigned(&self) -> Option<u32> {
        match &self.subject {
            WaitSubject::Servers(assigned) => Some(*assigned),
            WaitSubject::NoOwner
            | WaitSubject::Owner
            | WaitSubject::Save(_)
            | WaitSubject::Capacity(_)
            | WaitSubject::Replicas(_) => None,
        }
    }

    /// The servers that keep a copy and had not confirmed it, at least one and in name order.
    /// `None` unless the partition waited for them.
    pub fn nodes(&self) -> Option<&[ClusterNodeName]> {
        match &self.subject {
            WaitSubject::Replicas(nodes) => Some(nodes),
            WaitSubject::NoOwner
            | WaitSubject::Owner
            | WaitSubject::Save(_)
            | WaitSubject::Capacity(_)
            | WaitSubject::Servers(_) => None,
        }
    }
}

/// How one partition ended, with what only that ending has.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PartitionEnd {
    Reached,
    Cancelled(SyncWait),
    Failed(SyncFailure),
}

/// One partition a `SYNC` covered, and how it ended.
///
/// One server runs a unit of a graph node, so a unit is one partition. The exception is a graph
/// node that runs on every server, such as an HTTP endpoint's ingestor: its unit is a partition on
/// each of them, and no replica copies its state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSync {
    entity_kind: ModelKind,
    entity: ModelName,
    unit: Unit,
    owner: Option<ClusterNodeName>,
    /// How many replicas confirmed the partition's whole state at the level.
    pub confirmed: u32,
    /// How many replicas had to confirm it: as many as the level asks for, and none for a graph
    /// node that runs on every server.
    pub asked: u32,
    end: PartitionEnd,
}

impl PartitionSync {
    fn new(partition: &SyncedPartition, sync: &nervix_models::PartitionSync) -> Self {
        let end = match &sync.outcome {
            nervix_models::PartitionSyncOutcome::Reached => PartitionEnd::Reached,
            nervix_models::PartitionSyncOutcome::Cancelled { waiting_for } => {
                PartitionEnd::Cancelled(waiting_for.into())
            }
            nervix_models::PartitionSyncOutcome::Failed { reason } => {
                PartitionEnd::Failed((*reason).into())
            }
        };
        Self {
            entity_kind: partition.unit.node.kind,
            entity: partition.unit.node.identifier.clone(),
            unit: partition.unit.unit,
            owner: partition.owner.clone(),
            confirmed: sync.confirmed,
            asked: sync.asked,
            end,
        }
    }

    /// The entity's kind as Plexus names it, such as `WINDOW PROCESSOR`.
    pub fn entity_kind(&self) -> &'static str {
        self.entity_kind.keyword_phrase()
    }

    pub fn entity(&self) -> &str {
        self.entity.as_str()
    }

    pub fn unit_kind(&self) -> InspectionUnitKind {
        self.unit.kind().into()
    }

    /// The unit's number among the entity's partitions or instances. `None` for its single unit.
    pub fn unit_index(&self) -> Option<u64> {
        unit_index(self.unit)
    }

    /// The server that ran the partition last, its new one after a move and the lost one after a
    /// loss. `None` while no server ran it.
    pub fn owner(&self) -> Option<&str> {
        self.owner.as_ref().map(ClusterNodeName::as_str)
    }

    pub fn outcome(&self) -> PartitionSyncOutcome {
        match &self.end {
            PartitionEnd::Reached => PartitionSyncOutcome::Reached,
            PartitionEnd::Cancelled(_) => PartitionSyncOutcome::Cancelled,
            PartitionEnd::Failed(_) => PartitionSyncOutcome::Failed,
        }
    }

    /// What the partition was waiting for. `None` unless it was cancelled.
    pub fn waiting_for(&self) -> Option<&SyncWait> {
        match &self.end {
            PartitionEnd::Cancelled(wait) => Some(wait),
            PartitionEnd::Reached | PartitionEnd::Failed(_) => None,
        }
    }

    /// Why the partition can no longer reach the level. `None` unless it failed.
    pub fn failure(&self) -> Option<SyncFailure> {
        match &self.end {
            PartitionEnd::Failed(failure) => Some(*failure),
            PartitionEnd::Reached | PartitionEnd::Cancelled(_) => None,
        }
    }
}

/// The states one graph node keeps that have no saved form, so neither a `SYNC` nor the regular
/// schedule saves them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsavedStates {
    entity_kind: ModelKind,
    entity: ModelName,
    states: Vec<OwnershipStateComponent>,
}

impl UnsavedStates {
    fn new(entity: &NodeRef, states: &BTreeSet<nervix_models::OwnershipStateComponent>) -> Self {
        Self {
            entity_kind: entity.kind,
            entity: entity.identifier.clone(),
            states: listed(states),
        }
    }

    /// The entity's kind as Plexus names it, such as `REORDERER`.
    pub fn entity_kind(&self) -> &'static str {
        self.entity_kind.keyword_phrase()
    }

    pub fn entity(&self) -> &str {
        self.entity.as_str()
    }

    /// The states, at least one and in the order [`OwnershipStateComponent`] declares them.
    pub fn states(&self) -> &[OwnershipStateComponent] {
        &self.states
    }
}

/// How a `SYNC` of a domain ended, how far each partition came, and what the domain keeps that no
/// save covers.
#[derive(Debug, Clone)]
pub struct SyncReport {
    captured: Arc<CapturedSync>,
}

/// The report's entries in declared order, which host indexes address.
#[derive(Debug)]
struct CapturedSync {
    domain: DomainName,
    level: nervix_models::SyncLevel,
    ending: nervix_models::SyncEnding,
    partitions: Vec<PartitionSync>,
    unsaved: Vec<UnsavedStates>,
}

impl SyncReport {
    pub(crate) fn new(report: &nervix_models::SyncReport) -> Self {
        let mut partitions = Vec::with_capacity(report.partitions.len());
        for (partition, sync) in &report.partitions {
            partitions.push(PartitionSync::new(partition, sync));
        }
        let mut unsaved = Vec::with_capacity(report.unsaved.len());
        for (entity, states) in &report.unsaved {
            unsaved.push(UnsavedStates::new(entity, states));
        }
        Self {
            captured: Arc::new(CapturedSync {
                domain: report.domain.clone(),
                level: report.level,
                ending: report.ending,
                partitions,
                unsaved,
            }),
        }
    }

    /// The domain whose state the statement saved.
    pub fn domain(&self) -> &str {
        self.captured.domain.as_str()
    }

    pub fn level(&self) -> SyncLevel {
        self.captured.level.into()
    }

    /// How many replicas of each partition the statement named, at least one. `None` for a level
    /// that names no number.
    pub fn level_replicas(&self) -> Option<u32> {
        let replicas = match self.captured.level {
            nervix_models::SyncLevel::Durable(SyncTarget::Owner) => return None,
            nervix_models::SyncLevel::Durable(SyncTarget::Replicas(replicas))
            | nervix_models::SyncLevel::InMemory(replicas) => replicas,
        };
        match replicas {
            SyncReplicas::Count(count) => Some(count.get()),
            SyncReplicas::All => None,
        }
    }

    pub fn ending(&self) -> SyncEnding {
        self.captured.ending.into()
    }

    /// The `CANCEL AFTER` that passed. `None` unless it ended the statement.
    pub fn cancel_after(&self) -> Option<Duration> {
        match self.captured.ending {
            nervix_models::SyncEnding::Cancelled(SyncCancellation::Limit { after }) => Some(after),
            nervix_models::SyncEnding::Cancelled(
                SyncCancellation::Requested
                | SyncCancellation::DomainStopped
                | SyncCancellation::LeadershipLost,
            )
            | nervix_models::SyncEnding::Reached
            | nervix_models::SyncEnding::Failed => None,
        }
    }

    /// Every partition whose state is saved, once each, ordered by its entity's kind's text, such
    /// as `window_processor`, then by the entity's name, then by the unit and then by the owner.
    pub fn partitions(&self) -> &[PartitionSync] {
        &self.captured.partitions
    }

    /// Every graph node that keeps a state with no saved form, ordered by its kind's text and then
    /// by its name.
    pub fn unsaved(&self) -> &[UnsavedStates] {
        &self.captured.unsaved
    }
}
