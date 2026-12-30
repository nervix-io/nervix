//! Independently retained host access to the typed reports of a command: what dropping entities
//! discarded, how a stop ended and what it cut, and, in the module below this one, how a `SYNC`
//! ended.
//!
//! Layer: edges.
//! - **Owns.** Each report retained apart from its outcome, indexed access to its entries, and the
//!   enumerations a host reads it with, with their stable values.
//! - **Depends on.** The verified report vocabulary.
//! - **Must not know.** Command text, how a report was collected or any host language.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns retained command report host handles")
)]

mod sync_report;

use nervix_models::{
    ClusterNodeName, CommandExecutionReference, DomainName, ModelKind, ModelName, NodeStopReport,
    StopRequestId,
};
use nervix_primitives::sync::Arc;
pub use sync_report::{
    OwnershipStateComponent, PartitionSync, PartitionSyncOutcome, SyncEnding, SyncFailure,
    SyncLevel, SyncReport, SyncWait, SyncWaitKind, UnsavedStates,
};

/// What a dropped entity held when its nodes destroyed it, by kind, with the stable values every
/// host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum DiscardedWorkKind {
    UndeliveredRecords = 1,
    HeldRows = 2,
    WaitingRecords = 3,
    WaitingMessages = 4,
    RetainedPayloads = 5,
    RelayMessages = 6,
    UnprocessedMessages = 7,
}

impl From<nervix_models::DiscardedWorkKind> for DiscardedWorkKind {
    fn from(kind: nervix_models::DiscardedWorkKind) -> Self {
        match kind {
            nervix_models::DiscardedWorkKind::UndeliveredRecords => Self::UndeliveredRecords,
            nervix_models::DiscardedWorkKind::HeldRows => Self::HeldRows,
            nervix_models::DiscardedWorkKind::WaitingRecords => Self::WaitingRecords,
            nervix_models::DiscardedWorkKind::WaitingMessages => Self::WaitingMessages,
            nervix_models::DiscardedWorkKind::RetainedPayloads => Self::RetainedPayloads,
            nervix_models::DiscardedWorkKind::RelayMessages => Self::RelayMessages,
            nervix_models::DiscardedWorkKind::UnprocessedMessages => Self::UnprocessedMessages,
        }
    }
}

/// How a stop ended, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum StopEnding {
    /// Every message in motion came to rest before the domain's tasks ended.
    Completed = 1,
    /// An operator's request ended the domain's tasks while work was still in motion.
    EnforcedByOperator = 2,
    /// The licensing stop ended the domain's tasks while work was still in motion.
    EnforcedByLicensing = 3,
}

/// What a stop's teardown cut, by kind, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum StopCutKind {
    /// Steps a node had in hand, and batches it had queued, collected or buffered for a route.
    NodeWorkInMotion = 1,
    /// Batches a relay was still delivering to consumers that take them.
    RelayBatchesInMotion = 2,
    /// A relay that took a batch while the node looked at what the domain held.
    RelayAdmitting = 3,
    /// Records an emitter held to publish, the records of a publish on the wire included. A record
    /// its connector confirmed as delivered is not counted, however much of its batch is left.
    EmitterRecordsInMotion = 4,
    /// Publish attempts of an emitter that were on the wire.
    PublishOnTheWire = 5,
    ReordererRows = 6,
    CorrelatorRecords = 7,
    RequiredWaitMessages = 8,
    EmitterUndelivered = 9,
    BranchLimitEntry = 10,
    RelayBatches = 11,
    NodeBatches = 12,
    IngestorPauseBuffer = 13,
}

impl From<nervix_models::StopCutKind> for StopCutKind {
    fn from(kind: nervix_models::StopCutKind) -> Self {
        match kind {
            nervix_models::StopCutKind::NodeWorkInMotion => Self::NodeWorkInMotion,
            nervix_models::StopCutKind::RelayBatchesInMotion => Self::RelayBatchesInMotion,
            nervix_models::StopCutKind::RelayAdmitting => Self::RelayAdmitting,
            nervix_models::StopCutKind::EmitterRecordsInMotion => Self::EmitterRecordsInMotion,
            nervix_models::StopCutKind::PublishOnTheWire => Self::PublishOnTheWire,
            nervix_models::StopCutKind::ReordererRows => Self::ReordererRows,
            nervix_models::StopCutKind::CorrelatorRecords => Self::CorrelatorRecords,
            nervix_models::StopCutKind::RequiredWaitMessages => Self::RequiredWaitMessages,
            nervix_models::StopCutKind::EmitterUndelivered => Self::EmitterUndelivered,
            nervix_models::StopCutKind::BranchLimitEntry => Self::BranchLimitEntry,
            nervix_models::StopCutKind::RelayBatches => Self::RelayBatches,
            nervix_models::StopCutKind::NodeBatches => Self::NodeBatches,
            nervix_models::StopCutKind::IngestorPauseBuffer => Self::IngestorPauseBuffer,
        }
    }
}

/// Why a stop's teardown cut what an entity held, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum StopCutReason {
    /// The stop ended work that was still in motion: an enforcement's, or a completed stop's,
    /// when work moved again after its drain had rested.
    Enforcement = 1,
    /// The kind has no saved form yet, so a stop cuts what it holds rather than wait for it.
    NotSavedYet = 2,
    /// The stop ended the ingestor's session and the payloads it retained.
    SessionEnded = 3,
}

impl From<nervix_models::StopCutReason> for StopCutReason {
    fn from(reason: nervix_models::StopCutReason) -> Self {
        match reason {
            nervix_models::StopCutReason::Enforcement => Self::Enforcement,
            nervix_models::StopCutReason::NotSavedYet => Self::NotSavedYet,
            nervix_models::StopCutReason::SessionEnded => Self::SessionEnded,
        }
    }
}

/// The work of one kind the nodes that reported discarded for a dropped entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscardedWork {
    pub kind: DiscardedWorkKind,
    /// Records, rows, messages or payloads, as the kind counts them.
    pub items: u64,
}

/// One dropped entity and what the nodes that reported discarded for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedEntity {
    kind: ModelKind,
    name: ModelName,
    discarded: Vec<DiscardedWork>,
}

impl DroppedEntity {
    /// The entity's kind as Plexus names it, such as `WINDOW PROCESSOR`.
    pub fn kind(&self) -> &'static str {
        self.kind.keyword_phrase()
    }

    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// The discarded work, at most one entry per kind. Empty when nothing was discarded.
    pub fn discarded(&self) -> &[DiscardedWork] {
        &self.discarded
    }
}

/// What the nodes discarded for the entities a command dropped.
#[derive(Debug, Clone)]
pub struct DropReport {
    captured: Arc<CapturedDrop>,
}

/// The report's entries in declared order, which host indexes address.
#[derive(Debug)]
struct CapturedDrop {
    entities: Vec<DroppedEntity>,
    unreported: Vec<ClusterNodeName>,
}

impl DropReport {
    pub(crate) fn new(report: &nervix_models::DropReport) -> Self {
        let mut entities = Vec::with_capacity(report.entities.len());
        for (entity, discarded) in &report.entities {
            let discarded = discarded
                .iter()
                .map(|(kind, items)| DiscardedWork {
                    kind: (*kind).into(),
                    items: *items,
                })
                .collect();
            entities.push(DroppedEntity {
                kind: entity.kind,
                name: entity.identifier.clone(),
                discarded,
            });
        }
        Self {
            captured: Arc::new(CapturedDrop {
                entities,
                unreported: report.unreported.iter().cloned().collect(),
            }),
        }
    }

    /// Each dropped entity that runs on nodes, ordered by its kind's text, such as
    /// `window_processor`, and then by its name.
    pub fn entities(&self) -> &[DroppedEntity] {
        &self.captured.entities
    }

    /// The nodes whose discards are not known, in name order.
    pub fn unreported(&self) -> &[ClusterNodeName] {
        &self.captured.unreported
    }
}

/// One cut of one entity's work on one node. A node has at most one cut of an entity for each kind,
/// and the counts of the states of motion overlap, so counts of different kinds do not add up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopCut {
    entity_kind: ModelKind,
    entity: ModelName,
    pub kind: StopCutKind,
    pub reason: StopCutReason,
    /// Rows, records, messages, batches, steps, publishes or payloads, as the kind counts them.
    pub items: u64,
}

impl From<&nervix_models::StopCut> for StopCut {
    fn from(cut: &nervix_models::StopCut) -> Self {
        Self {
            entity_kind: cut.entity.kind,
            entity: cut.entity.identifier.clone(),
            kind: cut.kind.into(),
            reason: cut.kind.reason().into(),
            items: cut.items,
        }
    }
}

impl StopCut {
    /// The entity's kind as Plexus names it, such as `WINDOW PROCESSOR`.
    pub fn entity_kind(&self) -> &'static str {
        self.entity_kind.keyword_phrase()
    }

    pub fn entity(&self) -> &str {
        self.entity.as_str()
    }
}

/// What one node's teardown cut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopNode {
    node: ClusterNodeName,
    cuts: Option<Vec<StopCut>>,
}

impl StopNode {
    pub fn node(&self) -> &str {
        self.node.as_str()
    }

    /// Every cut of the node's teardown, each entity and kind at most once and in order, empty when
    /// it cut nothing. `None` when the node left or restarted before its report was collected, so
    /// what it cut is not known.
    pub fn cuts(&self) -> Option<&[StopCut]> {
        self.cuts.as_deref()
    }
}

/// How a stop ended and what its teardown cut.
#[derive(Debug, Clone)]
pub struct StopReport {
    captured: Arc<CapturedStop>,
}

#[derive(Debug)]
struct CapturedStop {
    domain: DomainName,
    ending: nervix_models::StopEnding,
    nodes: Vec<StopNode>,
}

impl StopReport {
    pub(crate) fn new(report: &nervix_models::StopReport) -> Self {
        let mut nodes = Vec::with_capacity(report.teardown.nodes.len());
        for (node, teardown) in &report.teardown.nodes {
            let cuts = match teardown {
                NodeStopReport::Reported { cuts } => {
                    Some(cuts.list().iter().map(StopCut::from).collect())
                }
                NodeStopReport::Unreported => None,
            };
            nodes.push(StopNode {
                node: node.clone(),
                cuts,
            });
        }
        Self {
            captured: Arc::new(CapturedStop {
                domain: report.domain.clone(),
                ending: report.ending.clone(),
                nodes,
            }),
        }
    }

    /// The domain that stopped.
    pub fn domain(&self) -> &str {
        self.captured.domain.as_str()
    }

    pub fn ending(&self) -> StopEnding {
        match &self.captured.ending {
            nervix_models::StopEnding::Completed => StopEnding::Completed,
            nervix_models::StopEnding::Enforced {
                by: StopRequestId::Operator(_),
            } => StopEnding::EnforcedByOperator,
            nervix_models::StopEnding::Enforced {
                by: StopRequestId::Licensing,
            } => StopEnding::EnforcedByLicensing,
        }
    }

    /// The execution reference of the operator's request that enforced the stop. `None` when the
    /// stop completed or the licensing stop enforced it.
    pub fn enforcing_request(&self) -> Option<&CommandExecutionReference> {
        match &self.captured.ending {
            nervix_models::StopEnding::Enforced {
                by: StopRequestId::Operator(reference),
            } => Some(reference),
            nervix_models::StopEnding::Enforced {
                by: StopRequestId::Licensing,
            }
            | nervix_models::StopEnding::Completed => None,
        }
    }

    /// Every node that ran the domain, in name order.
    pub fn nodes(&self) -> &[StopNode] {
        &self.captured.nodes
    }
}
