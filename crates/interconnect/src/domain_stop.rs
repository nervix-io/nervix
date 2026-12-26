//! Typed node-to-node questions of a domain stop: the drain the leader's stop owner runs while the
//! domain stops, and the report each node's teardown keeps of what it cut. Both travel as
//! questions of the drain exchange.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The steps of a stop's drain, a node's view of a stopping domain, and the stop
//!   report question and its answer.
//! - **Depends on.** The drain exchange's question identity and typed vocabulary identities.
//! - **Must not know.** How a node classifies its work, how a teardown cuts it, or what the stop's
//!   owner decides from the views.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{CoordinationIdentity, DomainName, NodeRef, StopCuts};
use rkyv::{Archive, Deserialize, Serialize};

/// The step of a stop's drain the owner asks a node to hold.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum StopDrainStep {
    /// Stands: while the node holds work in motion of the domain it releases it with force-flush
    /// generations, and it announces each new view until the owner withdraws the question.
    Release,
    /// Settles at once: the node reads its view, starts the force-flush generation that confirms
    /// nothing is still moving, and answers with that view.
    Confirm,
    /// Settles once the confirming generation completed on the node, or as soon as the node holds
    /// work in motion again, with its view then.
    Settle,
}

/// Why an entity's work holds a stop open, or what it holds that the stop will cut.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum StopWaitKind {
    /// An ingestor that has not stopped admitting.
    AdmittingIngestor,
    /// A generator still producing.
    ActiveGenerator,
    /// Work a node has in hand or queued, or collected and route-buffered work a flush releases.
    NodeWork,
    /// Batches a relay holds for consumers that take them.
    RelayBatches,
    /// A relay that admitted a batch while the node read its view.
    AdmittingRelay,
    /// Records an emitter holds that its next flush publishes.
    EmitterBuffer,
    /// A publish attempt of an emitter on the wire, which runs to its outcome.
    PublishOnTheWire,
    /// The outcome of a row or payload this node finished, which its source has yet to hear: the
    /// node that forwarded the row, or the transport of the ingestor that read the payload.
    AcknowledgementOnTheWay,
    /// Messages a `REQUIRED WAIT` retains until their state is present.
    RequiredWait,
    /// Records an emitter holds while it waits for a retry.
    EmitterRetry,
    /// Batches a relay holds for a consumer that takes nothing now.
    RelayBatchesHeld,
    /// Work a node holds while it waits on a full queue or takes nothing now.
    NodeWorkHeld,
    /// Rows a reorderer holds until their release time, records a correlator holds until their
    /// partner arrives, or rows a window retains whose acknowledgements stay pending until
    /// further input fills it.
    ProcessorHeld,
}

impl StopWaitKind {
    /// Whether the work is in motion, which the stop waits for, rather than held, which the stop
    /// does not wait for and its teardown cuts.
    pub fn in_motion(self) -> bool {
        match self {
            Self::AdmittingIngestor
            | Self::ActiveGenerator
            | Self::NodeWork
            | Self::RelayBatches
            | Self::AdmittingRelay
            | Self::EmitterBuffer
            | Self::PublishOnTheWire
            | Self::AcknowledgementOnTheWay => true,
            Self::RequiredWait
            | Self::EmitterRetry
            | Self::RelayBatchesHeld
            | Self::NodeWorkHeld
            | Self::ProcessorHeld => false,
        }
    }

    /// The kind as the status of a stopping domain names it.
    pub fn describe(self) -> &'static str {
        match self {
            Self::AdmittingIngestor => "an ingestor still admitting",
            Self::ActiveGenerator => "a generator still producing",
            Self::NodeWork => "work a node has in hand or still releases",
            Self::RelayBatches => "batches a relay still delivers",
            Self::AdmittingRelay => "a relay admitting a batch",
            Self::EmitterBuffer => "records an emitter still publishes",
            Self::PublishOnTheWire => "a publish on the wire",
            Self::AcknowledgementOnTheWay => "acknowledgements still on their way to their source",
            Self::RequiredWait => "messages a REQUIRED WAIT retains",
            Self::EmitterRetry => "records an emitter holds for a retry",
            Self::RelayBatchesHeld => "batches a relay holds for a consumer that takes nothing",
            Self::NodeWorkHeld => "work a node holds that cannot move on",
            Self::ProcessorHeld => {
                "rows or records a processor holds until their time, their partner or further input"
            }
        }
    }
}

/// One entity's work of one kind on one node.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StopWaitEntry {
    /// The entity whose work this counts, or `None` for work the node counts for the whole
    /// domain, as it counts the generators still producing and the acknowledgements on their way.
    pub entity: Option<NodeRef>,
    pub kind: StopWaitKind,
    pub items: u64,
}

/// A node's view of a stopping domain.
#[derive(Debug, Clone, Default, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StopDrainStatus {
    /// Every entity's work, in motion or held, that the view found.
    pub entries: Vec<StopWaitEntry>,
    /// Force-flush obligations the domain's participants that still take work have not
    /// completed.
    pub flush_obligations: u64,
    /// Every relay admission the node has counted for the domain, and every acknowledgement that
    /// set out on its way from it: a confirming round whose two views differ here saw work move.
    pub motion: u64,
}

impl StopDrainStatus {
    /// Whether the node holds work in motion.
    pub fn moving(&self) -> bool {
        self.entries.iter().any(|entry| entry.kind.in_motion())
    }

    /// Whether the node rests in this settled view of a round, whose confirming view was
    /// `confirming`: it holds no work in motion, every obligation of the confirming generation is
    /// complete, and its motion, the batches its relays admitted and the acknowledgements that set
    /// out from it, stands where the confirming view counted it.
    pub fn rests_since(&self, confirming: &Self) -> bool {
        !self.moving() && self.flush_obligations == 0 && self.motion == confirming.motion
    }
}

/// The step of a stopping domain's drain the leader's stop owner asks a node to hold, which the
/// node announces its views of and answers as the step says.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StopDrainRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    /// The committed runtime revision at which the stop began. A confirming question that reaches a
    /// node after the domain already ran on at a newer revision is about a cancelled stop and rests
    /// no unit.
    pub began_at_revision: u64,
    pub step: StopDrainStep,
}

/// What a node's teardown cut for the stop that ended `domain` at `start_version`, which the node
/// answers once its teardown ended.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum StopReportAnswer {
    /// The node holds no report for that stop: it restarted, or never ran the domain.
    Unknown,
    /// Every cut of the node's teardown; empty when it cut nothing.
    Reported(StopCuts),
}

/// The report the leader's stop owner collects from a node once the stop ended. The node holds the
/// question until its teardown of the stop ended.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StopReportRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub start_version: u64,
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod wire_properties;
