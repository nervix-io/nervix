//! The question through which the leader rehearses a partition topology publication that failed.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The steps of a rehearsal, each of which names the part of one node's work that a
//!   publication waits for behind its closed gates, and how many of a publication's own requests
//!   for that work one node can have under way to another.
//! - **Depends on.** The vocabulary that names a domain's graph nodes and units, the coordination
//!   identity every drain question carries, and the stream slots a publication's requests take.
//! - **Must not know.** How a node tells that its records are finished or copies its saved state,
//!   in which order the leader asks the steps, or what it concludes from the time they took.
//!
//! A node carries a step out while everything on it keeps running: a rehearsal closes no gate and
//! pauses no ingestor. The answer says only that the step is done. The leader measures how long the
//! steps took, because the parts of one publication follow each other across nodes, so no node can
//! tell from its own part whether the whole fits the publication's deadline.
//!
//! A publication asks for each capture and for each saved checkpoint with a request of its own, and
//! one that finds no free stream slot waits. The questions of a rehearsal share one stream and wait
//! for no slot, so whoever goes through the steps has to keep to the publication's limits itself.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroU32;

use nervix_models::{ClusterNodeName, CoordinationIdentity, DomainName, NodeRef, NodeUnitRef};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    CaptureOwnershipHandoffStateRequest, FetchStateCheckpoint, InterconnectRequest,
    InterconnectStreamRequest, PoolClass, RequestSubquota,
    connection::stream_slots::{BULK_SNAPSHOT_STREAMS, REPLICATION_SHARED_STREAMS},
};

/// How many captures of a planned handoff one node can have under way on another at the same time.
/// Each is a request that keeps a shared stream of the replication pool until it is answered.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the shared stream slots that the interconnect chapter's pool layout gives the \
                  replication connections to one peer, counted for the captures that take them"
    )
)]
pub const HANDOFF_CAPTURES_PER_PEER: usize =
    REPLICATION_SHARED_STREAMS * PoolClass::Replication.connections_per_peer();
const _: () = assert!(
    matches!(
        CaptureOwnershipHandoffStateRequest::CLASS,
        PoolClass::Replication
    ) && matches!(
        CaptureOwnershipHandoffStateRequest::SUBQUOTA,
        RequestSubquota::Shared
    ),
    "a handoff's captures take the streams they are counted by",
);

/// How many saved checkpoints one node can fetch from another at the same time. Each fetch keeps a
/// snapshot stream of the bulk pool until the checkpoint has arrived.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the snapshot stream slots that the interconnect chapter's pool layout gives the \
                  bulk connections to one peer, counted for the fetches that take them"
    )
)]
pub const CHECKPOINT_FETCHES_PER_PEER: usize =
    BULK_SNAPSHOT_STREAMS * PoolClass::Bulk.connections_per_peer();
const _: () = assert!(
    matches!(FetchStateCheckpoint::CLASS, PoolClass::Bulk)
        && matches!(FetchStateCheckpoint::SUBQUOTA, RequestSubquota::Snapshot),
    "fetches of checkpoints take the streams they are counted by",
);

/// Whether the records that only wait on `REQUIRED WAIT` belong to the rehearsed publication's
/// drain.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RehearsedParkedRecords {
    /// The publication's gate leaves them parked, so its drain does not wait for them.
    LeftParked,
    /// The publication's drain waits until their required state arrived.
    Awaited,
}

/// What one reader of a unit's saved state writes of it.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RehearsedShare {
    /// Everything it reads.
    Whole,
    /// As many checkpoints as it reads, all of them empty.
    Empty,
}

/// One step of a rehearsal. A node carries it out for what it holds when it is asked; what reaches
/// it later belongs to no step.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum PublicationRehearsalStep {
    /// No planned move that held a unit of `graph_nodes` on the node holds it any more. Every record
    /// that the node's ingestors among `graph_nodes` had read is finished, wherever its rows went.
    /// On the node, every relay of `graph_nodes` handed on the batches it held, every unit of them
    /// flushed the rows it held, and none of their emitters holds a message that its destination did
    /// not take.
    FinishRecords {
        graph_nodes: Vec<NodeRef>,
        parked: RehearsedParkedRecords,
    },
    /// The node read the state it saved for `unit`, one checkpoint after another, and had `share` of
    /// each on stable storage before it read the next.
    CopyState {
        unit: NodeUnitRef,
        share: RehearsedShare,
    },
    /// The node read one of `shares` equal shares of the state it saved for each of `units`, as
    /// `recipient` gets them to merge them: one checkpoint after another for each unit, and the units
    /// beside each other. A recipient other than the node itself fetches at most
    /// [`CHECKPOINT_FETCHES_PER_PEER`] of the checkpoints at the same time.
    ReadState {
        units: Vec<NodeUnitRef>,
        shares: NonZeroU32,
        recipient: ClusterNodeName,
    },
    /// The node wrote as many checkpoints as `unit` has, a unit it would take over whose state it
    /// would merge from such shares. Each was on stable storage before the node wrote the next.
    MergeState { unit: NodeUnitRef },
    /// The node wrote one record for `unit`, a unit it would take over, and has it on stable
    /// storage.
    RecordUnit { unit: NodeUnitRef },
}

/// Asks a node to carry out one step of a rehearsal, once it runs the domain as `revision` or a
/// later runtime revision places it. The node answers once the step is done.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PublicationRehearsalRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    /// The runtime revision the leader had applied when it asked. The step names graph nodes and
    /// units of the schedule that revision includes.
    pub revision: u64,
    pub step: PublicationRehearsalStep,
}
