//! The question through which the leader rehearses a partition topology publication that failed.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The steps of a rehearsal, each of which names the part of one node's work that a
//!   publication waits for behind its closed gates.
//! - **Depends on.** The vocabulary that names a domain's graph nodes and units, and the
//!   coordination identity every drain question carries.
//! - **Must not know.** How a node tells that its records are finished or copies its saved state,
//!   in which order the leader asks the steps, or what it concludes from the time they took.
//!
//! A node carries a step out while everything on it keeps running: a rehearsal closes no gate and
//! pauses no ingestor. The answer says only that the step is done. The leader measures how long the
//! steps took, because the parts of one publication follow each other across nodes, so no node can
//! tell from its own part whether the whole fits the publication's deadline.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroU32;

use nervix_models::{CoordinationIdentity, DomainName, NodeRef, NodeUnitRef};
use rkyv::{Archive, Deserialize, Serialize};

/// Whether the records that only wait on `REQUIRED WAIT` belong to the rehearsed publication's
/// drain.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RehearsedParkedRecords {
    /// The publication's gate leaves them parked, so its drain does not wait for them.
    LeftParked,
    /// The publication's drain waits until their required state arrived.
    Awaited,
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
    /// `readers` units divided the state that the node saved for `unit` among them, all at the same
    /// time. Each read one checkpoint after another and had its share of it on stable storage before
    /// it read the next.
    CopyState {
        unit: NodeUnitRef,
        readers: NonZeroU32,
    },
    /// The node read one of `shares` equal shares of the state it saved for each of `units`: all
    /// units at the same time, and one checkpoint after another for each.
    ReadState {
        units: Vec<NodeUnitRef>,
        shares: NonZeroU32,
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
