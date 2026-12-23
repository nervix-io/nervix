//! Typed node-to-node questions of a `SYNC`: the save and the copies the statement's owner asks
//! of the server that runs a unit, and the copy that server asks of each replica. Both stand, and
//! both travel as questions of the drain exchange, so one stream between two servers carries them
//! however many units wait.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** What the owner of a unit is asked to reach and what it reads back, and the marks a
//!   replica's copy of the unit has to reach.
//! - **Depends on.** The drain exchange's question identity, the identity of a replicated state, the
//!   owner's branch checkpoint cursor and typed vocabulary identities.
//! - **Must not know.** How a server saves, copies or flushes a unit, or how the statement judges a
//!   unit that moves.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{
    CheckpointLineage, CheckpointRevision, CoordinationIdentity, DomainName, NodeUnitRef,
    PartitionSyncLevel, SyncWait,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{BranchCheckpointCursor, RuntimeState};

/// Asks the server that runs a unit to save what the unit holds, at once and beside its schedule,
/// and to see that its replicas copy it. The question stands: the server announces each new
/// reading of how far the unit is until the asking server withdraws it.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnitSyncRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub unit: NodeUnitRef,
    /// The history the asked server owns the unit under. A server that does not run the unit under
    /// it, because it has not taken the unit over yet or has given it up, waits. The asking server
    /// reads what became of the unit in the committed schedule, and withdraws the question then.
    pub lineage: CheckpointLineage,
    pub level: PartitionSyncLevel,
}

/// How far a unit is with a [`UnitSyncRequest`].
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum UnitSyncStatus {
    /// A reading: the unit has not reached the level, or no longer has as many confirmed copies as
    /// the level asks for.
    Waiting {
        /// How many replicas confirm the unit's whole state at the level.
        confirmed: u32,
        waiting_for: SyncWait,
    },
    /// A reading: everything the unit held when it was asked is where the level asks for it.
    Reached { confirmed: u32 },
    /// Settles the question: the asked server could not save what the unit holds.
    SaveFailed,
}

/// Asks a replica of a unit to copy what the unit's owner saved, at once and beside its schedule.
/// The question stands: the replica announces whether its copy has reached the marks each time that
/// changes, until the owner withdraws it. A replica that can take no copy any more refuses it.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnitCopyRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub unit: NodeUnitRef,
    /// Whether the replica also forces the copy to its disk, so that a power failure leaves it. A
    /// replica always stores a copy before it answers that it holds one, because a failover reads
    /// what the replica stored; without this the store may still keep the copy in the memory of the
    /// server's operating system.
    pub durable: bool,
    pub marks: UnitCopyMarks,
}

/// What a copy of a unit has to hold at least: where each of the unit's states stood once its
/// owner had saved it.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnitCopyMarks {
    /// What the owner saved of each state the unit keeps once, the list of its branches included.
    pub states: Vec<StateMark>,
    /// How far the owner's catalog of the unit's branch checkpoints reached once every branch had
    /// saved its state, or nothing when the unit keeps no state for each branch. One number covers
    /// every branch, so no request names one.
    pub branches: Option<BranchCheckpointCursor>,
}

/// What the owner saved of one state its unit keeps once.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StateMark {
    /// The state with the identity its copies are stored under, such as the schema they are laid out
    /// by. A replica that stores the state under another identity has installed another revision of
    /// the domain than the owner, and none of its copies counts.
    pub state: RuntimeState,
    pub revision: CheckpointRevision,
}

/// Whether a replica's copy of a unit has reached the marks of a [`UnitCopyRequest`].
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum UnitCopyStatus {
    /// The replica still copies, or gave its copy up.
    Behind,
    /// The replica stored the unit at the marks or later, and forced it to its disk when the request
    /// asks for that.
    Held,
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod wire_properties;
