//! The requests through which a statement changes rows of a graph node's state table on the nodes
//! that own the graph node's units.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The start of one run of a change on a unit's owner, the drain question through which
//!   the statement's coordinator waits for the run's end, the request that stops a run or lets its
//!   end go, what a run ended with, what a unit that held keys outside their partition tells the
//!   units these keys move to, and for which of a unit's tasks the owners of the branch tables
//!   confirmed them.
//! - **Depends on.** The vocabulary that names a change, a unit, a branch and a coordination
//!   identity, the order of a holding unit's starts, and the typed request contract.
//! - **Must not know.** How a node finds, judges or changes rows, how it keeps the end of a run, or
//!   what the statement answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::mem::size_of;

use meticulous::OptionExt as _;
use nervix_models::{
    BranchKeyFingerprint, BranchKeyPosition, ChangedStateTable, CoordinationIdentity, DomainName,
    Expression, FailedBranchChanges, HolderStart, KeyVisit, NodeDefinitionFingerprint,
    PartitionEpochNumber, StateChangeCounts, StateRowChange, StateTableTarget, Unit,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectRequest, PoolClass, RemoteOperationFailure, RequestSubquota};

/// The most keys a visit names, and the most that travel with one run of the units they move to.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a visit covers one page of branches, which is one evaluation of a condition, \
                  and travels in the end of a run, which has to fit one frame of the drain \
                  exchange"
    )
)]
pub const VISITED_KEYS_MAX: usize = 1024;

/// The most bytes of visited keys one holder visit carries, together with the end position of its
/// range, and the most that travel together in one placed step.
///
/// Key positions carry the key's values and vary in length, so a byte bound keeps every run end
/// inside one 64 KiB frame of the drain exchange beside up to 100 failed branches.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a visit and its range's end position travel in one 64 KiB frame of the drain \
                  exchange beside up to 100 failed branches and fixed run metadata"
    )
)]
pub const VISITED_BYTES_MAX: usize = 48 * 1024;

/// What a statement changes on every owner: the rows of one state table its condition selects.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StateTableChange {
    pub domain: DomainName,
    pub target: StateTableTarget,
    pub table: ChangedStateTable,
    pub row_change: StateRowChange,
    /// Which rows change. A statement without a condition changes every row of the table.
    pub condition: Option<Expression>,
    /// The runtime revision of the committed schedule in which the coordinator last read who runs
    /// the unit. An owner starts from this revision or a later one.
    pub revision: u64,
    /// What the graph node was declared as when the statement was planned. A run ends as soon as
    /// its node commits another declaration.
    pub definition: NodeDefinitionFingerprint,
    /// The epoch the graph node's keys were placed by when the statement was planned, for a graph
    /// node whose parametrizer divides it into partitions. A run ends as soon as its node commits
    /// another.
    pub partition_epoch: Option<PartitionEpochNumber>,
}

/// Which branches of its unit a run visits.
///
/// A unit holds exactly the branches its partition has, and one run visits them all, except while
/// the parametrizer moves between partition counts: the state of a key may then still lie in the
/// unit the previous count placed it in. The units that hold such keys visit them first, a page at
/// a time. The units the current count places the same range of keys in follow, and are told what
/// the holding units did, so that each branch is changed once, wherever its state lies.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum StateChangeScope {
    /// The branches the current count places in the unit, behind `after` and up to `through` in
    /// key order, or the one execution of an unparametrized graph node. A range without `through`
    /// has no end.
    Placed {
        after: Option<BranchKeyPosition>,
        through: Option<BranchKeyPosition>,
        /// What holding units did with the keys of the range that may belong to this unit. At most
        /// [`VISITED_KEYS_MAX`] keys and [`VISITED_BYTES_MAX`] bytes in all, unless more units
        /// held one key, and none outside a partition transition.
        visits: Vec<HolderVisit>,
        /// The branch tables that an earlier run of the statement had confirmed in the unit.
        /// Nothing before its first run there ended.
        confirmed: Option<ConfirmedBranchTables>,
    },
    /// The keys the unit holds outside the partition the current count places them in, behind
    /// `after` in key order. The run ends once it visited one page of them.
    Misplaced { after: Option<BranchKeyPosition> },
}

impl StateChangeScope {
    /// The branch the run begins behind, or none where it begins with the first one.
    pub const fn after(&self) -> Option<&BranchKeyPosition> {
        match self {
            Self::Placed { after, .. } | Self::Misplaced { after } => after.as_ref(),
        }
    }

    /// The branch tables the run can go by without asking their owners, if any.
    pub const fn confirmed(&self) -> Option<ConfirmedBranchTables> {
        match self {
            Self::Placed { confirmed, .. } => *confirmed,
            Self::Misplaced { .. } => None,
        }
    }
}

/// Names one task that runs a unit, among all tasks of all nodes.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnitTaskId([u8; 16]);

impl UnitTaskId {
    /// `id` is a UUID that the unit's node issued as the task began.
    pub const fn new(id: [u8; 16]) -> Self {
        Self(id)
    }
}

/// The branch tables that their owners confirmed for a statement once it had reached a unit.
///
/// The unit's node lists the unit's branches by the tables it follows. While it was out of reach of
/// an owner it can have missed a branch, and nothing there tells. So a statement has the owners
/// confirm the tables before it goes by them. Its runs hand on what was confirmed, so it asks once
/// for each unit rather than once for each run.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConfirmedBranchTables {
    /// The task that ran the unit then. Under another one the owners are asked again: it can run on
    /// another node, or have begun after this node missed more.
    pub task: UnitTaskId,
    pub partitions: ConfirmedPartitions,
}

/// Of which partitions the owners confirmed their tables.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum ConfirmedPartitions {
    /// Of the unit's own partition, which names every branch of the unit.
    Own,
    /// Of every partition between which a change of the partition count moves branches.
    EachInChange,
}

/// What a unit did with one page of the keys it held outside their partition.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct HolderVisit {
    pub holder: Unit,
    /// The start of the unit's part in the transition under which it visited the keys. A key it
    /// released under this start or a later one left with what the visit did to it.
    pub start: HolderStart,
    /// The keys, in key order, each once.
    pub keys: Vec<VisitedKey>,
}

/// One key a holding unit visited. Visited keys sort by their position in key order.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct VisitedKey {
    pub position: BranchKeyPosition,
    pub fingerprint: BranchKeyFingerprint,
    pub visit: KeyVisit,
}

impl VisitedKey {
    /// The most archived bytes this key takes in a [`HolderVisit`], including alignment padding.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "rkyv aligns a VisitedKey and its position byte slice to at most 8 bytes"
        )
    )]
    const PADDING_BYTES: usize = 8;

    /// The most archived bytes one visited key whose position has `position_bytes` bytes takes.
    pub fn archived_bytes(position_bytes: usize) -> usize {
        size_of::<rkyv::Archived<Self>>()
            .checked_add(position_bytes)
            .and_then(|bytes| bytes.checked_add(Self::PADDING_BYTES))
            .assured("a branch key in memory fits a usize with its archived metadata")
    }

    /// The most archived bytes this visited key takes.
    pub fn budget_bytes(&self) -> usize {
        Self::archived_bytes(self.position.as_bytes().len())
    }
}

/// Starts one run of a change on the owner of `unit`. The owner answers as soon as it has the run,
/// and the coordinator asks for the run's end through the drain exchange. A repeated delivery of
/// the request finds the run it started and starts no second one.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StartStateChangeRequest {
    /// Names the run. The coordinator's process issues the identity for this run alone.
    pub run: CoordinationIdentity,
    pub unit: Unit,
    pub change: StateTableChange,
    pub scope: StateChangeScope,
}

/// Whether the owner has the run a coordinator asked it to start.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum StartStateChangeResponse {
    /// The owner has the run, started by this delivery of the request or by an earlier one.
    Started,
    /// The owner was already told to stop or to let go of this run or of one the same coordinator
    /// issued later, so it cannot tell a run it never had from one it let go of. It started
    /// nothing. A coordinator that still wants the run asks again under a new identity.
    Overtaken,
    /// The owner is turning off and runs its units no more. It started nothing. A coordinator goes
    /// on once the owner is back or another node runs the unit.
    TurnsOff,
}

/// What the coordinator asks the owner of a run it started: to answer once the run ended.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StateChangeRunRequest {
    pub coordination: CoordinationIdentity,
    pub run: CoordinationIdentity,
    pub domain: DomainName,
}

/// What the owner of a run answers its coordinator.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum StateChangeRunAnswer {
    /// The node has no such run, so its coordinator cannot learn what the run changed: the run
    /// belonged to an earlier process of the node, or the node lost sight of the coordinator's
    /// process and let the run go.
    Unknown,
    Ended(StateChangeRunEnd),
}

/// What one run changed, and why it went no further.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StateChangeRunEnd {
    pub counts: StateChangeCounts,
    pub failed: FailedBranchChanges,
    /// The branch tables the statement's next run in the unit can go by without asking their
    /// owners. Nothing when the run needed none, or ended before they were confirmed.
    pub confirmed: Option<ConfirmedBranchTables>,
    pub ending: StateChangeRunEnding,
}

/// Why a run ended. What it changed by then stays changed.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum StateChangeRunEnding {
    /// The run is done with every branch in its scope. A run over the keys its unit held outside
    /// their partition found none it had to visit.
    Finished,
    /// The run visited keys its unit held outside their partition. The next run of the scope goes
    /// on behind `through`; without it the unit holds no further one.
    Visited {
        visit: HolderVisit,
        through: Option<BranchKeyPosition>,
    },
    /// The coordinator stopped the run before it reached every branch.
    Stopped,
    /// The unit left the node: the schedule the node committed at `revision` places the unit
    /// elsewhere, or records that it was elsewhere since the run began. The run is done with every
    /// branch of its scope up to `after`, and the unit's owner goes on behind it as long as it has
    /// the state the run changed. A run that visited keys its unit held outside their partition
    /// ends with [`Self::Visited`] instead.
    Moved {
        revision: u64,
        after: Option<BranchKeyPosition>,
    },
    /// The node is turning off and runs the unit no longer. The run is done with every branch of
    /// its scope up to `after`, and the process that runs the unit next, on this node or another
    /// one, goes on behind it.
    NodeTurnsOff { after: Option<BranchKeyPosition> },
    /// The schedule the node committed declares the graph node otherwise, places its keys in
    /// another epoch, or has no such graph node.
    TargetChanged,
    /// The node could not run the change, and changed nothing beyond what the run counted.
    Refused(RemoteOperationFailure),
}

/// What a coordinator asks of a run it started and still has an answer for.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum StateChangeRunStep {
    /// Reach no further branch. A branch the run is changing is finished, and the run then ends.
    Stop,
    /// Let go of the run: its coordinator has its end, or wants it no more.
    Release,
}

/// Stops a run, or lets it go. Either is done as soon as it is answered. A node that does not have
/// the run also starts it no more, should the request to start it come late.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StateChangeRunStepRequest {
    pub run: CoordinationIdentity,
    pub step: StateChangeRunStep,
}

impl InterconnectRequest for StartStateChangeRequest {
    type Response = StartStateChangeResponse;

    const NAME: &'static str = "start_state_change";

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.run)
    }
}

impl InterconnectRequest for StateChangeRunStepRequest {
    type Response = ();

    const NAME: &'static str = "state_change_run_step";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Cancellation;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.run)
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod wire_properties;
