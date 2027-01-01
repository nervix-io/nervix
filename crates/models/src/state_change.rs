//! Statements that change rows of a graph node's state table while its graph runs, and the report
//! each answers with.
//!
//! Layer: vocabulary.
//! - **Owns.** The statement that deletes or updates rows of a state table, with what it does to
//!   each of them; how the visit of a key that lay outside its partition ended; and what a change
//!   reports: one entry for each partition with its counts and how its part ended, and a bounded
//!   list of the branches on which something went wrong.
//! - **Depends on.** The state declaration, unit, branch and node identities, expressions,
//!   assignments and serialization.
//! - **Must not know.** How a node finds or changes the rows, how its report travels, or how an
//!   answer is rendered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{cmp::Ordering, time::Duration};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{EnumIter, IntoStaticStr};

use crate::{
    Assignment, BranchKeyFingerprint, Expression, FieldName, NodeRef, StateChangeOperation,
    StateTable, StateTableTarget, Unit,
};

/// Changes rows of one state table while the graph keeps running: `DELETE <kind> <name>
/// [MATERIALIZED] STATE <table>` or `UPDATE <kind> <name> [MATERIALIZED] STATE <table> SET <field>
/// = <expression>, …`, followed by `[WHERE <condition>] [CANCEL AFTER <duration>]`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ChangeState {
    pub target: StateTableTarget,
    pub table: FieldName,
    pub change: StateRowChange,
    /// Which rows change. A statement without a condition changes every row of the table in every
    /// branch.
    pub where_clause: Option<Expression>,
    /// How long after its request the statement calls off what it has not changed yet. What it
    /// changed by then stays changed.
    pub cancel_after: Option<Duration>,
}

/// What a statement does to each row it selects.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StateRowChange {
    /// The row leaves the state.
    Delete,
    /// The fields the assignments name take new values. The row keeps its other fields and its
    /// place in the state.
    ///
    /// The list has a box of its own, so a statement without one does not take the room for it.
    Update(Box<StateAssignments>),
}

impl StateRowChange {
    pub const fn operation(&self) -> StateChangeOperation {
        match self {
            Self::Delete => StateChangeOperation::Delete,
            Self::Update(_) => StateChangeOperation::Update,
        }
    }
}

/// The `SET` list of a statement that updates rows: at least one assignment, in the order they are
/// written, in which a later one reads the values earlier ones assigned.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct StateAssignments {
    first: Assignment,
    rest: Vec<Assignment>,
}

impl StateAssignments {
    pub const fn new(first: Assignment, rest: Vec<Assignment>) -> Self {
        Self { first, rest }
    }

    /// The assignments in the order they apply.
    pub fn iter(&self) -> impl Iterator<Item = &Assignment> {
        std::iter::once(&self.first).chain(&self.rest)
    }
}

/// Why a statement did not finish its change of a partition.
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
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    IntoStaticStr,
    EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum StateChangeCancellation {
    /// The client cancelled the statement, or its session ended.
    Requested,
    /// The statement's `CANCEL AFTER` passed.
    LimitPassed,
    /// A change of the domain redefined or removed the graph node, or gave its parametrizer other
    /// partitions.
    TargetChanged,
}

impl StateChangeCancellation {
    pub fn as_str(self) -> &'static str {
        self.into()
    }

    /// The cause as a statement's answer names it.
    pub const fn describe(self) -> &'static str {
        match self {
            Self::Requested => "the client cancelled the statement",
            Self::LimitPassed => "the statement's CANCEL AFTER passed",
            Self::TargetChanged => "the graph node was changed",
        }
    }
}

/// Why a branch, or a partition as a whole, could not be changed.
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
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    IntoStaticStr,
    EnumIter,
)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the report of a state change names a fixed typed reason for each branch and \
                  partition; the node that met the failure reports its cause"
    )
)]
pub enum StateChangeFailure {
    /// The condition could not be evaluated on a row of the branch, so none of its rows changed.
    ConditionFailed,
    /// A row of the branch needs more memory for the condition than the node can ever give one
    /// evaluation, so none of the branch's rows changed.
    RowsTooLarge,
    /// The branch's task ended before the change was done, so whether the branch's rows changed is
    /// not known. The task ended by itself, while it applied the change or before the statement
    /// came to the branch, or its node lost the ownership of the branch's state.
    Interrupted,
    /// The node that runs the partition refused the change.
    Refused,
    /// A value of an update's `SET` list could not be computed for the branch's row, which stays
    /// as it was.
    AssignmentFailed,
    /// The WASM guest refused the change, leaving the branch's state as it was.
    GuestRefused,
    /// The WASM guest trapped while changing its state; the live instance was dropped so the next
    /// callback restores from the newest save, leaving the change unapplied.
    GuestTrapped,
    /// The WASM guest exceeded its fuel, memory, or table limits while changing its state; the
    /// live instance was dropped and the change was not applied.
    GuestLimitExceeded,
    /// The WASM guest returned a scan batch or change reply that did not match its declared table
    /// contract.
    GuestInvalidReply,
    /// The WASM guest could not be instantiated, restored, or saved for the change.
    GuestFailed,
}

impl StateChangeFailure {
    pub fn as_str(self) -> &'static str {
        self.into()
    }

    /// The reason as a statement's answer names it.
    pub const fn describe(self) -> &'static str {
        match self {
            Self::ConditionFailed => "the condition could not be evaluated",
            Self::RowsTooLarge => "a row is too large to evaluate the condition on",
            Self::Interrupted => "the branch's task ended before the change was done",
            Self::Refused => "the partition's node refused the change",
            Self::AssignmentFailed => "a value of the SET list could not be computed",
            Self::GuestRefused => "the WASM guest refused the change",
            Self::GuestTrapped => "the WASM guest trapped while changing its state",
            Self::GuestLimitExceeded => "the WASM guest exceeded its execution limits",
            Self::GuestInvalidReply => {
                "the WASM guest returned a reply that did not match its declared table"
            }
            Self::GuestFailed => "the WASM guest could not be prepared or saved for the change",
        }
    }
}

/// How a statement's change of one partition ended.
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
pub enum PartitionChangeOutcome {
    /// Every branch of the partition was changed as the statement asks.
    Applied,
    /// The statement ended before it reached every branch. The branches it changed stay changed.
    Cancelled(StateChangeCancellation),
    /// At least one branch could not be changed, and the statement reached all the others. The
    /// reason is the first such branch's. With [`StateChangeFailure::Refused`] the partition's node
    /// refused the change instead, and the branches it had not reached stay as they were.
    Failed(StateChangeFailure),
}

/// How a change of state ended its visit of one key in a unit that held the key outside its
/// partition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum KeyVisit {
    /// The unit held the key's state and is done with it: its rows were changed, none of them was
    /// selected, or the change failed there. The visit counted the branch.
    Settled,
    /// The unit had already released the key's state to the unit that takes the key over, or held
    /// none any more. The visit counted nothing.
    Left,
}

/// What a state change counted.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct StateChangeCounts {
    /// Branches the statement reached, whether or not a row of theirs was selected. An
    /// unparametrized graph node counts as one.
    pub branches_examined: u64,
    /// Branches of which at least one row changed.
    pub branches_changed: u64,
    pub rows_changed: u64,
    /// Selected rows the statement left alone because a message that brought them is still in
    /// flight.
    pub rows_in_flight: u64,
}

impl StateChangeCounts {
    /// What one branch the statement reached counts.
    pub const fn of_branch(rows_changed: u64, rows_in_flight: u64) -> Self {
        Self {
            branches_examined: 1,
            branches_changed: if rows_changed == 0 { 0 } else { 1 },
            rows_changed,
            rows_in_flight,
        }
    }

    /// Adds what `other` counted elsewhere.
    pub fn add(&mut self, other: Self) {
        self.branches_examined = sum(self.branches_examined, other.branches_examined);
        self.branches_changed = sum(self.branches_changed, other.branches_changed);
        self.rows_changed = sum(self.rows_changed, other.rows_changed);
        self.rows_in_flight = sum(self.rows_in_flight, other.rows_in_flight);
    }
}

fn sum(counted: u64, more: u64) -> u64 {
    nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "an operator reads the sum of the counts a report collects, and a sum past u64::MAX reads \
         as the most the answer can say",
        counted.saturating_add(more)
    )
}

/// What a statement changed in one execution unit of the graph node.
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
pub struct PartitionStateChange {
    pub unit: Unit,
    pub counts: StateChangeCounts,
    pub outcome: PartitionChangeOutcome,
}

/// A branch on which a change went wrong. A branch key can be sensitive, so its fingerprint names
/// the branch.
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
pub struct FailedBranchChange {
    /// The unit that ran the branch when the change went wrong.
    pub unit: Unit,
    /// Nothing for the one execution of an unparametrized graph node.
    pub branch: Option<BranchKeyFingerprint>,
    pub failure: StateChangeFailure,
}

impl FailedBranchChange {
    /// Where this branch stands among those a report names: by unit, then by fingerprint.
    fn place_beside(&self, other: &Self) -> Ordering {
        let units = self.unit.cmp(&other.unit);
        units.then_with(|| self.branch.cmp(&other.branch))
    }
}

/// The branches on which a change went wrong, each named once: the first ones, in unit and
/// fingerprint order, and how many more there are.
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
pub struct FailedBranchChanges {
    shown: Vec<FailedBranchChange>,
    not_shown: u64,
}

impl FailedBranchChanges {
    /// How many branches a report names. An operator repeats the statement for the rest, whose
    /// number the report states.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the public contract of a state change's report names at most this many \
                      failed branches"
        )
    )]
    pub const MAX_SHOWN: usize = 100;

    /// The list that names `shown` and counts `not_shown` more, or nothing where no list of a
    /// report reads so: it names its branches in order, each once and at most
    /// [`Self::MAX_SHOWN`] of them, and counts more only once it names that many.
    pub fn listed(shown: Vec<FailedBranchChange>, not_shown: u64) -> Option<Self> {
        let in_order = shown
            .windows(2)
            .all(|pair| pair[0].place_beside(&pair[1]).is_lt());
        let is_full = shown.len() == Self::MAX_SHOWN;
        if !in_order || shown.len() > Self::MAX_SHOWN || (not_shown > 0 && !is_full) {
            return None;
        }
        Some(Self { shown, not_shown })
    }

    /// The branches the list names, at most [`Self::MAX_SHOWN`].
    pub fn shown(&self) -> &[FailedBranchChange] {
        &self.shown
    }

    /// How many more branches failed than the list names.
    pub const fn not_shown(&self) -> u64 {
        self.not_shown
    }

    /// Adds one branch, keeping the first ones by unit and fingerprint. A branch the list already
    /// names keeps the reason it was named with.
    pub fn add(&mut self, failed: FailedBranchChange) {
        let place = |shown: &FailedBranchChange| shown.place_beside(&failed);
        let Err(at) = self.shown.binary_search_by(place) else {
            return;
        };
        self.shown.insert(at, failed);
        if self.shown.len() > Self::MAX_SHOWN {
            self.shown.truncate(Self::MAX_SHOWN);
            self.not_shown = sum(self.not_shown, 1);
        }
    }

    /// Adds every branch `other` names or counts.
    pub fn merge(&mut self, other: &Self) {
        for failed in &other.shown {
            self.add(*failed);
        }
        self.not_shown = sum(self.not_shown, other.not_shown);
    }

    pub fn is_empty(&self) -> bool {
        self.shown.is_empty() && self.not_shown == 0
    }
}

/// Which state table a state change targets: either a built-in table of the graph node kind, or a
/// guest-declared table of a WASM processor.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum ChangedStateTable {
    Builtin(StateTable),
    Guest(FieldName),
}

impl ChangedStateTable {
    pub fn name(&self) -> &str {
        match self {
            Self::Builtin(table) => table.name(),
            Self::Guest(name) => name.as_str(),
        }
    }
}

impl From<StateTable> for ChangedStateTable {
    fn from(table: StateTable) -> Self {
        Self::Builtin(table)
    }
}

/// What a statement that changes a state table answers with, whether or not it finished.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct StateChangeReport {
    /// The graph node whose state the statement changed.
    pub target: NodeRef,
    pub table: ChangedStateTable,
    pub operation: StateChangeOperation,
    /// One entry for each execution unit that holds state of the graph node, in unit order.
    pub partitions: Vec<PartitionStateChange>,
    pub failed_branches: FailedBranchChanges,
}

impl StateChangeReport {
    /// Whether every partition was changed as the statement asks.
    pub fn is_applied(&self) -> bool {
        self.partitions
            .iter()
            .all(|partition| partition.outcome == PartitionChangeOutcome::Applied)
    }

    /// What the statement counted over every partition.
    pub fn totals(&self) -> StateChangeCounts {
        let mut totals = StateChangeCounts::default();
        for partition in &self.partitions {
            totals.add(partition.counts);
        }
        totals
    }
}

#[cfg(test)]
#[path = "state_change_tests.rs"]
mod tests;
