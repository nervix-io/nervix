//! Independently retained host access to the typed report of a statement that changed a state
//! table.
//!
//! Layer: edges.
//! - **Owns.** The report retained apart from its outcome, indexed access to its partitions and
//!   failed branches, and the enumerations a host reads it with, with their stable values.
//! - **Depends on.** The verified report vocabulary.
//! - **Must not know.** Command text, how a change runs or any host language.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns retained state change report host handles")
)]

use nervix_primitives::sync::Arc;

/// What a statement does with the rows it selects, with the stable values every host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum StateChangeOperation {
    /// `DELETE`: the rows go.
    Delete = 1,
    /// `UPDATE`: the rows stay, with the values the statement sets.
    Update = 2,
}

impl From<nervix_models::StateChangeOperation> for StateChangeOperation {
    fn from(operation: nervix_models::StateChangeOperation) -> Self {
        match operation {
            nervix_models::StateChangeOperation::Delete => Self::Delete,
            nervix_models::StateChangeOperation::Update => Self::Update,
        }
    }
}

/// How a statement's change of one partition ended, with the stable values every host binding
/// reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum PartitionChangeOutcome {
    /// Every branch of the partition was changed as the statement asks.
    Applied = 1,
    /// The statement ended before it reached every branch. The branches it changed stay changed.
    Cancelled = 2,
    /// At least one branch could not be changed, and the statement reached all the others. With
    /// [`StateChangeFailure::Refused`] the partition's node refused the change instead, and the
    /// branches it had not reached stay as they were.
    Failed = 3,
}

/// Why a statement did not finish its change of a partition, with the stable values every host
/// binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum StateChangeCancellation {
    /// The client cancelled the statement, or its session ended.
    Requested = 1,
    /// The statement's `CANCEL AFTER` passed.
    LimitPassed = 2,
    /// A change of the domain redefined or removed the graph node, or gave its parametrizer other
    /// partitions.
    TargetChanged = 3,
}

impl From<nervix_models::StateChangeCancellation> for StateChangeCancellation {
    fn from(cause: nervix_models::StateChangeCancellation) -> Self {
        match cause {
            nervix_models::StateChangeCancellation::Requested => Self::Requested,
            nervix_models::StateChangeCancellation::LimitPassed => Self::LimitPassed,
            nervix_models::StateChangeCancellation::TargetChanged => Self::TargetChanged,
        }
    }
}

/// Why a branch, or a partition as a whole, could not be changed, with the stable values every
/// host binding reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "projects the fixed typed reason a state change's report names for a branch or a \
                  partition"
    )
)]
pub enum StateChangeFailure {
    /// The condition could not be evaluated on a row of the branch, so none of its rows changed.
    ConditionFailed = 1,
    /// A row of the branch needs more memory for the condition than the node can ever give one
    /// evaluation, so none of the branch's rows changed.
    RowsTooLarge = 2,
    /// The branch's task ended before the change was done, so whether its rows changed is not
    /// known.
    Interrupted = 3,
    /// The node that runs the partition refused the change.
    Refused = 4,
    /// A value of the `SET` list could not be computed for the branch's row, so the row stays as
    /// it was.
    AssignmentFailed = 5,
    /// The WASM guest refused the change, leaving the branch's state as it was.
    GuestRefused = 6,
    /// The WASM guest trapped while changing its state; the live instance was dropped so the next
    /// callback restores from the newest save, leaving the change unapplied.
    GuestTrapped = 7,
    /// The WASM guest exceeded its execution limits while changing its state; the live instance
    /// was dropped and the change was not applied.
    GuestLimitExceeded = 8,
    /// The WASM guest returned a scan batch or change reply that did not match its declared table.
    GuestInvalidReply = 9,
    /// The WASM guest could not be instantiated, restored, or saved for the change.
    GuestFailed = 10,
}

impl From<nervix_models::StateChangeFailure> for StateChangeFailure {
    fn from(failure: nervix_models::StateChangeFailure) -> Self {
        match failure {
            nervix_models::StateChangeFailure::ConditionFailed => Self::ConditionFailed,
            nervix_models::StateChangeFailure::RowsTooLarge => Self::RowsTooLarge,
            nervix_models::StateChangeFailure::Interrupted => Self::Interrupted,
            nervix_models::StateChangeFailure::Refused => Self::Refused,
            nervix_models::StateChangeFailure::AssignmentFailed => Self::AssignmentFailed,
            nervix_models::StateChangeFailure::GuestRefused => Self::GuestRefused,
            nervix_models::StateChangeFailure::GuestTrapped => Self::GuestTrapped,
            nervix_models::StateChangeFailure::GuestLimitExceeded => Self::GuestLimitExceeded,
            nervix_models::StateChangeFailure::GuestInvalidReply => Self::GuestInvalidReply,
            nervix_models::StateChangeFailure::GuestFailed => Self::GuestFailed,
        }
    }
}

/// What a statement changed in one partition of the graph node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionStateChange {
    change: nervix_models::PartitionStateChange,
}

impl PartitionStateChange {
    /// The partition's number. `None` for a graph node that runs as one unit, because it has no
    /// branches or its parametrizer declares one partition.
    pub fn partition(&self) -> Option<u32> {
        self.change.unit.partition_index()
    }

    /// Branches the statement reached, whether or not it selected a row of theirs. A graph node
    /// without branches counts as one.
    pub fn branches_examined(&self) -> u64 {
        self.change.counts.branches_examined
    }

    /// Branches of which at least one row changed.
    pub fn branches_changed(&self) -> u64 {
        self.change.counts.branches_changed
    }

    pub fn rows_changed(&self) -> u64 {
        self.change.counts.rows_changed
    }

    /// Selected rows the statement left alone because a message that brought them is still in
    /// flight.
    pub fn rows_in_flight(&self) -> u64 {
        self.change.counts.rows_in_flight
    }

    pub fn outcome(&self) -> PartitionChangeOutcome {
        match self.change.outcome {
            nervix_models::PartitionChangeOutcome::Applied => PartitionChangeOutcome::Applied,
            nervix_models::PartitionChangeOutcome::Cancelled(_) => {
                PartitionChangeOutcome::Cancelled
            }
            nervix_models::PartitionChangeOutcome::Failed(_) => PartitionChangeOutcome::Failed,
        }
    }

    /// Why the statement ended before it reached every branch. `None` for every other outcome.
    pub fn cancellation(&self) -> Option<StateChangeCancellation> {
        match self.change.outcome {
            nervix_models::PartitionChangeOutcome::Cancelled(cause) => Some(cause.into()),
            nervix_models::PartitionChangeOutcome::Applied
            | nervix_models::PartitionChangeOutcome::Failed(_) => None,
        }
    }

    /// The first failed branch's reason, or why the partition as a whole could not be changed.
    /// `None` for every other outcome.
    pub fn failure(&self) -> Option<StateChangeFailure> {
        match self.change.outcome {
            nervix_models::PartitionChangeOutcome::Failed(failure) => Some(failure.into()),
            nervix_models::PartitionChangeOutcome::Applied
            | nervix_models::PartitionChangeOutcome::Cancelled(_) => None,
        }
    }
}

/// One branch on which the change went wrong. A branch key can be sensitive, so its fingerprint
/// names the branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FailedBranchChange {
    failed: nervix_models::FailedBranchChange,
}

impl FailedBranchChange {
    /// The number of the partition that ran the branch. `None` for a graph node that runs as one
    /// unit.
    pub fn partition(&self) -> Option<u32> {
        self.failed.unit.partition_index()
    }

    /// The branch's opaque 32-byte fingerprint. `None` for a graph node without branches.
    pub fn branch(&self) -> Option<&[u8; 32]> {
        self.failed
            .branch
            .as_ref()
            .map(nervix_models::BranchKeyFingerprint::fingerprint)
    }

    pub fn failure(&self) -> StateChangeFailure {
        self.failed.failure.into()
    }
}

/// What a statement that changes a state table did, whether or not it finished.
#[derive(Debug, Clone)]
pub struct StateChangeReport {
    captured: Arc<CapturedStateChange>,
}

/// The report's entries in declared order, which host indexes address.
#[derive(Debug)]
struct CapturedStateChange {
    entity: nervix_models::NodeRef,
    table: nervix_models::ChangedStateTable,
    operation: StateChangeOperation,
    partitions: Vec<PartitionStateChange>,
    failed_branches: Vec<FailedBranchChange>,
    failed_branches_not_shown: u64,
}

impl StateChangeReport {
    pub(crate) fn new(report: &nervix_models::StateChangeReport) -> Self {
        let partitions = report
            .partitions
            .iter()
            .map(|change| PartitionStateChange { change: *change })
            .collect();
        let failed_branches = report
            .failed_branches
            .shown()
            .iter()
            .map(|failed| FailedBranchChange { failed: *failed })
            .collect();
        Self {
            captured: Arc::new(CapturedStateChange {
                entity: report.target.clone(),
                table: report.table.clone(),
                operation: report.operation.into(),
                partitions,
                failed_branches,
                failed_branches_not_shown: report.failed_branches.not_shown(),
            }),
        }
    }

    /// The kind of the graph node whose state changed, as Plexus names it, such as `DEDUPLICATOR`.
    pub fn entity_kind(&self) -> &'static str {
        self.captured.entity.kind.keyword_phrase()
    }

    pub fn entity(&self) -> &str {
        self.captured.entity.identifier.as_str()
    }

    /// The state table by the name its statements use, such as `keys` or a guest-declared table.
    pub fn table(&self) -> &str {
        self.captured.table.name()
    }

    pub fn operation(&self) -> StateChangeOperation {
        self.captured.operation
    }

    /// One entry for each partition of the graph node, in partition order.
    pub fn partitions(&self) -> &[PartitionStateChange] {
        &self.captured.partitions
    }

    /// The first branches on which the change went wrong, at most a hundred, ordered by partition
    /// and then by fingerprint.
    pub fn failed_branches(&self) -> &[FailedBranchChange] {
        &self.captured.failed_branches
    }

    /// How many more branches the change went wrong on.
    pub fn failed_branches_not_shown(&self) -> u64 {
        self.captured.failed_branches_not_shown
    }
}
