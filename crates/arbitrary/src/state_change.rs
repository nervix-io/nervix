//! What a statement that changes a state table does to its rows, and what it reports, with every
//! ending of a partition and every reason a branch could not be changed.
//!
//! Layer: test harness.
//! - **Owns.** Changes of rows with the assignments of an update, and bounded, canonical reports of
//!   a state change and the parts they are built from.
//! - **Depends on.** The state change vocabulary, generated assignments and the shared entropy
//!   cursor.
//! - **Must not know.** How a report travels, how it is rendered, or how a node changes state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "generates current state change reports")
)]

use std::num::NonZeroUsize;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BranchKeyFingerprint, FailedBranchChange, FailedBranchChanges, ModelKind, ModelName, NodeRef,
    PartitionChangeOutcome, PartitionStateChange, StateAssignments, StateChangeCancellation,
    StateChangeCounts, StateChangeFailure, StateChangeOperation, StateChangeReport, StateRowChange,
    StateTable, StateTableTarget, Unit,
};
use strum::IntoEnumIterator as _;

use crate::Arbitrary;

/// How many partitions, and how many failed branches, a generated report names at most.
const ENTRIES: usize = 4;

impl Arbitrary<'_> {
    /// A report of any state table and change, with its partitions in unit order.
    pub fn state_change_report(&mut self) -> StateChangeReport {
        let kind = self.state_table_target().model_kind();
        let mut partitions = Vec::new();
        for _ in 0..self.entropy().count(ENTRIES) {
            let partition = PartitionStateChange {
                unit: self.unit_with_state(),
                counts: self.state_change_counts(),
                outcome: self.partition_change_outcome(),
            };
            let earlier = |entry: &PartitionStateChange| entry.unit.cmp(&partition.unit);
            if let Err(at) = partitions.binary_search_by(earlier) {
                partitions.insert(at, partition);
            }
        }
        StateChangeReport {
            target: NodeRef::new(kind, self.name::<ModelName>()),
            table: self.changed_state_table(kind),
            operation: self.state_change_operation(),
            partitions,
            failed_branches: self.failed_branch_changes(),
        }
    }

    /// A graph node whose state tables a statement names: a materialized relay or a stateful
    /// processor of any kind.
    pub fn state_table_target(&mut self) -> StateTableTarget {
        if self.entropy().flag() {
            StateTableTarget::MaterializedRelay(self.name())
        } else {
            StateTableTarget::Processor(self.state_inspected_processor())
        }
    }

    /// A graph node whose state tables a `DELETE`/`UPDATE` statement names in the current
    /// [`Domain`](crate::Domain): in `Domain::Plexus` this excludes WASM processors until State
    /// Tables 08 adds their change grammar; in `Domain::Vocabulary` it covers every stateful kind.
    pub fn changeable_state_table_target(&mut self) -> StateTableTarget {
        if self.entropy().flag() {
            StateTableTarget::MaterializedRelay(self.name())
        } else {
            StateTableTarget::Processor(self.changeable_state_inspected_processor())
        }
    }

    pub fn state_change_operation(&mut self) -> StateChangeOperation {
        let operations = StateChangeOperation::iter().collect::<Vec<_>>();
        self.element_of(&operations)
    }

    /// What a statement does to the rows it selects. An update writes one field or several, in any
    /// scope a target can name, and its values are any expressions.
    pub fn state_row_change(&mut self) -> StateRowChange {
        match self.state_change_operation() {
            StateChangeOperation::Delete => StateRowChange::Delete,
            StateChangeOperation::Update => {
                let mut assignments = self.assignments(1, true).into_iter();
                let first = assignments
                    .next()
                    .assured("the list was asked for one assignment at least");
                let assignments = StateAssignments::new(first, assignments.collect());
                StateRowChange::Update(Box::new(assignments))
            }
        }
    }

    /// A state table of `kind`.
    pub fn changed_state_table(&mut self, kind: ModelKind) -> StateTable {
        let tables = kind.state_tables().collect::<Vec<_>>();
        self.element_of(&tables)
    }

    /// Counts that land on zero and the largest count as often as elsewhere.
    pub fn state_change_counts(&mut self) -> StateChangeCounts {
        StateChangeCounts {
            branches_examined: self.entropy().any_u64(),
            branches_changed: self.entropy().any_u64(),
            rows_changed: self.entropy().any_u64(),
            rows_in_flight: self.entropy().any_u64(),
        }
    }

    pub fn partition_change_outcome(&mut self) -> PartitionChangeOutcome {
        match self.entropy().byte() % 3 {
            0 => PartitionChangeOutcome::Applied,
            1 => {
                let causes = StateChangeCancellation::iter().collect::<Vec<_>>();
                PartitionChangeOutcome::Cancelled(self.element_of(&causes))
            }
            _ => PartitionChangeOutcome::Failed(self.state_change_failure()),
        }
    }

    /// Failed branches as a report collects them: in order, each named once, with a count of the
    /// ones a full list does not name.
    pub fn failed_branch_changes(&mut self) -> FailedBranchChanges {
        if self.entropy().byte().is_multiple_of(8) {
            return self.full_list_of_failed_branches();
        }
        let mut failed = FailedBranchChanges::default();
        for _ in 0..self.entropy().count(ENTRIES) {
            let branch = if self.entropy().flag() {
                let mut digest = [0; 32];
                for byte in &mut digest {
                    *byte = self.entropy().byte();
                }
                Some(BranchKeyFingerprint::new(digest))
            } else {
                None
            };
            failed.add(FailedBranchChange {
                unit: self.unit_with_state(),
                branch,
                failure: self.state_change_failure(),
            });
        }
        failed
    }

    /// As many failed branches of one unit as a report names, and any number beyond them.
    fn full_list_of_failed_branches(&mut self) -> FailedBranchChanges {
        let unit = self.unit_with_state();
        let failure = self.state_change_failure();
        let mut shown = Vec::with_capacity(FailedBranchChanges::MAX_SHOWN);
        for number in 0..FailedBranchChanges::MAX_SHOWN {
            let number =
                u8::try_from(number).assured("a report names fewer branches than a byte counts");
            shown.push(FailedBranchChange {
                unit,
                branch: Some(BranchKeyFingerprint::new([number; 32])),
                failure,
            });
        }
        FailedBranchChanges::listed(shown, self.entropy().any_u64())
            .assured("the branches ascend and fill the list")
    }

    /// The one execution of a graph node, or one of its partitions. No instance of an ingestor or
    /// an emitter keeps a state table.
    fn unit_with_state(&mut self) -> Unit {
        if self.entropy().flag() {
            Unit::partition(self.unit_index())
        } else {
            Unit::SINGLE
        }
    }

    fn state_change_failure(&mut self) -> StateChangeFailure {
        let failures = StateChangeFailure::iter().collect::<Vec<_>>();
        self.element_of(&failures)
    }

    /// One of `elements`, which holds every variant of an enum or every state table of a kind that
    /// keeps state.
    fn element_of<T: Copy>(&mut self, elements: &[T]) -> T {
        let count = NonZeroUsize::new(elements.len())
            .assured("an enum has a variant, and each kind a state change names has a state table");
        elements[self.entropy().index(count)]
    }
}
