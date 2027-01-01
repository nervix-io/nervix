use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use strum::IntoEnumIterator as _;

use super::*;
use crate::{AssignmentTarget, Literal, ModelKind, ModelName};

fn failed(partition: u32, byte: u8) -> FailedBranchChange {
    FailedBranchChange {
        unit: Unit::partition(partition),
        branch: Some(BranchKeyFingerprint::new([byte; 32])),
        failure: StateChangeFailure::ConditionFailed,
    }
}

fn assignment(field: &str, value: &str) -> Assignment {
    Assignment {
        target: AssignmentTarget::bare(
            FieldName::parse(field).assured("the fixture name is valid"),
        ),
        value: Expression::Literal(Literal::String(value.to_string())),
    }
}

#[test]
fn a_change_of_rows_keeps_its_operation_and_the_order_of_its_assignments() {
    assert_eq!(
        StateRowChange::Delete.operation(),
        StateChangeOperation::Delete
    );

    let assignments = StateAssignments::new(
        assignment("tier", "gold"),
        vec![assignment("label", "vip"), assignment("tier", "platinum")],
    );
    let written = assignments
        .iter()
        .map(|assignment| assignment.target.field.as_str())
        .collect::<Vec<_>>();
    assert_eq!(written, ["tier", "label", "tier"]);
    assert_eq!(
        StateRowChange::Update(Box::new(assignments)).operation(),
        StateChangeOperation::Update
    );
}

#[test]
fn every_cancellation_and_failure_has_its_own_name_and_answer_text() {
    let mut names = BTreeSet::new();
    let mut texts = BTreeSet::new();
    let mut reasons = 0;
    for cancellation in StateChangeCancellation::iter() {
        names.insert(cancellation.as_str());
        texts.insert(cancellation.describe());
        reasons += 1;
    }
    for failure in StateChangeFailure::iter() {
        names.insert(failure.as_str());
        texts.insert(failure.describe());
        reasons += 1;
    }
    assert_eq!(names.len(), reasons);
    assert_eq!(texts.len(), reasons);
    assert_eq!(
        StateChangeCancellation::LimitPassed.as_str(),
        "limit_passed"
    );
    assert_eq!(StateChangeFailure::RowsTooLarge.as_str(), "rows_too_large");
}

#[test]
fn a_reached_branch_counts_as_changed_only_when_a_row_of_it_changed() {
    assert_eq!(
        StateChangeCounts::of_branch(0, 2),
        StateChangeCounts {
            branches_examined: 1,
            branches_changed: 0,
            rows_changed: 0,
            rows_in_flight: 2,
        }
    );
    assert_eq!(
        StateChangeCounts::of_branch(3, 0),
        StateChangeCounts {
            branches_examined: 1,
            branches_changed: 1,
            rows_changed: 3,
            rows_in_flight: 0,
        }
    );
}

#[test]
fn a_report_totals_its_partitions_and_is_applied_only_when_each_of_them_is() {
    let partition = |number, rows, outcome| {
        let mut counts = StateChangeCounts::of_branch(rows, 1);
        counts.add(StateChangeCounts::of_branch(0, 0));
        PartitionStateChange {
            unit: Unit::partition(number),
            counts,
            outcome,
        }
    };
    let mut report = StateChangeReport {
        target: NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse("seen").assured("the fixture name is valid"),
        ),
        table: ChangedStateTable::Builtin(StateTable::Section(crate::ProcessorStateSection::Keys)),
        operation: StateChangeOperation::Delete,
        partitions: vec![
            partition(0, 2, PartitionChangeOutcome::Applied),
            partition(1, u64::MAX, PartitionChangeOutcome::Applied),
        ],
        failed_branches: FailedBranchChanges::default(),
    };

    assert!(report.is_applied());
    assert_eq!(
        report.totals(),
        StateChangeCounts {
            branches_examined: 4,
            branches_changed: 2,
            rows_changed: u64::MAX,
            rows_in_flight: 2,
        }
    );

    report.partitions[1].outcome =
        PartitionChangeOutcome::Cancelled(StateChangeCancellation::Requested);
    assert!(!report.is_applied());
    report.partitions[1].outcome =
        PartitionChangeOutcome::Failed(StateChangeFailure::ConditionFailed);
    assert!(!report.is_applied());
}

#[test]
fn failed_branches_keep_the_first_ones_in_order_and_count_the_rest() {
    let bound = u8::try_from(FailedBranchChanges::MAX_SHOWN).assured("the bound fits a byte");
    let mut later = FailedBranchChanges::default();
    for byte in (0..=bound).rev() {
        later.add(failed(1, byte));
    }
    assert_eq!(later.shown.len(), FailedBranchChanges::MAX_SHOWN);
    assert_eq!(later.shown[0], failed(1, 0));
    assert_eq!(later.not_shown, 1);

    let mut all = FailedBranchChanges::default();
    assert!(all.is_empty());
    all.add(failed(0, 9));
    all.merge(&later);

    assert_eq!(all.shown.len(), FailedBranchChanges::MAX_SHOWN);
    assert_eq!(all.shown[..2], [failed(0, 9), failed(1, 0)]);
    assert_eq!(all.not_shown, 2);
    assert!(!all.is_empty());

    let again = FailedBranchChange {
        failure: StateChangeFailure::Interrupted,
        ..failed(0, 9)
    };
    all.add(again);
    assert_eq!(all.shown[..2], [failed(0, 9), failed(1, 0)]);
    assert_eq!(all.not_shown, 2);
}

#[test]
fn a_list_of_failed_branches_reads_back_only_as_a_report_writes_it() {
    let bound = u8::try_from(FailedBranchChanges::MAX_SHOWN).assured("the bound fits a byte");
    let full = (0..bound).map(|byte| failed(1, byte)).collect::<Vec<_>>();
    let one_too_many = (0..=bound).map(|byte| failed(1, byte)).collect::<Vec<_>>();
    let whole_unit = FailedBranchChange {
        branch: None,
        ..failed(0, 0)
    };
    let another_reason = FailedBranchChange {
        failure: StateChangeFailure::Interrupted,
        ..failed(0, 9)
    };

    for (shown, not_shown) in [
        (Vec::new(), 0),
        (vec![whole_unit, failed(0, 3), failed(1, 0)], 0),
        (full.clone(), 0),
        (full, u64::MAX),
    ] {
        let listed = FailedBranchChanges::listed(shown.clone(), not_shown)
            .assured("the list is one a report writes");
        assert_eq!(listed.shown(), shown);
        assert_eq!(listed.not_shown(), not_shown);
    }
    for (shown, not_shown) in [
        (vec![failed(1, 0), failed(0, 3)], 0),
        (vec![failed(0, 3), whole_unit], 0),
        (vec![failed(0, 9), another_reason], 0),
        (vec![failed(0, 3)], 1),
        (one_too_many, 0),
    ] {
        assert_eq!(FailedBranchChanges::listed(shown, not_shown), None);
    }
}
