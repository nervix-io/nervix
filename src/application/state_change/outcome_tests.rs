use nervix_models::{
    BranchKeyFingerprint, FailedBranchChanges, ModelKind, ModelName, NodeRef,
    ProcessorStateSection, StateTable,
};

use super::*;
use crate::application::test_fixtures::named;

fn counts(examined: u64, changed: u64, rows: u64) -> StateChangeCounts {
    StateChangeCounts {
        branches_examined: examined,
        branches_changed: changed,
        rows_changed: rows,
        rows_in_flight: 0,
    }
}

fn report(partitions: Vec<PartitionStateChange>) -> StateChangeReport {
    StateChangeReport {
        target: NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("seen_txns")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Section(
            ProcessorStateSection::Keys,
        )),
        operation: StateChangeOperation::Delete,
        partitions,
        failed_branches: FailedBranchChanges::default(),
    }
}

fn partition(
    number: u32,
    counts: StateChangeCounts,
    outcome: PartitionChangeOutcome,
) -> PartitionStateChange {
    PartitionStateChange {
        unit: Unit::partition(number),
        counts,
        outcome,
    }
}

#[test]
fn an_applied_change_completes_and_says_what_changed_in_all_and_in_each_partition() {
    let result = state_change_result(report(vec![
        partition(0, counts(3, 1, 1), PartitionChangeOutcome::Applied),
        partition(1, counts(2, 1, 4), PartitionChangeOutcome::Applied),
    ]));
    assert!(result.succeeded());
    assert_eq!(
        result.message,
        "deleted 5 rows of table 'keys' of deduplicator 'seen_txns' in 2 of 5 examined \
         branches\npartition 0: deleted 1 row in 1 of 3 examined branches\npartition 1: deleted 4 \
         rows in 1 of 2 examined branches"
    );
}

#[test]
fn an_update_says_what_it_updated_and_which_values_it_could_not_compute() {
    let mut change = StateChangeReport {
        target: NodeRef::new(ModelKind::Relay, named::<ModelName>("profiles")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Record),
        operation: StateChangeOperation::Update,
        ..report(vec![
            partition(0, counts(1, 1, 1), PartitionChangeOutcome::Applied),
            partition(
                4,
                counts(2, 1, 1),
                PartitionChangeOutcome::Failed(StateChangeFailure::AssignmentFailed),
            ),
        ])
    };
    change.failed_branches.add(FailedBranchChange {
        failure: StateChangeFailure::AssignmentFailed,
        ..failed_branch(0xab)
    });
    assert_eq!(
        answer_text(&change),
        format!(
            "failed in 1 of 2 partitions: a value of the SET list could not be computed; updated \
             2 rows of table 'record' of relay 'profiles' in 2 of 3 examined branches\npartition \
             0: updated 1 row in 1 of 1 examined branch\npartition 4: updated 1 row in 1 of 2 \
             examined branches; failed: a value of the SET list could not be computed\nbranch {} \
             of partition 4 failed: a value of the SET list could not be computed",
            "ab".repeat(32)
        )
    );
}

#[test]
fn a_node_that_runs_as_one_unit_names_no_partition() {
    let single = |counts, outcome| {
        answer_text(&report(vec![PartitionStateChange {
            unit: Unit::SINGLE,
            counts,
            outcome,
        }]))
    };
    assert_eq!(
        single(counts(1, 1, 1), PartitionChangeOutcome::Applied),
        "deleted 1 row of table 'keys' of deduplicator 'seen_txns' in 1 of 1 examined branch"
    );
    assert_eq!(
        single(counts(0, 0, 0), PartitionChangeOutcome::Applied),
        "deleted 0 rows of table 'keys' of deduplicator 'seen_txns' in 0 of 0 examined branches"
    );
    assert_eq!(
        single(
            counts(1, 0, 0),
            PartitionChangeOutcome::Cancelled(StateChangeCancellation::LimitPassed)
        ),
        "cancelled: the statement's CANCEL AFTER passed; deleted 0 rows of table 'keys' of \
         deduplicator 'seen_txns' in 0 of 1 examined branch"
    );
}

#[test]
fn partitions_that_did_not_finish_are_told_first_and_the_command_fails() {
    let result = state_change_result(report(vec![
        partition(0, counts(2, 2, 2), PartitionChangeOutcome::Applied),
        partition(
            1,
            counts(1, 0, 0),
            PartitionChangeOutcome::Cancelled(StateChangeCancellation::TargetChanged),
        ),
        partition(
            2,
            counts(0, 0, 0),
            PartitionChangeOutcome::Cancelled(StateChangeCancellation::TargetChanged),
        ),
        partition(
            3,
            counts(0, 0, 0),
            PartitionChangeOutcome::Failed(StateChangeFailure::Refused),
        ),
    ]));
    assert!(!result.succeeded());
    assert_eq!(
        result.message,
        "cancelled in 2 of 4 partitions: the graph node was changed; failed in 1 of 4 partitions: \
         the partition's node refused the change; deleted 2 rows of table 'keys' of deduplicator \
         'seen_txns' in 2 of 3 examined branches\npartition 0: deleted 2 rows in 2 of 2 examined \
         branches\npartition 1: deleted 0 rows in 0 of 1 examined branch; cancelled: the graph \
         node was changed\npartition 2: deleted 0 rows in 0 of 0 examined branches; cancelled: \
         the graph node was changed\npartition 3: deleted 0 rows in 0 of 0 examined branches; \
         failed: the partition's node refused the change"
    );
    let typed = result
        .state_change
        .expect("a failed change keeps its typed report");
    assert_eq!(typed.partitions.len(), 4);
}

#[test]
fn rows_left_alone_and_failed_branches_are_told_and_branches_stay_fingerprints() {
    let mut change = report(vec![PartitionStateChange {
        unit: Unit::partition(4),
        counts: StateChangeCounts {
            rows_in_flight: 3,
            ..counts(2, 1, 1)
        },
        outcome: PartitionChangeOutcome::Failed(StateChangeFailure::ConditionFailed),
    }]);
    change.failed_branches.add(failed_branch(0xab));
    assert_eq!(
        answer_text(&change),
        format!(
            "failed in 1 of 1 partition: the condition could not be evaluated; deleted 1 row of \
             table 'keys' of deduplicator 'seen_txns' in 1 of 2 examined branches; left 3 rows \
             alone, because their messages are in flight\npartition 4: deleted 1 row in 1 of 2 \
             examined branches; left 3 rows alone, because their messages are in flight; failed: \
             the condition could not be evaluated\nbranch {} of partition 4 failed: the condition \
             could not be evaluated",
            "ab".repeat(32)
        )
    );
}

#[test]
fn an_answer_says_how_many_failed_branches_it_does_not_name() {
    let mut change = report(vec![PartitionStateChange {
        unit: Unit::partition(4),
        counts: counts(102, 0, 0),
        outcome: PartitionChangeOutcome::Failed(StateChangeFailure::ConditionFailed),
    }]);
    for number in 0..102 {
        change.failed_branches.add(failed_branch(number));
    }
    let text = answer_text(&change);
    assert!(
        text.ends_with("\n2 more failed branches not listed"),
        "{text}"
    );
    assert_eq!(text.matches("\nbranch ").count(), 100);
}

#[test]
fn a_node_without_branches_tells_its_failure_once() {
    let mut change = report(vec![PartitionStateChange {
        unit: Unit::SINGLE,
        counts: counts(0, 0, 0),
        outcome: PartitionChangeOutcome::Failed(StateChangeFailure::Interrupted),
    }]);
    change.failed_branches.add(FailedBranchChange {
        unit: Unit::SINGLE,
        branch: None,
        failure: StateChangeFailure::Interrupted,
    });
    assert_eq!(
        answer_text(&change),
        "failed: the branch's task ended before the change was done; deleted 0 rows of table \
         'keys' of deduplicator 'seen_txns' in 0 of 0 examined branches"
    );
}

fn failed_branch(number: u8) -> FailedBranchChange {
    FailedBranchChange {
        unit: Unit::partition(4),
        branch: Some(BranchKeyFingerprint::new([number; 32])),
        failure: StateChangeFailure::ConditionFailed,
    }
}
