//! The Ruby projection of a state change report with every ending and every reason.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Fixture reports, and the Ruby checks that read every fact of them.
//! - **Depends on.** The production report classes, the host view and the vocabulary's report.
//! - **Must not know.** How a change runs, or how its report travels.

use magnus::{Error, Ruby, function, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{
    BranchKeyFingerprint, FailedBranchChange, FailedBranchChanges, ModelKind, ModelName, NodeRef,
    PartitionChangeOutcome, PartitionStateChange, ProcessorStateSection, StateChangeCancellation,
    StateChangeCounts, StateChangeFailure, StateChangeOperation, StateChangeReport, StateTable,
    Unit,
};

fn target(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("the fixture's entity name is valid"),
    )
}

fn view(report: StateChangeReport) -> crate::state_change::StateChangeReport {
    let outcome = host::Outcome::new(CommandOutcome {
        execution_reference: None,
        origin: None,
        disposition: CommandDisposition::Failed,
        message: String::new(),
        diagnostics: Vec::new(),
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        state: None,
        entity_labels: None,
        node_inspection: None,
        resource: None,
        subscription: None,
        resource_upload: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: Some(Box::new(report)),
        memory_warnings: None,
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: None,
    });
    let report = outcome
        .state_change()
        .assured("the fixture's outcome carries the report");
    crate::state_change::StateChangeReport::new(report)
}

/// A deletion of deduplicator keys that ended in every way a partition can end, with a full list
/// of failed branches.
fn keys() -> crate::state_change::StateChangeReport {
    let mut partitions = Vec::new();
    for (number, outcome) in (0_u32..).zip([
        PartitionChangeOutcome::Applied,
        PartitionChangeOutcome::Cancelled(StateChangeCancellation::Requested),
        PartitionChangeOutcome::Cancelled(StateChangeCancellation::LimitPassed),
        PartitionChangeOutcome::Cancelled(StateChangeCancellation::TargetChanged),
        PartitionChangeOutcome::Failed(StateChangeFailure::ConditionFailed),
        PartitionChangeOutcome::Failed(StateChangeFailure::RowsTooLarge),
        PartitionChangeOutcome::Failed(StateChangeFailure::Interrupted),
        PartitionChangeOutcome::Failed(StateChangeFailure::Refused),
    ]) {
        partitions.push(PartitionStateChange {
            unit: Unit::partition(number),
            counts: StateChangeCounts {
                branches_examined: u64::MAX,
                branches_changed: 2,
                rows_changed: 3,
                rows_in_flight: 4,
            },
            outcome,
        });
    }
    let shown = (0..100_u8)
        .map(|number| FailedBranchChange {
            unit: Unit::partition(4),
            branch: Some(BranchKeyFingerprint::new([number; 32])),
            failure: StateChangeFailure::ConditionFailed,
        })
        .collect();
    view(StateChangeReport {
        target: target(ModelKind::Deduplicator, "dedup_txns"),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Section(
            ProcessorStateSection::Keys,
        )),
        operation: StateChangeOperation::Delete,
        partitions,
        failed_branches: FailedBranchChanges::listed(shown, 7)
            .assured("a hundred branches in order fill the list"),
    })
}

/// An update of the record of a relay that runs without branches, of which a value could not be
/// computed.
fn record() -> crate::state_change::StateChangeReport {
    let mut failed_branches = FailedBranchChanges::default();
    failed_branches.add(FailedBranchChange {
        unit: Unit::SINGLE,
        branch: None,
        failure: StateChangeFailure::AssignmentFailed,
    });
    view(StateChangeReport {
        target: target(ModelKind::Relay, "profiles"),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Record),
        operation: StateChangeOperation::Update,
        partitions: vec![PartitionStateChange {
            unit: Unit::SINGLE,
            counts: StateChangeCounts::of_branch(0, 0),
            outcome: PartitionChangeOutcome::Failed(StateChangeFailure::AssignmentFailed),
        }],
        failed_branches,
    })
}

pub(super) fn check(ruby: &Ruby) -> Result<(), Error> {
    let fixture = ruby.define_module("RubyStateChangeFixture")?;
    fixture.define_singleton_method("keys", function!(keys, 0))?;
    fixture.define_singleton_method("record", function!(record, 0))?;
    ruby.eval::<magnus::Value>(
        r#"
nx = Nervix::Client
keys = RubyStateChangeFixture.keys
raise 'the changed table' unless [keys.entity_kind, keys.entity, keys.table] == %w[DEDUPLICATOR dedup_txns keys]
raise 'the operation' unless keys.operation == nx::StateChangeOperation::DELETE
outcomes = nx::PartitionChangeOutcome
causes = nx::StateChangeCancellation
failures = nx::StateChangeFailure
expected = [
  [outcomes::APPLIED, nil, nil],
  [outcomes::CANCELLED, causes::REQUESTED, nil], [outcomes::CANCELLED, causes::LIMIT_PASSED, nil],
  [outcomes::CANCELLED, causes::TARGET_CHANGED, nil],
  [outcomes::FAILED, nil, failures::CONDITION_FAILED], [outcomes::FAILED, nil, failures::ROWS_TOO_LARGE],
  [outcomes::FAILED, nil, failures::INTERRUPTED], [outcomes::FAILED, nil, failures::REFUSED]
]
partitions = keys.partitions
raise 'every partition' unless partitions.map(&:partition) == (0..7).to_a
raise 'every ending' unless partitions.map { |entry| [entry.outcome, entry.cancellation, entry.failure] } == expected
counts = partitions.map do |entry|
  [entry.branches_examined, entry.branches_changed, entry.rows_changed, entry.rows_in_flight]
end
raise 'every count' unless counts.uniq == [[2**64 - 1, 2, 3, 4]]
failed = keys.failed_branches
raise 'every failed branch' unless failed.map(&:branch) == (0..99).map { |number| number.chr.b * 32 }
raise 'where and why' unless failed.map { |entry| [entry.partition, entry.failure] }.uniq == [[4, failures::CONDITION_FAILED]]
raise 'the branches not shown' unless keys.failed_branches_not_shown == 7
record = RubyStateChangeFixture.record
raise 'the record table' unless [record.entity_kind, record.entity, record.table] == %w[RELAY profiles record]
raise 'the other operation' unless record.operation == nx::StateChangeOperation::UPDATE
raise 'one unit has no number' unless record.partitions.map(&:partition) == [nil]
branch = record.failed_branches.first
raise 'no branch to name' unless [branch.partition, branch.branch, branch.failure] == [nil, nil, failures::ASSIGNMENT_FAILED]
raise 'nothing more' unless record.failed_branches_not_shown.zero?
first = partitions.first
keys = partitions = failed = nil
GC.start
raise 'a view outlives its report' unless first.rows_changed == 3
"#,
    )?;
    Ok(())
}
