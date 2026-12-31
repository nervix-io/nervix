use std::collections::BTreeSet;

use nervix_arbitrary::{Arbitrary, Domain};
use strum::IntoEnumIterator as _;

use super::{CommandVariant, command, state_machine};
use crate::{
    CommandExecution, CommandExecutionDisposition, CommandExecutionEffect, CommandExecutionResult,
    CommandExecutionState, ReplicatedTransaction, StateMachineData, TransactionDiagnostic,
    TransactionOutcome, TransactionState,
};

/// How many seeded inputs a coverage check draws its values from. The rarest record of a revision,
/// the archive a finished `BACKUP` command recorded, comes from about one command execution in a
/// hundred, so this many seeds reach it about sixteen times and the check does not depend on how
/// much entropy the families drawn before it consume.
const SEEDS: u64 = 1024;

/// How many bytes one seeded input of the command check holds: as many as the longest input the
/// properties read.
const COMMAND_BYTES: usize = 4096;

/// How many commands the command check builds from one seeded input.
const COMMANDS_PER_SEED: usize = 4;

/// How many bytes one seeded input of the record check holds. A complete revision draws every
/// domain, user, cluster-parameter, and model family before command executions, so leaving 256 KiB
/// ensures the families drawn last — including rare `BACKUP` command results — are not starved when
/// earlier families grow.
const REVISION_BYTES: usize = 256 * 1024;

/// `length` bytes that differ from seed to seed: the BLAKE3 output stream of the seed, which
/// spreads the late choices of a value between seeds as evenly as the first.
/// Non-security BLAKE3: spreads controlled fixture choices deterministically, not secure randomness.
fn seeded_bytes(seed: u64, length: usize) -> Vec<u8> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&seed.to_le_bytes());
    let mut bytes = vec![0; length];
    hasher.finalize_xof().fill(&mut bytes);
    bytes
}

/// Every variant and shape of the transaction, commit plan, report and command execution records
/// [`state_machine`] promises to reach, as [`RecordWalk`] names them.
const EXPECTED_RECORDS: [&str; 65] = [
    "ReplicatedTransaction::session",
    "ReplicatedTransaction::command",
    "ReplicatedTransaction::latest_preview",
    "ReplicatedTransaction::commit_plan",
    "TransactionStatement::queued",
    "TransactionDiagnostic::located",
    "TransactionDiagnostic::unlocated",
    "TransactionState::Open",
    "TransactionState::Committing",
    "TransactionCommitProgress::results",
    "TransactionCommitProgress::applying",
    "TransactionCommitProgress::domain_mutation",
    "TransactionState::Finished",
    "FinishedTransaction::results",
    "FinishedTransaction::accepted",
    "TransactionOutcome::Committed",
    "TransactionOutcome::Failed",
    "TransactionOutcome::PlanningInputsChanged",
    "TransactionOutcome::Reverted",
    "TransactionOutcome::Expired",
    "TransactionCommitPlanRecords::stored",
    "TransactionReportRecords::stored",
    "CommandExecutionRecords::retry_fence",
    "CommandExecutionState::Applying",
    "CommandExecutionState::domain_mutations",
    "CommandExecutionState::ended_moves",
    "CommandExecutionState::Finished",
    "CommandExecutionState::Expired",
    "CommandExecutionEffect::AlterCluster",
    "CommandExecutionEffect::EditAdministrativeLabels",
    "CommandExecutionEffect::CreateDomain",
    "CommandExecutionEffect::Transaction",
    "CommandExecutionEffect::TransactionRequest",
    "CommandExecutionEffect::Statement",
    "CommandExecutionEffect::StopDomain",
    "CommandExecutionEffect::StopDomain::withdrawn",
    "CommandExecutionEffect::ResolveOperation",
    "CommandExecutionEffect::ResolveOperation::outcome",
    "CommandExecutionEffect::StartDomain",
    "CommandExecutionEffect::StartDomain::started_at",
    "CommandExecutionEffect::ActivateLicense",
    "CommandExecutionEffect::RotateLicenseClusterKey",
    "CommandExecutionEffect::ReleaseLicense",
    "CommandExecutionEffect::DropNode",
    "CommandExecutionEffect::RotateContinuationSecret",
    "CommandExecutionEffect::RotateContinuationSecret::rotated",
    "CommandExecutionEffect::Restore",
    "RestoreExecution::completed_steps",
    "RestoreExecution::restored_users",
    "CommandExecutionDisposition::Completed",
    "CommandExecutionDisposition::Unchanged",
    "CommandExecutionDisposition::Failed",
    "CommandExecutionDisposition::UserAccessSelfTarget",
    "CommandExecutionDisposition::LastEnabledUser",
    "CommandExecutionDisposition::PreviewStale",
    "CommandExecutionDiagnostic::located",
    "CommandExecutionDiagnostic::unlocated",
    "CommandExecutionResult::statements",
    "CommandExecutionResult::transaction",
    "CommandExecutionResult::transaction_admission",
    "CommandExecutionResult::backup",
    "CommandExecutionResult::restore",
    "CommandExecutionResult::drop_report",
    "CommandExecutionResult::stop_report",
    "CommandExecutionResult::memory_warnings",
];

/// Walks generated revisions, asserting the rules the generators promise and recording every
/// variant and shape of the records they hold.
#[derive(Debug, Default)]
struct RecordWalk {
    seen: BTreeSet<&'static str>,
}

impl RecordWalk {
    fn see(&mut self, shape: &'static str) {
        self.seen.insert(shape);
    }

    /// Every transaction is stored under its identity, and every family shows what it holds.
    fn state(&mut self, state: &StateMachineData) {
        for (id, transaction) in state.transactions.iter() {
            assert_eq!(id, &transaction.id);
            self.transaction(transaction);
        }
        if let Some(stored) = state.transaction_commit_plans.stored_records()
            && stored > 0
        {
            self.see("TransactionCommitPlanRecords::stored");
        }
        if let Some(stored) = state.transaction_reports.stored_records()
            && stored > 0
        {
            self.see("TransactionReportRecords::stored");
        }
        if state.command_executions.retry_fence().is_some() {
            self.see("CommandExecutionRecords::retry_fence");
        }
        for execution in state.command_executions.executions() {
            self.execution(execution);
        }
    }

    /// Statements sit at the positions they were appended at, commit progress never runs past
    /// them, and a finished transaction queues nothing and keeps one accepted statement for each
    /// statement it accepted, at the position it was appended at.
    fn transaction(&mut self, transaction: &ReplicatedTransaction) {
        if transaction.mutation_owner().is_transaction() {
            self.see("ReplicatedTransaction::session");
        } else {
            self.see("ReplicatedTransaction::command");
        }
        if transaction.latest_preview().is_some() {
            self.see("ReplicatedTransaction::latest_preview");
        }
        if transaction.commit_plan().is_some() {
            self.see("ReplicatedTransaction::commit_plan");
        }
        for (position, statement) in transaction.statements.iter().enumerate() {
            self.see("TransactionStatement::queued");
            assert_eq!(statement.expected_position, position);
            for diagnostic in &statement.admission.diagnostics {
                self.transaction_diagnostic(diagnostic);
            }
        }
        assert!(transaction.pending_statement_count() <= transaction.statements.len());
        match &transaction.state {
            TransactionState::Open(_) => self.see("TransactionState::Open"),
            TransactionState::Committing(progress) => {
                self.see("TransactionState::Committing");
                if !progress.results.is_empty() {
                    self.see("TransactionCommitProgress::results");
                }
                if progress.applying.is_some() {
                    self.see("TransactionCommitProgress::applying");
                }
                if progress.domain_mutation.is_some() {
                    self.see("TransactionCommitProgress::domain_mutation");
                }
            }
            TransactionState::Finished(finished) => {
                self.see("TransactionState::Finished");
                assert!(transaction.statements.is_empty());
                assert_eq!(transaction.queued_source_bytes, 0);
                assert_eq!(finished.accepted.len(), transaction.statement_count);
                for (position, accepted) in finished.accepted.iter().enumerate() {
                    self.see("FinishedTransaction::accepted");
                    assert_eq!(accepted.expected_position(), position);
                    for diagnostic in &accepted.admission().diagnostics {
                        self.transaction_diagnostic(diagnostic);
                    }
                }
                if !finished.results.is_empty() {
                    self.see("FinishedTransaction::results");
                }
                self.outcome(&finished.outcome);
            }
        }
    }

    /// A located diagnostic's span starts at or before its end.
    fn transaction_diagnostic(&mut self, diagnostic: &TransactionDiagnostic) {
        match diagnostic.span {
            Some(span) => {
                self.see("TransactionDiagnostic::located");
                assert!(span.start <= span.end);
            }
            None => self.see("TransactionDiagnostic::unlocated"),
        }
    }

    fn outcome(&mut self, outcome: &TransactionOutcome) {
        match outcome {
            TransactionOutcome::Committed => self.see("TransactionOutcome::Committed"),
            TransactionOutcome::Failed { .. } => self.see("TransactionOutcome::Failed"),
            TransactionOutcome::PlanningInputsChanged { .. } => {
                self.see("TransactionOutcome::PlanningInputsChanged");
            }
            TransactionOutcome::Reverted => self.see("TransactionOutcome::Reverted"),
            TransactionOutcome::Expired => self.see("TransactionOutcome::Expired"),
        }
    }

    /// An expired execution holds a retry identity whose issue time reads back.
    fn execution(&mut self, execution: &CommandExecution) {
        match &execution.state {
            CommandExecutionState::Applying {
                effect,
                domain_mutations,
                ended_moves,
                ..
            } => {
                self.see("CommandExecutionState::Applying");
                if !domain_mutations.is_empty() {
                    self.see("CommandExecutionState::domain_mutations");
                }
                if !ended_moves.is_empty() {
                    self.see("CommandExecutionState::ended_moves");
                }
                self.effect(effect);
            }
            CommandExecutionState::Finished { result, .. } => {
                self.see("CommandExecutionState::Finished");
                self.result(result);
            }
            CommandExecutionState::Expired => {
                self.see("CommandExecutionState::Expired");
                assert!(
                    execution.reference.retry_issued_at().is_ok(),
                    "{}",
                    execution.reference
                );
            }
        }
    }

    fn effect(&mut self, effect: &CommandExecutionEffect) {
        match effect {
            CommandExecutionEffect::EditAdministrativeLabels { .. } => {
                self.see("CommandExecutionEffect::EditAdministrativeLabels");
            }
            CommandExecutionEffect::AlterCluster { .. } => {
                self.see("CommandExecutionEffect::AlterCluster")
            }
            CommandExecutionEffect::CreateDomain { .. } => {
                self.see("CommandExecutionEffect::CreateDomain");
            }
            CommandExecutionEffect::Transaction { .. } => {
                self.see("CommandExecutionEffect::Transaction");
            }
            CommandExecutionEffect::TransactionRequest(_) => {
                self.see("CommandExecutionEffect::TransactionRequest");
            }
            CommandExecutionEffect::Statement { .. } => {
                self.see("CommandExecutionEffect::Statement");
            }
            CommandExecutionEffect::StopDomain { withdrawn, .. } => {
                self.see("CommandExecutionEffect::StopDomain");
                if withdrawn.is_some() {
                    self.see("CommandExecutionEffect::StopDomain::withdrawn");
                }
            }
            CommandExecutionEffect::ResolveOperation { outcome, .. } => {
                self.see("CommandExecutionEffect::ResolveOperation");
                if outcome.is_some() {
                    self.see("CommandExecutionEffect::ResolveOperation::outcome");
                }
            }
            CommandExecutionEffect::StartDomain { started_at, .. } => {
                self.see("CommandExecutionEffect::StartDomain");
                if started_at.is_some() {
                    self.see("CommandExecutionEffect::StartDomain::started_at");
                }
            }
            CommandExecutionEffect::ActivateLicense { .. } => {
                self.see("CommandExecutionEffect::ActivateLicense");
            }
            CommandExecutionEffect::RotateLicenseClusterKey { .. } => {
                self.see("CommandExecutionEffect::RotateLicenseClusterKey")
            }
            CommandExecutionEffect::ReleaseLicense { .. } => {
                self.see("CommandExecutionEffect::ReleaseLicense")
            }
            CommandExecutionEffect::CreateUser { .. } => {
                panic!("a user creation records its finished outcome during admission");
            }
            CommandExecutionEffect::SetUserPassword { .. } => {
                panic!("a password replacement records its finished outcome during admission");
            }
            CommandExecutionEffect::SetUserAccess { .. } => {
                panic!("a user access change records its finished outcome during admission");
            }
            CommandExecutionEffect::DeleteUser { .. } => {
                panic!("a user deletion records its finished outcome during admission");
            }
            CommandExecutionEffect::DropNode { .. } => self.see("CommandExecutionEffect::DropNode"),
            CommandExecutionEffect::RotateContinuationSecret { rotated } => {
                self.see("CommandExecutionEffect::RotateContinuationSecret");
                if rotated.is_some() {
                    self.see("CommandExecutionEffect::RotateContinuationSecret::rotated");
                }
            }
            CommandExecutionEffect::Restore(restore) => {
                self.see("CommandExecutionEffect::Restore");
                if !restore.completed_steps().is_empty() {
                    self.see("RestoreExecution::completed_steps");
                }
                if restore.restored_users().is_some() {
                    self.see("RestoreExecution::restored_users");
                }
            }
        }
    }

    /// A reported transaction never applied more operations than it accepted.
    fn result(&mut self, result: &CommandExecutionResult) {
        match &result.disposition {
            CommandExecutionDisposition::Completed { .. } => {
                self.see("CommandExecutionDisposition::Completed");
            }
            CommandExecutionDisposition::Unchanged => {
                self.see("CommandExecutionDisposition::Unchanged");
            }
            CommandExecutionDisposition::Failed => self.see("CommandExecutionDisposition::Failed"),
            CommandExecutionDisposition::UserAccessSelfTarget { .. } => {
                self.see("CommandExecutionDisposition::UserAccessSelfTarget");
            }
            CommandExecutionDisposition::LastEnabledUser => {
                self.see("CommandExecutionDisposition::LastEnabledUser");
            }
            CommandExecutionDisposition::PreviewStale(_) => {
                self.see("CommandExecutionDisposition::PreviewStale");
            }
        }
        for diagnostic in &result.diagnostics {
            match diagnostic.span {
                Some(span) => {
                    self.see("CommandExecutionDiagnostic::located");
                    assert!(span.start <= span.end);
                }
                None => self.see("CommandExecutionDiagnostic::unlocated"),
            }
        }
        if !result.statements.is_empty() {
            self.see("CommandExecutionResult::statements");
        }
        if let Some(transaction) = &result.transaction {
            self.see("CommandExecutionResult::transaction");
            let accepted = transaction.accepted_operations.accepted_operations();
            assert!(transaction.applied_operations <= accepted);
        }
        if result.transaction_admission.is_some() {
            self.see("CommandExecutionResult::transaction_admission");
        }
        if result.backup.is_some() {
            self.see("CommandExecutionResult::backup");
        }
        if result.restore.is_some() {
            self.see("CommandExecutionResult::restore");
        }
        if result.drop_report.is_some() {
            self.see("CommandExecutionResult::drop_report");
        }
        if result.stop_report.is_some() {
            self.see("CommandExecutionResult::stop_report");
        }
        if result.memory_warnings.is_some() {
            self.see("CommandExecutionResult::memory_warnings");
        }
    }
}

#[test]
fn every_command_variant_is_built_across_seeds() {
    let mut built = BTreeSet::new();
    for seed in 0..SEEDS {
        let bytes = seeded_bytes(seed, COMMAND_BYTES);
        let mut arbitrary = Arbitrary::new(&bytes, Domain::Vocabulary);
        for _ in 0..COMMANDS_PER_SEED {
            let command = command(&mut arbitrary);
            built.insert(CommandVariant::of(&command));
        }
    }
    let declared = CommandVariant::iter().collect::<BTreeSet<_>>();
    let missing = declared.difference(&built).collect::<Vec<_>>();
    assert!(missing.is_empty(), "never built: {missing:?}");
}

#[test]
fn every_record_variant_is_generated_across_seeds() {
    let mut walk = RecordWalk::default();
    for seed in 0..SEEDS {
        let bytes = seeded_bytes(seed, REVISION_BYTES);
        let mut arbitrary = Arbitrary::new(&bytes, Domain::Vocabulary);
        let state = state_machine(&mut arbitrary);
        walk.state(&state);
    }
    let expected = BTreeSet::from(EXPECTED_RECORDS);
    let missing = expected.difference(&walk.seen).collect::<Vec<_>>();
    assert!(missing.is_empty(), "never generated: {missing:?}");
    let unexpected = walk.seen.difference(&expected).collect::<Vec<_>>();
    assert!(
        unexpected.is_empty(),
        "generated but not expected: {unexpected:?}"
    );
}
