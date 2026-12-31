//! Durable ownership and terminal outcomes for admitted administrative commands.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Replicated command identities, semantic request digests, and retained outcomes.
//! - **Depends on.** Vocabulary identities and timestamps.
//! - **Must not know.** Plexus parsing, sessions, runtime activation, or transport responses.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    num::NonZeroU64,
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use imbl::OrdSet;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BackupArchiveSummary, ClusterNodeIdentity, CommandExecutionReference,
    CommandExecutionReferenceTimestampError, DomainName, DomainState, DropReport, MemoryWarnings,
    RestoreReport, Statement, StopReport, Timestamp, TransactionLifecycle,
    TransactionOperationAdmission, TransactionPosition, TransactionPreviewIdentity, UserAccountId,
    UserName,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    DomainMutationLease, TransactionActivity, TransactionStatementRequest,
    durable_batch::DurableBatch, records::Records, restore::RestoreExecution,
};

/// Client clocks may lead the serving node by this much when the reference is first admitted.
/// Future-dated references remain represented by a compact tombstone until the retry fence passes
/// their embedded time, so this allowance cannot reopen a reclaimed identity.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the client session protocol admits a new execution reference created at most \
                  five minutes ahead of the leader's clock, and rule E-4 of the client \
                  implementation manual's Commands And Execution Identity section keeps client \
                  clocks within that skew"
    )
)]
const COMMAND_EXECUTION_REFERENCE_FUTURE_SKEW: Duration = Duration::from_secs(5 * 60);

/// The byte range of a command's Plexus source a diagnostic points at. `start` is not after `end`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct DiagnosticSpan {
    pub start: u32,
    pub end: u32,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionDiagnostic {
    pub message: String,
    /// Absent when the problem has no location in the command's source.
    pub span: Option<DiagnosticSpan>,
}

/// The transaction a finished command was bound to, as the command reported it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionTransactionStatus {
    pub transaction_id: String,
    pub domain: DomainName,
    pub lifecycle: TransactionLifecycle,
    pub accepted_operations: TransactionPosition,
    /// Never exceeds `accepted_operations`.
    #[rkyv(with = nervix_models::CountAsU64)]
    pub applied_operations: usize,
}

/// How a finished command ended.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum CommandExecutionDisposition {
    Completed {
        /// The statement found the entity it creates already present and changed nothing.
        already_existed: bool,
    },
    /// The command was permitted and succeeded because the target already had the requested state.
    Unchanged,
    Failed,
    /// A user access change or restore attempted to disable the submitting user.
    UserAccessSelfTarget {
        name: UserName,
    },
    /// A user access change or restore would leave zero enabled accounts.
    LastEnabledUser,
    /// A COMMIT whose expected preview no longer described the transaction, so nothing applied.
    /// Recording both previews lets a recovered outcome still say that the transaction moved,
    /// rather than only that the commit failed.
    PreviewStale(CommandExecutionPreviewStale),
}

/// How one statement of a finished multi-statement command ended.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum CommandExecutionStatementDisposition {
    Completed { already_existed: bool },
    Failed,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionStatementResult {
    pub disposition: CommandExecutionStatementDisposition,
    pub message: String,
    pub diagnostics: Vec<CommandExecutionDiagnostic>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionResult {
    pub disposition: CommandExecutionDisposition,
    pub message: String,
    pub diagnostics: Vec<CommandExecutionDiagnostic>,
    /// The outcome of each statement of a multi-statement command, in written order.
    pub statements: Vec<CommandExecutionStatementResult>,
    pub transaction: Option<CommandExecutionTransactionStatus>,
    pub transaction_admission: Option<TransactionOperationAdmission>,
    /// The archive a completed backup assembled, and the node process that retains it. Absent for
    /// every other command.
    pub backup: Option<RecordedBackupArchive>,
    /// What a restore applied, and the step it failed at if one failed. Absent for every other
    /// command, and for a restore refused before it applied anything.
    pub restore: Option<RestoreReport>,
    /// What the nodes discarded for the entities a `DROP`, or a `COMMIT` of one, dropped. Absent
    /// for a command that dropped no entity that runs on nodes.
    pub drop_report: Option<DropReport>,
    /// How the stop a `STOP` requested ended and what it cut. Absent for every other command, and
    /// for a `STOP` that was refused or withdrawn.
    pub stop_report: Option<StopReport>,
    /// Where the graph the command changed is planned to hold more memory than its servers had
    /// room for, or not known to. Absent when it fits, and for a command that changed no graph.
    pub memory_warnings: Option<MemoryWarnings>,
}

/// The archive a completed backup assembled, as its outcome records it.
///
/// The archive stays on the node that assembled it and is never replicated. The outcome names that
/// node's process incarnation, so a node that does not retain the archive can send its download
/// there, and can tell from the incarnation whether the process that retained it is still running.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RecordedBackupArchive {
    pub summary: BackupArchiveSummary,
    /// The process that assembled the archive and retains it until a download collects it or the
    /// backup's retry validity ends.
    pub holder: ClusterNodeIdentity,
}

/// The preview a refused commit expected, beside the one that now describes the transaction.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionPreviewStale {
    pub expected: TransactionPreviewIdentity,
    pub current: TransactionPreviewIdentity,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum CommandExecutionTransactionTarget {
    New {
        id: String,
        activity: TransactionActivity,
    },
    Existing {
        id: String,
        activity: TransactionActivity,
    },
}

impl CommandExecutionTransactionTarget {
    pub fn id(&self) -> &str {
        match self {
            Self::New { id, .. } | Self::Existing { id, .. } => id,
        }
    }

    pub fn activity(&self) -> TransactionActivity {
        match self {
            Self::New { activity, .. } | Self::Existing { activity, .. } => *activity,
        }
    }

    pub fn opens_transaction(&self) -> bool {
        matches!(self, Self::New { .. })
    }

    pub fn identifies_same_request(&self, requested: &Self) -> bool {
        match (self, requested) {
            (Self::New { .. }, Self::New { .. }) => true,
            (Self::Existing { id, .. }, Self::Existing { id: requested, .. }) => id == requested,
            (Self::New { .. }, Self::Existing { .. })
            | (Self::Existing { .. }, Self::New { .. }) => false,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum CommandExecutionTransactionOperation {
    Queue(Box<TransactionStatementRequest>),
    /// A statement refused before retaining its source or Model, after preceding operations run.
    RefuseUnqueueable {
        statement_label: String,
    },
    /// A `START` or `STOP` refused before retaining its source or Model, after preceding
    /// operations run: it runs on its own, after `COMMIT`.
    RefuseDomainLifecycle {
        command: nervix_models::DomainLifecycleCommand,
    },
    Commit {
        /// The whole-transaction preview the requesting client expected this commit to apply.
        /// Absent when the request itself opened the transaction or appended to it, because
        /// either moves the transaction past the preview the client was holding.
        expected_preview: Option<TransactionPreviewIdentity>,
    },
    Revert,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionTransactionRequest {
    pub target: CommandExecutionTransactionTarget,
    pub operations: Vec<CommandExecutionTransactionOperation>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum CommandExecutionEffect {
    AlterCluster {
        changes: nervix_models::ClusterParameterUpdates,
        applied: Option<Box<nervix_models::ClusterParameterRecord>>,
    },
    CreateDomain {
        if_not_exists: bool,
        existed_at_admission: bool,
        state: Box<DomainState>,
    },
    Transaction {
        transaction_id: String,
        source: String,
        statement: Box<Statement>,
    },
    TransactionRequest(Box<CommandExecutionTransactionRequest>),
    Statement {
        source: String,
        statement: Box<Statement>,
    },
    /// A domain `STOP`, admitted while the domain was at `start_version`. Its execution begins or
    /// joins the domain's stop and waits for it to end. A stop that ended, and a start that came
    /// after it, leave the domain at a later version, which tells an execution resumed after a
    /// leader change that the stop it requested is long over.
    StopDomain {
        source: String,
        stop: nervix_models::StopDomain,
        start_version: u64,
        /// How its request left the stop before the stop ended, so an execution resumed after a
        /// leader change answers that and never requests the stop again.
        withdrawn: Option<crate::StopRequestWithdrawal>,
    },
    /// A `CANCEL '<id>'` or an `ENFORCE '<id>'`. The entry that decides it records its outcome
    /// here, so an execution resumed after a leader change only answers with it.
    ResolveOperation {
        operation: CommandExecutionReference,
        resolution: nervix_models::OperationResolution,
        outcome: Option<crate::OperationResolutionOutcome>,
    },
    /// A domain `START`. The consensus write that starts the domain records its revision in
    /// `started_at`, so an execution resumed after a leader change only waits for the domain to
    /// run at that revision and never starts it again.
    StartDomain {
        start: nervix_models::StartDomain,
        started_at: Option<u64>,
    },
    RotateLicenseClusterKey {
        identity: Box<crate::ClusterIdentity>,
        outcome: Option<LicensingCommandOutcome>,
    },
    ReleaseLicense {
        binding: Box<crate::ActivationBinding>,
        outcome: Option<LicensingCommandOutcome>,
    },
    ActivateLicense {
        binding: Box<crate::ActivationBinding>,
        decision: Box<crate::ReceivedLicenseDecision>,
        outcome: Option<LicensingCommandOutcome>,
    },
    /// The admission write applies this user creation and records its result together.
    CreateUser {
        if_not_exists: bool,
        name: UserName,
        password_credential: nervix_models::PasswordCredential,
        labels: nervix_models::EntityLabels,
        authenticated_at: nervix_models::CredentialRevision,
    },
    /// The admission write applies this change and records its result together.
    SetUserPassword {
        name: UserName,
        expected_target: Option<UserAccountId>,
        password_credential: nervix_models::PasswordCredential,
        authenticated_at: nervix_models::CredentialRevision,
    },
    /// The admission write applies this access change and records its result together.
    SetUserAccess {
        name: UserName,
        expected_target: Option<UserAccountId>,
        status: nervix_models::UserAccessStatus,
        authenticated_at: nervix_models::CredentialRevision,
    },
    /// The admission write applies this permanent deletion and records its result together.
    DeleteUser {
        name: UserName,
        expected_target: Option<UserAccountId>,
        authenticated_at: nervix_models::CredentialRevision,
    },
    EditAdministrativeLabels {
        target: nervix_models::AdministrativeLabelTarget,
        target_account: Option<UserAccountId>,
        authenticated_at: Option<nervix_models::CredentialRevision>,
        mutation: nervix_models::EntityLabelMutation,
        outcome: Option<Result<(), crate::EntityLabelWriteError>>,
    },
    DropNode {
        identity: ClusterNodeIdentity,
        member_at_admission: bool,
    },
    /// A `ROTATE CONTINUATION SECRET`. The consensus write that replaces the secret records the
    /// generation it installed in `rotated`, so an execution resumed after a leader change only
    /// waits for every live node to apply that generation and never rotates again.
    RotateContinuationSecret {
        rotated: Option<NonZeroU64>,
    },
    /// A restore, with the steps it has applied so far.
    Restore(Box<RestoreExecution>),
}

/// A licensing effect records its result atomically with the state change, before response storage.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum LicensingCommandOutcome {
    Applied,
    Refused {
        code: nervix_licensing_vocabulary::ProblemCode,
    },
}

impl crate::StateMachineData {
    /// Finalization cannot outrun a pending rotation or contradict its committed operation result.
    /// Returning the applying record lets the existing command recovery path derive that result.
    pub(crate) fn licensing_command_can_finish(
        &self,
        execution: &CommandExecution,
        result: &CommandExecutionResult,
    ) -> bool {
        match execution.effect() {
            Some(CommandExecutionEffect::RotateLicenseClusterKey { outcome: None, .. }) => self
                .cluster_identity
                .as_ref()
                .is_none_or(|identity| !identity.rotation_is_pending_for(&execution.reference)),
            Some(
                CommandExecutionEffect::RotateLicenseClusterKey {
                    outcome: Some(outcome),
                    ..
                }
                | CommandExecutionEffect::ReleaseLicense {
                    outcome: Some(outcome),
                    ..
                }
                | CommandExecutionEffect::ActivateLicense {
                    outcome: Some(outcome),
                    ..
                },
            ) => match outcome {
                LicensingCommandOutcome::Applied => matches!(
                    &result.disposition,
                    CommandExecutionDisposition::Completed {
                        already_existed: false
                    }
                ),
                LicensingCommandOutcome::Refused { .. } => {
                    matches!(&result.disposition, CommandExecutionDisposition::Failed)
                }
            },
            _ => true,
        }
    }

    pub(crate) fn licensing_command_outcome(
        &self,
        reference: &CommandExecutionReference,
    ) -> Option<LicensingCommandOutcome> {
        match self.command_executions.get(reference)?.effect()? {
            CommandExecutionEffect::RotateLicenseClusterKey { outcome, .. }
            | CommandExecutionEffect::ActivateLicense { outcome, .. }
            | CommandExecutionEffect::ReleaseLicense { outcome, .. } => *outcome,
            _ => None,
        }
    }

    pub(crate) fn record_licensing_command_outcome(
        &mut self,
        reference: &CommandExecutionReference,
        result: LicensingCommandOutcome,
    ) {
        let Some(mut execution) = self.command_executions.get(reference).cloned() else {
            return;
        };
        let CommandExecutionState::Applying { effect, .. } = &mut execution.state else {
            return;
        };
        let (CommandExecutionEffect::RotateLicenseClusterKey { outcome, .. }
        | CommandExecutionEffect::ActivateLicense { outcome, .. }
        | CommandExecutionEffect::ReleaseLicense { outcome, .. }) = effect.as_mut()
        else {
            return;
        };
        if outcome.is_none() {
            *outcome = Some(result);
            self.command_executions.replace(execution);
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum CommandExecutionRequestEvidence {
    Statement,
    UserCredentials {
        password_credential: nervix_models::PasswordCredential,
    },
    Transaction {
        target: CommandExecutionTransactionTarget,
    },
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionRequestIdentity {
    owner: UserAccountId,
    domain: Option<DomainName>,
    expected_transaction_position: Option<TransactionPosition>,
    request_digest: [u8; 32],
    evidence: CommandExecutionRequestEvidence,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum CommandExecutionState {
    Applying {
        owner: UserAccountId,
        domain: Option<DomainName>,
        expected_transaction_position: Option<TransactionPosition>,
        request_digest: [u8; 32],
        admitted_at: Timestamp,
        effect: Box<CommandExecutionEffect>,
        domain_mutations: BTreeMap<DomainName, DomainMutationLease>,
        /// What every recorded move this command asked for left it when the move ended, in the
        /// order they ended, so the command answers with the moves it made whichever leader ended
        /// them.
        ended_moves: Vec<nervix_models::EndedMove>,
    },
    Finished {
        request: Box<CommandExecutionRequestIdentity>,
        outcome_revision: u64,
        finished_at: Timestamp,
        result: Box<CommandExecutionResult>,
    },
    Expired,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecution {
    pub reference: CommandExecutionReference,
    pub state: CommandExecutionState,
}

impl crate::records::StoredUnder<CommandExecutionReference> for CommandExecution {
    fn is_stored_under(&self, reference: &CommandExecutionReference) -> bool {
        self.reference == *reference
    }
}

impl CommandExecution {
    pub fn applying(
        reference: CommandExecutionReference,
        owner: UserAccountId,
        domain: Option<DomainName>,
        request_digest: [u8; 32],
        admitted_at: Timestamp,
        effect: CommandExecutionEffect,
    ) -> Self {
        Self::applying_at_position(
            reference,
            owner,
            domain,
            None,
            request_digest,
            admitted_at,
            effect,
        )
    }

    pub fn applying_at_position(
        reference: CommandExecutionReference,
        owner: UserAccountId,
        domain: Option<DomainName>,
        expected_transaction_position: Option<TransactionPosition>,
        request_digest: [u8; 32],
        admitted_at: Timestamp,
        effect: CommandExecutionEffect,
    ) -> Self {
        Self {
            reference,
            state: CommandExecutionState::Applying {
                owner,
                domain,
                expected_transaction_position,
                request_digest,
                admitted_at,
                effect: Box::new(effect),
                domain_mutations: BTreeMap::new(),
                ended_moves: Vec::new(),
            },
        }
    }

    pub fn owner(&self) -> Option<UserAccountId> {
        match &self.state {
            CommandExecutionState::Applying { owner, .. } => Some(*owner),
            CommandExecutionState::Finished { request, .. } => Some(request.owner),
            CommandExecutionState::Expired => None,
        }
    }

    /// When the leader that admitted the command read its clock, while the command applies.
    pub fn admitted_at(&self) -> Option<Timestamp> {
        match &self.state {
            CommandExecutionState::Applying { admitted_at, .. } => Some(*admitted_at),
            CommandExecutionState::Finished { .. } | CommandExecutionState::Expired => None,
        }
    }

    pub fn domain(&self) -> Option<&DomainName> {
        match &self.state {
            CommandExecutionState::Applying { domain, .. } => domain.as_ref(),
            CommandExecutionState::Finished { request, .. } => request.domain.as_ref(),
            CommandExecutionState::Expired => None,
        }
    }

    pub fn expected_transaction_position(&self) -> Option<TransactionPosition> {
        match &self.state {
            CommandExecutionState::Applying {
                expected_transaction_position,
                ..
            } => *expected_transaction_position,
            CommandExecutionState::Finished { request, .. } => {
                request.expected_transaction_position
            }
            CommandExecutionState::Expired => None,
        }
    }

    pub fn request_digest(&self) -> Option<[u8; 32]> {
        match &self.state {
            CommandExecutionState::Applying { request_digest, .. } => Some(*request_digest),
            CommandExecutionState::Finished { request, .. } => Some(request.request_digest),
            CommandExecutionState::Expired => None,
        }
    }

    pub fn effect(&self) -> Option<&CommandExecutionEffect> {
        match &self.state {
            CommandExecutionState::Applying { effect, .. } => Some(effect),
            CommandExecutionState::Finished { .. } | CommandExecutionState::Expired => None,
        }
    }

    pub fn is_applying(&self) -> bool {
        matches!(&self.state, CommandExecutionState::Applying { .. })
    }

    pub fn is_expired(&self) -> bool {
        matches!(&self.state, CommandExecutionState::Expired)
    }

    pub fn domain_mutation(&self, domain: &DomainName) -> Option<&DomainMutationLease> {
        let CommandExecutionState::Applying {
            domain_mutations, ..
        } = &self.state
        else {
            return None;
        };
        domain_mutations.get(domain)
    }

    pub fn domain_mutations(&self) -> impl Iterator<Item = (&DomainName, &DomainMutationLease)> {
        let mutations = match &self.state {
            CommandExecutionState::Applying {
                domain_mutations, ..
            } => Some(domain_mutations),
            CommandExecutionState::Finished { .. } | CommandExecutionState::Expired => None,
        };
        mutations.into_iter().flat_map(BTreeMap::iter)
    }

    pub(crate) fn bind_domain_mutation(&mut self, domain: DomainName, lease: DomainMutationLease) {
        let CommandExecutionState::Applying {
            domain_mutations, ..
        } = &mut self.state
        else {
            return;
        };
        domain_mutations.insert(domain, lease);
    }

    pub(crate) fn release_domain_mutation(&mut self, domain: &DomainName) {
        let CommandExecutionState::Applying {
            domain_mutations, ..
        } = &mut self.state
        else {
            return;
        };
        domain_mutations.remove(domain);
    }

    /// What the recorded moves this command asked for left it when they ended, while it applies.
    pub fn ended_moves(&self) -> &[nervix_models::EndedMove] {
        match &self.state {
            CommandExecutionState::Applying { ended_moves, .. } => ended_moves,
            CommandExecutionState::Finished { .. } | CommandExecutionState::Expired => &[],
        }
    }

    /// Records what move `ended` left this command, once, while the command applies.
    pub(crate) fn record_ended_move(&mut self, ended: nervix_models::EndedMove) {
        let CommandExecutionState::Applying { ended_moves, .. } = &mut self.state else {
            return;
        };
        if ended_moves.iter().all(|recorded| recorded.id != ended.id) {
            ended_moves.push(ended);
        }
    }

    pub fn transaction_request(&self) -> Option<&CommandExecutionTransactionRequest> {
        match self.effect() {
            Some(CommandExecutionEffect::TransactionRequest(request)) => Some(request),
            Some(
                CommandExecutionEffect::CreateDomain { .. }
                | CommandExecutionEffect::AlterCluster { .. }
                | CommandExecutionEffect::EditAdministrativeLabels { .. }
                | CommandExecutionEffect::Transaction { .. }
                | CommandExecutionEffect::Statement { .. }
                | CommandExecutionEffect::StopDomain { .. }
                | CommandExecutionEffect::ResolveOperation { .. }
                | CommandExecutionEffect::StartDomain { .. }
                | CommandExecutionEffect::CreateUser { .. }
                | CommandExecutionEffect::SetUserPassword { .. }
                | CommandExecutionEffect::SetUserAccess { .. }
                | CommandExecutionEffect::DeleteUser { .. }
                | CommandExecutionEffect::RotateLicenseClusterKey { .. }
                | CommandExecutionEffect::ReleaseLicense { .. }
                | CommandExecutionEffect::ActivateLicense { .. }
                | CommandExecutionEffect::DropNode { .. }
                | CommandExecutionEffect::RotateContinuationSecret { .. }
                | CommandExecutionEffect::Restore(_),
            )
            | None => None,
        }
    }

    /// The restore this execution applies, while it applies.
    pub fn restore_execution(&self) -> Option<&RestoreExecution> {
        match self.effect() {
            Some(CommandExecutionEffect::Restore(restore)) => Some(restore),
            Some(
                CommandExecutionEffect::CreateDomain { .. }
                | CommandExecutionEffect::AlterCluster { .. }
                | CommandExecutionEffect::EditAdministrativeLabels { .. }
                | CommandExecutionEffect::Transaction { .. }
                | CommandExecutionEffect::TransactionRequest(_)
                | CommandExecutionEffect::Statement { .. }
                | CommandExecutionEffect::StopDomain { .. }
                | CommandExecutionEffect::ResolveOperation { .. }
                | CommandExecutionEffect::StartDomain { .. }
                | CommandExecutionEffect::CreateUser { .. }
                | CommandExecutionEffect::SetUserPassword { .. }
                | CommandExecutionEffect::SetUserAccess { .. }
                | CommandExecutionEffect::DeleteUser { .. }
                | CommandExecutionEffect::RotateLicenseClusterKey { .. }
                | CommandExecutionEffect::ReleaseLicense { .. }
                | CommandExecutionEffect::ActivateLicense { .. }
                | CommandExecutionEffect::DropNode { .. }
                | CommandExecutionEffect::RotateContinuationSecret { .. },
            )
            | None => None,
        }
    }

    /// Records `step` of the restore this execution applies. An execution that applies no restore
    /// is left as it is.
    pub(crate) fn record_restore_step(
        &mut self,
        step: nervix_models::RestoreStep,
        users: Option<nervix_models::RestoredUsers>,
    ) {
        let CommandExecutionState::Applying { effect, .. } = &mut self.state else {
            return;
        };
        let CommandExecutionEffect::Restore(restore) = effect.as_mut() else {
            return;
        };
        restore.record(step, users);
    }

    /// How the request of the `STOP` this execution applies was withdrawn, if it was.
    pub fn stop_withdrawal(&self) -> Option<&crate::StopRequestWithdrawal> {
        let CommandExecutionEffect::StopDomain { withdrawn, .. } = self.effect()? else {
            return None;
        };
        withdrawn.as_ref()
    }

    /// What the `CANCEL '<id>'` or `ENFORCE '<id>'` this execution applies did, once decided.
    pub fn operation_resolution(&self) -> Option<&crate::OperationResolutionOutcome> {
        let CommandExecutionEffect::ResolveOperation { outcome, .. } = self.effect()? else {
            return None;
        };
        outcome.as_ref()
    }

    /// The continuation secret generation the `ROTATE CONTINUATION SECRET` this execution applies
    /// installed, once the rotation committed.
    pub fn continuation_secret_rotation(&self) -> Option<NonZeroU64> {
        let CommandExecutionEffect::RotateContinuationSecret { rotated } = self.effect()? else {
            return None;
        };
        *rotated
    }

    /// The revision at which the `START` this execution applies started its domain, once the
    /// start committed.
    pub fn domain_start_revision(&self) -> Option<u64> {
        match self.effect() {
            Some(CommandExecutionEffect::StartDomain { started_at, .. }) => *started_at,
            Some(
                CommandExecutionEffect::CreateDomain { .. }
                | CommandExecutionEffect::AlterCluster { .. }
                | CommandExecutionEffect::EditAdministrativeLabels { .. }
                | CommandExecutionEffect::Transaction { .. }
                | CommandExecutionEffect::TransactionRequest(_)
                | CommandExecutionEffect::Statement { .. }
                | CommandExecutionEffect::StopDomain { .. }
                | CommandExecutionEffect::ResolveOperation { .. }
                | CommandExecutionEffect::CreateUser { .. }
                | CommandExecutionEffect::SetUserPassword { .. }
                | CommandExecutionEffect::SetUserAccess { .. }
                | CommandExecutionEffect::DeleteUser { .. }
                | CommandExecutionEffect::RotateLicenseClusterKey { .. }
                | CommandExecutionEffect::ReleaseLicense { .. }
                | CommandExecutionEffect::ActivateLicense { .. }
                | CommandExecutionEffect::DropNode { .. }
                | CommandExecutionEffect::RotateContinuationSecret { .. }
                | CommandExecutionEffect::Restore(_),
            )
            | None => None,
        }
    }

    /// Records `revision` as the one at which the `START` this execution applies started its
    /// domain. An execution that applies no `START`, or that already recorded its start, is left
    /// as it is.
    pub(crate) fn record_domain_start(&mut self, revision: u64) {
        let CommandExecutionState::Applying { effect, .. } = &mut self.state else {
            return;
        };
        let CommandExecutionEffect::StartDomain { started_at, .. } = effect.as_mut() else {
            return;
        };
        if started_at.is_none() {
            *started_at = Some(revision);
        }
    }

    pub fn transaction_target(&self) -> Option<&CommandExecutionTransactionTarget> {
        match &self.state {
            CommandExecutionState::Applying { effect, .. } => match effect.as_ref() {
                CommandExecutionEffect::TransactionRequest(request) => Some(&request.target),
                CommandExecutionEffect::CreateDomain { .. }
                | CommandExecutionEffect::AlterCluster { .. }
                | CommandExecutionEffect::EditAdministrativeLabels { .. }
                | CommandExecutionEffect::Transaction { .. }
                | CommandExecutionEffect::Statement { .. }
                | CommandExecutionEffect::StopDomain { .. }
                | CommandExecutionEffect::ResolveOperation { .. }
                | CommandExecutionEffect::StartDomain { .. }
                | CommandExecutionEffect::CreateUser { .. }
                | CommandExecutionEffect::SetUserPassword { .. }
                | CommandExecutionEffect::SetUserAccess { .. }
                | CommandExecutionEffect::DeleteUser { .. }
                | CommandExecutionEffect::RotateLicenseClusterKey { .. }
                | CommandExecutionEffect::ReleaseLicense { .. }
                | CommandExecutionEffect::ActivateLicense { .. }
                | CommandExecutionEffect::DropNode { .. }
                | CommandExecutionEffect::RotateContinuationSecret { .. }
                | CommandExecutionEffect::Restore(_) => None,
            },
            CommandExecutionState::Finished { request, .. } => match &request.evidence {
                CommandExecutionRequestEvidence::Transaction { target } => Some(target),
                CommandExecutionRequestEvidence::Statement
                | CommandExecutionRequestEvidence::UserCredentials { .. } => None,
            },
            CommandExecutionState::Expired => None,
        }
    }

    pub fn password_credential(&self) -> Option<&nervix_models::PasswordCredential> {
        match &self.state {
            CommandExecutionState::Applying { effect, .. } => match effect.as_ref() {
                CommandExecutionEffect::CreateUser {
                    password_credential,
                    ..
                }
                | CommandExecutionEffect::SetUserPassword {
                    password_credential,
                    ..
                } => Some(password_credential),
                CommandExecutionEffect::CreateDomain { .. }
                | CommandExecutionEffect::AlterCluster { .. }
                | CommandExecutionEffect::EditAdministrativeLabels { .. }
                | CommandExecutionEffect::Transaction { .. }
                | CommandExecutionEffect::TransactionRequest(_)
                | CommandExecutionEffect::Statement { .. }
                | CommandExecutionEffect::StopDomain { .. }
                | CommandExecutionEffect::ResolveOperation { .. }
                | CommandExecutionEffect::StartDomain { .. }
                | CommandExecutionEffect::SetUserAccess { .. }
                | CommandExecutionEffect::DeleteUser { .. }
                | CommandExecutionEffect::DropNode { .. }
                | CommandExecutionEffect::RotateContinuationSecret { .. }
                | CommandExecutionEffect::RotateLicenseClusterKey { .. }
                | CommandExecutionEffect::ReleaseLicense { .. }
                | CommandExecutionEffect::ActivateLicense { .. }
                | CommandExecutionEffect::Restore(_) => None,
            },
            CommandExecutionState::Finished { request, .. } => match &request.evidence {
                CommandExecutionRequestEvidence::UserCredentials {
                    password_credential,
                } => Some(password_credential),
                CommandExecutionRequestEvidence::Statement
                | CommandExecutionRequestEvidence::Transaction { .. } => None,
            },
            CommandExecutionState::Expired => None,
        }
    }

    pub fn request_conflict(
        &self,
        owner: UserAccountId,
        domain: Option<&DomainName>,
        expected_transaction_position: Option<TransactionPosition>,
        request_digest: [u8; 32],
    ) -> Option<CommandExecutionRequestConflict> {
        let existing_owner = self.owner()?;
        if existing_owner != owner {
            return Some(CommandExecutionRequestConflict::Owner);
        }
        if self.domain() != domain {
            return Some(CommandExecutionRequestConflict::Domain);
        }
        if self.expected_transaction_position() != expected_transaction_position {
            return Some(CommandExecutionRequestConflict::Position);
        }
        if self.request_digest() != Some(request_digest) {
            return Some(CommandExecutionRequestConflict::Content);
        }
        None
    }

    pub(crate) fn same_request(&self, requested: &Self) -> bool {
        if self.is_expired()
            || requested.is_expired()
            || self.reference != requested.reference
            || self
                .request_conflict(
                    requested
                        .owner()
                        .verified("a requested command execution is applying"),
                    requested.domain(),
                    requested.expected_transaction_position(),
                    requested
                        .request_digest()
                        .verified("a requested command execution is applying"),
                )
                .is_some()
        {
            return false;
        }
        match (self.transaction_target(), requested.transaction_target()) {
            (Some(existing), Some(requested)) => existing.identifies_same_request(requested),
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        }
    }

    pub(crate) fn into_finished(
        self,
        outcome_revision: u64,
        finished_at: Timestamp,
        result: Box<CommandExecutionResult>,
    ) -> Option<Self> {
        let Self { reference, state } = self;
        let CommandExecutionState::Applying {
            owner,
            domain,
            expected_transaction_position,
            request_digest,
            effect,
            ..
        } = state
        else {
            return None;
        };
        let evidence = match effect.as_ref() {
            CommandExecutionEffect::CreateUser {
                password_credential,
                ..
            }
            | CommandExecutionEffect::SetUserPassword {
                password_credential,
                ..
            } => CommandExecutionRequestEvidence::UserCredentials {
                password_credential: password_credential.clone(),
            },
            CommandExecutionEffect::TransactionRequest(request) => {
                CommandExecutionRequestEvidence::Transaction {
                    target: request.target.clone(),
                }
            }
            CommandExecutionEffect::CreateDomain { .. }
            | CommandExecutionEffect::AlterCluster { .. }
            | CommandExecutionEffect::EditAdministrativeLabels { .. }
            | CommandExecutionEffect::Transaction { .. }
            | CommandExecutionEffect::Statement { .. }
            | CommandExecutionEffect::StopDomain { .. }
            | CommandExecutionEffect::ResolveOperation { .. }
            | CommandExecutionEffect::StartDomain { .. }
            | CommandExecutionEffect::SetUserAccess { .. }
            | CommandExecutionEffect::DeleteUser { .. }
            | CommandExecutionEffect::DropNode { .. }
            | CommandExecutionEffect::RotateContinuationSecret { .. }
            | CommandExecutionEffect::RotateLicenseClusterKey { .. }
            | CommandExecutionEffect::ReleaseLicense { .. }
            | CommandExecutionEffect::ActivateLicense { .. }
            | CommandExecutionEffect::Restore(_) => CommandExecutionRequestEvidence::Statement,
        };
        Some(Self {
            reference,
            state: CommandExecutionState::Finished {
                request: Box::new(CommandExecutionRequestIdentity {
                    owner,
                    domain,
                    expected_transaction_position,
                    request_digest,
                    evidence,
                }),
                outcome_revision,
                finished_at,
                result,
            },
        })
    }

    fn into_expired(self) -> Option<Self> {
        let Self { reference, state } = self;
        let CommandExecutionState::Finished { .. } = state else {
            return None;
        };
        Some(Self {
            reference,
            state: CommandExecutionState::Expired,
        })
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CommandExecutionAdmissionPolicy {
    retry_fence: Timestamp,
    latest_reference: Timestamp,
    capacity: u64,
}

impl CommandExecutionAdmissionPolicy {
    pub fn at(now: Timestamp, retry_validity: Duration, capacity: usize) -> Self {
        let retry_fence = match now.checked_sub(retry_validity) {
            Ok(retry_fence) => retry_fence,
            Err(_) => Timestamp::from_unix_nanos(i64::MIN),
        };
        let latest_reference = match now.checked_add(COMMAND_EXECUTION_REFERENCE_FUTURE_SKEW) {
            Ok(latest_reference) => latest_reference,
            Err(_) => Timestamp::from_unix_nanos(i64::MAX),
        };
        Self {
            retry_fence,
            latest_reference,
            capacity: u64::try_from(capacity)
                .assured("supported targets have a pointer width no larger than u64"),
        }
    }

    pub fn retry_fence(&self) -> Timestamp {
        self.retry_fence
    }

    /// Checks a new identity against the retry fence in force, which is the later of this
    /// policy's fence and the durable one.
    fn validate_reference(
        &self,
        reference: &CommandExecutionReference,
        fence: Timestamp,
    ) -> error_stack::Result<Timestamp, CommandExecutionAdmissionError> {
        let issued_at = match reference.retry_issued_at() {
            Ok(issued_at) => issued_at,
            Err(error) => {
                let refusal = match error.current_context() {
                    CommandExecutionReferenceTimestampError::NotUuidV7 => {
                        CommandExecutionAdmissionError::MissingTimestamp
                    }
                    // A UUIDv7 creation time counts milliseconds after the Unix epoch, so one
                    // beyond the representable range lies centuries ahead of any serving clock.
                    CommandExecutionReferenceTimestampError::OutsideTimestampRange => {
                        CommandExecutionAdmissionError::Future
                    }
                };
                return Err(error.change_context(refusal));
            }
        };
        if issued_at <= fence {
            return Err(Report::new(CommandExecutionAdmissionError::Expired));
        }
        if issued_at > self.latest_reference {
            return Err(Report::new(CommandExecutionAdmissionError::Future));
        }
        Ok(issued_at)
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    thiserror::Error,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum CommandExecutionAdmissionError {
    #[error("has expired")]
    Expired,
    #[error("does not carry a UUID version 7 creation timestamp")]
    MissingTimestamp,
    #[error("has a creation timestamp beyond the accepted client clock-skew boundary")]
    Future,
    #[error("cannot be admitted because the command execution capacity of {capacity} is full")]
    Capacity { capacity: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FinishedCommandExecutionKey {
    finished_at: Timestamp,
    reference: CommandExecutionReference,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ExpiredCommandExecutionKey {
    issued_at: Timestamp,
    reference: CommandExecutionReference,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CommandExecutionRecords {
    entries: Records<CommandExecutionReference, CommandExecution>,
    applying: OrdSet<CommandExecutionReference>,
    finished: OrdSet<FinishedCommandExecutionKey>,
    expired: OrdSet<ExpiredCommandExecutionKey>,
    retry_fence: Option<Timestamp>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandExecutionReconciliation {
    pub applying: Vec<CommandExecutionReference>,
    pub maintenance_due: bool,
    /// The instant the oldest retained history entry was recorded: a finished execution's
    /// `finished_at` or an expired one's `issued_at`. It ages out once the retry validity passed
    /// since then, so the caller wakes at that instant rather than looking again.
    pub oldest_history: Option<Timestamp>,
}

/// Retained history levels and the durable fence from one applied state revision.
/// Counts come from the existing indexes, without inspecting individual executions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommandExecutionHistory {
    pub applying: usize,
    pub finished: usize,
    pub expired: usize,
    pub retry_fence: Option<Timestamp>,
}

impl CommandExecutionRecords {
    pub(crate) fn load(
        keyspace: &fjall::Keyspace,
        failures: &nervix_models::LocalDatabaseFailures,
        retry_fence: Option<Timestamp>,
    ) -> io::Result<Self> {
        let entries: Records<CommandExecutionReference, CommandExecution> =
            Records::load(b'e', keyspace, failures)?;
        Self::from_entries(entries, retry_fence)
    }

    /// The executions `entries` holds under `retry_fence`, with the indexes derived from them.
    fn from_entries(
        entries: Records<CommandExecutionReference, CommandExecution>,
        retry_fence: Option<Timestamp>,
    ) -> io::Result<Self> {
        let mut applying = OrdSet::new();
        let mut finished = OrdSet::new();
        let mut expired = OrdSet::new();
        for execution in entries.values() {
            match &execution.state {
                CommandExecutionState::Applying { .. } => {
                    applying.insert(execution.reference.clone());
                }
                CommandExecutionState::Finished { finished_at, .. } => {
                    finished.insert(FinishedCommandExecutionKey {
                        finished_at: *finished_at,
                        reference: execution.reference.clone(),
                    });
                }
                CommandExecutionState::Expired => {
                    // Only a retry identity whose issue time reads back is ever expired.
                    let issued_at = execution
                        .reference
                        .retry_issued_at()
                        .change_context(crate::durable_batch::StorageFailure::InvalidState)
                        .map_err(crate::durable_batch::storage_report_io)?;
                    expired.insert(ExpiredCommandExecutionKey {
                        issued_at,
                        reference: execution.reference.clone(),
                    });
                }
            }
        }
        Ok(Self {
            entries,
            applying,
            finished,
            expired,
            retry_fence,
        })
    }

    /// `executions`, each keyed by its reference, under `retry_fence`, for generated storage
    /// states. It refuses what recovery refuses: an expired execution whose reference holds no
    /// issue time.
    #[cfg(test)]
    pub(crate) fn generated(
        executions: impl IntoIterator<Item = CommandExecution>,
        retry_fence: Option<Timestamp>,
    ) -> io::Result<Self> {
        let mut entries = Records::default();
        for execution in executions {
            entries.insert(execution.reference.clone(), execution);
        }
        Self::from_entries(entries, retry_fence)
    }

    /// Every retained execution, in reference order.
    #[cfg(test)]
    pub(crate) fn executions(&self) -> impl Iterator<Item = &CommandExecution> {
        self.entries.values()
    }

    pub(crate) fn write_changes(
        &self,
        preceding: &Self,
        batch: &mut DurableBatch<'_>,
        keyspace: &fjall::Keyspace,
    ) -> io::Result<()> {
        self.entries
            .write_changes(&preceding.entries, b'e', batch, keyspace)
    }

    pub(crate) fn retry_fence(&self) -> Option<Timestamp> {
        self.retry_fence
    }

    pub(crate) fn observation(&self) -> CommandExecutionHistory {
        CommandExecutionHistory {
            applying: self.applying.len(),
            finished: self.finished.len(),
            expired: self.expired.len(),
            retry_fence: self.retry_fence,
        }
    }

    /// How many keyed records the executions store.
    pub(crate) fn stored_records(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn get(&self, reference: &CommandExecutionReference) -> Option<&CommandExecution> {
        self.entries.get(reference)
    }

    /// What the recorded moves the command executing under `reference` asked for left it when they
    /// ended, while that command applies.
    pub(crate) fn ended_moves(
        &self,
        reference: &CommandExecutionReference,
    ) -> Vec<nervix_models::EndedMove> {
        match self.entries.get(reference) {
            Some(execution) => execution.ended_moves().to_vec(),
            None => Vec::new(),
        }
    }

    /// Records what move `ended` left the command executing under `reference`, while it applies.
    /// A command that finished or expired takes nothing more.
    pub(crate) fn record_ended_move(
        &mut self,
        reference: &CommandExecutionReference,
        ended: nervix_models::EndedMove,
    ) {
        let Some(execution) = self.entries.get(reference) else {
            return;
        };
        if !execution.is_applying() {
            return;
        }
        let mut execution = execution.clone();
        execution.record_ended_move(ended);
        self.replace(execution);
    }

    /// Transaction identities that applying transaction requests still need for exact recovery.
    /// Whether both revisions share the same persistent tree of executions; see
    /// [`Records::shares_entries`].
    pub(crate) fn shares_entries(&self, other: &Self) -> bool {
        self.entries.shares_entries(&other.entries)
    }

    /// Whether the execution `reference` names is a restore that still applies.
    pub(crate) fn applies_restore(&self, reference: &CommandExecutionReference) -> bool {
        self.get(reference).is_some_and(|execution| {
            execution.is_applying() && execution.restore_execution().is_some()
        })
    }

    pub(crate) fn applying_transaction_targets(&self) -> BTreeSet<&str> {
        let mut targets = BTreeSet::new();
        for reference in &self.applying {
            let execution = self
                .entries
                .get(reference)
                .verified("the applying index names a retained execution");
            if let Some(CommandExecutionEffect::TransactionRequest(request)) = execution.effect() {
                targets.insert(request.target.id());
            }
        }
        targets
    }

    #[cfg(test)]
    pub(crate) fn contains_key(&self, reference: &CommandExecutionReference) -> bool {
        self.entries.contains_key(reference)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn validate_admission(
        &self,
        reference: &CommandExecutionReference,
        policy: &CommandExecutionAdmissionPolicy,
    ) -> error_stack::Result<(), CommandExecutionAdmissionError> {
        let fence = self.effective_retry_fence(policy.retry_fence);
        policy.validate_reference(reference, fence)?;
        let retained = u64::try_from(self.entries.len())
            .assured("supported targets have a pointer width no larger than u64");
        if retained >= policy.capacity {
            return Err(Report::new(CommandExecutionAdmissionError::Capacity {
                capacity: policy.capacity,
            }));
        }
        Ok(())
    }

    pub(crate) fn insert_admitted(
        &mut self,
        execution: CommandExecution,
        policy: &CommandExecutionAdmissionPolicy,
    ) {
        self.retry_fence = Some(self.effective_retry_fence(policy.retry_fence));
        self.insert_index(&execution);
        self.entries.insert(execution.reference.clone(), execution);
    }

    pub(crate) fn replace(&mut self, execution: CommandExecution) {
        let reference = execution.reference.clone();
        let preceding = self
            .entries
            .get(&reference)
            .cloned()
            .verified("a command execution is replaced only after it was read from this set");
        self.remove_index(&preceding);
        self.insert_index(&execution);
        self.entries.insert(reference, execution);
    }

    /// The fence a reclamation applies: the durable fence never moves back, so a leader whose clock
    /// trails the one that advanced it still rejects every identity already reclaimed.
    fn effective_retry_fence(&self, retry_fence: Timestamp) -> Timestamp {
        match self.retry_fence {
            Some(current) => current.max(retry_fence),
            None => retry_fence,
        }
    }

    pub(crate) fn reconciliation(
        &self,
        finished_before: Timestamp,
        retry_fence: Timestamp,
    ) -> CommandExecutionReconciliation {
        let retry_fence = self.effective_retry_fence(retry_fence);
        let finished_due = self
            .finished
            .iter()
            .next()
            .is_some_and(|key| key.finished_at <= finished_before);
        let expired_due = self
            .expired
            .iter()
            .next()
            .is_some_and(|key| key.issued_at <= retry_fence);
        let oldest_finished = self.finished.iter().next().map(|key| key.finished_at);
        let oldest_expired = self.expired.iter().next().map(|key| key.issued_at);
        let oldest_history = match (oldest_finished, oldest_expired) {
            (Some(finished), Some(expired)) => Some(finished.min(expired)),
            (oldest, None) | (None, oldest) => oldest,
        };
        CommandExecutionReconciliation {
            applying: self.applying.iter().cloned().collect(),
            maintenance_due: finished_due || expired_due,
            oldest_history,
        }
    }

    pub(crate) fn reclaim(&mut self, finished_before: Timestamp, retry_fence: Timestamp) {
        let retry_fence = self.effective_retry_fence(retry_fence);
        self.retry_fence = Some(retry_fence);

        let expired = self
            .expired
            .iter()
            .take_while(|key| key.issued_at <= retry_fence)
            .cloned()
            .collect::<Vec<_>>();
        for key in expired {
            self.expired.remove(&key);
            self.entries.remove(&key.reference);
        }

        let finished = self
            .finished
            .iter()
            .take_while(|key| key.finished_at <= finished_before)
            .cloned()
            .collect::<Vec<_>>();
        for key in finished {
            self.finished.remove(&key);
            let execution = self
                .entries
                .get(&key.reference)
                .cloned()
                .verified("the due index names a retained command execution");
            let issued_at = execution
                .reference
                .retry_issued_at()
                .assured("admission accepted only UUIDv7 command retry identities");
            if issued_at <= retry_fence {
                self.entries.remove(&key.reference);
                continue;
            }
            let expired = execution
                .into_expired()
                .verified("the finished index contains only finished command executions");
            self.expired.insert(ExpiredCommandExecutionKey {
                issued_at,
                reference: key.reference.clone(),
            });
            self.entries.insert(key.reference, expired);
        }
    }

    fn remove_index(&mut self, execution: &CommandExecution) {
        match &execution.state {
            CommandExecutionState::Applying { .. } => {
                self.applying.remove(&execution.reference);
            }
            CommandExecutionState::Finished { finished_at, .. } => {
                self.finished.remove(&FinishedCommandExecutionKey {
                    finished_at: *finished_at,
                    reference: execution.reference.clone(),
                });
            }
            CommandExecutionState::Expired => {
                let issued_at = execution
                    .reference
                    .retry_issued_at()
                    .assured("admission accepted only UUIDv7 command retry identities");
                self.expired.remove(&ExpiredCommandExecutionKey {
                    issued_at,
                    reference: execution.reference.clone(),
                });
            }
        }
    }

    fn insert_index(&mut self, execution: &CommandExecution) {
        match &execution.state {
            CommandExecutionState::Applying { .. } => {
                self.applying.insert(execution.reference.clone());
            }
            CommandExecutionState::Finished { finished_at, .. } => {
                self.finished.insert(FinishedCommandExecutionKey {
                    finished_at: *finished_at,
                    reference: execution.reference.clone(),
                });
            }
            CommandExecutionState::Expired => {
                let issued_at = execution
                    .reference
                    .retry_issued_at()
                    .assured("admission accepted only UUIDv7 command retry identities");
                self.expired.insert(ExpiredCommandExecutionKey {
                    issued_at,
                    reference: execution.reference.clone(),
                });
            }
        }
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum CommandExecutionRequestConflict {
    Content,
    Domain,
    Owner,
    Position,
}

impl std::fmt::Display for CommandExecutionRequestConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Content => formatter.write_str("content"),
            Self::Domain => formatter.write_str("domain"),
            Self::Owner => formatter.write_str("owner"),
            Self::Position => formatter.write_str("position"),
        }
    }
}

#[cfg(test)]
pub(crate) fn assert_count_archives(count: usize) {
    use crate::archive_count_tests::assert_round_trip;

    let status = CommandExecutionTransactionStatus {
        transaction_id: "count-transaction".to_string(),
        domain: DomainName::parse("tenant").assured("the literal follows the name rule"),
        lifecycle: TransactionLifecycle::Open,
        accepted_operations: TransactionPosition::new(count),
        applied_operations: count,
    };
    assert_round_trip(&status);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(index: u64) -> CommandExecutionReference {
        CommandExecutionReference::parse(format!("018bcfe5-6800-7000-8000-{index:012x}"))
            .assured("the test command reference is a UUIDv7 value")
    }

    fn policy(capacity: usize) -> CommandExecutionAdmissionPolicy {
        CommandExecutionAdmissionPolicy::at(
            Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
            Duration::from_secs(60),
            capacity,
        )
    }

    fn execution(index: u64) -> CommandExecution {
        CommandExecution::applying(
            reference(index),
            UserAccountId::FIRST,
            None,
            [u8::try_from(index).assured("the test index fits in one byte"); 32],
            Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
            CommandExecutionEffect::CreateUser {
                labels: nervix_models::EntityLabels::default(),
                if_not_exists: false,
                name: UserName::parse("created_user")
                    .assured("the test target is a valid user name"),
                password_credential: nervix_models::PasswordCredential::from_parts(
                    210000, [51; 16], [51; 64],
                )
                .assured("the fixed credential has a bounded iteration count"),
                authenticated_at: nervix_models::CredentialRevision::at_revision(1),
            },
        )
    }

    fn result() -> Box<CommandExecutionResult> {
        Box::new(CommandExecutionResult {
            disposition: CommandExecutionDisposition::Completed {
                already_existed: false,
            },
            message: "created".to_string(),
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        })
    }

    #[test]
    fn reconciliation_indexes_only_applying_and_due_executions() {
        let policy = policy(10);
        let applying = execution(1);
        let finishing = execution(2);
        let applying_reference = applying.reference.clone();
        let finished_reference = finishing.reference.clone();
        let mut records = CommandExecutionRecords::default();
        records.insert_admitted(applying, &policy);
        records.insert_admitted(finishing.clone(), &policy);
        let finished = finishing
            .into_finished(
                7,
                Timestamp::from_unix_nanos(1_700_000_011_000_000_000),
                result(),
            )
            .verified("the fixture execution is applying");
        records.replace(finished);

        assert_eq!(
            records.observation(),
            CommandExecutionHistory {
                applying: 1,
                finished: 1,
                expired: 0,
                retry_fence: Some(policy.retry_fence()),
            }
        );

        let current = records.reconciliation(
            Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
            Timestamp::from_unix_nanos(1_699_999_999_000_000_000),
        );
        assert_eq!(current.applying, vec![applying_reference.clone()]);
        assert!(!current.maintenance_due);

        let finished_before = Timestamp::from_unix_nanos(1_700_000_011_000_000_000);
        let before_identity_fence = Timestamp::from_unix_nanos(1_699_999_999_000_000_000);
        assert!(
            records
                .reconciliation(finished_before, before_identity_fence)
                .maintenance_due
        );
        records.reclaim(finished_before, before_identity_fence);
        assert_eq!(
            records.observation(),
            CommandExecutionHistory {
                applying: 1,
                finished: 0,
                expired: 1,
                retry_fence: Some(before_identity_fence),
            }
        );
        let reloaded = CommandExecutionRecords::generated(
            records.executions().cloned(),
            records.retry_fence(),
        )
        .assured("the records hold admitted identities and a valid expiry index");
        assert_eq!(reloaded.observation(), records.observation());
        assert!(
            records
                .get(&finished_reference)
                .is_some_and(CommandExecution::is_expired)
        );
        assert!(
            !records
                .reconciliation(finished_before, before_identity_fence)
                .maintenance_due
        );

        let identity_fence = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        assert!(
            records
                .reconciliation(finished_before, identity_fence)
                .maintenance_due
        );
        records.reclaim(finished_before, identity_fence);
        assert_eq!(
            records.observation(),
            CommandExecutionHistory {
                applying: 1,
                finished: 0,
                expired: 0,
                retry_fence: Some(identity_fence),
            }
        );
        assert!(records.get(&finished_reference).is_none());
        assert!(records.get(&applying_reference).is_some());
    }

    /// A UUIDv7 retry identity whose embedded creation time is `unix_millis`.
    fn reference_issued_at(unix_millis: u64) -> CommandExecutionReference {
        let high = unix_millis >> 16;
        let low = unix_millis & 0xffff;
        CommandExecutionReference::parse(format!("{high:08x}-{low:04x}-7000-8000-000000000001"))
            .assured("the formatted identity uses only execution-reference characters")
    }

    fn admission_error(
        records: &CommandExecutionRecords,
        reference: &CommandExecutionReference,
        policy: &CommandExecutionAdmissionPolicy,
    ) -> CommandExecutionAdmissionError {
        let Err(error) = records.validate_admission(reference, policy) else {
            panic!("the identity '{reference}' must be refused");
        };
        *error.current_context()
    }

    #[test]
    fn admission_accepts_only_identities_created_inside_the_retry_window() {
        // The policy is taken at 1_700_000_010 s with a 60 s retry validity, so its fence sits at
        // 1_699_999_950 s and a creation time may lead it by at most five minutes.
        let policy = policy(10);
        let records = CommandExecutionRecords::default();

        let current = reference_issued_at(1_700_000_005_000);
        records
            .validate_admission(&current, &policy)
            .assured("an identity created five seconds ago is inside the retry window");
        let skewed = reference_issued_at(1_700_000_250_000);
        records
            .validate_admission(&skewed, &policy)
            .assured("a creation time four minutes ahead is inside the clock-skew allowance");

        let at_fence = reference_issued_at(1_699_999_950_000);
        assert_eq!(
            admission_error(&records, &at_fence, &policy),
            CommandExecutionAdmissionError::Expired
        );
        let stale = reference_issued_at(1_699_999_000_000);
        assert_eq!(
            admission_error(&records, &stale, &policy),
            CommandExecutionAdmissionError::Expired
        );
        let future = reference_issued_at(1_700_000_311_000);
        assert_eq!(
            admission_error(&records, &future, &policy),
            CommandExecutionAdmissionError::Future
        );
        let random = CommandExecutionReference::parse("0f0a4bd6-3f1e-4c8a-9d51-2f64a1b0c7de")
            .assured("a random UUID uses only execution-reference characters");
        assert_eq!(
            admission_error(&records, &random, &policy),
            CommandExecutionAdmissionError::MissingTimestamp
        );
    }

    #[test]
    fn a_trailing_leader_clock_cannot_readmit_a_reclaimed_identity() {
        let mut records = CommandExecutionRecords::default();
        let reclaimed = reference_issued_at(1_700_000_005_000);
        records.reclaim(
            Timestamp::from_unix_nanos(1_700_000_020_000_000_000),
            Timestamp::from_unix_nanos(1_700_000_020_000_000_000),
        );

        // This leader's own fence is 1_699_999_950 s, well before the identity was created, but
        // the durable fence already passed it.
        let trailing = policy(10);
        assert_eq!(
            admission_error(&records, &reclaimed, &trailing),
            CommandExecutionAdmissionError::Expired
        );

        records.reclaim(
            Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
            Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
        );
        assert_eq!(
            records.retry_fence(),
            Some(Timestamp::from_unix_nanos(1_700_000_020_000_000_000)),
            "a reclamation from a trailing clock must not move the durable fence back"
        );
    }

    #[test]
    fn admission_capacity_never_evicts_an_active_execution() {
        let policy = policy(1);
        let first = execution(1);
        let second = execution(2);
        let first_reference = first.reference.clone();
        let mut records = CommandExecutionRecords::default();
        records
            .validate_admission(&first.reference, &policy)
            .assured("the first execution fits the configured capacity");
        records.insert_admitted(first, &policy);

        let Err(error) = records.validate_admission(&second.reference, &policy) else {
            panic!("a second execution must exceed the configured capacity");
        };
        assert_eq!(
            error.current_context(),
            &CommandExecutionAdmissionError::Capacity { capacity: 1 }
        );
        assert_eq!(records.len(), 1);
        assert!(records.get(&first_reference).is_some());
    }
}
