//! A session's staged configuration, from the first queued statement to the replicated commit.
//!
//! Layer: edges.
//!
//! - **Owns.** The transaction lifecycle, the binding a session holds, statement preflight, the
//!   replicated commit and the quiescence it recovers from.
//! - **Depends on.** Consensus for the replicated transaction and the registry for mutation plans.
//! - **Must not know.** How the models a commit applies are executed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "session transaction adapter dispatches parsed statements to consensus"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::{Report, ResultExt};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{
    CommandExecutionTransactionOperation, ConsensusError, ConsensusTransactionError, DomainChange,
    DomainPlanningInputs, DomainReads, LeaderTenure, ReplicatedTransaction, TransactionActivity,
    TransactionCommandResult, TransactionCommitAdmissionFailure, TransactionCommitAdmissionPlan,
    TransactionCommitAdvance, TransactionDiagnostic, TransactionMutationError, TransactionOutcome,
    TransactionReportArchive, TransactionScheduleEligibility, TransactionState,
    TransactionStatementRequest, TransactionStepEffect, TransactionStepResult,
};
use nervix_models::{
    CommandExecutionReference, DomainLifecycleCommand, DomainName, DomainState, DomainStatus,
    ExecutionStepImpactReport, ImpactPlanningBasis, MemoryWarnings, Model, ModelIndex, ResourceId,
    ResourceName, ResourceUploads, ScheduledDomain, StateChangeOperation, Statement, Timestamp,
    TransactionOperationAdmission, TransactionOperationNumber, TransactionPosition,
    TransactionPreviewIdentity, TransactionStatus, UserAccountId,
};
use nervix_plexus::client_statement::ClientStatement;
use nervix_primitives::{
    sync::{
        OwnedMutexGuard, OwnedSemaphorePermit, Semaphore, StdArc, blocking::Mutex as ParkingMutex,
    },
    time::uuid_v7,
};
use serde::Serialize;
use thiserror::Error;
use tracing::{error, info, warn};

use super::{
    command_result::{CommandDiagnostic, CommandDisposition, CommandResult, OutcomeUnknownCause},
    domain_clock::{current_timestamp, subtract_timestamp_duration},
    entity_drop::dropped_entity_text,
    maintenance::{LeaderPass, LeaderWork, StepFailure},
    model_mutation::{
        LatestResolutionReport, append_command_output, command_error, command_ok,
        command_ok_already_existed, quiesce_level_message, rebind_resource_message,
    },
    schedule_planning::DomainSchedulePlanningSnapshot,
    session_service::SessionServiceImpl,
    subscription::{PendingSessionCommand, SessionBinding, SessionSubscriptions},
};
use crate::registry::{
    PlannedTransaction, PlannedTransactionStep, PlannedTransactionStepKind, Registry,
    RegistryError, TransactionPlanningError, TransactionPlanningSnapshot,
};

mod application;
mod describe;
mod impact;
mod inspection;
mod limits;
mod rendering;
mod request;
pub(in crate::application) mod restored;
mod standalone;
pub(in crate::application) use impact::{QuiescenceAttempt, TransactionStepImpactRecorder};
use inspection::transaction_inspection_status;
pub use inspection::{InspectedReportError, InspectingSession, TransactionInspectionOutcome};
pub use limits::{
    TransactionBounds, TransactionIdleTimeout, TransactionLimits, TransactionMaxOpen,
    TransactionMaxSourceBytes, TransactionMaxStatements, TransactionTombstoneRetention,
};

/// Bounded admission for the leader's recovery of durable COMMITTING work: a recovery waits for a
/// permit, in arrival order, and a released permit starts the next one.
pub(in crate::application) struct TransactionRecovery {
    permits: StdArc<Semaphore>,
}

impl Default for TransactionRecovery {
    fn default() -> Self {
        Self::new(
            nervix_models::ControlPlaneCapabilities::default().transaction_recovery_concurrency(),
        )
    }
}

impl TransactionRecovery {
    pub(in crate::application) fn new(concurrency: std::num::NonZeroU64) -> Self {
        Self {
            permits: StdArc::new(Semaphore::new(
                usize::try_from(concurrency.get())
                    .assured("the capability validates native semaphore capacity"),
            )),
        }
    }

    /// Waits for a recovery permit behind every recovery that asked earlier. A released permit
    /// starts the next waiting recovery, and dropping a wait gives its place to the one after it.
    pub(in crate::application) async fn admit(&self) -> OwnedSemaphorePermit {
        StdArc::clone(&self.permits)
            .acquire_owned()
            .await
            .assured("the recovery permits are never closed")
    }
}

pub(in crate::application) struct PreparedTransactionAdmission {
    pub(in crate::application) result: TransactionCommandResult,
    pub(in crate::application) report: TransactionReportArchive,
}

struct PreparedTransactionCommit {
    expected_preview: TransactionPreviewIdentity,
    report: TransactionReportArchive,
    plan: TransactionCommitAdmissionPlan,
}

#[derive(Serialize)]
struct TransactionPlanningBasisInput<'a> {
    records: &'a BTreeMap<nervix_models::ClusterNodeName, nervix_models::CommittedNodeRecord>,
    parameters: Option<&'a nervix_models::ClusterParameterRecord>,
    domain: &'a DomainState,
    models: Vec<&'a Model>,
    resources: &'a BTreeMap<ResourceName, nervix_models::EntityLabels>,
    completed_resource_versions: Vec<&'a ResourceId>,
    schedule: Option<&'a ScheduledDomain>,
    members: &'a [nervix_models::ClusterNodeName],
    voters: &'a [nervix_models::ClusterNodeName],
    cordoned: &'a [nervix_models::ClusterNodeName],
    live_identities: Vec<&'a nervix_models::ClusterNodeIdentity>,
    placement_candidate_identities: Vec<&'a nervix_models::ClusterNodeIdentity>,
    live_voters: &'a [nervix_models::ClusterNodeName],
    cluster_nodes: &'a [nervix_models::ClusterNodeName],
    replica_count: usize,
    scheduler_mode: &'a str,
}

/// The captured control-plane inputs one planning basis identifies.
struct TransactionPlanningBasisSource<'a> {
    domain: &'a DomainState,
    models: &'a ModelIndex,
    resources: &'a BTreeMap<ResourceName, nervix_models::EntityLabels>,
    resource_uploads: &'a ResourceUploads,
    schedule: Option<&'a ScheduledDomain>,
    authoritative_inputs: &'a DomainPlanningInputs,
    schedule_inputs: &'a DomainSchedulePlanningSnapshot,
}

/// Non-security BLAKE3: detects changed trusted planning inputs, not client authority.
fn transaction_planning_basis(
    source: TransactionPlanningBasisSource<'_>,
) -> Result<ImpactPlanningBasis, Report<TransactionPlanningError>> {
    let TransactionPlanningBasisSource {
        domain,
        models,
        resources,
        resource_uploads,
        schedule,
        authoritative_inputs,
        schedule_inputs,
    } = source;
    let mut ordered_models = models.models().collect::<Vec<_>>();
    ordered_models.sort_by_key(|model| model.node_ref());
    let input = TransactionPlanningBasisInput {
        records: authoritative_inputs.topology().records(),
        parameters: authoritative_inputs.parameters(),
        domain,
        models: ordered_models,
        resources,
        completed_resource_versions: resource_uploads.completed_versions().collect(),
        schedule,
        members: authoritative_inputs.topology().members(),
        voters: authoritative_inputs.topology().voters(),
        cordoned: authoritative_inputs.topology().cordoned(),
        live_identities: schedule_inputs.live_identities().iter().collect(),
        placement_candidate_identities: schedule_inputs
            .placement_candidate_identities()
            .iter()
            .collect(),
        live_voters: schedule_inputs.live_voters(),
        cluster_nodes: schedule_inputs.cluster_nodes(),
        replica_count: schedule_inputs.replica_count(),
        scheduler_mode: schedule_inputs.mode_name(),
    };
    let mut encoded = Vec::new();
    ciborium::into_writer(&input, &mut encoded).map_err(|error| {
        Report::new(TransactionPlanningError::PlanningBasisEncoding).attach(error)
    })?;
    Ok(ImpactPlanningBasis::new(*blake3::hash(&encoded).as_bytes()))
}

pub(in crate::application) fn transaction_planning_error_message(
    error: &Report<TransactionPlanningError>,
) -> String {
    if let Some(message) = super::model_validation::client_validation_message(error) {
        return message;
    }
    if error
        .downcast_ref::<super::model_validation::ModelBindingValidationError>()
        .is_some()
        || error.downcast_ref::<RegistryError>().is_some()
    {
        return format!("{error:#}");
    }
    let context = error.to_string();
    match error.downcast_ref::<String>() {
        Some(message) => format!("{context}: {message}"),
        None => context,
    }
}

fn transaction_commit_error_message(error: &Report<TransactionCommitError>) -> String {
    if let Some(message) = super::model_validation::client_validation_message(error) {
        return message;
    }
    if error.downcast_ref::<RegistryError>().is_some() {
        return format!("{error:#}");
    }
    let context = match error.downcast_ref::<TransactionPlanningError>() {
        Some(planning_error) => planning_error.to_string(),
        None => match error.downcast_ref::<ConsensusTransactionError>() {
            Some(ConsensusTransactionError::Consensus) => ConsensusError::report_message(error),
            Some(consensus_error) => consensus_error.to_string(),
            None => error.to_string(),
        },
    };
    match error.downcast_ref::<String>() {
        Some(message) => format!("{context}: {message}"),
        None => context,
    }
}

#[derive(Debug, Error)]
pub(in crate::application) enum TransactionCommitError {
    #[error("transaction consensus proposal failed")]
    Proposal,
    #[error("transaction '{id}' is unknown")]
    UnknownTransaction { id: String },
    #[error("transaction '{id}' is still open")]
    TransactionOpen { id: String },
    #[error("transaction '{id}' model step completed without recording progress")]
    MissingProgress { id: String },
    #[error("transaction '{id}' has invalid recorded commit progress")]
    InvalidProgress { id: String },
    #[error("failed to recover transaction '{id}' domain quiescence")]
    RecoverQuiescence { id: String },
    #[error("transaction '{id}' planning inputs changed: {reason}")]
    PlanningInputsChanged { id: String, reason: String },
    #[error("failed to prepare the complete commit plan for transaction '{id}'")]
    PreparePlan { id: String },
    #[error("failed to archive the complete commit report for transaction '{id}'")]
    ArchiveReport { id: String },
    #[error("transaction '{id}' commit was cancelled because the node's shutdown deadline passed")]
    ShutdownCancelled { id: String },
    /// The transaction finished, but the wait for its outcome on every live node failed in a way no
    /// further round waits out. The completion failure beneath says why.
    #[error("transaction '{id}' finished, but its outcome could not be awaited on every live node")]
    OutcomeVisibility { id: String },
}

impl TransactionCommitError {
    fn planning_input_conflict<'a>(&'a self, report: &'a Report<Self>) -> Option<&'a str> {
        if let Self::PlanningInputsChanged { reason, .. } = self {
            return Some(reason);
        }
        if let Some(ConsensusTransactionError::Mutation(TransactionMutationError::StepConflict {
            reason,
            ..
        })) = report.downcast_ref::<ConsensusTransactionError>()
        {
            return Some(reason);
        }
        None
    }
}

pub(in crate::application) struct TransactionModelStepContext<'a> {
    pub(in crate::application) transaction: &'a ReplicatedTransaction,
    pub(in crate::application) first_statement: usize,
    pub(in crate::application) planned_step: PlannedTransactionStep,
    pub(in crate::application) operations: Vec<nervix_models::OperationImpactReport>,
    /// The change the step's admitted plan froze.
    pub(in crate::application) change: DomainChange,
    pub(in crate::application) eligibility: TransactionScheduleEligibility,
    pub(in crate::application) actual: &'a TransactionStepImpactRecorder,
    pub(in crate::application) outcome:
        &'a ParkingMutex<Option<Result<ReplicatedTransaction, Report<TransactionCommitError>>>>,
}
impl TransactionModelStepContext<'_> {
    pub(in crate::application) fn retain_planning_input_conflict(&self, reason: String) {
        *self.outcome.lock() = Some(Err(Report::new(
            TransactionCommitError::PlanningInputsChanged {
                id: self.transaction.id.clone(),
                reason,
            },
        )));
    }
}

/// Whether a plan is checked against the memory of the servers, which asks each live one of them
/// for the room it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum MemoryCheck {
    /// The plan is shown or carried out, so it says what it adds to each server.
    Made,
    /// The plan only tells whether its statements can be accepted, or what they leave.
    Skipped,
}

pub(in crate::application) struct CapturedTransactionPlan {
    pub(in crate::application) plan: PlannedTransaction,
    pub(in crate::application) inputs: DomainPlanningInputs,
    pub(in crate::application) schedule_inputs: DomainSchedulePlanningSnapshot,
}

enum TransactionApplicationAttempt {
    Retry,
    Completed(Box<ReplicatedTransaction>),
}

#[derive(Clone, Copy)]
enum TransactionStepFailure {
    Operation,
    PlanningInputsChanged,
}
impl TransactionStepFailure {
    fn outcome(self, failing_step: usize, error: String) -> TransactionOutcome {
        match self {
            Self::Operation => TransactionOutcome::Failed {
                failing_step,
                error,
            },
            Self::PlanningInputsChanged => TransactionOutcome::PlanningInputsChanged {
                failing_step,
                error,
            },
        }
    }
}

/// Why a session may not act on the transaction it names. `Detached` is a recoverable routing
/// condition rather than a user error: the leader simply has no binding for this session, so the
/// client is told to attach the transaction again and retry.
#[derive(Debug, PartialEq, Eq, Error)]
pub(in crate::application) enum SessionTransactionBindingError {
    #[error("no transaction is attached to this session")]
    Unbound,
    #[error("transaction '{id}' was taken over by another session")]
    TakenOver { id: String },
    #[error("transaction '{id}' is not attached to this leader; attach it before continuing")]
    Detached { id: String },
    #[error("transaction '{id}' is attached but no domain is selected")]
    MissingSelectedDomain { id: String },
    #[error("transaction domain '{transaction}' differs from selected domain '{selected}'")]
    DomainMismatch {
        selected: DomainName,
        transaction: DomainName,
    },
}

#[derive(Debug, Error)]
pub(in crate::application) enum TransactionDomainError {
    #[error("no active domain selected")]
    NoActiveDomain,
    #[error("domain '{domain}' does not exist")]
    DomainNotFound { domain: DomainName },
}

#[derive(Debug, Error)]
pub(in crate::application) enum TransactionPreflightError {
    #[error("transaction statement failed preflight")]
    Plan,
    #[error("transaction statement failed preflight report creation")]
    Report,
    #[error("transaction statement failed report archival")]
    Archive,
}

impl TransactionPreflightError {
    pub(in crate::application) fn public_message(error: &Report<Self>) -> String {
        super::model_validation::client_validation_message(error)
            .unwrap_or_else(|| format!("{error:#}"))
    }
}

impl SessionTransactionBindingError {
    /// The failed command a refused binding answers with: its message, and the disposition that
    /// tells the client to attach the transaction again or that another session took it over.
    pub(in crate::application) fn command_result(report: &Report<Self>) -> CommandResult {
        let mut result = command_error(format!("{report:#}"));
        match report.current_context() {
            Self::Unbound | Self::DomainMismatch { .. } | Self::MissingSelectedDomain { .. } => {}
            Self::TakenOver { id } => {
                result.disposition = CommandDisposition::TransactionTakenOver {
                    transaction_id: id.clone(),
                };
            }
            Self::Detached { id } => {
                result.disposition = CommandDisposition::TransactionDetached {
                    transaction_id: id.clone(),
                };
            }
        }
        result
    }
}

/// What became of a request to bind an existing transaction to a session.
#[derive(Debug)]
pub(in crate::application) enum TransactionAttachment {
    /// The transaction is bound to the session now.
    Attached {
        transaction: TransactionStatus,
        message: String,
    },
    /// The transaction already finished. It stays unattached, and its final status is reported
    /// with the outcome its commit recorded.
    AlreadyFinished {
        transaction: TransactionStatus,
        message: String,
        diagnostics: Vec<CommandDiagnostic>,
    },
    /// Nothing was attached. The result says why: a definitive failure or a leader redirect.
    Refused(Box<CommandResult>),
}

/// Configuration a bound transaction has queued but not yet applied. Completion resolves
/// identifiers against it so a session sees the names its own queued statements define, and stops
/// seeing the names they drop, before the transaction commits.
#[derive(Debug, Default)]
pub(in crate::application) struct QueuedConfiguration {
    /// Queued model mutations as their statements wrote them. Completion only reads names and
    /// kinds, so the resource versions stay unresolved until `COMMIT` plans them.
    pub(in crate::application) models: Vec<Statement>,
    resources: BTreeSet<ResourceName>,
}

impl QueuedConfiguration {
    /// Queued resource names matching `prefix`. A queued resource has no versions to suggest,
    /// because uploading one is not transaction content.
    pub(in crate::application) fn resource_suggestions(&self, prefix: &str) -> Vec<String> {
        let prefix = prefix.to_ascii_lowercase();
        self.resources
            .iter()
            .filter(|identifier| identifier.as_str().starts_with(&prefix))
            .map(|name| name.to_string())
            .collect()
    }
}

/// The status of a replicated transaction as a session reports it, counting every operation the
/// transaction accepted.
pub(in crate::application) fn transaction_status(
    transaction: &ReplicatedTransaction,
) -> TransactionStatus {
    transaction_inspection_status(
        transaction,
        TransactionPosition::new(transaction.statement_count),
    )
}

fn replicated_command_result(result: &CommandResult) -> TransactionCommandResult {
    TransactionCommandResult {
        success: result.succeeded(),
        message: result.message.clone(),
        diagnostics: result
            .diagnostics
            .iter()
            .map(TransactionDiagnostic::from)
            .collect(),
        already_existed: result.found_existing(),
        admission: None,
    }
}

pub(in crate::application) fn admitted_command_result(
    admission: &TransactionCommandResult,
    transaction: &ReplicatedTransaction,
) -> CommandResult {
    let disposition = if admission.success {
        CommandDisposition::Completed {
            already_existed: admission.already_existed,
        }
    } else {
        CommandDisposition::Failed
    };
    CommandResult {
        diagnostics: admission
            .diagnostics
            .iter()
            .map(CommandDiagnostic::from)
            .collect(),
        transaction_admission: admission.admission.clone(),
        transaction: Some(transaction_status(transaction)),
        ..CommandResult::new(disposition, admission.message.clone())
    }
}

/// The typed refusal of a commit whose expected preview no longer describes its transaction.
///
/// Nothing was applied and the transaction stays open, so the result keeps the session binding it
/// already had and carries both previews for the caller to compare.
fn preview_stale_result(
    expected: &TransactionPreviewIdentity,
    current: &TransactionPreviewIdentity,
) -> CommandResult {
    let message = if expected.position == current.position {
        format!(
            "transaction '{}' was planned from different inputs before this commit; it still \
             holds {} accepted operation(s) and nothing was applied",
            current.transaction_id,
            current.position.accepted_operations()
        )
    } else {
        format!(
            "transaction '{}' moved from {} to {} accepted operation(s) before this commit; \
             nothing was applied",
            current.transaction_id,
            expected.position.accepted_operations(),
            current.position.accepted_operations()
        )
    };
    CommandResult::new(
        CommandDisposition::PreviewStale {
            expected: expected.clone(),
            current: current.clone(),
        },
        message,
    )
}

pub(in crate::application) fn transaction_commit_result(
    transaction: &ReplicatedTransaction,
) -> CommandResult {
    let success = matches!(
        transaction.finished_outcome(),
        Some(TransactionOutcome::Committed)
    );
    let quiesce_level = transaction
        .commit_results()
        .iter()
        .map(|step| step.impact.actual_quiesce_level())
        .max();
    let planned_relocations = transaction
        .commit_results()
        .iter()
        .map(|step| step.impact.planned().effects.ownership_moves.len())
        .sum::<usize>();
    let mut message = match transaction.finished_outcome() {
        Some(TransactionOutcome::Committed) => String::new(),
        Some(
            TransactionOutcome::Failed { error, .. }
            | TransactionOutcome::PlanningInputsChanged { error, .. },
        ) => error.clone(),
        Some(outcome) => format!("transaction finished with outcome {}", outcome.as_str()),
        None => "transaction commit is still in progress".to_string(),
    };
    if let Some(quiesce_level) = quiesce_level {
        append_command_output(&mut message, &quiesce_level_message(quiesce_level));
    }
    if planned_relocations > 0 {
        append_command_output(
            &mut message,
            &format!("planned relocations: {planned_relocations}"),
        );
    }
    for step in transaction.commit_results() {
        if !step.result.success {
            continue;
        }
        let bindings = step.impact.planned().effects.resource_bindings.as_slice();
        for resolution in LatestResolutionReport::Applied.messages(bindings) {
            append_command_output(&mut message, &resolution);
        }
    }
    let mut reported = transaction
        .commit_results()
        .iter()
        .rev()
        .find(|step| !step.result.success);
    if reported.is_none() {
        reported = transaction.commit_results().last();
    }
    let diagnostics = match reported {
        Some(step) => step
            .result
            .diagnostics
            .iter()
            .map(CommandDiagnostic::from)
            .collect(),
        None => Vec::new(),
    };
    let disposition = if success {
        CommandDisposition::Completed {
            already_existed: false,
        }
    } else {
        CommandDisposition::Failed
    };
    CommandResult {
        diagnostics,
        transaction: Some(transaction_status(transaction)),
        ..CommandResult::new(disposition, message)
    }
    .with_memory_warnings(applied_memory_warnings(transaction))
}

/// What the operator is warned about for the memory of what a commit applied. The check a step was
/// admitted with covers the change from its start up to that step, so the last applied one that
/// made it answers for all of them.
fn applied_memory_warnings(transaction: &ReplicatedTransaction) -> Option<MemoryWarnings> {
    for step in transaction.commit_results().iter().rev() {
        if !step.result.success {
            continue;
        }
        if let Some(assessment) = step.impact.memory() {
            let warnings = assessment.warnings();
            return (!warnings.is_empty()).then_some(warnings);
        }
    }
    None
}

/// The attachment a finished transaction answers with: it stays unattached, and its final status
/// and recorded outcome are reported.
fn finished_transaction_attachment(
    transaction: &ReplicatedTransaction,
) -> Option<TransactionAttachment> {
    let TransactionState::Finished(finished) = &transaction.state else {
        return None;
    };
    let recorded = transaction_commit_result(transaction);
    let mut diagnostics = Vec::new();
    if !recorded.message.is_empty() {
        diagnostics.push(CommandDiagnostic::unlocated(recorded.message));
    }
    Some(TransactionAttachment::AlreadyFinished {
        transaction: transaction_status(transaction),
        message: format!(
            "transaction '{}' finished with outcome {}",
            transaction.id,
            finished.outcome.as_str()
        ),
        diagnostics,
    })
}

pub(in crate::application) fn is_queueable_transaction_statement(statement: &Statement) -> bool {
    statement.is_model_mutation()
        || matches!(statement, Statement::MutateEntityLabels(edit)
            if matches!(edit.entity, nervix_models::EntityLabelTarget::Resource(_)))
        || matches!(
            statement,
            Statement::CreateResource(_) | Statement::ResetWasmState(_)
        )
}

/// Why a transaction does not queue a statement.
#[derive(Debug, Error)]
pub(in crate::application) enum TransactionQueueRefusal {
    /// `START` and `STOP` switch the domain's processing on or off and change no configuration.
    #[error(
        "{command} cannot be queued in a transaction; START and STOP run on their own, after \
         COMMIT"
    )]
    DomainLifecycle { command: DomainLifecycleCommand },
    /// A statement that is no configuration statement of the transaction's domain.
    #[error(
        "{statement} cannot be queued in a transaction; a transaction applies to one existing \
         domain and queues only that domain's configuration statements"
    )]
    Unqueueable { statement: String },
}

impl TransactionQueueRefusal {
    /// Why a transaction does not queue `statement`, absent when it queues it.
    pub(in crate::application) fn of(statement: &Statement) -> Option<Self> {
        if let Some(command) = statement.domain_lifecycle_command() {
            return Some(Self::DomainLifecycle { command });
        }
        if is_queueable_transaction_statement(statement) {
            return None;
        }
        Some(Self::Unqueueable {
            statement: transaction_statement_label(statement).to_owned(),
        })
    }

    /// The refusal as a durable request records it, so a replay refuses the statement again
    /// without retaining its source or Model.
    pub(in crate::application) fn durable_operation(self) -> CommandExecutionTransactionOperation {
        match self {
            Self::DomainLifecycle { command } => {
                CommandExecutionTransactionOperation::RefuseDomainLifecycle { command }
            }
            Self::Unqueueable { statement } => {
                CommandExecutionTransactionOperation::RefuseUnqueueable {
                    statement_label: statement,
                }
            }
        }
    }

    /// The definitive failure the refused statement answers with.
    pub(in crate::application) fn answer(self) -> CommandResult {
        command_error(format!("{:#}", Report::new(self)))
    }
}

fn user_access_statement_label(status: nervix_models::UserAccessStatus) -> &'static str {
    match status {
        nervix_models::UserAccessStatus::Disabled => "ALTER USER DISABLE",
        nervix_models::UserAccessStatus::Enabled => "ALTER USER ENABLE",
    }
}

fn state_change_statement_label(operation: StateChangeOperation) -> &'static str {
    match operation {
        StateChangeOperation::Delete => "DELETE STATE",
        StateChangeOperation::Update => "UPDATE STATE",
    }
}

pub(in crate::application) fn transaction_statement_label(statement: &Statement) -> &'static str {
    match statement {
        Statement::MutateEntityLabels(_) => "SET LABELS",
        Statement::CreateDomain(_) => "CREATE DOMAIN",
        Statement::ActivateLicense(_) => "ACTIVATE LICENSE",
        Statement::RefreshLicense(_) => "REFRESH LICENSE",
        Statement::ReleaseLicense(_) => "RELEASE LICENSE",
        Statement::RotateLicenseClusterKey(_) => "ROTATE LICENSE CLUSTER KEY",
        Statement::RotateContinuationSecret(_) => "ROTATE CONTINUATION SECRET",
        Statement::CreateUser(_) => "CREATE USER",
        Statement::SetUserPassword(_) => "ALTER USER SET PASSWORD",
        Statement::SetUserAccess(change) => user_access_statement_label(change.status),
        Statement::DeleteUser(_) => "DELETE USER",
        Statement::UploadResource(_) => "UPLOAD RESOURCE",
        Statement::Backup(_) => "BACKUP",
        Statement::Restore(_) => "RESTORE",
        Statement::ResetWasmState(_) => "RESET WASM PROCESSOR STATE",
        Statement::ChangeState(change) => state_change_statement_label(change.change.operation()),
        Statement::DropNode(_) => "DROP NODE",
        Statement::CordonNode(_) => "CORDON",
        Statement::UncordonNode(_) => "UNCORDON",
        Statement::DrainNode(_) => "DRAIN",
        Statement::Relocate(_) => "RELOCATE",
        Statement::ResolveOperation(resolve) => resolve.resolution.keyword(),
        Statement::SyncDomain(_) => "SYNC",
        Statement::LookupQuery(_) => "LOOKUP",
        Statement::ShowLabels(_)
        | Statement::ShowUsers(_)
        | Statement::ShowCurrentUser(_)
        | Statement::ShowCreateUser(_)
        | Statement::ShowCreate(_)
        | Statement::ShowUdfs(_)
        | Statement::ShowIngestors(_)
        | Statement::ShowEmitters(_)
        | Statement::ShowPlacements(_)
        | Statement::ShowRelayMaterializedState(_)
        | Statement::ShowProcessorState(_)
        | Statement::ShowClusterStatus(_)
        | Statement::ShowNodes(_)
        | Statement::ShowOperations(_)
        | Statement::ShowTransactions(_) => "SHOW",
        Statement::DescribeRelay(_)
        | Statement::DescribeDomain(_)
        | Statement::DescribeIngestor(_)
        | Statement::DescribeInferencer(_)
        | Statement::DescribeResource(_)
        | Statement::DescribeLookup(_)
        | Statement::DescribeEndpoint(_)
        | Statement::DescribeClient(_)
        | Statement::DescribeJunction(_)
        | Statement::DescribeDeduplicator(_)
        | Statement::DescribeParametrizer(_)
        | Statement::DescribeReingestor(_)
        | Statement::DescribeCorrelator(_)
        | Statement::DescribeReorderer(_)
        | Statement::DescribeEmitter(_)
        | Statement::DescribeWindowProcessor(_)
        | Statement::DescribeWasmProcessor(_)
        | Statement::DescribeUdf(_)
        | Statement::DescribePlacement(_)
        | Statement::DescribeRelocation(_)
        | Statement::DescribeTransaction(_)
        | Statement::DescribeCluster(_)
        | Statement::DescribeLicense(_)
        | Statement::DescribeUser(_) => "DESCRIBE",
        _ => "statement",
    }
}

impl SessionServiceImpl {
    pub(in crate::application) fn transaction_activity(&self) -> TransactionActivity {
        TransactionActivity::from_timeout(
            current_timestamp(),
            self.cluster_parameters().transaction_idle_timeout(),
        )
    }

    /// The configuration this session's bound transaction has queued for `domain`. Queued
    /// configuration follows the binding; a stale or mismatched binding is a reported failure.
    pub(in crate::application) async fn queued_configuration(
        &self,
        binding: SessionBinding<'_>,
        domain: Option<&DomainName>,
    ) -> error_stack::Result<QueuedConfiguration, SessionTransactionBindingError> {
        let Some(id) = binding.transaction_id else {
            return Ok(QueuedConfiguration::default());
        };
        self.validate_session_transaction_binding(binding)?;
        let Some(domain) = domain else {
            return Err(Report::new(
                SessionTransactionBindingError::MissingSelectedDomain { id: id.to_string() },
            ));
        };
        let Some(transaction) = self.inner.consensus.current_transaction(id).await else {
            return Err(Report::new(SessionTransactionBindingError::Detached {
                id: id.to_string(),
            }));
        };
        if &transaction.domain != domain {
            return Err(Report::new(
                SessionTransactionBindingError::DomainMismatch {
                    selected: domain.clone(),
                    transaction: transaction.domain.clone(),
                },
            ));
        }

        let mut queued = QueuedConfiguration::default();
        for statement in transaction
            .statements
            .iter()
            .map(|queued_statement| &queued_statement.statement)
        {
            if statement.is_model_mutation() {
                if !matches!(statement, Statement::RebindResource(_)) {
                    queued.models.push(statement.clone());
                }
            } else if let Statement::CreateResource(create) = statement {
                queued.resources.insert(create.identifier.clone());
            }
        }
        Ok(queued)
    }

    pub(in crate::application) async fn transaction_consensus_error_response(
        &self,
        error: Report<ConsensusTransactionError>,
    ) -> CommandResult {
        match error.current_context() {
            ConsensusTransactionError::Consensus => {
                let Some(cause) = error.downcast_ref::<ConsensusError>() else {
                    return command_error(error.to_string());
                };
                self.consensus_error_response(cause, ConsensusError::report_message(&error))
                    .await
            }
            ConsensusTransactionError::Mutation(_) | ConsensusTransactionError::InvalidResponse => {
                command_error(error.to_string())
            }
        }
    }

    /// Answers a commit admission failure, naming a stale preview as its own typed outcome.
    async fn transaction_commit_admission_response(
        &self,
        error: Report<ConsensusTransactionError>,
    ) -> CommandResult {
        if let ConsensusTransactionError::Mutation(TransactionMutationError::PreviewStale {
            expected,
            current,
        }) = error.current_context()
        {
            return preview_stale_result(expected, current);
        }
        self.transaction_consensus_error_response(error).await
    }

    pub(in crate::application) async fn command_with_transaction_status(
        &self,
        mut result: CommandResult,
        subscriptions: &SessionSubscriptions,
    ) -> CommandResult {
        if result.transaction.is_none()
            && let Some(id) = subscriptions.transaction_id()
            && let Some(transaction) = self.inner.consensus.current_transaction(id).await
        {
            result.transaction = Some(transaction_status(&transaction));
        }
        result
    }

    /// Drops this node's leader-local transaction bindings when a test arms it, reproducing the
    /// soft state a node does not carry across a leadership change.
    pub(in crate::application) fn drop_transaction_bindings_if_armed(&self) {
        #[cfg(feature = "testing")]
        if self
            .inner
            .runtime
            .take_armed_transaction_binding_drop(self.inner.consensus.local_node_id())
        {
            self.inner.transaction_bindings.clear();
        }
    }

    pub(in crate::application) fn validate_session_transaction_binding(
        &self,
        session: SessionBinding<'_>,
    ) -> error_stack::Result<(), SessionTransactionBindingError> {
        let Some(id) = session.transaction_id else {
            return Err(Report::new(SessionTransactionBindingError::Unbound));
        };
        match self.inner.transaction_bindings.get(id) {
            Some(binding) if binding.value() == session.session_id => Ok(()),
            Some(_) => Err(Report::new(SessionTransactionBindingError::TakenOver {
                id: id.to_string(),
            })),
            None => Err(Report::new(SessionTransactionBindingError::Detached {
                id: id.to_string(),
            })),
        }
    }

    pub(in crate::application) fn release_session_transaction_binding(
        &self,
        subscriptions: &mut SessionSubscriptions,
    ) {
        let Some(id) = subscriptions.detach_transaction() else {
            return;
        };
        self.inner
            .transaction_bindings
            .remove_if(&id, |_, binding| binding == &subscriptions.session_id);
    }

    /// A definitive failure without a transaction status may mean its finished record has already
    /// been reclaimed. A session that still names that transaction can then release its binding;
    /// uncertain outcomes and failures of transactions that still exist keep their binding.
    pub(in crate::application) async fn release_missing_transaction_binding_on_failure(
        &self,
        id: &str,
        result: &CommandResult,
        subscriptions: &mut SessionSubscriptions,
    ) {
        if subscriptions.transaction_id() == Some(id)
            && matches!(&result.disposition, CommandDisposition::Failed)
            && result.transaction.is_none()
            && self.inner.consensus.current_transaction(id).await.is_none()
        {
            self.release_session_transaction_binding(subscriptions);
        }
    }

    pub(in crate::application) async fn clean_close_transaction(
        &self,
        subscriptions: &mut SessionSubscriptions,
    ) {
        let Some(id) = subscriptions.transaction_id().map(ToOwned::to_owned) else {
            return;
        };
        if self.inner.consensus.current_leader().await.as_ref()
            != Some(self.inner.consensus.local_node_id())
            || self
                .inner
                .transaction_bindings
                .get(&id)
                .is_none_or(|binding| binding.value() != &subscriptions.session_id)
        {
            return;
        }
        if let Some(transaction) = self.inner.consensus.current_transaction(&id).await
            && matches!(transaction.state, TransactionState::Open(_))
            && let Err(error) = self
                .inner
                .consensus
                .revert_transaction(
                    id.clone(),
                    subscriptions.account_id,
                    self.transaction_activity(),
                )
                .await
        {
            warn!(
                transaction_id = id,
                error = %format_args!("{error:#}"),
                "failed to revert transaction during clean session close"
            );
        }
        self.release_session_transaction_binding(subscriptions);
    }

    pub(in crate::application) async fn attach_transaction(
        &self,
        transaction_id: String,
        subscriptions: &mut SessionSubscriptions,
    ) -> TransactionAttachment {
        let leader = self.inner.consensus.current_leader().await;
        if leader.as_ref() != Some(self.inner.consensus.local_node_id()) {
            let refusal = self.not_leader_response("", leader.into()).await;
            return TransactionAttachment::Refused(Box::new(refusal));
        }
        let Some(transaction) = self
            .inner
            .consensus
            .current_transaction(&transaction_id)
            .await
        else {
            if subscriptions.transaction_id() == Some(transaction_id.as_str()) {
                self.release_session_transaction_binding(subscriptions);
            }
            return TransactionAttachment::Refused(Box::new(command_error(format!(
                "transaction '{transaction_id}' is unknown"
            ))));
        };
        if transaction.owner != subscriptions.account_id {
            return TransactionAttachment::Refused(Box::new(command_error(format!(
                "transaction '{transaction_id}' belongs to another user"
            ))));
        }
        if let Some(attachment) = finished_transaction_attachment(&transaction) {
            // An attach that reports a finished transaction grants no binding. A session that
            // still named the transaction, as after its binding was lost, therefore no longer
            // holds it: the commands it repeats under their own references are planned without
            // it, and receive their recorded outcomes or a definitive failure instead of being
            // refused as detached again.
            if subscriptions.transaction_id() == Some(transaction_id.as_str()) {
                self.release_session_transaction_binding(subscriptions);
            }
            return attachment;
        }

        let transaction = match self
            .inner
            .consensus
            .touch_transaction(
                transaction_id.clone(),
                subscriptions.account_id,
                self.transaction_activity(),
            )
            .await
        {
            Ok(transaction) => transaction,
            Err(error) => {
                let refusal = self.transaction_consensus_error_response(error).await;
                return TransactionAttachment::Refused(Box::new(refusal));
            }
        };
        if let Some(attachment) = finished_transaction_attachment(&transaction) {
            self.inner.transaction_bindings.remove(&transaction_id);
            if subscriptions.transaction_id() == Some(transaction_id.as_str()) {
                drop(subscriptions.detach_transaction());
            }
            return attachment;
        }
        self.release_session_transaction_binding(subscriptions);
        self.inner
            .transaction_bindings
            .insert(transaction_id.clone(), subscriptions.session_id.clone());
        subscriptions.bind_transaction(transaction_id.clone());
        TransactionAttachment::Attached {
            transaction: transaction_status(&transaction),
            message: format!("attached transaction '{transaction_id}'"),
        }
    }

    /// Resolves the domain a `BEGIN` binds its transaction to. The domain must already exist,
    /// because a transaction can no longer create one and every statement it queues belongs to it.
    pub(in crate::application) async fn resolve_transaction_domain(
        &self,
        request_domain: Option<&DomainName>,
    ) -> error_stack::Result<DomainName, TransactionDomainError> {
        let Some(domain) = request_domain.cloned() else {
            return Err(Report::new(TransactionDomainError::NoActiveDomain));
        };
        if self.inner.consensus.current_domain(&domain).await.is_none() {
            return Err(Report::new(TransactionDomainError::DomainNotFound {
                domain,
            }));
        }
        Ok(domain)
    }

    pub(in crate::application) async fn queue_transaction_statement(
        &self,
        command: PendingSessionCommand,
        subscriptions: &mut SessionSubscriptions,
    ) -> CommandResult {
        if let Err(error) = self.validate_session_transaction_binding(subscriptions.binding()) {
            return SessionTransactionBindingError::command_result(&error);
        }
        let Some(id) = subscriptions.transaction_id() else {
            return command_error("no transaction is attached to this session".to_string());
        };
        let ClientStatement::Server(statement) = command.statement else {
            return command_error(
                "session-scoped and client-local statements cannot be queued in a transaction"
                    .to_string(),
            );
        };
        if !is_queueable_transaction_statement(&statement) {
            return command_error(format!(
                "{} cannot be queued in a transaction; a transaction applies to one existing \
                 domain and queues only that domain's configuration statements",
                transaction_statement_label(&statement)
            ));
        }
        let Some(domain) = command.domain else {
            return command_error("no active domain selected".to_string());
        };
        let queued = TransactionStatementRequest {
            request_reference: command.request_reference,
            expected_position: command
                .expected_transaction_position
                .verified("transaction planning requires a queue position for every append"),
            source: command.source,
            statement,
        };
        let result = self
            .queue_identified_transaction_statement(
                id.to_string(),
                subscriptions.account_id,
                domain,
                queued,
                self.transaction_activity(),
            )
            .await;
        let transaction_finished = result
            .transaction
            .as_ref()
            .is_some_and(|transaction| !transaction.lifecycle().is_active());
        if transaction_finished {
            self.release_session_transaction_binding(subscriptions);
        }
        result
    }

    pub(in crate::application) async fn plan_transaction_statements(
        &self,
        domain: &DomainName,
        statements: &[Statement],
        operation_references: &[CommandExecutionReference],
        allow_incomplete_final_model_run: bool,
        memory: MemoryCheck,
    ) -> Result<CapturedTransactionPlan, Report<TransactionPlanningError>> {
        let mutates_domain = statements
            .iter()
            .any(Statement::requires_domain_mutation_ownership);
        if mutates_domain && self.inner.runtime.domain_alter_is_active(domain) {
            return Err(Report::new(
                TransactionPlanningError::ConcurrentDomainAlter {
                    domain: domain.clone(),
                },
            ));
        }
        let control = self
            .inner
            .consensus
            .transaction_control_snapshot(domain)
            .await;
        let (mut captured, ()) = self
            .plan_transaction_statements_against(
                statements,
                operation_references,
                allow_incomplete_final_model_run,
                memory,
                control,
                |_, _| (),
            )
            .await?;
        let domain_state = captured
            .inputs
            .state()
            .assured("the planner verified that the captured domain exists")
            .clone();
        let parameters = captured
            .inputs
            .parameters()
            .verified("the planner refused a capture without a committed parameter record")
            .values;
        let mut accumulated_bindings = super::model_validation::ValidatedModelBindings::default();
        for step in captured.plan.steps_mut() {
            nervix_primitives::task::consume_budget().await;
            let PlannedTransactionStepKind::Models { plan: model_plan } = &mut step.kind else {
                continue;
            };
            accumulated_bindings.apply_to_schedule(&mut model_plan.expected_schedule);
            if let Some(planned) = &model_plan.planned {
                let validated = self
                    .validate_changed_model_bindings(domain, domain_state.config.pace, planned)
                    .await
                    .change_context(TransactionPlanningError::ExternalModelValidation {
                        operation: step.impact.operations().first(),
                    })?;
                accumulated_bindings.extend(validated);
                self.prepare_planned_domain_udfs(planned, &parameters)
                    .await
                    .change_context(TransactionPlanningError::UdfPreparation {
                        operation: step.impact.operations().first(),
                    })?;
            }
            accumulated_bindings.apply_to_schedule(&mut model_plan.schedule);
        }
        Ok(captured)
    }

    /// Inspect the same pure candidate and planning basis without preparing external bindings.
    pub(in crate::application) async fn plan_transaction_statements_against<T>(
        &self,
        statements: &[Statement],
        operation_references: &[CommandExecutionReference],
        allow_incomplete_final_model_run: bool,
        memory: MemoryCheck,
        control: nervix_consensus::TransactionControlSnapshot,
        inspect: impl FnOnce(&ModelIndex, &BTreeMap<ResourceName, nervix_models::EntityLabels>) -> T,
    ) -> Result<(CapturedTransactionPlan, T), Report<TransactionPlanningError>> {
        let domain = control.planning_inputs.domain();
        let models = match control.planning_inputs.schedule() {
            Some(schedule) => schedule
                .nodes
                .values()
                .map(|node| node.config.as_ref().clone())
                .collect(),
            None => Default::default(),
        };
        let mut schedule_inputs = self
            .capture_domain_schedule_planning_snapshot(&control.planning_inputs)
            .await;
        let domain_state = control.planning_inputs.state().cloned().ok_or_else(|| {
            Report::new(TransactionPlanningError::DomainNotFound {
                domain: domain.clone(),
            })
        })?;
        let resources = control.planning_inputs.resources().catalog();
        let resource_uploads = control.resources.uploads.in_domain(domain);
        let basis = transaction_planning_basis(TransactionPlanningBasisSource {
            domain: &domain_state,
            models: &models,
            resources,
            resource_uploads: &resource_uploads,
            schedule: control.planning_inputs.scheduled(),
            authoritative_inputs: &control.planning_inputs,
            schedule_inputs: &schedule_inputs,
        })?;
        let snapshot = TransactionPlanningSnapshot {
            parameters: control
                .planning_inputs
                .parameters()
                .ok_or_else(|| Report::new(TransactionPlanningError::ClusterParametersUnseeded))?
                .values,
            domain: domain_state.clone(),
            models,
            resources: resources.clone(),
            resource_uploads,
            schedule: control.planning_inputs.scheduled().cloned(),
            basis,
            operation_references: operation_references.to_vec(),
            hostname_owners: control.hostname_owners.clone(),
        };
        // A unit that waits for a server holds nothing yet, and any change of the graph can give it
        // one.
        let can_add_memory = match control.planning_inputs.scheduled() {
            Some(scheduled) if scheduled.placement.has_unassigned_unit() => {
                statements.iter().any(Statement::asks_placement)
            }
            Some(_) | None => statements.iter().any(Statement::can_add_memory),
        };
        // The room of the servers is no part of the basis above: it changes with every batch.
        let mut promised = None;
        if memory == MemoryCheck::Made && can_add_memory {
            // The plan of the last queued statement read nothing, and its report is retained. The
            // room decides nothing such a report names of one step, but a later step names, or
            // refuses, the servers an earlier one chose.
            if Registry::schedules_in_several_steps(statements) {
                promised = Some((schedule_inputs.clone(), snapshot.clone()));
            }
            self.read_server_rooms(&mut schedule_inputs).await;
        }
        let inputs = &control.planning_inputs;
        let (plan, inspected) = match promised {
            None => schedule_inputs.plan_transaction(
                inputs,
                snapshot,
                statements,
                allow_incomplete_final_model_run,
                inspect,
            )?,
            Some((unread, captured)) => {
                let (promised, inspected) = unread.plan_transaction(
                    inputs,
                    captured,
                    statements,
                    allow_incomplete_final_model_run,
                    inspect,
                )?;
                let by_room = schedule_inputs.plan_transaction(
                    inputs,
                    snapshot,
                    statements,
                    allow_incomplete_final_model_run,
                    |_, _| (),
                );
                let plan = match by_room {
                    Ok((by_room, ())) if by_room.reports_the_same_as(&promised) => by_room,
                    Ok(_) | Err(_) => promised,
                };
                (plan, inspected)
            }
        };
        let plan = plan.with_assessed_memory(|graph, schedule| {
            schedule_inputs.assess_memory(control.planning_inputs.scheduled(), graph, schedule)
        })?;
        Ok((
            CapturedTransactionPlan {
                plan,
                inputs: control.planning_inputs,
                schedule_inputs,
            },
            inspected,
        ))
    }

    fn transaction_admission_result(
        candidate: &Statement,
        plan: &PlannedTransaction,
        candidate_index: usize,
    ) -> CommandResult {
        let number = TransactionOperationNumber::from_index(candidate_index)
            .assured("a candidate index belongs to the transaction prefix just planned");
        // Planning emits at most one step per statement, and transaction admission bounds the
        // prefix by `transaction_max_statements`.
        let step = plan
            .steps()
            .iter()
            .find(|step| step.impact.operations().contains(number))
            .verified("the ordered plan assigns every accepted operation to one execution step");
        let already_existed = match &step.kind {
            PlannedTransactionStepKind::Models { plan } => plan.no_op_operations.contains(&number),
            PlannedTransactionStepKind::CreateResource {
                already_existed, ..
            } => *already_existed,
            PlannedTransactionStepKind::EditResourceLabels { .. }
            | PlannedTransactionStepKind::ResetWasmState { .. } => false,
        };
        let impact = plan
            .operations()
            .iter()
            .find(|impact| impact.number == number)
            .verified("the planned prefix includes its candidate operation");
        let is_rebind = matches!(candidate, Statement::RebindResource(_));
        let mut result = if is_rebind {
            command_ok(
                rebind_resource_message(impact)
                    .verified("a REBIND candidate's planned impact carries its rebind operation"),
            )
        } else if already_existed {
            let target = match candidate {
                Statement::Create(create) => format!("model '{}'", create.body.name().as_str()),
                Statement::CreateResource(create) => {
                    format!("resource '{}'", create.body.identifier.as_str())
                }
                _ => "configuration".to_string(),
            };
            command_ok_already_existed(format!("{target} already exists"))
        } else {
            command_ok(String::new())
        };
        let rebind_details = if is_rebind {
            result
                .message
                .find('\n')
                .map(|index| result.message.split_off(index))
        } else {
            None
        };
        if is_rebind {
            result.message.push('\n');
            result
                .message
                .push_str(&quiesce_level_message(step.impact.planned().pause.level()));
        } else {
            append_command_output(
                &mut result.message,
                &quiesce_level_message(step.impact.planned().pause.level()),
            );
        }
        let mut candidate_bindings = Vec::new();
        for binding in step.impact.planned().effects.resource_bindings.as_slice() {
            if binding
                .attribution
                .operations()
                .binary_search(&number)
                .is_ok()
            {
                candidate_bindings.push(binding);
            }
        }
        for message in LatestResolutionReport::Provisional.messages(candidate_bindings) {
            if is_rebind {
                result.message.push('\n');
                result.message.push_str(&message);
            } else {
                append_command_output(&mut result.message, &message);
            }
        }
        if let Some(details) = rebind_details {
            result.message.push_str(&details);
        }
        result
    }

    pub(in crate::application) async fn preflight_transaction_statement(
        &self,
        transaction: &ReplicatedTransaction,
        candidate: &TransactionStatementRequest,
    ) -> error_stack::Result<PreparedTransactionAdmission, TransactionPreflightError> {
        let mut statements = transaction
            .statements
            .iter()
            .map(|queued| queued.statement.clone())
            .collect::<Vec<_>>();
        statements.push(candidate.statement.clone());
        let mut operation_references = transaction
            .statements
            .iter()
            .map(|queued| queued.request_reference.clone())
            .collect::<Vec<_>>();
        operation_references.push(candidate.request_reference.clone());
        let captured = self
            .plan_transaction_statements(
                &transaction.domain,
                &statements,
                &operation_references,
                true,
                MemoryCheck::Skipped,
            )
            .await
            .change_context(TransactionPreflightError::Plan)?;
        let report = captured
            .plan
            .report()
            .change_context(TransactionPreflightError::Report)?;
        let report = TransactionReportArchive::new(transaction.id.clone(), report)
            .change_context(TransactionPreflightError::Archive)?;
        let result = Self::transaction_admission_result(
            &candidate.statement,
            &captured.plan,
            candidate.expected_position,
        );
        let mut result = replicated_command_result(&result);
        result.admission = Some(TransactionOperationAdmission {
            operation: TransactionOperationNumber::from_index(candidate.expected_position)
                .assured("an admitted candidate index is below the transaction queue limit"),
            preview: report.identity().clone(),
        });
        Ok(PreparedTransactionAdmission { result, report })
    }

    async fn prepare_transaction_commit(
        &self,
        transaction: &ReplicatedTransaction,
    ) -> Result<PreparedTransactionCommit, Report<TransactionCommitError>> {
        let statements = transaction
            .statements
            .iter()
            .map(|queued| queued.statement.clone())
            .collect::<Vec<_>>();
        let operation_references = transaction
            .statements
            .iter()
            .map(|queued| queued.request_reference.clone())
            .collect::<Vec<_>>();
        let captured = self
            .plan_transaction_statements(
                &transaction.domain,
                &statements,
                &operation_references,
                false,
                MemoryCheck::Made,
            )
            .await
            .change_context(TransactionCommitError::PreparePlan {
                id: transaction.id.clone(),
            })?;
        let report =
            captured
                .plan
                .report()
                .change_context(TransactionCommitError::PreparePlan {
                    id: transaction.id.clone(),
                })?;
        let ownership_transition_ids = captured
            .plan
            .steps()
            .iter()
            .filter(|step| !step.impact.planned().effects.ownership_moves.is_empty())
            .map(|step| (step.impact.operations().first(), uuid_v7().to_string()))
            .collect::<BTreeMap<_, _>>();
        let commit_plan = captured
            .plan
            .commit_plan(transaction.id.clone(), &ownership_transition_ids);
        let commit_plan = TransactionCommitAdmissionPlan::capture(
            commit_plan,
            captured.inputs,
            captured.schedule_inputs.live_identities(),
            captured.schedule_inputs.placement_candidate_identities(),
        );
        captured
            .schedule_inputs
            .validate_eligibility(self, commit_plan.eligibility().nodes().clone())
            .await
            .change_context(TransactionCommitError::PreparePlan {
                id: transaction.id.clone(),
            })?;
        let report =
            TransactionReportArchive::new(transaction.id.clone(), report).map_err(|error| {
                Report::new(TransactionCommitError::ArchiveReport {
                    id: transaction.id.clone(),
                })
                .attach(error)
            })?;
        let expected_preview = transaction
            .latest_preview()
            .cloned()
            .unwrap_or_else(|| report.identity().clone());
        Ok(PreparedTransactionCommit {
            expected_preview,
            report,
            plan: commit_plan,
        })
    }

    async fn fail_incomplete_transaction_commit(
        &self,
        transaction: &ReplicatedTransaction,
        owner: UserAccountId,
        activity: TransactionActivity,
        failure: &Report<TransactionCommitError>,
    ) -> Result<Option<ReplicatedTransaction>, Report<ConsensusTransactionError>> {
        let statements = transaction
            .statements
            .iter()
            .map(|queued| queued.statement.clone())
            .collect::<Vec<_>>();
        let operation_references = transaction
            .statements
            .iter()
            .map(|queued| queued.request_reference.clone())
            .collect::<Vec<_>>();
        let captured = match self
            .plan_transaction_statements(
                &transaction.domain,
                &statements,
                &operation_references,
                true,
                MemoryCheck::Skipped,
            )
            .await
        {
            Ok(captured) => captured,
            Err(_) => return Ok(None),
        };
        let report = match captured.plan.report() {
            Ok(report) => report,
            Err(_) => return Ok(None),
        };
        if report.completeness().is_complete() {
            return Ok(None);
        }
        let planned_operation = failure
            .downcast_ref::<TransactionPlanningError>()
            .and_then(TransactionPlanningError::operation);
        let diagnosed_operation = report
            .completeness()
            .diagnostics()
            .iter()
            .find_map(|diagnostic| diagnostic.operation);
        let first_operation = report
            .execution_steps()
            .first()
            .map(|step| step.operations().first());
        let Some(operation) = planned_operation
            .or(diagnosed_operation)
            .or(first_operation)
        else {
            return Ok(None);
        };
        let report = match TransactionReportArchive::new(transaction.id.clone(), report) {
            Ok(report) => report,
            Err(_) => return Ok(None),
        };
        let expected_preview = transaction
            .latest_preview()
            .cloned()
            .unwrap_or_else(|| report.identity().clone());
        let failed = self
            .inner
            .consensus
            .fail_transaction_commit_admission(TransactionCommitAdmissionFailure {
                id: transaction.id.clone(),
                owner,
                activity,
                expected_preview,
                report,
                reads: captured.inputs.planning_reads(),
                operation,
                error: transaction_commit_error_message(failure),
            })
            .await?;
        Ok(Some(failed))
    }

    pub(in crate::application) async fn revert_bound_transaction(
        &self,
        subscriptions: &mut SessionSubscriptions,
    ) -> CommandResult {
        if let Err(error) = self.validate_session_transaction_binding(subscriptions.binding()) {
            return SessionTransactionBindingError::command_result(&error);
        }
        let Some(id) = subscriptions.transaction_id().map(ToOwned::to_owned) else {
            return command_error("REVERT requires an active transaction".to_string());
        };
        let result = self
            .revert_identified_transaction(
                id.clone(),
                subscriptions.account_id,
                self.transaction_activity(),
            )
            .await;
        if result
            .transaction
            .as_ref()
            .is_some_and(|transaction| !transaction.lifecycle().is_active())
        {
            self.release_session_transaction_binding(subscriptions);
        }
        self.release_missing_transaction_binding_on_failure(&id, &result, subscriptions)
            .await;
        result
    }

    /// Commits the transaction bound to this session.
    ///
    /// `expected_preview` is the whole-transaction preview the caller expects this commit to
    /// apply. When it is present and no longer describes the transaction, the commit is refused
    /// before any effect applies and the transaction stays open, so the caller can read the
    /// current preview and decide again. When it is absent the commit applies whatever the
    /// transaction's own latest preview describes.
    pub(in crate::application) async fn commit_bound_transaction(
        &self,
        subscriptions: &mut SessionSubscriptions,
        expected_preview: Option<TransactionPreviewIdentity>,
    ) -> CommandResult {
        if let Err(error) = self.validate_session_transaction_binding(subscriptions.binding()) {
            return SessionTransactionBindingError::command_result(&error);
        }
        let Some(id) = subscriptions.transaction_id().map(ToOwned::to_owned) else {
            return command_error("COMMIT requires an active transaction".to_string());
        };
        let result = self
            .commit_identified_transaction(
                id.clone(),
                subscriptions.account_id,
                self.transaction_activity(),
                expected_preview,
            )
            .await;
        if result
            .transaction
            .as_ref()
            .is_some_and(|transaction| !transaction.lifecycle().is_active())
        {
            self.release_session_transaction_binding(subscriptions);
        }
        self.release_missing_transaction_binding_on_failure(&id, &result, subscriptions)
            .await;
        result
    }

    /// Commits the transaction named by `id` on behalf of `owner`.
    ///
    /// `expected_preview` is the whole-transaction preview the caller expects this commit to
    /// apply. When it is present and no longer describes the transaction, the commit is refused
    /// before any effect applies and the transaction stays open, so the caller can read the
    /// current preview and decide again. When it is absent the commit applies whatever the
    /// transaction's own latest preview describes.
    pub(in crate::application) async fn commit_identified_transaction(
        &self,
        id: String,
        owner: UserAccountId,
        activity: TransactionActivity,
        expected_preview: Option<TransactionPreviewIdentity>,
    ) -> CommandResult {
        let Some(current) = self.inner.consensus.current_transaction(&id).await else {
            return command_error(format!("transaction '{id}' is unknown"));
        };
        // The attempt that admits the commit holds the transaction's executor from before the
        // transaction is committing, so the leader's recovery of the committing transaction waits
        // for this attempt instead of executing the commit in its place.
        let mut execution = None;
        let started = match &current.state {
            TransactionState::Open(_) => match self.prepare_transaction_commit(&current).await {
                Ok(prepared) => {
                    let fenced_preview = expected_preview.unwrap_or(prepared.expected_preview);
                    let executor = self.transaction_executor(&id).lock_owned().await;
                    match self
                        .inner
                        .consensus
                        .start_transaction_commit(
                            id.clone(),
                            owner,
                            activity,
                            fenced_preview,
                            prepared.report,
                            prepared.plan,
                        )
                        .await
                    {
                        Ok(transaction) => {
                            execution = Some(executor);
                            transaction
                        }
                        Err(error) => {
                            self.release_unexecuted_commit(&id, executor);
                            return self.transaction_commit_admission_response(error).await;
                        }
                    }
                }
                Err(error) => {
                    let message = transaction_commit_error_message(&error);
                    match self
                        .fail_incomplete_transaction_commit(&current, owner, activity, &error)
                        .await
                    {
                        Ok(Some(transaction)) => transaction,
                        Ok(None) => return command_error(message),
                        Err(error) => {
                            return self.transaction_consensus_error_response(error).await;
                        }
                    }
                }
            },
            TransactionState::Committing(_) => current,
            TransactionState::Finished(_) => {
                let result = transaction_commit_result(&current);
                return Box::pin(self.with_published_drop_report(&current, result)).await;
            }
        };
        let finished = if matches!(started.state, TransactionState::Finished(_)) {
            if let Some(execution) = execution.take() {
                self.release_unexecuted_commit(&id, execution);
            }
            Ok(started)
        } else {
            if started.statements.is_empty() {
                self.pause_transaction_commit_if_armed(&started).await;
                let finished = self
                    .inner
                    .consensus
                    .finish_empty_transaction_commit(id.clone(), current_timestamp())
                    .await
                    .change_context(TransactionCommitError::Proposal);
                if let Some(execution) = execution.take() {
                    self.release_unexecuted_commit(&id, execution);
                }
                finished
            } else {
                // A replicated commit owns its execution independently of the session. Keep its
                // model-mutation future off the session's poll stack as well.
                let service = self.clone();
                let commit_id = id.clone();
                let commit = self
                    .inner
                    .service_tasks
                    .spawn(async move {
                        match execution {
                            Some(execution) => {
                                service
                                    .execute_replicated_commit_locked(&commit_id, execution)
                                    .await
                            }
                            None => service.execute_replicated_commit(&commit_id).await,
                        }
                    })
                    .await;
                // The node began turning off before the commit task finished, or its runtime
                // ended the task as it shut down. The task's panic ends the process.
                match commit {
                    Ok(Some(result)) => result,
                    Ok(None) | Err(nervix_primitives::task::Cancelled) => {
                        Err(Report::new(TransactionCommitError::ShutdownCancelled {
                            id: id.clone(),
                        }))
                    }
                }
            }
        };
        #[cfg(feature = "testing")]
        if finished.is_err() {
            self.inner
                .runtime
                .pause_explicit_commit_failure_if_armed(self.inner.consensus.local_node_id(), &id)
                .await;
        }
        match finished {
            Ok(transaction) => {
                let result = transaction_commit_result(&transaction);
                Box::pin(self.with_published_drop_report(&transaction, result)).await
            }
            Err(error) => {
                let proposal_error = error.downcast_ref::<ConsensusError>();
                let mut result =
                    if let Some(ConsensusError::LeadershipLost { observed }) = proposal_error {
                        self.not_leader_response("", observed.clone()).await
                    } else {
                        let message = transaction_commit_error_message(&error);
                        command_error(format!(
                            "transaction '{id}' commit remains in progress after an execution \
                             error: {message}"
                        ))
                    };
                if let Some(transaction) = self.inner.consensus.current_transaction(&id).await {
                    if matches!(transaction.state, TransactionState::Finished(_)) {
                        // Another coordinator's recorded outcome owns the reply after this
                        // attempt has released its execution lock, including a recorded failure.
                        drop(result);
                        let result = transaction_commit_result(&transaction);
                        return Box::pin(self.with_published_drop_report(&transaction, result))
                            .await;
                    }
                    if matches!(transaction.state, TransactionState::Committing(_))
                        && !matches!(proposal_error, Some(ConsensusError::LeadershipLost { .. }))
                    {
                        result.disposition =
                            CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::StillApplying);
                    }
                    result.transaction = Some(transaction_status(&transaction));
                }
                result
            }
        }
    }

    /// Collects and renders the drops published by this committed transaction. Each node may
    /// have applied a newer runtime revision containing the same changes, so the collection
    /// includes installations up to the transaction's terminal consensus revision.
    async fn with_published_drop_report(
        &self,
        transaction: &ReplicatedTransaction,
        mut result: CommandResult,
    ) -> CommandResult {
        let TransactionState::Finished(finished) = &transaction.state else {
            return result;
        };
        if !matches!(finished.outcome, TransactionOutcome::Committed) {
            return result;
        }
        let mut publications = finished
            .results
            .iter()
            .filter_map(TransactionStepResult::published_drop);
        let Some(first) = publications.next() else {
            return result;
        };
        let mut dropped = first.entities.clone();
        for publication in publications {
            dropped.extend(publication.entities.iter().cloned());
        }
        let report = Box::pin(self.collect_drop_report(
            &transaction.domain,
            first.revision,
            Some(finished.outcome_revision),
            &dropped,
        ))
        .await;
        for entity in &dropped {
            append_command_output(&mut result.message, &dropped_entity_text(&report, entity));
        }
        result.drop_report = Some(Box::new(report));
        result
    }

    pub(in crate::application) async fn execute_replicated_commit(
        &self,
        id: &str,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        let execution_guard = self.transaction_executor(id).lock_owned().await;
        self.execute_replicated_commit_locked(id, execution_guard)
            .await
    }

    /// The executor of transaction `id`'s commit: only the attempt that holds it runs the commit.
    fn transaction_executor(&self, id: &str) -> StdArc<nervix_primitives::sync::Mutex<()>> {
        self.inner
            .transaction_executions
            .entry(id.to_string())
            .or_insert_with(|| StdArc::new(nervix_primitives::sync::Mutex::new(())))
            .clone()
    }

    /// Ends an attempt that held transaction `id`'s executor without running its commit. The
    /// executor goes with it unless another attempt holds it or waits for it: the map's own
    /// reference is then its only one, and a new attempt takes a reference only under the same
    /// shard lock.
    fn release_unexecuted_commit(&self, id: &str, execution: OwnedMutexGuard<()>) {
        drop(execution);
        self.inner
            .transaction_executions
            .remove_if(id, |_, executor| StdArc::strong_count(executor) == 1);
    }

    async fn execute_replicated_commit_locked(
        &self,
        id: &str,
        _execution_guard: OwnedMutexGuard<()>,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        let transaction = self
            .inner
            .consensus
            .current_transaction(id)
            .await
            .ok_or_else(|| {
                Report::new(TransactionCommitError::UnknownTransaction { id: id.to_string() })
            })?;
        self.pause_transaction_commit_if_armed(&transaction).await;
        let result = if matches!(transaction.state, TransactionState::Finished(_)) {
            Ok(transaction)
        } else {
            Box::pin(self.run_replicated_commit(id)).await
        };
        if result
            .as_ref()
            .is_ok_and(|transaction| matches!(transaction.state, TransactionState::Finished(_)))
        {
            self.inner.transaction_executions.remove(id);
        }
        result
    }

    async fn run_replicated_commit(
        &self,
        id: &str,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        // Each commit phase has its own state machine. Poll them indirectly so this recovery loop
        // does not embed every phase's future state in its own debug poll frame.
        loop {
            nervix_primitives::task::consume_budget().await;
            let leader_id = Box::pin(self.inner.consensus.current_leader()).await;
            if leader_id.as_ref() != Some(self.inner.consensus.local_node_id()) {
                return Err(Report::new(ConsensusError::LeadershipLost {
                    observed: leader_id.into(),
                })
                .change_context(ConsensusTransactionError::Consensus)
                .change_context(TransactionCommitError::Proposal));
            }
            let transaction = Box::pin(self.inner.consensus.current_transaction(id))
                .await
                .ok_or_else(|| {
                    Report::new(TransactionCommitError::UnknownTransaction { id: id.to_string() })
                })?;
            let progress = match &transaction.state {
                TransactionState::Committing(progress) => progress,
                TransactionState::Finished(_) => return Ok(transaction),
                TransactionState::Open(_) => {
                    return Err(Report::new(TransactionCommitError::TransactionOpen {
                        id: id.to_string(),
                    }));
                }
            };
            if let Some(applying) = progress.applying.clone() {
                match Box::pin(self.complete_transaction_application(&transaction, &applying))
                    .await?
                {
                    TransactionApplicationAttempt::Retry => continue,
                    TransactionApplicationAttempt::Completed(completed) => {
                        if matches!(completed.state, TransactionState::Finished(_)) {
                            return Ok(*completed);
                        }
                        continue;
                    }
                }
            }
            let first_statement = progress.next_statement;
            let Some(_) = transaction.statements.get(first_statement) else {
                return Box::pin(
                    self.inner
                        .consensus
                        .finish_empty_transaction_commit(id.to_string(), current_timestamp()),
                )
                .await
                .change_context(TransactionCommitError::Proposal);
            };
            Box::pin(self.recover_transaction_quiescence(&transaction, first_statement)).await?;

            let plan_step_index = progress.results.len();
            let stored_step = Box::pin(
                self.inner
                    .consensus
                    .current_transaction_commit_step(id, plan_step_index),
            )
            .await
            .map_err(|cause| {
                cause.change_context(TransactionCommitError::InvalidProgress {
                    id: transaction.id.clone(),
                })
            })?;
            let stored_impact = stored_step.decision.impact.clone();
            let stored_change = stored_step.change();
            let current_inputs = Box::pin(
                self.inner
                    .consensus
                    .domain_planning_inputs(&transaction.domain),
            )
            .await;
            let expected_schedule = current_inputs.scheduled().cloned();
            // The step is restored against the Models the same committed inputs hold, which every
            // earlier step of this commit already changed.
            let current_models = current_inputs.committed_models();
            let planned_step = match Registry::restore_transaction_commit_step(
                &transaction.domain,
                current_models,
                expected_schedule,
                stored_step.decision,
            ) {
                Ok(planned_step) => planned_step,
                Err(error) => {
                    let message = format!(
                        "transaction step could not restore its admitted plan: {}",
                        transaction_planning_error_message(&error)
                    );
                    let advanced = Box::pin(self.record_transaction_step(
                        &transaction,
                        stored_impact,
                        command_error(message),
                        None,
                    ))
                    .await?;
                    return Box::pin(
                        self.record_transaction_application_completion(&advanced, None, None),
                    )
                    .await;
                }
            };
            let planned_range = planned_step.impact.operations();
            let Some(commit_plan) = transaction.commit_plan() else {
                return Err(Report::new(TransactionCommitError::InvalidProgress {
                    id: transaction.id.clone(),
                }));
            };
            let preview = &commit_plan.preview;
            let report = Box::pin(self.inner.consensus.current_transaction_report(preview))
                .await
                .map_err(|cause| {
                    cause.change_context(TransactionCommitError::InvalidProgress {
                        id: transaction.id.clone(),
                    })
                })?;
            let operation_impacts = report
                .operations()
                .iter()
                .filter(|operation| planned_range.contains(operation.number))
                .cloned()
                .collect::<Vec<_>>();
            if planned_range.first_index() != first_statement {
                return Err(Report::new(TransactionCommitError::InvalidProgress {
                    id: transaction.id.clone(),
                }));
            }

            if let Some(change) = stored_change {
                let domain = transaction.domain.clone();
                let statements = transaction
                    .statements
                    .get(planned_range.first_index()..planned_range.end_index())
                    .verified("the planned model run is a range of this transaction");
                let sources = statements
                    .iter()
                    .map(|queued| queued.source.as_str())
                    .collect::<Vec<_>>();
                let statements = statements
                    .iter()
                    .map(|queued| queued.statement.clone())
                    .collect::<Vec<_>>();
                let outcome = ParkingMutex::new(None);
                let planned_impact = planned_step.impact.clone();
                let actual = TransactionStepImpactRecorder::new(&planned_impact);
                let result = Box::pin(self.process_model_mutation_batch_with_transaction(
                    statements,
                    &sources.join("; "),
                    Some(&domain),
                    Some(TransactionModelStepContext {
                        transaction: &transaction,
                        first_statement,
                        planned_step,
                        operations: operation_impacts,
                        change,
                        eligibility: stored_step.eligibility,
                        actual: &actual,
                        outcome: &outcome,
                    }),
                    None,
                ))
                .await;
                let recorded = outcome.lock().take();
                let advanced = match recorded {
                    Some(Ok(transaction)) => transaction,
                    Some(Err(error)) => {
                        match error.current_context().planning_input_conflict(&error) {
                            Some(reason) => {
                                Box::pin(self.record_transaction_planning_conflict(
                                    &transaction,
                                    actual.apply_to(planned_impact),
                                    reason,
                                ))
                                .await?
                            }
                            None => return Err(error),
                        }
                    }
                    None if result.is_not_leader() => {
                        let leader = Box::pin(self.inner.consensus.current_leader()).await;
                        return Err(Report::new(ConsensusError::LeadershipLost {
                            observed: leader.into(),
                        })
                        .change_context(ConsensusTransactionError::Consensus)
                        .change_context(TransactionCommitError::Proposal));
                    }
                    None if !result.succeeded() => {
                        Box::pin(self.record_transaction_step(
                            &transaction,
                            actual.apply_to(planned_impact),
                            result,
                            None,
                        ))
                        .await?
                    }
                    None => {
                        return Err(Report::new(TransactionCommitError::MissingProgress {
                            id: id.to_string(),
                        }));
                    }
                };
                if matches!(advanced.state, TransactionState::Finished(_)) {
                    return Ok(advanced);
                }
                continue;
            }

            let advanced = Box::pin(self.execute_transaction_configuration_step(
                &transaction,
                first_statement,
                planned_step,
                stored_step.reads,
            ))
            .await?;
            if matches!(advanced.state, TransactionState::Finished(_)) {
                return Ok(advanced);
            }
        }
    }

    pub(in crate::application) async fn pause_transaction_commit_if_armed(
        &self,
        _transaction: &ReplicatedTransaction,
    ) {
        #[cfg(feature = "testing")]
        if let TransactionState::Committing(_) = _transaction.state {
            let completed_statements = match &_transaction.state {
                TransactionState::Committing(progress) => match &progress.applying {
                    Some(applying) => applying.next_statement,
                    None => progress.next_statement,
                },
                TransactionState::Open(_) | TransactionState::Finished(_) => 0,
            };
            self.inner
                .runtime
                .pause_transaction_commit_after_progress_if_armed(
                    self.inner.consensus.local_node_id(),
                    &_transaction.domain,
                    completed_statements,
                )
                .await;
        }
    }

    /// A model-mutation step pauses the transaction's domain and resumes it once the step
    /// finishes. When a new leader adopts a commit mid-flight, that pause may still be recorded in
    /// replicated state; resume it unless the step about to run needs it held.
    async fn recover_transaction_quiescence(
        &self,
        transaction: &ReplicatedTransaction,
        current_statement: usize,
    ) -> Result<(), Report<TransactionCommitError>> {
        if transaction
            .statements
            .get(current_statement)
            .is_some_and(|statement| statement.statement.is_model_mutation())
        {
            return Ok(());
        }
        let mut completed_model_mutation = false;
        for result in transaction.commit_results() {
            nervix_primitives::task::consume_budget().await;
            let Some(statements) = result
                .first_statement()
                .checked_add(result.statement_count())
                .and_then(|end| transaction.statements.get(result.first_statement()..end))
            else {
                return Err(Report::new(TransactionCommitError::InvalidProgress {
                    id: transaction.id.clone(),
                }));
            };
            if !statements.is_empty()
                && statements
                    .iter()
                    .all(|statement| statement.statement.is_model_mutation())
            {
                completed_model_mutation = true;
                break;
            }
        }
        if !completed_model_mutation {
            return Ok(());
        }
        let domain = &transaction.domain;
        let Some(state) = self.inner.consensus.current_domain(domain).await else {
            return Ok(());
        };
        if let DomainStatus::Paused = state.status {
            self.apply_current_cluster_state().await.change_context(
                TransactionCommitError::RecoverQuiescence {
                    id: transaction.id.clone(),
                },
            )?;
            self.wait_for_paused_domain_drain(domain)
                .await
                .change_context(TransactionCommitError::RecoverQuiescence {
                    id: transaction.id.clone(),
                })?;
            self.resume_domain_after_alter(domain, transaction.domain_mutation())
                .await
                .change_context(TransactionCommitError::RecoverQuiescence {
                    id: transaction.id.clone(),
                })?;
        }
        Ok(())
    }

    pub(in crate::application) async fn record_transaction_step(
        &self,
        transaction: &ReplicatedTransaction,
        impact: ExecutionStepImpactReport,
        result: CommandResult,
        effect: Option<TransactionStepEffect>,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        self.record_transaction_step_with_failure(
            transaction,
            impact,
            result,
            effect,
            TransactionStepFailure::Operation,
            None,
        )
        .await
    }

    /// Records a step that publishes `effect`. A step that commits a planned move is recorded only
    /// under `tenure`, the leadership that holds the move.
    pub(in crate::application) async fn record_published_transaction_step(
        &self,
        transaction: &ReplicatedTransaction,
        impact: ExecutionStepImpactReport,
        result: CommandResult,
        effect: TransactionStepEffect,
        tenure: Option<LeaderTenure>,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        self.record_transaction_step_with_failure(
            transaction,
            impact,
            result,
            Some(effect),
            TransactionStepFailure::Operation,
            tenure,
        )
        .await
    }

    async fn record_transaction_step_with_failure(
        &self,
        transaction: &ReplicatedTransaction,
        mut impact: ExecutionStepImpactReport,
        result: CommandResult,
        effect: Option<TransactionStepEffect>,
        failure: TransactionStepFailure,
        tenure: Option<LeaderTenure>,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        let operations = impact.operations();
        let first_statement = operations.first_index();
        let statement_count = operations.operation_count().get();
        let next_statement = first_statement
            .checked_add(statement_count)
            .assured("a recorded commit step counts statements of the transaction it belongs to");
        let completion = if result.succeeded() {
            (next_statement == transaction.statements.len())
                .then_some(TransactionOutcome::Committed)
        } else {
            Some(failure.outcome(first_statement, result.message.clone()))
        };
        let effect = if result.succeeded() { effect } else { None };
        if result.succeeded() {
            impact.actual_mut().effects = impact.planned().effects.clone();
        }
        impact.actual_mut().outcome = nervix_models::ExecutionStepOutcome::Applying;
        let mut replicated_result = replicated_command_result(&result);
        if statement_count == 1 {
            replicated_result.admission = transaction
                .statements
                .get(first_statement)
                .and_then(|statement| statement.admission.admission.clone());
        }
        self.inner
            .consensus
            .advance_transaction_commit(TransactionCommitAdvance {
                id: transaction.id.clone(),
                expected_next_statement: first_statement,
                next_statement,
                at: current_timestamp(),
                result: TransactionStepResult::new(impact, replicated_result),
                effect,
                completion,
                tenure,
            })
            .await
            .change_context(TransactionCommitError::Proposal)
    }

    async fn record_transaction_planning_conflict(
        &self,
        transaction: &ReplicatedTransaction,
        impact: ExecutionStepImpactReport,
        reason: impl std::fmt::Display,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        let result = command_error(format!("transaction planning inputs changed: {reason}"));
        let applying = self
            .record_transaction_step_with_failure(
                transaction,
                impact,
                result,
                None,
                TransactionStepFailure::PlanningInputsChanged,
                None,
            )
            .await?;
        self.record_transaction_application_completion(&applying, None, None)
            .await
    }

    async fn execute_transaction_configuration_step(
        &self,
        transaction: &ReplicatedTransaction,
        statement_index: usize,
        planned_step: PlannedTransactionStep,
        reads: DomainReads,
    ) -> Result<ReplicatedTransaction, Report<TransactionCommitError>> {
        transaction.statements.get(statement_index).verified(
            "the caller checked this index against the same statement list before dispatching the \
             step",
        );
        let impact = planned_step.impact;
        let actual = TransactionStepImpactRecorder::new(&impact);
        let planned_kind = planned_step.kind;
        let domain_id = &transaction.domain;
        let (result, effect) = match planned_kind {
            PlannedTransactionStepKind::CreateResource {
                resource,
                labels,
                already_existed,
            } => {
                if already_existed {
                    (
                        command_ok_already_existed(format!(
                            "resource '{}' already exists",
                            resource.as_str()
                        )),
                        None,
                    )
                } else {
                    (
                        command_ok(format!("created resource '{}'", resource.as_str())),
                        Some(TransactionStepEffect::CreateResourceCatalog {
                            reads: Box::new(reads),
                            identifier: resource,
                            labels,
                        }),
                    )
                }
            }
            PlannedTransactionStepKind::EditResourceLabels { resource, labels } => (
                command_ok(format!(
                    "updated labels on RESOURCE {resource} in domain {domain_id}"
                )),
                Some(TransactionStepEffect::EditResourceLabels {
                    reads: Box::new(reads),
                    identifier: resource,
                    labels,
                }),
            ),
            PlannedTransactionStepKind::ResetWasmState { reset, request, .. } => (
                command_ok(format!(
                    "resetting WASM processor '{}' state in domain '{}'",
                    reset.processor.as_str(),
                    domain_id.as_str()
                )),
                Some(TransactionStepEffect::ResetWasmState {
                    reads: Box::new(reads),
                    reset,
                    request,
                }),
            ),
            PlannedTransactionStepKind::Models { .. } => {
                return Err(Report::new(TransactionCommitError::InvalidProgress {
                    id: transaction.id.clone(),
                }));
            }
        };

        let succeeded = result.succeeded();
        let planned_impact = impact.clone();
        if succeeded {
            actual.begin_application(impact.planned().effects.clone());
        }
        let advanced = match self
            .record_transaction_step(transaction, actual.apply_to(impact), result, effect)
            .await
        {
            Ok(advanced) => advanced,
            Err(error) => {
                let Some(reason) = error.current_context().planning_input_conflict(&error) else {
                    return Err(error);
                };
                return self
                    .record_transaction_planning_conflict(
                        transaction,
                        actual.apply_to(planned_impact),
                        reason,
                    )
                    .await;
            }
        };
        self.pause_transaction_commit_if_armed(&advanced).await;
        let mut application_failure = None;
        if succeeded {
            let reset_effect = match &advanced.state {
                TransactionState::Committing(progress) => match progress.applying.as_ref() {
                    Some(applying) => match applying.effect.as_ref() {
                        Some(TransactionStepEffect::ResetWasmState { reset, request, .. }) => {
                            Some((reset.as_ref(), request))
                        }
                        _ => None,
                    },
                    None => None,
                },
                TransactionState::Open(_) | TransactionState::Finished(_) => None,
            };
            if let Some((reset, request)) = reset_effect
                && let Err(error) = self
                    .apply_transaction_wasm_state_reset(&advanced, reset, request)
                    .await
            {
                if matches!(
                    error.downcast_ref::<ConsensusError>(),
                    Some(ConsensusError::LeadershipLost { .. })
                ) {
                    // The reset step is durable. Its next attempt rechecks leadership and uses
                    // the same request to resume the committed generation, if any.
                    return Ok(advanced);
                }
                application_failure = Some(format!(
                    "transaction '{}' committed the WASM state reset, but it did not become \
                     usable: {error:#}",
                    transaction.id
                ));
            }
            let activation_error = if reset_effect.is_some() {
                None
            } else {
                Box::pin(self.apply_current_cluster_state()).await.err()
            };
            if let Some(error) = &activation_error {
                self.broadcast_error(format!(
                    "failed to reconcile runtime after transaction '{}' step {}: {error:#}",
                    transaction.id,
                    statement_index
                        .checked_add(1)
                        .assured("the index names a statement of a transaction held in memory")
                ));
            }
            if let Some(error) = activation_error
                && !error.current_context().waits_for_readiness()
            {
                application_failure = Some(format!(
                    "transaction '{}' committed step {}, but runtime activation did not complete: \
                     {error:#}",
                    transaction.id,
                    statement_index
                        .checked_add(1)
                        .assured("the index names a statement of a transaction held in memory")
                ));
            }
        }
        let runtime_revision = match &advanced.state {
            TransactionState::Committing(progress) => match &progress.applying {
                Some(applying)
                    if matches!(
                        applying.effect,
                        Some(
                            TransactionStepEffect::CreateResourceCatalog { .. }
                                | TransactionStepEffect::EditResourceLabels { .. }
                        ) | None
                    ) =>
                {
                    None
                }
                Some(applying) => Some(applying.effect_revision),
                None => None,
            },
            TransactionState::Open(_) | TransactionState::Finished(_) => None,
        };
        if succeeded
            && application_failure.is_none()
            && let Some(runtime_revision) = runtime_revision
            && self
                .wait_for_runtime_revision(runtime_revision)
                .await
                .inspect_err(|error| {
                    nervix_recovery::Reported::reported(
                        Err::<(), _>(error),
                        "wait for committed transaction runtime revision",
                    )
                })
                .is_err()
        {
            return Ok(advanced);
        }
        self.record_transaction_application_completion(
            &advanced,
            application_failure,
            Some(actual.snapshot()),
        )
        .await
    }

    /// Expires the open transactions whose inactivity deadline passed, removes the tombstones that
    /// aged out and recovers every transaction whose commit is in progress, on the leader. It reads
    /// only the work that is due, and wakes the pass again when the next of it becomes due.
    pub(in crate::application) async fn maintain_transactions(
        &self,
        pass: &mut LeaderPass<'_>,
        now: Timestamp,
    ) {
        let retention = self.cluster_parameters().transaction_tombstone_retention();
        let finished_before = subtract_timestamp_duration(now, retention);
        let maintenance = self
            .inner
            .consensus
            .transaction_maintenance(now, finished_before)
            .await;
        for id in maintenance.inactive {
            nervix_primitives::task::consume_budget().await;
            let work = LeaderWork::Expiry(id.clone());
            if !pass.may_start(&work) {
                continue;
            }
            // A leader-local binding only routes commands. Keeping a socket open and reading
            // transaction state do not renew this durable administrative deadline.
            match self
                .inner
                .consensus
                .expire_transaction(id.clone(), now)
                .await
            {
                Ok(expired)
                    if matches!(
                        expired.finished_outcome(),
                        Some(TransactionOutcome::Expired)
                    ) =>
                {
                    self.inner.transaction_bindings.remove(&id);
                    info!(
                        transaction_id = id,
                        owner = %expired.owner,
                        "expired inactive Plexus transaction"
                    );
                }
                Ok(_) => {}
                Err(error) => {
                    let failure = StepFailure::of_report(&error);
                    if failure.is_fatal() {
                        error!(
                            transaction_id = id,
                            error = %format_args!("{error:#}"),
                            "failed to expire inactive Plexus transaction"
                        );
                    } else {
                        warn!(
                            transaction_id = id,
                            error = %format_args!("{error:#}"),
                            "failed to expire inactive Plexus transaction"
                        );
                    }
                    if pass.failed(work, failure) {
                        return;
                    }
                }
            }
        }
        if let Some(next) = maintenance.next_inactivity {
            pass.due_at(next);
        }
        // A finished transaction keeps the binding of the session that holds it. That session's
        // next transaction request is answered from the recorded outcome and releases the binding,
        // as a commit another reference finished is reported to a session that attached before it
        // finished.
        if !maintenance.removable.is_empty() && pass.may_start(&LeaderWork::Tombstones) {
            #[cfg(feature = "testing")]
            self.pause_tombstone_cleanup_if_armed(&maintenance.removable)
                .await;
            if let Err(error) = self
                .inner
                .consensus
                .remove_finished_transactions(finished_before)
                .await
            {
                let failure = StepFailure::of_report(&error);
                if failure.is_fatal() {
                    error!(
                        error = %format_args!("{error:#}"),
                        "failed to remove expired transaction tombstones"
                    );
                } else {
                    warn!(error = %format_args!("{error:#}"), "failed to remove expired transaction tombstones");
                }
                if pass.failed(LeaderWork::Tombstones, failure) {
                    return;
                }
            }
        }
        if let Some(finished) = maintenance.next_finished
            && let Ok(ages_out) = finished.checked_add(retention)
        {
            pass.due_at(ages_out);
        }
        for id in maintenance.committing {
            nervix_primitives::task::consume_budget().await;
            let work = LeaderWork::Recovery(id.clone());
            if !pass.may_start(&work) {
                continue;
            }
            let service = self.clone();
            pass.spawn(self, work, async move {
                service.recover_committing_transaction(id).await
            });
        }
    }

    /// Recovers the committing transaction `id` once no other attempt runs it and a recovery permit
    /// is free, and reports what can clear a failure that leaves it committing. It waits for the
    /// transaction's executor before it takes a permit: a session's own commit holds the executor,
    /// and a permit held while waiting for that commit would hold back the recovery of a
    /// transaction nobody runs.
    async fn recover_committing_transaction(&self, id: String) -> Option<StepFailure> {
        let execution_guard = self.transaction_executor(&id).lock_owned().await;
        let state = self
            .inner
            .consensus
            .current_transaction(&id)
            .await
            .map(|transaction| transaction.state);
        let permit = match state {
            Some(TransactionState::Committing(_)) => self.inner.transaction_recovery.admit().await,
            // The attempt that held the executor finished the commit. Ending it as a resume would
            // release the executor's entry.
            Some(TransactionState::Finished(_)) => {
                let resumed = self
                    .execute_replicated_commit_locked(&id, execution_guard)
                    .await;
                let Err(error) = resumed else {
                    return None;
                };
                return Some(StepFailure::of_recovery(&error));
            }
            Some(TransactionState::Open(_)) => return None,
            None => {
                drop(execution_guard);
                self.inner.transaction_executions.remove(&id);
                return None;
            }
        };
        let recovered = self
            .execute_replicated_commit_locked(&id, execution_guard)
            .await;
        drop(permit);
        match recovered {
            Ok(transaction) if matches!(transaction.state, TransactionState::Finished(_)) => None,
            Ok(_) => Some(StepFailure::Inputs),
            Err(error) => {
                let failure = StepFailure::of_recovery(&error);
                if failure.is_fatal() {
                    error!(
                        transaction_id = id,
                        error = %format_args!("{error:#}"),
                        "failed to resume replicated Plexus commit"
                    );
                } else {
                    warn!(
                        transaction_id = id,
                        error = %format_args!("{error:#}"),
                        "failed to resume replicated Plexus commit"
                    );
                }
                Some(failure)
            }
        }
    }

    /// Pauses before removing the tombstones of every domain a scenario holds, as each removal of
    /// `removable` would.
    #[cfg(feature = "testing")]
    async fn pause_tombstone_cleanup_if_armed(&self, removable: &[String]) {
        let mut domains = BTreeSet::new();
        for id in removable {
            if let Some(transaction) = self.inner.consensus.current_transaction(id).await {
                domains.insert(transaction.domain);
            }
        }
        for domain in domains {
            self.inner
                .runtime
                .pause_transaction_cleanup_if_armed(self.inner.consensus.local_node_id(), &domain)
                .await;
        }
    }

    pub(in crate::application) async fn show_transactions(&self) -> CommandResult {
        let now = current_timestamp();
        let transactions = self.inner.consensus.current_transactions().await;
        let accounts = self.inner.consensus.current_user_accounts().await;
        let message = if transactions.is_empty() {
            "no transactions".to_string()
        } else {
            transactions
                .values()
                .map(|transaction| {
                    let age = now
                        .as_datetime()
                        .signed_duration_since(*transaction.created_at.as_datetime())
                        .to_std()
                        .unwrap_or_default();
                    let idle = now
                        .as_datetime()
                        .signed_duration_since(*transaction.last_activity_at().as_datetime())
                        .to_std()
                        .unwrap_or_default();
                    let owner = match accounts.get(&transaction.owner) {
                        Some(name) => name.to_string(),
                        None => format!("deleted#{}", transaction.owner.get()),
                    };
                    format!(
                        "id={} owner={} domain={} state={} pending={} progress={}/{} age={} \
                         idle={}",
                        transaction.id,
                        owner,
                        transaction.domain.as_str(),
                        transaction.state.as_str(),
                        transaction.pending_statement_count(),
                        transaction.completed_statement_count(),
                        transaction.statement_count,
                        humantime::format_duration(age),
                        humantime::format_duration(idle),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        };
        command_ok(message)
    }
}

#[cfg(test)]
#[path = "transaction/tests.rs"]
mod tests;

#[cfg(all(test, feature = "testing"))]
#[path = "transaction/maintenance_tests.rs"]
mod maintenance_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "transaction/recovery_shuttle_tests.rs"]
mod recovery_shuttle_tests;
