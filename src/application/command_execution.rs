//! Admission and retained outcomes for persistent session commands.
//!
//! Layer: edges.
//! - **Owns.** Binding a command reference to one semantic request and publishing its final result.
//! - **Depends on.** Consensus command records and the authoritative visibility barrier.
//! - **Must not know.** Parser recovery, transport reconnect policy, or runtime implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "session command admission translates parsed client operations into durable \
                  requests"
    )
)]

// Cluster policy definitions have one vocabulary owner. These facades hold bootstrap inputs.
use std::{collections::BTreeSet, time::Duration};

use ahash::RandomState;
use arch_into::ArchInto as _;
/// Non-security BLAKE3: request identity checks are separate from authentication/reference admission.
use blake3::Hasher;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::PasswordProfileRefusal;
use nervix_consensus::{
    CommandExecution, CommandExecutionAdmissionError, CommandExecutionAdmissionPolicy,
    CommandExecutionDiagnostic, CommandExecutionDisposition, CommandExecutionEffect,
    CommandExecutionPreviewStale, CommandExecutionRequestConflict, CommandExecutionResult,
    CommandExecutionState, CommandExecutionStatementDisposition, CommandExecutionStatementResult,
    CommandExecutionTransactionOperation, CommandExecutionTransactionRequest,
    CommandExecutionTransactionStatus, CommandExecutionTransactionTarget, ConsensusConflict,
    ConsensusError, RecordedBackupArchive, RestoreExecution, TransactionStatementRequest,
};
use nervix_models::{
    AdministrativeLabelTarget, Backup, BackupCapture, BackupResources, BackupScope,
    ClusterNodeIdentity, CommandExecutionReference, CreateDomain, CreateStatement,
    CredentialRevision, DomainName, DomainStartPoint, DomainState, DomainStatus, EntityLabelTarget,
    MutateEntityLabels, PasswordProfileError, Restore, RestoreArchive, SetUserPassword, Setting,
    Statement, Timestamp, TransactionPosition, TransactionStatus, UserAccountId, UserName,
    UserPassword,
};
pub use nervix_models::{CommandExecutionCapacity, CommandRetryValidity};
use nervix_plexus::client_statement::ClientStatement;
use nervix_primitives::{
    collections::DashMap,
    sync::{Mutex as AsyncMutex, OwnedMutexGuard, StdArc, StdWeak},
};
use thiserror::Error;
use tracing::{debug, error, info, warn};

use super::{
    authentication::{hash_password, prepare_user_record, verify_password_credential},
    command_result::{CommandDiagnostic, CommandDisposition, CommandResult, OutcomeUnknownCause},
    domain_clock::{current_timestamp, subtract_timestamp_duration},
    maintenance::{LeaderPass, LeaderWork, StepFailure},
    model_mutation::command_error,
    session::admission::CallingOff,
    session_service::{SessionServiceImpl, conflicting_reference, expired_reference},
    statement_routing::is_persistent_statement,
    subscription::{PendingSessionCommand, SessionCommandOperation, SessionSubscriptions},
    transaction::{
        TransactionQueueRefusal, is_queueable_transaction_statement, transaction_statement_label,
    },
};

#[cfg(feature = "testing")]
mod orphaned_pause;

/// The server's capture inputs. The destination belongs exclusively to the client's download.
#[derive(rkyv::Archive, rkyv::Serialize)]
struct BackupExecutionParameters {
    scope: BackupScope,
    resources: BackupResources,
    capture: BackupCapture,
}

impl From<&Backup> for BackupExecutionParameters {
    fn from(backup: &Backup) -> Self {
        Self {
            scope: backup.scope.clone(),
            resources: backup.resources,
            capture: backup.capture,
        }
    }
}

/// How the cluster admits persistent session commands and how long it retains their outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandExecutionPolicy {
    retry_validity: Setting<CommandRetryValidity>,
    capacity: Setting<CommandExecutionCapacity>,
}

impl CommandExecutionPolicy {
    /// Resolves each value that is not given through its definition's default.
    pub fn resolve(
        retry_validity: Option<Duration>,
        capacity: Option<usize>,
    ) -> Result<Self, Report<nervix_models::ClusterParameterError>> {
        Ok(Self {
            retry_validity: Setting::resolve(retry_validity, &())?,
            capacity: Setting::resolve(capacity.map(|value| value.arch_into()), &())?,
        })
    }

    pub fn new(retry_validity: Duration, capacity: usize) -> Self {
        Self::resolve(Some(retry_validity), Some(capacity))
            .assured("the command execution settings have valid bounds")
    }

    pub fn retry_validity(self) -> Duration {
        *self.retry_validity.value()
    }

    pub fn capacity(self) -> usize {
        usize::try_from(*self.capacity.value())
            .assured("the validated count fits a supported native target")
    }

    pub(in crate::application) fn admission_at(
        self,
        now: Timestamp,
    ) -> CommandExecutionAdmissionPolicy {
        CommandExecutionAdmissionPolicy::at(now, self.retry_validity(), self.capacity())
    }
}

impl Default for CommandExecutionPolicy {
    fn default() -> Self {
        Self::resolve(None, None).assured("the command execution defaults have valid bounds")
    }
}

/// The leader-local owner of each durable execution reference.
///
/// An entry lives exactly as long as a request holds or waits for its owner, so a finished
/// reference leaves no lock behind while a late waiter still joins the owner it found.
pub(in crate::application) struct CommandExecutionOwners {
    inner: StdArc<CommandExecutionOwnersInner>,
}

struct CommandExecutionOwnersInner {
    locks: DashMap<CommandExecutionReference, StdWeak<CommandExecutionLock>, RandomState>,
}

struct CommandExecutionLock {
    owners: StdWeak<CommandExecutionOwnersInner>,
    reference: CommandExecutionReference,
    mutex: StdArc<AsyncMutex<()>>,
}

impl Drop for CommandExecutionLock {
    fn drop(&mut self) {
        let Some(owners) = self.owners.upgrade() else {
            return;
        };
        owners.locks.remove_if(&self.reference, |_, current| {
            current.as_ptr() == std::ptr::from_ref(self)
        });
    }
}

impl Default for CommandExecutionOwners {
    fn default() -> Self {
        Self {
            inner: StdArc::new(CommandExecutionOwnersInner {
                locks: DashMap::with_hasher(RandomState::new()),
            }),
        }
    }
}

impl CommandExecutionOwners {
    pub(in crate::application) async fn lock(
        &self,
        reference: CommandExecutionReference,
    ) -> CommandExecutionOwnerGuard {
        let lock = self.lock_for(&reference);
        let guard = lock.mutex.clone().lock_owned().await;
        CommandExecutionOwnerGuard {
            _guard: guard,
            _lock: lock,
        }
    }

    fn lock_for(&self, reference: &CommandExecutionReference) -> StdArc<CommandExecutionLock> {
        let mut entry = self.inner.locks.entry(reference.clone()).or_default();
        if let Some(lock) = entry.upgrade() {
            return lock;
        }
        let lock = StdArc::new(CommandExecutionLock {
            owners: StdArc::downgrade(&self.inner),
            reference: reference.clone(),
            mutex: StdArc::new(AsyncMutex::new(())),
        });
        *entry = StdArc::downgrade(&lock);
        lock
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner.locks.len()
    }
}

/// Fields drop in declaration order, so the owner is released before this guard stops keeping
/// the reference's entry alive.
pub(in crate::application) struct CommandExecutionOwnerGuard {
    _guard: OwnedMutexGuard<()>,
    _lock: StdArc<CommandExecutionLock>,
}

pub(in crate::application) struct PersistentCommandRequest {
    pub(in crate::application) domain: Option<DomainName>,
    pub(in crate::application) expected_transaction_position: Option<TransactionPosition>,
    pub(in crate::application) digest: [u8; 32],
    body: PersistentCommandRequestBody,
}

enum PersistentCommandRequestBody {
    Statement {
        source: String,
        statement: Statement,
    },
    Transaction(CommandExecutionTransactionRequest),
    /// A restore of `archive`, which takes the mutation lease of every domain in `targets`.
    Restore {
        restore: Restore,
        archive: RestoreArchive,
        targets: BTreeSet<DomainName>,
    },
}

#[derive(Debug, Error)]
pub(in crate::application) enum PersistentCommandRequestError {
    #[error("one ordinary command execution reference cannot own multiple persistent statements")]
    MultiplePersistentStatements,
    #[error("failed to identify command semantics: {message}")]
    Encoding { message: String },
    #[error("command semantics exceed the supported size")]
    SemanticsTooLarge,
    #[error("a durable transaction request contains a non-transaction operation")]
    InvalidTransactionOperation,
    #[error("session-scoped and client-local statements cannot be queued in a transaction")]
    NonServerTransactionStatement,
    #[error("a durable transaction append is missing its expected queue position")]
    MissingTransactionPosition,
    #[error(
        "{statement} cannot be queued in a transaction; a transaction applies to one existing \
         domain and queues only that domain's configuration statements"
    )]
    UnqueueableStatement { statement: &'static str },
}

impl PersistentCommandRequest {
    pub(in crate::application) fn record_password_change(
        &self,
        actor: &UserName,
        reference: &CommandExecutionReference,
        outcome: &CommandDisposition,
    ) {
        match &self.body {
            PersistentCommandRequestBody::Statement {
                statement: Statement::SetUserPassword(change),
                ..
            } => {
                info!(%actor, target_user = %change.name, %reference, ?outcome, "cluster user password change");
            }
            PersistentCommandRequestBody::Statement {
                statement: Statement::SetUserAccess(change),
                ..
            } => {
                info!(%actor, target_user = %change.name, status = %change.status, %reference, ?outcome, "cluster user access change");
            }
            PersistentCommandRequestBody::Statement {
                statement: Statement::DeleteUser(delete),
                ..
            } => {
                info!(%actor, target_user = %delete.name, %reference, ?outcome, "cluster user deletion");
            }
            _ => {}
        }
    }

    fn is_delete_user(&self) -> bool {
        matches!(
            &self.body,
            PersistentCommandRequestBody::Statement {
                statement: Statement::DeleteUser(_),
                ..
            }
        )
    }

    fn password_argument(&self) -> Option<&str> {
        let PersistentCommandRequestBody::Statement { statement, .. } = &self.body else {
            return None;
        };
        match statement {
            Statement::CreateUser(create) => Some(&create.body.password),
            Statement::SetUserPassword(change) => Some(&change.password),
            _ => None,
        }
    }

    /// Whether the command decides from the cluster's licensing state.
    fn decides_licensing(&self) -> bool {
        matches!(
            &self.body,
            PersistentCommandRequestBody::Statement {
                statement: Statement::ActivateLicense(_)
                    | Statement::ReleaseLicense(_)
                    | Statement::RotateLicenseClusterKey(_),
                ..
            }
        )
    }

    /// Non-security BLAKE3: detects changed authenticated requests; password checks remain separate.
    pub(in crate::application) fn from_operations(
        operations: &[SessionCommandOperation],
        request_domain: Option<&DomainName>,
    ) -> Result<Option<Self>, Report<PersistentCommandRequestError>> {
        let mut persistent_command = None;
        for operation in operations {
            let SessionCommandOperation::Execute(pending) = operation else {
                continue;
            };
            let nervix_plexus::client_statement::ClientStatement::Server(statement) =
                &pending.statement
            else {
                continue;
            };
            if is_persistent_statement(statement) {
                if persistent_command.is_some() {
                    return Err(Report::new(
                        PersistentCommandRequestError::MultiplePersistentStatements,
                    ));
                }
                persistent_command = Some((pending.source.clone(), statement.clone()));
            }
        }
        let Some((source, statement)) = persistent_command else {
            return Ok(None);
        };

        let domain = request_domain.cloned();
        let mut hasher = Hasher::new();
        match &domain {
            Some(domain) => hasher.update(domain.as_str().as_bytes()),
            None => hasher.update(&[]),
        };
        let mut digest_statement = statement.clone();
        if let Statement::ActivateLicense(activate) = &mut digest_statement {
            zeroize::Zeroize::zeroize(&mut activate.license_key);
        }
        if let Statement::CreateUser(create) = &mut digest_statement {
            zeroize::Zeroize::zeroize(&mut create.body.password);
        }
        if let Statement::SetUserPassword(change) = &mut digest_statement {
            zeroize::Zeroize::zeroize(&mut change.password);
        }
        let encoded = match &digest_statement {
            Statement::Backup(backup) => {
                hasher.update(b"BACKUP");
                rkyv::to_bytes::<rkyv::rancor::Error>(&BackupExecutionParameters::from(backup))
            }
            _ => rkyv::to_bytes::<rkyv::rancor::Error>(&digest_statement),
        }
        .map_err(|error| {
            Report::new(PersistentCommandRequestError::Encoding {
                message: error.to_string(),
            })
        })?;
        let encoded_bytes = encoded.as_slice();
        let encoded_length = u64::try_from(encoded_bytes.len())
            .map_err(|_| Report::new(PersistentCommandRequestError::SemanticsTooLarge))?;
        hasher.update(&encoded_length.to_le_bytes());
        hasher.update(encoded_bytes);
        let retained_source = match &statement {
            Statement::CreateUser(_) | Statement::SetUserPassword(_) => {
                nervix_plexus::user::redact_user_passwords(&source)
                    .text()
                    .to_string()
            }
            _ => source,
        };
        Ok(Some(Self {
            domain,
            expected_transaction_position: None,
            digest: *hasher.finalize().as_bytes(),
            body: PersistentCommandRequestBody::Statement {
                source: retained_source,
                statement,
            },
        }))
    }

    pub(in crate::application) fn transaction(
        operations: &[SessionCommandOperation],
        domain: DomainName,
        query: &str,
        expected_transaction_position: Option<usize>,
        target: CommandExecutionTransactionTarget,
    ) -> Result<Self, Report<PersistentCommandRequestError>> {
        let mut durable_operations = Vec::with_capacity(operations.len());
        for operation in operations {
            match operation {
                SessionCommandOperation::Begin { .. } => {
                    if !target.opens_transaction() {
                        return Err(Report::new(
                            PersistentCommandRequestError::InvalidTransactionOperation,
                        ));
                    }
                }
                SessionCommandOperation::Queue(command) => {
                    let ClientStatement::Server(statement) = &command.statement else {
                        return Err(Report::new(
                            PersistentCommandRequestError::NonServerTransactionStatement,
                        ));
                    };
                    if matches!(
                        statement,
                        Statement::ActivateLicense(_)
                            | Statement::RefreshLicense(_)
                            | Statement::ReleaseLicense(_)
                            | Statement::RotateLicenseClusterKey(_)
                    ) {
                        return Err(Report::new(
                            PersistentCommandRequestError::UnqueueableStatement {
                                statement: transaction_statement_label(statement),
                            },
                        ));
                    }
                    let Some(position) = command.expected_transaction_position else {
                        return Err(Report::new(
                            PersistentCommandRequestError::MissingTransactionPosition,
                        ));
                    };
                    if let Some(refusal) = TransactionQueueRefusal::of(statement) {
                        durable_operations.push(refusal.durable_operation());
                        continue;
                    }
                    durable_operations.push(CommandExecutionTransactionOperation::Queue(Box::new(
                        nervix_consensus::TransactionStatementRequest {
                            request_reference: command.request_reference.clone(),
                            expected_position: position,
                            source: command.source.clone(),
                            statement: statement.clone(),
                        },
                    )));
                }
                SessionCommandOperation::Commit { expected_preview } => {
                    durable_operations.push(CommandExecutionTransactionOperation::Commit {
                        expected_preview: expected_preview.clone(),
                    });
                }
                SessionCommandOperation::Revert => {
                    durable_operations.push(CommandExecutionTransactionOperation::Revert);
                }
                SessionCommandOperation::Execute(_) => {
                    return Err(Report::new(
                        PersistentCommandRequestError::InvalidTransactionOperation,
                    ));
                }
            }
        }

        let digest = Self::transaction_digest(query)?;
        Ok(Self {
            domain: Some(domain),
            expected_transaction_position: expected_transaction_position
                .map(TransactionPosition::new),
            digest,
            body: PersistentCommandRequestBody::Transaction(CommandExecutionTransactionRequest {
                target,
                operations: durable_operations,
            }),
        })
    }

    /// The request of a restore of `archive`, which owns the domains in `targets` while it
    /// applies. The request's identity covers the statement and the archive's size and digest, so
    /// the same reference sent with another archive is another request.
    /// Non-security BLAKE3: binds the request to selected archive bytes; it does not authenticate them.
    pub(in crate::application) fn restore(
        restore: Restore,
        archive: RestoreArchive,
        targets: BTreeSet<DomainName>,
    ) -> Result<Self, Report<PersistentCommandRequestError>> {
        let statement = Statement::Restore(restore.clone());
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&statement).map_err(|error| {
            Report::new(PersistentCommandRequestError::Encoding {
                message: error.to_string(),
            })
        })?;
        let encoded_bytes = encoded.as_slice();
        let encoded_length = u64::try_from(encoded_bytes.len())
            .map_err(|_| Report::new(PersistentCommandRequestError::SemanticsTooLarge))?;
        let mut hasher = Hasher::new();
        hasher.update(&[]);
        hasher.update(&encoded_length.to_le_bytes());
        hasher.update(encoded_bytes);
        hasher.update(&archive.total_bytes.get().to_le_bytes());
        hasher.update(archive.digest.as_bytes());
        Ok(Self {
            domain: None,
            expected_transaction_position: None,
            digest: *hasher.finalize().as_bytes(),
            body: PersistentCommandRequestBody::Restore {
                restore,
                archive,
                targets,
            },
        })
    }

    /// Non-security BLAKE3: detects changed text from the same authenticated command owner.
    pub(in crate::application) fn transaction_digest(
        query: &str,
    ) -> Result<[u8; 32], Report<PersistentCommandRequestError>> {
        let mut hasher = Hasher::new();
        let query_length = u64::try_from(query.len())
            .map_err(|_| Report::new(PersistentCommandRequestError::SemanticsTooLarge))?;
        hasher.update(&query_length.to_le_bytes());
        hasher.update(query.as_bytes());
        Ok(*hasher.finalize().as_bytes())
    }

    fn mutation_domains(&self) -> BTreeSet<DomainName> {
        let statement = match &self.body {
            PersistentCommandRequestBody::Statement { statement, .. } => statement,
            PersistentCommandRequestBody::Restore { targets, .. } => return targets.clone(),
            PersistentCommandRequestBody::Transaction(_) => return BTreeSet::new(),
        };
        match statement {
            Statement::CreateDomain(create) => BTreeSet::from([create.id.clone()]),
            Statement::MutateEntityLabels(MutateEntityLabels {
                entity: EntityLabelTarget::Administrative(AdministrativeLabelTarget::Domain(domain)),
                ..
            }) => BTreeSet::from([domain.clone()]),
            Statement::DrainNode(_) => BTreeSet::new(),
            // A STOP takes no lease. One consensus decision begins the domain's stop or joins the
            // stop it is already in, refusing it while another execution holds the domain, so a
            // second STOP joins the first rather than waiting for a lease the stop never releases.
            Statement::StopDomain(_) => BTreeSet::new(),
            // A command that ends a waiting operation acts on a domain the operation already owns.
            Statement::ResolveOperation(_) => BTreeSet::new(),
            statement if statement.requires_domain_mutation_ownership() => {
                self.domain.iter().cloned().collect()
            }
            _ => BTreeSet::new(),
        }
    }
}

fn transaction_targets_match(
    existing: &CommandExecution,
    requested: &PersistentCommandRequest,
) -> bool {
    let requested = match &requested.body {
        PersistentCommandRequestBody::Transaction(request) => Some(request),
        PersistentCommandRequestBody::Statement { .. }
        | PersistentCommandRequestBody::Restore { .. } => None,
    };
    match (existing.transaction_target(), requested) {
        (Some(existing), Some(requested)) => existing.identifies_same_request(&requested.target),
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

impl SessionServiceImpl {
    pub(in crate::application) fn refuse_expired_reference(
        &self,
        reference: &CommandExecutionReference,
    ) -> CommandResult {
        self.inner
            .runtime
            .metrics()
            .record_command_execution_refusal(&CommandExecutionAdmissionError::Expired);
        expired_reference(reference)
    }

    /// Resumes on the leader every command execution a previous attempt left applying, and
    /// reclaims command history that aged out. A resumption first waits for any attempt that still
    /// owns the reference, so it never competes with one. A restore whose archive this node does
    /// not hold waits for its client to send the archive again, until no retry can; then it ends
    /// where it stopped.
    pub(in crate::application) async fn resume_applying_commands(
        &self,
        pass: &mut LeaderPass<'_>,
        now: Timestamp,
    ) {
        let retry_validity = self.command_execution_policy().retry_validity();
        let retry_fence = subtract_timestamp_duration(now, retry_validity);
        let reconciliation = self
            .inner
            .consensus
            .command_execution_reconciliation(retry_fence, retry_fence)
            .await;
        for reference in reconciliation.applying {
            nervix_primitives::task::consume_budget().await;
            let work = LeaderWork::Command(reference.clone());
            if !pass.may_start(&work) {
                continue;
            }
            let Some(execution) = self
                .inner
                .consensus
                .current_command_execution(&reference)
                .await
            else {
                continue;
            };
            if !execution.is_applying() {
                continue;
            }
            if execution.restore_execution().is_some()
                && !self.inner.restore_archives.retains(&reference)
                && let Some(retained_until) = self.restore_retained_until(&reference)
                && now < retained_until
            {
                // Only the node its client streamed the archive to can apply a restore. The archive
                // arriving here or the end of its retry validity wakes this pass again.
                pass.due_at(retained_until);
                continue;
            }
            let service = self.clone();
            pass.spawn(self, work, async move {
                service.resume_command_execution(reference).await
            });
        }
        if reconciliation.maintenance_due
            && pass.may_start(&LeaderWork::History)
            && let Err(error) = self
                .inner
                .consensus
                .reclaim_command_executions(retry_fence, retry_fence)
                .await
        {
            let failure = StepFailure::of_report(&error);
            if failure.is_fatal() {
                error!(
                    error = %format_args!("{error:#}"),
                    "failed to reclaim retained command execution history"
                );
            } else {
                warn!(error = %format_args!("{error:#}"), "failed to reclaim retained command execution history");
            }
            if pass.failed(LeaderWork::History, failure) {
                return;
            }
        }
        if let Some(oldest) = reconciliation.oldest_history
            && let Ok(ages_out) = oldest.checked_add(retry_validity)
            && ages_out > now
        {
            pass.due_at(ages_out);
        }
    }

    /// Resumes the applying execution `reference` names once no other attempt owns it, and reports
    /// what can clear a failure that leaves it applying.
    async fn resume_command_execution(
        &self,
        reference: CommandExecutionReference,
    ) -> Option<StepFailure> {
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .wait_for_command_reconciliation_release(
                self.inner.consensus.local_node_id(),
                &reference,
            )
            .await;
        let execution_guard = self.inner.command_executions.lock(reference.clone()).await;
        let execution = self
            .inner
            .consensus
            .current_command_execution(&reference)
            .await?;
        if !execution.is_applying() {
            return None;
        }
        if execution.restore_execution().is_some()
            && !self.inner.restore_archives.retains(&reference)
        {
            if !self.restore_archive_retry_ended(&reference) {
                // The archive left this node or its retry validity moved; the next pass decides.
                return Some(StepFailure::Inputs);
            }
            return self
                .finish_restore_without_archive(execution, execution_guard)
                .await;
        }
        let owner = execution
            .owner()
            .verified("the reconciliation index contains only applying executions");
        let request_digest = execution
            .request_digest()
            .verified("the reconciliation index contains only applying executions");
        let execution = if decides_licensing(&execution) {
            match self.caught_up_execution(&execution.reference).await {
                Ok(execution) if execution.is_applying() => execution,
                Ok(_) => return None,
                Err(_) => return Some(StepFailure::Inputs),
            }
        } else {
            execution
        };
        let user = self
            .inner
            .consensus
            .user_name_for_account(owner)
            .await
            .unwrap_or_else(|| {
                UserName::parse(&format!("deleted_{}", owner.get()))
                    .assured("a recovery placeholder name is a valid user identifier")
            });
        let mut subscriptions = SessionSubscriptions::for_user(owner, user);
        let result = self
            .execute_persistent_command(&execution, &mut subscriptions)
            .await;
        if command_awaits_recovery(&result) {
            let failure = command_failure(&result);
            if failure.is_fatal() {
                error!(
                    reference = %execution.reference,
                    error = %result.message,
                    "failed to resume command execution"
                );
            }
            return Some(failure);
        }
        match self
            .record_command_outcome(execution.reference.clone(), owner, request_digest, &result)
            .await
        {
            Ok(_) => None,
            Err(unfinished) => {
                if unfinished.failure.is_fatal() {
                    error!(
                        reference = %execution.reference,
                        error = %unfinished.result.message,
                        "failed to record resumed command execution"
                    );
                }
                if !command_awaits_recovery(&unfinished.result) {
                    self.broadcast_error(format!(
                        "failed to record resumed command execution '{}': {}",
                        execution.reference, unfinished.result.message
                    ));
                }
                Some(unfinished.failure)
            }
        }
    }

    /// Checks the complete retained request identity before reusing a durable command.
    async fn validate_persistent_command_retry(
        &self,
        reference: &CommandExecutionReference,
        owner: UserAccountId,
        request: &PersistentCommandRequest,
        existing: &CommandExecution,
    ) -> Result<(), Box<CommandResult>> {
        if existing.is_expired() {
            return Err(Box::new(self.refuse_expired_reference(reference)));
        }
        if let Some(conflict) = existing.request_conflict(
            owner,
            request.domain.as_ref(),
            request.expected_transaction_position,
            request.digest,
        ) {
            return Err(Box::new(conflicting_reference(reference, conflict)));
        }
        if !transaction_targets_match(existing, request) {
            return Err(Box::new(conflicting_reference(
                reference,
                CommandExecutionRequestConflict::Position,
            )));
        }
        if let (Some(password_credential), Some(argument)) =
            (existing.password_credential(), request.password_argument())
        {
            // The admitted command's password was inside the password profile, so a retried
            // password outside it cannot be the same and costs no password work.
            let password = match UserPassword::try_from(argument.to_owned()) {
                Ok(password) => password,
                Err(error) => {
                    debug!(
                        error = %format_args!("{error:#}"),
                        "the retried password is outside the password profile"
                    );
                    return Err(Box::new(conflicting_reference(
                        reference,
                        CommandExecutionRequestConflict::Content,
                    )));
                }
            };
            let verified = verify_password_credential(
                self.inner.runtime.executor(),
                password_credential.clone(),
                password,
            )
            .await;
            let matched = match verified {
                Ok(matched) => matched,
                Err(error) => {
                    return Err(Box::new(command_error(format!(
                        "could not compare the retried password with the admitted one: {error}"
                    ))));
                }
            };
            if !matched {
                // The password is left out of the request digest, so a retry that changed it
                // is a different command under the same reference.
                return Err(Box::new(conflicting_reference(
                    reference,
                    CommandExecutionRequestConflict::Content,
                )));
            }
        }
        Ok(())
    }

    async fn prepare_persistent_domain_creation(
        &self,
        create: &CreateStatement<CreateDomain>,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        let existing = self.inner.consensus.current_domain(&create.id).await;
        let existed_at_admission = existing.is_some();
        let state = match existing {
            Some(existing) => existing,
            None => DomainState {
                id: create.id.clone(),
                config: create.config.clone(),
                labels: create.labels.clone(),
                status: DomainStatus::Stopped,
                start_version: 0,
                last_start: DomainStartPoint::Resume,
                clock: None,
                stop: None,
            },
        };
        Ok(CommandExecutionEffect::CreateDomain {
            if_not_exists: create.if_not_exists,
            existed_at_admission,
            state: Box::new(state),
        })
    }

    /// The record `reference` already has, which `request` was admitted under.
    async fn recorded_persistent_command(
        &self,
        reference: &CommandExecutionReference,
        owner: UserAccountId,
        request: &PersistentCommandRequest,
    ) -> Result<Option<CommandExecution>, Box<CommandResult>> {
        let Some(existing) = self
            .inner
            .consensus
            .current_command_execution(reference)
            .await
        else {
            return Ok(None);
        };
        self.validate_persistent_command_retry(reference, owner, request, &existing)
            .await?;
        Ok(Some(existing))
    }

    async fn prepare_user_creation(
        &self,
        create: &nervix_models::CreateStatement<nervix_models::CreateUser>,
        authenticated_at: Option<CredentialRevision>,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        let Some(authenticated_at) = authenticated_at else {
            return Err(Box::new(command_error(
                "sign in to create a user".to_owned(),
            )));
        };
        let password = UserPassword::try_from(create.body.password.clone()).map_err(|error| {
            Box::new(command_error(format!(
                "failed to create user '{}': {error:#}",
                create.body.name.as_str()
            )))
        })?;
        let user = prepare_user_record(
            self.inner.runtime.executor(),
            create.body.name.clone(),
            password,
            create.labels.clone(),
            self.password_creation_cost(),
        )
        .await
        .map_err(|error| Box::new(command_error(error.to_string())))?;
        Ok(CommandExecutionEffect::CreateUser {
            if_not_exists: create.if_not_exists,
            name: user.name,
            password_credential: user.password_credential,
            labels: user.labels,
            authenticated_at,
        })
    }

    fn prepare_user_access_change(
        &self,
        change: &nervix_models::SetUserAccess,
        authenticated_at: Option<CredentialRevision>,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        let Some(authenticated_at) = authenticated_at else {
            return Err(Box::new(command_error(
                "sign in to change user access".to_owned(),
            )));
        };
        let expected_target = self.inner.consensus.user_account_id(&change.name);
        Ok(CommandExecutionEffect::SetUserAccess {
            name: change.name.clone(),
            expected_target,
            status: change.status,
            authenticated_at,
        })
    }

    fn prepare_user_deletion(
        &self,
        delete: &nervix_models::DeleteUser,
        authenticated_at: Option<CredentialRevision>,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        let Some(authenticated_at) = authenticated_at else {
            return Err(Box::new(command_error(
                "sign in to delete a user".to_owned(),
            )));
        };
        let expected_target = self.inner.consensus.user_account_id(&delete.name);
        Ok(CommandExecutionEffect::DeleteUser {
            name: delete.name.clone(),
            expected_target,
            authenticated_at,
        })
    }

    fn prepare_administrative_label_edit(
        &self,
        target: &AdministrativeLabelTarget,
        mutation: &nervix_models::EntityLabelMutation,
        authenticated_at: Option<CredentialRevision>,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        let (target_account, label_authenticated_at) = match target {
            AdministrativeLabelTarget::User(name) => {
                let Some(authenticated_at) = authenticated_at else {
                    return Err(Box::new(command_error(
                        "sign in to edit user labels".to_owned(),
                    )));
                };
                (
                    self.inner.consensus.user_account_id(name),
                    Some(authenticated_at),
                )
            }
            AdministrativeLabelTarget::Domain(_) => (None, None),
        };
        Ok(CommandExecutionEffect::EditAdministrativeLabels {
            target: target.clone(),
            target_account,
            authenticated_at: label_authenticated_at,
            mutation: mutation.clone(),
            outcome: None,
        })
    }

    /// The effect `request` is admitted with under `reference`, or the answer of one that is not
    /// admitted.
    async fn prepare_persistent_command(
        &self,
        reference: &CommandExecutionReference,
        request: &PersistentCommandRequest,
        authenticated_at: Option<CredentialRevision>,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        let effect = match &request.body {
            PersistentCommandRequestBody::Statement {
                statement: Statement::RotateLicenseClusterKey(_),
                ..
            } => self.prepare_cluster_key_rotation().await?,
            PersistentCommandRequestBody::Statement {
                statement: Statement::ReleaseLicense(_),
                ..
            } => self.prepare_license_release().await?,
            PersistentCommandRequestBody::Statement {
                statement: Statement::ActivateLicense(activate),
                ..
            } => self.prepare_license_activation(reference, activate).await?,
            PersistentCommandRequestBody::Statement {
                statement: Statement::AlterCluster(alter),
                ..
            } => CommandExecutionEffect::AlterCluster {
                changes: alter.parameters.clone(),
                applied: None,
            },
            PersistentCommandRequestBody::Transaction(transaction) => {
                CommandExecutionEffect::TransactionRequest(Box::new(transaction.clone()))
            }
            PersistentCommandRequestBody::Statement {
                source: _,
                statement: Statement::CreateDomain(create),
            } => self.prepare_persistent_domain_creation(create).await?,
            PersistentCommandRequestBody::Statement {
                source: _,
                statement: Statement::CreateUser(create),
            } => self.prepare_user_creation(create, authenticated_at).await?,
            PersistentCommandRequestBody::Statement {
                statement: Statement::SetUserPassword(change),
                ..
            } => {
                self.prepare_password_change(change, authenticated_at)
                    .await?
            }
            PersistentCommandRequestBody::Statement {
                statement: Statement::SetUserAccess(change),
                ..
            } => self.prepare_user_access_change(change, authenticated_at)?,
            PersistentCommandRequestBody::Statement {
                statement: Statement::DeleteUser(delete),
                ..
            } => self.prepare_user_deletion(delete, authenticated_at)?,
            PersistentCommandRequestBody::Statement {
                statement:
                    Statement::MutateEntityLabels(MutateEntityLabels {
                        entity: EntityLabelTarget::Administrative(target),
                        mutation,
                    }),
                ..
            } => self.prepare_administrative_label_edit(target, mutation, authenticated_at)?,
            PersistentCommandRequestBody::Statement {
                source: _,
                statement: Statement::DropNode(drop),
            } => {
                let availability = self.inner.cluster.availability_state().await;
                let Some(identity) = availability.latest_observed_identity(&drop.node_id) else {
                    return Err(Box::new(command_error(format!(
                        "cannot identify the current incarnation of raft member '{}'",
                        drop.node_id
                    ))));
                };
                let membership = self.inner.consensus.membership_nodes().await;
                CommandExecutionEffect::DropNode {
                    identity,
                    member_at_admission: membership.contains_key(&drop.node_id),
                }
            }
            PersistentCommandRequestBody::Statement {
                source: _,
                statement: Statement::RotateContinuationSecret(_),
            } => CommandExecutionEffect::RotateContinuationSecret { rotated: None },
            PersistentCommandRequestBody::Statement {
                source: _,
                statement: Statement::StartDomain(start),
            } => {
                request.domain.as_ref().ok_or_else(|| {
                    Box::new(command_error("no active domain selected".to_string()))
                })?;
                CommandExecutionEffect::StartDomain {
                    start: start.clone(),
                    started_at: None,
                }
            }
            PersistentCommandRequestBody::Statement {
                source,
                statement: Statement::StopDomain(stop),
            } => {
                let domain = request.domain.as_ref().ok_or_else(|| {
                    Box::new(command_error("no active domain selected".to_string()))
                })?;
                let Some(current) = self.inner.consensus.current_domain(domain).await else {
                    return Err(Box::new(command_error(format!(
                        "domain '{}' does not exist",
                        domain.as_str()
                    ))));
                };
                CommandExecutionEffect::StopDomain {
                    source: source.clone(),
                    stop: stop.clone(),
                    start_version: current.start_version,
                    withdrawn: None,
                }
            }
            PersistentCommandRequestBody::Statement {
                source: _,
                statement: Statement::ResolveOperation(resolve),
            } => CommandExecutionEffect::ResolveOperation {
                operation: resolve.operation.clone(),
                resolution: resolve.resolution,
                outcome: None,
            },
            PersistentCommandRequestBody::Statement { source, statement }
                if is_queueable_transaction_statement(statement) =>
            {
                request.domain.as_ref().ok_or_else(|| {
                    Box::new(command_error("no active domain selected".to_string()))
                })?;
                CommandExecutionEffect::Transaction {
                    transaction_id: format!("command.{}", reference.as_str()),
                    source: source.clone(),
                    statement: Box::new(statement.clone()),
                }
            }
            PersistentCommandRequestBody::Statement { source, statement } => {
                CommandExecutionEffect::Statement {
                    source: source.clone(),
                    statement: Box::new(statement.clone()),
                }
            }
            PersistentCommandRequestBody::Restore {
                restore, archive, ..
            } => CommandExecutionEffect::Restore(Box::new(RestoreExecution::new(
                restore.clone(),
                *archive,
            ))),
        };
        Ok(effect)
    }

    async fn prepare_password_change(
        &self,
        change: &SetUserPassword,
        authenticated_at: Option<CredentialRevision>,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        let Some(authenticated_at) = authenticated_at else {
            return Err(Box::new(command_error(
                "sign in to change a password".to_owned(),
            )));
        };
        let password = match UserPassword::try_from(change.password.clone()) {
            Ok(password) => password,
            Err(error) => {
                let refusal = match error.current_context() {
                    PasswordProfileError::TooShort { .. } => PasswordProfileRefusal::TooShort,
                    PasswordProfileError::TooLong { .. } => PasswordProfileRefusal::TooLong,
                };
                let mut result = command_error(format!(
                    "could not change the password for user '{}': {error:#}",
                    change.name.as_str()
                ));
                result.disposition = CommandDisposition::PasswordProfileRefused(refusal);
                return Err(Box::new(result));
            }
        };
        let Some(expected_target) = self.inner.consensus.user_account_id(&change.name) else {
            return Err(Box::new(password_target_missing(change.name.clone())));
        };
        let cost = self.password_creation_cost();
        let password_credential = hash_password(self.inner.runtime.executor(), password, cost)
            .await
            .map_err(|error| Box::new(command_error(format!("{error:#}"))))?;
        Ok(CommandExecutionEffect::SetUserPassword {
            name: change.name.clone(),
            expected_target: Some(expected_target),
            password_credential,
            authenticated_at,
        })
    }

    pub(in crate::application) async fn admit_persistent_command(
        &self,
        reference: CommandExecutionReference,
        owner: UserAccountId,
        request: &PersistentCommandRequest,
        authenticated_at: Option<CredentialRevision>,
    ) -> Result<CommandAdmission, Box<CommandResult>> {
        if let Some(existing) = self
            .recorded_persistent_command(&reference, owner, request)
            .await?
        {
            return Ok(CommandAdmission::Existing(existing));
        }

        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_command_reference_lookup_if_armed(self.inner.consensus.local_node_id())
            .await;

        if request.decides_licensing() {
            // Its leader first applies what its predecessors committed, and this command's own
            // admission may be part of that.
            self.licensing_caught_up().await?;
            if let Some(existing) = self
                .recorded_persistent_command(&reference, owner, request)
                .await?
            {
                return Ok(CommandAdmission::Existing(existing));
            }
        }
        let effect = self
            .prepare_persistent_command(&reference, request, authenticated_at)
            .await?;
        let admitted_at = current_timestamp();
        let policy = self.command_execution_policy().admission_at(admitted_at);
        let execution = CommandExecution::applying_at_position(
            reference.clone(),
            owner,
            request.domain.clone(),
            request.expected_transaction_position,
            request.digest,
            admitted_at,
            effect,
        );
        let proposed_credential = execution.password_credential().cloned();
        match self
            .inner
            .consensus
            .admit_command_execution(execution, request.mutation_domains(), policy)
            .await
        {
            Ok(execution) => {
                if proposed_credential.as_ref() != execution.password_credential() {
                    self.validate_persistent_command_retry(&reference, owner, request, &execution)
                        .await?;
                    return Ok(CommandAdmission::Existing(execution));
                }
                Ok(CommandAdmission::Admitted(execution))
            }
            Err(error) => {
                if let ConsensusError::Conflict(ConsensusConflict::UserAlreadyExists { name }) =
                    error.current_context()
                {
                    return Err(Box::new(command_error(format!(
                        "user '{}' already exists",
                        name.as_str()
                    ))));
                }
                if let ConsensusError::Conflict(ConsensusConflict::UserAccountIdExhausted) =
                    error.current_context()
                {
                    return Err(Box::new(command_error(
                        "cluster user account identity space is exhausted".to_owned(),
                    )));
                }
                if let ConsensusError::Conflict(
                    ConsensusConflict::UserPasswordTargetMissing { name }
                    | ConsensusConflict::UserAccessTargetMissing { name },
                ) = error.current_context()
                {
                    return Err(Box::new(user_target_missing(name.clone())));
                }
                if let ConsensusError::Conflict(ConsensusConflict::UserAccessSelfTarget { name }) =
                    error.current_context()
                {
                    return Err(Box::new(user_access_self_target(
                        name.clone(),
                        request.is_delete_user(),
                    )));
                }
                if let ConsensusError::Conflict(ConsensusConflict::LastEnabledUser) =
                    error.current_context()
                {
                    return Err(Box::new(last_enabled_user(request.is_delete_user())));
                }
                if let ConsensusError::Conflict(
                    ConsensusConflict::ExecutionReferenceAdmissionRefused { refusal, .. },
                ) = error.current_context()
                {
                    self.inner
                        .runtime
                        .metrics()
                        .record_command_execution_refusal(refusal);
                }
                if let ConsensusError::LeadershipLost { observed } = error.current_context() {
                    // The admission proposal may have reached the log before leadership moved,
                    // so whether the command was admitted is not known here. A leader that could
                    // not confirm its lease is answered the same way, and the message says which.
                    let redirect = self.redirect_to_leader(observed.clone()).await;
                    return Err(Box::new(outcome_unknown(
                        OutcomeUnknownCause::LeadershipLost,
                        format!(
                            "{} while command execution reference '{reference}' was being \
                             admitted; retry it with the same reference to learn its outcome",
                            redirect.leadership_change()
                        ),
                    )));
                }
                if let Some(result) =
                    replicated_admission_refusal(&reference, error.current_context())
                {
                    return Err(Box::new(result));
                }
                let message = ConsensusError::report_message(&error);
                let result = self
                    .consensus_error_response(error.current_context(), message)
                    .await;
                Err(Box::new(result))
            }
        }
    }

    pub(in crate::application) async fn execute_persistent_command(
        &self,
        execution: &CommandExecution,
        subscriptions: &mut SessionSubscriptions,
    ) -> CommandResult {
        // Keep the independently owned command paths out of this dispatcher's poll frame. In a
        // debug build their combined state exceeds the stack available to an ordinary session.
        let Some(effect) = execution.effect().cloned() else {
            return command_error(format!(
                "command execution reference '{}' is no longer applying",
                execution.reference
            ));
        };
        match effect {
            CommandExecutionEffect::AlterCluster { changes, applied } => {
                Box::pin(self.alter_cluster_parameters(
                    execution,
                    &changes,
                    applied.map(|record| *record),
                ))
                .await
            }
            CommandExecutionEffect::CreateDomain {
                if_not_exists,
                existed_at_admission,
                state,
            } => {
                #[cfg(all(
                    feature = "testing",
                    not(any(feature = "shuttle", feature = "turmoil"))
                ))]
                super::process::panic_testing::panic_creating_domain_if_asked(state.id.as_str());
                let Some(mutation) = execution.domain_mutation(&state.id) else {
                    return command_error(format!(
                        "durable domain creation lost mutation ownership for '{}'",
                        state.id.as_str()
                    ));
                };
                Box::pin(self.apply_persistent_domain_creation(
                    if_not_exists,
                    existed_at_admission,
                    *state,
                    Some(mutation),
                ))
                .await
            }
            CommandExecutionEffect::Transaction {
                transaction_id,
                source,
                statement,
            } => {
                let Some(domain) = execution.domain().cloned() else {
                    return command_error(
                        "durable configuration application lost its domain".to_string(),
                    );
                };
                #[cfg(feature = "testing")]
                let domain = if self
                    .inner
                    .runtime
                    .fault_injection()
                    .take_orphaned_model_command_pause(&domain)
                {
                    let Some(mutation) = execution.domain_mutation(&domain) else {
                        return command_error(
                            "the orphaned-pause fixture requires an admitted mutation lease"
                                .to_string(),
                        );
                    };
                    match orphaned_pause::inject(
                        &self.inner.consensus,
                        self.inner.runtime.fault_injection(),
                        domain,
                        mutation,
                    )
                    .await
                    {
                        Ok(domain) => domain,
                        Err(report) => {
                            return command_error(format!(
                                "failed to inject the admitted command's orphaned pause: {}",
                                ConsensusError::report_message(&report),
                            ));
                        }
                    }
                } else {
                    domain
                };
                let mutation = execution.domain_mutation(&domain);
                Box::pin(
                    self.execute_standalone_transaction(
                        transaction_id,
                        execution
                            .owner()
                            .verified("an applying execution retains its owner"),
                        domain,
                        TransactionStatementRequest {
                            request_reference: execution.reference.clone(),
                            expected_position: 0,
                            source,
                            statement: *statement,
                        },
                        mutation,
                    ),
                )
                .await
            }
            CommandExecutionEffect::TransactionRequest(request) => {
                let Some(domain) = execution.domain().cloned() else {
                    return command_error(
                        "durable transaction request lost its target domain".to_string(),
                    );
                };
                Box::pin(
                    self.execute_durable_transaction_request(
                        execution
                            .owner()
                            .verified("an applying execution retains its owner"),
                        domain,
                        *request,
                    ),
                )
                .await
            }
            CommandExecutionEffect::StopDomain {
                stop,
                start_version,
                ..
            } => Box::pin(self.execute_stop(execution, stop, start_version)).await,
            CommandExecutionEffect::ResolveOperation {
                operation,
                resolution,
                ..
            } => Box::pin(self.execute_resolve_operation(execution, operation, resolution)).await,
            CommandExecutionEffect::StartDomain { start, .. } => {
                Box::pin(self.execute_start(execution, start)).await
            }
            CommandExecutionEffect::Statement { source, statement } => match *statement {
                Statement::Backup(backup) => {
                    return Box::pin(self.execute_backup(execution, backup)).await;
                }
                Statement::Relocate(relocation) => {
                    let Some(domain) = execution.domain() else {
                        return command_error("durable relocation lost its domain".to_string());
                    };
                    let Some(mutation) = execution.domain_mutation(domain) else {
                        return command_error(format!(
                            "durable relocation lost mutation ownership for '{}'",
                            domain.as_str()
                        ));
                    };
                    return Box::pin(self.relocate(domain, relocation, Some(mutation))).await;
                }
                Statement::DrainNode(drain) => {
                    return Box::pin(self.drain_node(drain.node_id, Some(execution))).await;
                }
                statement => {
                    let command = PendingSessionCommand {
                        request_reference: execution.reference.clone(),
                        expected_transaction_position: None,
                        source,
                        statement: ClientStatement::Server(statement),
                        domain: execution.domain().cloned(),
                    };
                    return Box::pin(self.process_session_command_operations(
                        vec![SessionCommandOperation::Execute(command)],
                        subscriptions,
                        CallingOff::Never,
                        &mut super::command_result::discard_command_record,
                    ))
                    .await;
                }
            },
            CommandExecutionEffect::RotateLicenseClusterKey { identity, .. } => {
                self.rotate_license_cluster_key(&execution.reference, *identity)
                    .await
            }
            CommandExecutionEffect::ReleaseLicense { binding, .. } => {
                self.release_license(&execution.reference, *binding).await
            }
            CommandExecutionEffect::ActivateLicense { decision, .. } => {
                self.apply_license_activation(&execution.reference, decision.request_id)
                    .await
            }
            CommandExecutionEffect::CreateUser { .. } => {
                unreachable!("the admission write always finishes a user creation")
            }
            CommandExecutionEffect::SetUserPassword { .. } => {
                unreachable!("the admission write always finishes a password change")
            }
            CommandExecutionEffect::SetUserAccess { .. } => {
                unreachable!("the admission write always finishes a user access change")
            }
            CommandExecutionEffect::DeleteUser { .. } => {
                unreachable!("the admission write always finishes a user deletion")
            }
            CommandExecutionEffect::EditAdministrativeLabels { target, .. } => {
                Box::pin(self.edit_administrative_labels(&execution.reference, &target)).await
            }
            CommandExecutionEffect::DropNode {
                identity,
                member_at_admission,
            } => Box::pin(self.drop_admitted_node(identity, member_at_admission)).await,
            CommandExecutionEffect::RotateContinuationSecret { rotated } => {
                Box::pin(self.rotate_continuation_secret(&execution.reference, rotated)).await
            }
            CommandExecutionEffect::Restore(restore) => {
                Box::pin(self.execute_restore(execution, *restore)).await
            }
        }
    }

    pub(in crate::application) async fn finish_persistent_command(
        &self,
        reference: CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        result: &CommandResult,
    ) -> Result<CommandResult, Box<CommandResult>> {
        self.record_command_outcome(reference, owner, request_digest, result)
            .await
            .map_err(|unfinished| unfinished.result)
    }

    /// Records `result` as the outcome of `reference`. A failure keeps what can clear it, read
    /// from the typed consensus failure where there is one, since the session's result renders
    /// every consensus failure but a lost leadership as one refusal.
    pub(in crate::application) async fn record_command_outcome(
        &self,
        reference: CommandExecutionReference,
        owner: UserAccountId,
        request_digest: [u8; 32],
        result: &CommandResult,
    ) -> Result<CommandResult, UnfinishedCommand> {
        let holder = self.inner.cluster.local_node_identity().await;
        let durable_result = match durable_command_result(result, &holder) {
            Ok(durable_result) => durable_result,
            Err(unfinished) => return Err(UnfinishedCommand::of_result(unfinished)),
        };
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_command_finalization_if_armed(self.inner.consensus.local_node_id())
            .await;
        let execution = match self
            .inner
            .consensus
            .finish_command_execution(
                reference.clone(),
                owner,
                request_digest,
                current_timestamp(),
                durable_result,
            )
            .await
        {
            Ok(execution) => execution,
            Err(error) => {
                let failure = StepFailure::of_report(&error);
                if let ConsensusError::LeadershipLost { observed } = error.current_context() {
                    // The effects applied, but recording their outcome may not have reached the
                    // log before leadership moved, or the leader could not confirm its lease. The
                    // node that leads next finishes the command.
                    let redirect = self.redirect_to_leader(observed.clone()).await;
                    return Err(UnfinishedCommand {
                        result: Box::new(outcome_unknown(
                            OutcomeUnknownCause::LeadershipLost,
                            format!(
                                "{} while command execution reference '{reference}' was being \
                                 finalized; retry it with the same reference to learn its outcome",
                                redirect.leadership_change()
                            ),
                        )),
                        failure,
                    });
                }
                // The cluster refused to record this run's outcome, so the archive the run
                // assembled is never offered: the outcome recorded under the reference, now or
                // later, names another archive. An outcome lost with leadership may have been
                // recorded after all, so that run keeps its archive.
                if result.backup.is_some() {
                    self.inner.retained_backups.release(&reference);
                }
                let message = ConsensusError::report_message(&error);
                let result = self
                    .consensus_error_response(error.current_context(), message)
                    .await;
                return Err(UnfinishedCommand {
                    result: Box::new(result),
                    failure,
                });
            }
        };
        // A restore's archive is read only while its restore applies, so it is released once the
        // restore's outcome is durable. Every other command retains no archive under its reference.
        self.inner.restore_archives.release(&reference);
        self.result_from_finished_execution(&reference, execution)
            .await
            .map_err(UnfinishedCommand::of_result)
    }

    pub(in crate::application) async fn result_from_finished_execution(
        &self,
        reference: &CommandExecutionReference,
        execution: CommandExecution,
    ) -> Result<CommandResult, Box<CommandResult>> {
        match execution.state {
            CommandExecutionState::Applying { .. } => Err(Box::new(outcome_unknown(
                OutcomeUnknownCause::StillApplying,
                format!("command execution reference '{reference}' is still applying"),
            ))),
            CommandExecutionState::Expired => Err(Box::new(expired_reference(reference))),
            CommandExecutionState::Finished {
                outcome_revision,
                result,
                ..
            } => {
                if let Err(error) = self.wait_for_authoritative_revision(outcome_revision).await {
                    return Err(Box::new(outcome_unknown(
                        OutcomeUnknownCause::NotYetAuthoritative,
                        format!(
                            "command execution reference '{reference}' is durable but its result \
                             is not yet authoritative on every live node: {error}"
                        ),
                    )));
                }
                Ok(command_result(*result))
            }
        }
    }

    /// The record of an admitted licensing command, once its leader applied what its predecessors
    /// committed. The command may have ended in an entry applied until then.
    async fn caught_up_execution(
        &self,
        reference: &CommandExecutionReference,
    ) -> Result<CommandExecution, Box<CommandResult>> {
        self.licensing_caught_up().await?;
        self.inner
            .consensus
            .current_command_execution(reference)
            .await
            .ok_or_else(|| Box::new(expired_reference(reference)))
    }

    pub(in crate::application) async fn complete_persistent_command_request(
        &self,
        execution: CommandExecution,
        subscriptions: &mut SessionSubscriptions,
    ) -> CommandResult {
        let execution = if decides_licensing(&execution) {
            match self.caught_up_execution(&execution.reference).await {
                Ok(execution) => execution,
                Err(result) => return unknown_while_applying(&execution.reference, *result),
            }
        } else {
            execution
        };
        let mut result = match &execution.state {
            CommandExecutionState::Applying { .. } => {
                let result =
                    Box::pin(self.execute_persistent_command(&execution, subscriptions)).await;
                let result = self
                    .command_with_transaction_status(result, subscriptions)
                    .await;
                if let CommandDisposition::NotLeader(_) = &result.disposition {
                    unknown_while_applying(&execution.reference, result)
                } else {
                    match self
                        .finish_persistent_command(
                            execution.reference.clone(),
                            execution
                                .owner()
                                .verified("an applying execution retains its owner"),
                            execution
                                .request_digest()
                                .verified("an applying execution retains its request digest"),
                            &result,
                        )
                        .await
                    {
                        Ok(result) => result,
                        Err(result) => *result,
                    }
                }
            }
            CommandExecutionState::Finished { .. } | CommandExecutionState::Expired => {
                match self
                    .result_from_finished_execution(&execution.reference, execution.clone())
                    .await
                {
                    Ok(result) => result,
                    Err(result) => *result,
                }
            }
        };
        self.restore_transaction_binding_for_execution(&execution, &mut result, subscriptions);
        if let Some(CommandExecutionTransactionTarget::Existing { id, .. }) =
            execution.transaction_target()
        {
            self.release_missing_transaction_binding_on_failure(id, &result, subscriptions)
                .await;
        }
        result
    }

    fn restore_transaction_binding_for_execution(
        &self,
        execution: &CommandExecution,
        result: &mut CommandResult,
        subscriptions: &mut SessionSubscriptions,
    ) {
        let Some(target) = execution.transaction_target() else {
            return;
        };
        let Some(transaction) = result.transaction.as_ref() else {
            return;
        };
        let target = target.id();
        if transaction.transaction_id() != target {
            let message = format!(
                "command execution reference '{}' recovered transaction '{}' instead of its \
                 durable target '{target}'",
                execution.reference,
                transaction.transaction_id()
            );
            result.fail(message);
            return;
        }
        if transaction.lifecycle().is_active() {
            self.release_session_transaction_binding(subscriptions);
            self.inner
                .transaction_bindings
                .insert(target.to_string(), subscriptions.session_id.clone());
            subscriptions.bind_transaction(target.to_string());
        } else if subscriptions.transaction_id() == Some(target) {
            self.release_session_transaction_binding(subscriptions);
        }
    }
}

/// Whether an admitted command that still applies decides from the cluster's licensing state.
fn decides_licensing(execution: &CommandExecution) -> bool {
    matches!(
        execution.effect(),
        Some(
            CommandExecutionEffect::ActivateLicense { .. }
                | CommandExecutionEffect::ReleaseLicense { .. }
                | CommandExecutionEffect::RotateLicenseClusterKey { .. }
        )
    )
}

/// The answer to an admitted command whose node stopped acting as the leader before it ended. The
/// command is not refused: the node that leads next resumes it, and its outcome is not known yet.
/// The redirect says whether leadership moved or the lease went unconfirmed. Any other answer stays.
fn unknown_while_applying(
    reference: &CommandExecutionReference,
    result: CommandResult,
) -> CommandResult {
    let CommandDisposition::NotLeader(redirect) = &result.disposition else {
        return result;
    };
    let message = format!(
        "{} while command execution reference '{reference}' was applying; retry it with the same \
         reference to learn its outcome",
        redirect.leadership_change()
    );
    CommandResult {
        diagnostics: result.diagnostics,
        transaction: result.transaction,
        ..CommandResult::new(
            CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::LeadershipLost),
            message,
        )
    }
}

/// How admitting a persistent command's execution reference turned out.
pub(in crate::application) enum CommandAdmission {
    /// This request admitted the reference, and its effects are this request's to run.
    Admitted(CommandExecution),
    /// An earlier request with the same identity admitted it; this one recovers its outcome.
    Existing(CommandExecution),
}

/// An admitted command whose outcome is not known yet, for `cause`.
fn replicated_admission_refusal(
    reference: &CommandExecutionReference,
    error: &ConsensusError,
) -> Option<CommandResult> {
    match error {
        ConsensusError::Conflict(ConsensusConflict::ExecutionReferenceAdmissionRefused {
            refusal: CommandExecutionAdmissionError::Expired,
            ..
        }) => Some(expired_reference(reference)),
        ConsensusError::Conflict(ConsensusConflict::ExecutionReferenceConflict {
            kind, ..
        }) => Some(conflicting_reference(reference, *kind)),
        _ => None,
    }
}

fn outcome_unknown(cause: OutcomeUnknownCause, message: String) -> CommandResult {
    CommandResult {
        diagnostics: vec![CommandDiagnostic::unlocated(message.clone())],
        ..CommandResult::new(CommandDisposition::OutcomeUnknown(cause), message)
    }
}

/// A command outcome that was not recorded: the result a session sees, and what can clear the
/// failure.
pub(in crate::application) struct UnfinishedCommand {
    pub(in crate::application) result: Box<CommandResult>,
    pub(in crate::application) failure: StepFailure,
}

impl UnfinishedCommand {
    /// An outcome left unrecorded by the command's own result rather than by a failed write.
    fn of_result(result: Box<CommandResult>) -> Self {
        let failure = command_failure(&result);
        Self { result, failure }
    }
}

/// What can clear a resumed command's failure that leaves its execution applying: a refusal of
/// this node as leader holds its writes until consensus confirms its lease again or another node
/// leads, and anything else waits for a new input.
fn command_failure(result: &CommandResult) -> StepFailure {
    match &result.disposition {
        CommandDisposition::NotLeader(_)
        | CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::LeadershipLost) => {
            StepFailure::Leadership
        }
        CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::WriteRefused(refusal)) => {
            StepFailure::from(*refusal)
        }
        _ => StepFailure::Inputs,
    }
}

/// Whether another attempt under the same reference must determine the outcome.
fn command_awaits_recovery(result: &CommandResult) -> bool {
    matches!(
        result.disposition,
        CommandDisposition::NotLeader(_)
            | CommandDisposition::OutcomeUnknown(_)
            | CommandDisposition::TransactionDetached { .. }
    )
}

/// A terminal record, or the unchanged disposition that leaves the execution applying. A backup's
/// archive is recorded as retained by `holder`, the node process that ran the command, assembled
/// the archive and records the outcome.
fn durable_command_result(
    result: &CommandResult,
    holder: &ClusterNodeIdentity,
) -> Result<CommandExecutionResult, Box<CommandResult>> {
    let disposition = match &result.disposition {
        CommandDisposition::Completed { already_existed } => {
            CommandExecutionDisposition::Completed {
                already_existed: *already_existed,
            }
        }
        CommandDisposition::Unchanged => CommandExecutionDisposition::Unchanged,
        CommandDisposition::UserAccessSelfTarget(name) => {
            CommandExecutionDisposition::UserAccessSelfTarget { name: name.clone() }
        }
        CommandDisposition::LastEnabledUser => CommandExecutionDisposition::LastEnabledUser,
        CommandDisposition::PreviewStale { expected, current } => {
            CommandExecutionDisposition::PreviewStale(CommandExecutionPreviewStale {
                expected: expected.clone(),
                current: current.clone(),
            })
        }
        CommandDisposition::NotLeader(_)
        | CommandDisposition::OutcomeUnknown(_)
        | CommandDisposition::TransactionDetached { .. } => {
            return Err(Box::new(result.clone()));
        }
        CommandDisposition::Failed
        | CommandDisposition::UserNotFound(_)
        | CommandDisposition::PasswordProfileRefused(_)
        | CommandDisposition::TransactionTakenOver { .. }
        | CommandDisposition::ExecutionReferenceConflict(_)
        | CommandDisposition::ExecutionReferenceExpired => CommandExecutionDisposition::Failed,
    };
    let backup = result
        .backup
        .as_deref()
        .map(|summary| RecordedBackupArchive {
            summary: summary.clone(),
            holder: holder.clone(),
        });
    Ok(CommandExecutionResult {
        disposition,
        message: result.message.clone(),
        diagnostics: result
            .diagnostics
            .iter()
            .map(CommandExecutionDiagnostic::from)
            .collect(),
        statements: result
            .statements
            .iter()
            .map(durable_statement_result)
            .collect(),
        transaction: result.transaction.as_ref().map(durable_transaction_status),
        transaction_admission: result.transaction_admission.clone(),
        backup,
        restore: result.restore.as_deref().cloned(),
        drop_report: result.drop_report.as_deref().cloned(),
        stop_report: result.stop_report.as_deref().cloned(),
        memory_warnings: result.memory_warnings.as_deref().cloned(),
    })
}

fn durable_transaction_status(status: &TransactionStatus) -> CommandExecutionTransactionStatus {
    CommandExecutionTransactionStatus {
        transaction_id: status.transaction_id().to_string(),
        domain: status.domain().clone(),
        lifecycle: status.lifecycle().clone(),
        accepted_operations: status.accepted_operations(),
        applied_operations: status.applied_operations(),
    }
}

fn password_target_missing(name: UserName) -> CommandResult {
    user_target_missing(name)
}

fn user_target_missing(name: UserName) -> CommandResult {
    let mut result = command_error(format!("user '{}' does not exist", name.as_str()));
    result.disposition = CommandDisposition::UserNotFound(name);
    result
}

fn user_access_self_target(name: UserName, is_delete: bool) -> CommandResult {
    let action = if is_delete { "delete" } else { "disable" };
    let mut result = command_error(format!("user '{}' cannot {action} itself", name.as_str()));
    result.disposition = CommandDisposition::UserAccessSelfTarget(name);
    result
}

fn last_enabled_user(is_delete: bool) -> CommandResult {
    let action = if is_delete { "delete" } else { "disable" };
    let mut result = command_error(format!("cannot {action} the last enabled cluster user"));
    result.disposition = CommandDisposition::LastEnabledUser;
    result
}

fn command_result(result: CommandExecutionResult) -> CommandResult {
    let disposition = match result.disposition {
        CommandExecutionDisposition::Completed { already_existed } => {
            CommandDisposition::Completed { already_existed }
        }
        CommandExecutionDisposition::Unchanged => CommandDisposition::Unchanged,
        CommandExecutionDisposition::Failed => CommandDisposition::Failed,
        CommandExecutionDisposition::UserAccessSelfTarget { name } => {
            CommandDisposition::UserAccessSelfTarget(name)
        }
        CommandExecutionDisposition::LastEnabledUser => CommandDisposition::LastEnabledUser,
        // A refused commit is recorded with both previews. Restoring the typed disposition is what
        // lets a recovered outcome tell a client to read the transaction again rather than only
        // that its commit failed.
        CommandExecutionDisposition::PreviewStale(stale) => CommandDisposition::PreviewStale {
            expected: stale.expected,
            current: stale.current,
        },
    };
    let transaction = match result.transaction {
        Some(status) => Some(
            TransactionStatus::new(
                status.transaction_id,
                status.domain,
                status.lifecycle,
                status.accepted_operations,
                status.applied_operations,
            )
            .assured(
                "a recorded status was written from a status that held its applied operations to \
                 its accepted ones",
            ),
        ),
        None => None,
    };
    CommandResult {
        diagnostics: result
            .diagnostics
            .iter()
            .map(CommandDiagnostic::from)
            .collect(),
        statements: result
            .statements
            .into_iter()
            .map(statement_result)
            .collect(),
        transaction,
        transaction_admission: result.transaction_admission,
        backup: result.backup.map(|archive| Box::new(archive.summary)),
        restore: result.restore.map(Box::new),
        drop_report: result.drop_report.map(Box::new),
        stop_report: result.stop_report.map(Box::new),
        memory_warnings: result.memory_warnings.map(Box::new),
        ..CommandResult::new(disposition, result.message)
    }
}

fn durable_statement_result(result: &CommandResult) -> CommandExecutionStatementResult {
    let disposition = match result.disposition {
        CommandDisposition::Completed { already_existed } => {
            CommandExecutionStatementDisposition::Completed { already_existed }
        }
        _ => CommandExecutionStatementDisposition::Failed,
    };
    CommandExecutionStatementResult {
        disposition,
        message: result.message.clone(),
        diagnostics: result
            .diagnostics
            .iter()
            .map(CommandExecutionDiagnostic::from)
            .collect(),
    }
}

fn statement_result(result: CommandExecutionStatementResult) -> CommandResult {
    let disposition = match result.disposition {
        CommandExecutionStatementDisposition::Completed { already_existed } => {
            CommandDisposition::Completed { already_existed }
        }
        CommandExecutionStatementDisposition::Failed => CommandDisposition::Failed,
    };
    CommandResult {
        diagnostics: result
            .diagnostics
            .iter()
            .map(CommandDiagnostic::from)
            .collect(),
        ..CommandResult::new(disposition, result.message)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::BTreeMap;

    #[cfg(feature = "testing")]
    use nervix_consensus::{ConsensusTestProbe, StorageBoundary};
    use nervix_models::{
        AwaitingMemory, ClusterNodeName, CreateStatement, CreateUser, DiscardedWork,
        DiscardedWorkKind, DomainStopReport, DropReport, ImpactPlanningBasis, MemoryWarnings,
        ModelKind, ModelName, NodeRef, NodeStopReport, PlanBasis, PlannedMemory, ResetWasmState,
        StateBranchSelection, StopCutKind, StopCuts, StopEnding, StopReport, StopRequestId,
        TransactionLifecycle, TransactionOperationAdmission, TransactionOperationNumber,
        TransactionPosition, TransactionPreviewIdentity, WasmProcessorName,
    };
    use nervix_recovery::Discarded as _;

    use super::*;
    use crate::application::{
        maintenance::{ApplyingRefusal, FatalCause},
        test_fixtures::{TestService, build_test_service, test_execution_reference},
    };
    #[cfg(feature = "testing")]
    use crate::{
        application::{
            subscription::SessionSubscriptions,
            test_fixtures::{build_test_service_with_probe, test_command_request},
        },
        captured_logs::CapturedLogs,
    };

    fn domain() -> DomainName {
        DomainName::parse("default").assured("the test domain is an identifier-shaped literal")
    }

    #[nervix_primitives::test]
    async fn completion_projection_keeps_admission_refusals_at_zero() {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(false).await;
        let reference = test_execution_reference();
        let execution = CommandExecution {
            reference: reference.clone(),
            state: CommandExecutionState::Expired,
        };
        let result = service
            .result_from_finished_execution(&reference, execution)
            .await;
        let metrics = service.inner.runtime.metrics().prometheus_text();
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");

        let result = result.expect_err("an expired completion snapshot refuses result recovery");
        assert_eq!(
            result.disposition,
            CommandDisposition::ExecutionReferenceExpired
        );
        let refusals = metrics
            .lines()
            .find(|line| {
                line.starts_with("nervix_command_execution_admission_refusals_total{")
                    && line.contains("reason=\"expired\"")
            })
            .verified("registration initializes the expired refusal child")
            .split_whitespace()
            .last()
            .verified("a Prometheus counter sample has a value")
            .parse::<u64>()
            .assured("the refusal counter is an unsigned integer");
        assert_eq!(refusals, 0);
    }

    /// The node process a test's command finishes on.
    fn holder() -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            nervix_models::ClusterNodeName::parse("node-2")
                .assured("the test node is an identifier-shaped literal"),
            nervix_models::ClusterNodeIncarnation::new(7),
        )
    }

    fn preview(position: usize, basis: u8) -> TransactionPreviewIdentity {
        TransactionPreviewIdentity {
            transaction_id: "transaction-1".to_string(),
            position: TransactionPosition::new(position),
            planning_basis: ImpactPlanningBasis::new([basis; 32]),
        }
    }

    fn persistent_user_operation(password: &str) -> SessionCommandOperation {
        let statement = Statement::CreateUser(CreateStatement::new(
            CreateUser {
                labels: nervix_models::EntityLabels::default(),
                name: UserName::parse("operator")
                    .assured("the test user name is an identifier-shaped literal"),
                password: password.to_string(),
            },
            false,
        ));
        SessionCommandOperation::Execute(PendingSessionCommand {
            request_reference: CommandExecutionReference::parse("request.0")
                .assured("the test command reference is an identifier-shaped literal"),
            expected_transaction_position: None,
            source: "CREATE USER operator WITH PASSWORD 'secret'".to_string(),
            statement: ClientStatement::Server(statement),
            domain: None,
        })
    }

    fn backup_request_digest(backup: Backup, selected_domain: DomainName) -> [u8; 32] {
        let operation = SessionCommandOperation::Execute(PendingSessionCommand {
            request_reference: CommandExecutionReference::parse("backup.request")
                .assured("the test reference is valid"),
            expected_transaction_position: None,
            source: backup.to_canonical_plexus(),
            statement: ClientStatement::Server(Statement::Backup(backup)),
            domain: Some(selected_domain.clone()),
        });
        PersistentCommandRequest::from_operations(&[operation], Some(&selected_domain))
            .assured("backup semantics encode")
            .assured("the backup is persistent")
            .digest
    }

    fn reset_request(selected_domain: &DomainName) -> PersistentCommandRequest {
        let statement = Statement::ResetWasmState(ResetWasmState {
            processor: WasmProcessorName::parse("counter")
                .assured("the test processor name is an identifier-shaped literal"),
            scope: StateBranchSelection::AllBranches,
        });
        let source = statement
            .to_canonical_plexus()
            .assured("an all-branches reset has a canonical rendering");
        let operation = SessionCommandOperation::Execute(PendingSessionCommand {
            request_reference: CommandExecutionReference::parse("reset.request")
                .assured("the test reference is valid"),
            expected_transaction_position: None,
            source,
            statement: ClientStatement::Server(statement),
            domain: Some(selected_domain.clone()),
        });
        PersistentCommandRequest::from_operations(&[operation], Some(selected_domain))
            .assured("reset semantics encode")
            .assured("a reset is persistent")
    }

    /// A reset names no domain, so the session's active domain alone tells two resets of
    /// same-named processors apart: a reused reference from another domain is another request.
    #[test]
    fn reset_request_identity_binds_the_active_domain() {
        let tenant = DomainName::parse("tenant").assured("the selected domain is valid");
        let expected = reset_request(&domain());
        assert_eq!(expected.domain, Some(domain()));
        assert_eq!(reset_request(&domain()).digest, expected.digest);
        let other = reset_request(&tenant);
        assert_eq!(other.domain, Some(tenant));
        assert_ne!(other.digest, expected.digest);
    }

    #[test]
    fn backup_request_identity_binds_capture_inputs_and_selected_domain() {
        let backup = Backup {
            scope: BackupScope::Cluster,
            destination: "cluster.nvxb".to_string(),
            resources: BackupResources::Included,
            capture: BackupCapture::Quiesced {
                timeout: Some(Duration::from_secs(30)),
            },
        };
        let expected = backup_request_digest(backup.clone(), domain());
        let mut alternate = backup.clone();
        alternate.destination = "another-directory/recovered.nvxb".to_string();
        assert_eq!(backup_request_digest(alternate, domain()), expected);
        let another_domain = DomainName::parse("tenant").assured("the selected domain is valid");
        assert_ne!(
            backup_request_digest(backup.clone(), another_domain.clone()),
            expected
        );
        let mut alternate = backup.clone();
        alternate.resources = BackupResources::Omitted;
        assert_ne!(backup_request_digest(alternate, domain()), expected);
        for scope in [
            BackupScope::Domain(None),
            BackupScope::Domain(Some(another_domain)),
        ] {
            let mut alternate = backup.clone();
            alternate.scope = scope;
            assert_ne!(backup_request_digest(alternate, domain()), expected);
        }
        for capture in [
            BackupCapture::Live,
            BackupCapture::ConfigurationOnly,
            BackupCapture::Quiesced { timeout: None },
            BackupCapture::Quiesced {
                timeout: Some(Duration::from_secs(31)),
            },
        ] {
            let mut alternate = backup.clone();
            alternate.capture = capture;
            assert_ne!(backup_request_digest(alternate, domain()), expected);
        }
    }

    #[test]
    fn replicated_admission_refusals_keep_their_typed_dispositions() {
        let reference = CommandExecutionReference::parse("reference.admission")
            .assured("the test reference is an identifier-shaped literal");
        let expired =
            ConsensusError::Conflict(ConsensusConflict::ExecutionReferenceAdmissionRefused {
                reference: reference.clone(),
                refusal: CommandExecutionAdmissionError::Expired,
            });
        assert_eq!(
            replicated_admission_refusal(&reference, &expired).map(|result| result.disposition),
            Some(CommandDisposition::ExecutionReferenceExpired)
        );

        let conflict = ConsensusError::Conflict(ConsensusConflict::ExecutionReferenceConflict {
            reference: reference.clone(),
            kind: CommandExecutionRequestConflict::Content,
        });
        assert_eq!(
            replicated_admission_refusal(&reference, &conflict).map(|result| result.disposition),
            Some(CommandDisposition::ExecutionReferenceConflict(
                CommandExecutionRequestConflict::Content,
            ))
        );

        let unrelated = ConsensusError::Conflict(ConsensusConflict::ClusterParameterInputsChanged);
        assert!(replicated_admission_refusal(&reference, &unrelated).is_none());
    }

    #[nervix_primitives::test]
    async fn command_execution_owner_entry_survives_a_waiter_and_leaves_with_its_last_guard() {
        let owners = CommandExecutionOwners::default();
        let reference = CommandExecutionReference::parse("request.owners")
            .assured("the test command reference is an identifier-shaped literal");
        let first = owners.lock(reference.clone()).await;
        let late_lock = owners.lock_for(&reference);
        let waiter_lock = late_lock.clone();
        let waiter = nervix_primitives::task::spawn(async move {
            let guard = waiter_lock.mutex.clone().lock_owned().await;
            (waiter_lock, guard)
        });

        drop(first);
        let (lock, guard) = waiter
            .await
            .assured("the command execution lock waiter does not panic");
        let second = CommandExecutionOwnerGuard {
            _guard: guard,
            _lock: lock,
        };
        drop(late_lock);
        assert_eq!(owners.len(), 1);

        drop(second);
        assert_eq!(owners.len(), 0);
    }

    #[test]
    fn activation_request_identity_omits_the_credential_and_keeps_the_activation_kind() {
        let request = |kind, key: &str| {
            let statement = Statement::ActivateLicense(nervix_models::ActivateLicense {
                kind,
                license_key: key.to_owned(),
            });
            let operation = SessionCommandOperation::Execute(PendingSessionCommand {
                request_reference: CommandExecutionReference::parse("activation.request")
                    .assured("the reference is valid"),
                expected_transaction_position: None,
                source: "ACTIVATE LICENSE".to_owned(),
                statement: ClientStatement::Server(statement),
                domain: None,
            });
            PersistentCommandRequest::from_operations(&[operation], None)
                .assured("activation semantics encode")
                .assured("activation is persistent")
        };
        let first = request(nervix_models::ActivationKind::Persistent, "first-secret");
        let retry = request(nervix_models::ActivationKind::Persistent, "changed-secret");
        let ephemeral = request(nervix_models::ActivationKind::Ephemeral, "first-secret");
        assert_eq!(first.digest, retry.digest);
        assert_ne!(first.digest, ephemeral.digest);
        assert_eq!(first.domain, None);
    }

    #[test]
    fn unqueueable_user_creation_keeps_only_the_refusal_and_following_operation() {
        let operation = SessionCommandOperation::Queue(PendingSessionCommand {
            request_reference: CommandExecutionReference::parse("transaction.request")
                .assured("the reference is valid"),
            expected_transaction_position: Some(0),
            source: "CREATE USER operator WITH PASSWORD 'fixture-password'".to_owned(),
            statement: ClientStatement::Server(Statement::CreateUser(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: UserName::parse("operator").assured("the name is valid"),
                    password: "fixture-password".to_owned(),
                },
                false,
            ))),
            domain: Some(domain()),
        });
        let request = PersistentCommandRequest::transaction(
            &[
                operation,
                SessionCommandOperation::Commit {
                    expected_preview: None,
                },
            ],
            domain(),
            "BEGIN; CREATE USER operator WITH PASSWORD 'fixture-password'; COMMIT",
            None,
            CommandExecutionTransactionTarget::New {
                id: "fixture".to_owned(),
                activity: nervix_consensus::TransactionActivity::from_timeout(
                    Timestamp::from_unix_nanos(1),
                    Duration::from_secs(30),
                ),
            },
        )
        .assured("the request preserves the transaction prefix and its refusal");
        let PersistentCommandRequestBody::Transaction(request) = request.body else {
            panic!("the request is a transaction")
        };
        assert_eq!(
            request.operations,
            vec![
                CommandExecutionTransactionOperation::RefuseUnqueueable {
                    statement_label: "CREATE USER".to_owned()
                },
                CommandExecutionTransactionOperation::Commit {
                    expected_preview: None
                },
            ]
        );
    }

    /// `START` and `STOP` queued in a transaction keep only their typed refusals, after the
    /// statements queued before them and before the operations that follow.
    #[test]
    fn queued_start_and_stop_keep_only_their_lifecycle_refusals() {
        let queued = |position: usize, source: &str, statement: Statement| {
            SessionCommandOperation::Queue(PendingSessionCommand {
                request_reference: CommandExecutionReference::parse(format!(
                    "transaction.request.{position}"
                ))
                .assured("the reference is valid"),
                expected_transaction_position: Some(position),
                source: source.to_owned(),
                statement: ClientStatement::Server(statement),
                domain: Some(domain()),
            })
        };
        let resource = Statement::CreateResource(CreateStatement::new(
            nervix_models::CreateResource {
                identifier: nervix_models::ResourceName::parse("bundle")
                    .assured("the resource name is valid"),
                labels: nervix_models::EntityLabels::default(),
            },
            false,
        ));
        let request = PersistentCommandRequest::transaction(
            &[
                queued(0, "CREATE RESOURCE bundle", resource.clone()),
                queued(
                    1,
                    "START",
                    Statement::StartDomain(nervix_models::StartDomain {
                        start: nervix_models::DomainStartPoint::Resume,
                    }),
                ),
                queued(
                    2,
                    "STOP",
                    Statement::StopDomain(nervix_models::StopDomain::default()),
                ),
                SessionCommandOperation::Commit {
                    expected_preview: None,
                },
            ],
            domain(),
            "BEGIN; CREATE RESOURCE bundle; START; STOP; COMMIT",
            None,
            CommandExecutionTransactionTarget::New {
                id: "fixture".to_owned(),
                activity: nervix_consensus::TransactionActivity::from_timeout(
                    Timestamp::from_unix_nanos(1),
                    Duration::from_secs(30),
                ),
            },
        )
        .assured("the request preserves the transaction prefix and its refusals");
        let PersistentCommandRequestBody::Transaction(request) = request.body else {
            panic!("the request is a transaction")
        };
        assert_eq!(
            request.operations,
            vec![
                CommandExecutionTransactionOperation::Queue(Box::new(
                    nervix_consensus::TransactionStatementRequest {
                        request_reference: CommandExecutionReference::parse(
                            "transaction.request.0"
                        )
                        .assured("the reference is valid"),
                        expected_position: 0,
                        source: "CREATE RESOURCE bundle".to_owned(),
                        statement: resource,
                    }
                )),
                CommandExecutionTransactionOperation::RefuseDomainLifecycle {
                    command: nervix_models::DomainLifecycleCommand::Start
                },
                CommandExecutionTransactionOperation::RefuseDomainLifecycle {
                    command: nervix_models::DomainLifecycleCommand::Stop
                },
                CommandExecutionTransactionOperation::Commit {
                    expected_preview: None
                },
            ]
        );
        let answer = TransactionQueueRefusal::DomainLifecycle {
            command: nervix_models::DomainLifecycleCommand::Stop,
        }
        .answer();
        assert!(!answer.succeeded());
        assert_eq!(
            answer.message,
            "STOP cannot be queued in a transaction; START and STOP run on their own, after COMMIT"
        );
    }

    #[test]
    fn durable_transaction_preparation_rejects_credentials_before_retaining_a_body() {
        let statements = [
            Statement::ActivateLicense(nervix_models::ActivateLicense {
                kind: nervix_models::ActivationKind::Persistent,
                license_key: "fixture-secret".to_owned(),
            }),
            Statement::RefreshLicense(nervix_models::RefreshLicense),
        ];
        for statement in statements {
            let operation = SessionCommandOperation::Queue(PendingSessionCommand {
                request_reference: CommandExecutionReference::parse("transaction.request")
                    .assured("the reference is valid"),
                expected_transaction_position: Some(0),
                source: "fixture credential must stay local".to_owned(),
                statement: ClientStatement::Server(statement),
                domain: Some(domain()),
            });
            let result = PersistentCommandRequest::transaction(
                &[operation],
                domain(),
                "fixture query",
                Some(0),
                CommandExecutionTransactionTarget::Existing {
                    id: "fixture".to_owned(),
                    activity: nervix_consensus::TransactionActivity::from_timeout(
                        Timestamp::from_unix_nanos(1),
                        Duration::from_secs(30),
                    ),
                },
            );
            let Err(error) = result else {
                panic!("cluster licensing cannot enter a domain transaction")
            };
            assert!(matches!(
                error.current_context(),
                PersistentCommandRequestError::UnqueueableStatement { .. }
            ));
        }
    }

    #[test]
    fn persistent_request_digest_omits_user_password_and_rejects_multiple_effects() {
        let first = PersistentCommandRequest::from_operations(
            &[persistent_user_operation("first-secret")],
            Some(&domain()),
        )
        .assured("the test statement has serializable semantics")
        .assured("the test includes one persistent statement");
        let retried = PersistentCommandRequest::from_operations(
            &[persistent_user_operation("changed-secret")],
            Some(&domain()),
        )
        .assured("the test statement has serializable semantics")
        .assured("the test includes one persistent statement");

        assert_eq!(first.digest, retried.digest);

        let duplicate = PersistentCommandRequest::from_operations(
            &[
                persistent_user_operation("first-secret"),
                persistent_user_operation("first-secret"),
            ],
            Some(&domain()),
        );
        let error = match duplicate {
            Ok(_) => panic!("two persistent effects must be rejected"),
            Err(error) => error,
        };
        assert!(matches!(
            error.current_context(),
            PersistentCommandRequestError::MultiplePersistentStatements
        ));
    }

    #[test]
    fn durable_command_results_preserve_statements_diagnostics_and_transaction_status() {
        let admission = TransactionOperationAdmission {
            operation: TransactionOperationNumber::from_index(1)
                .assured("the second operation is addressable"),
            preview: preview(2, 7),
        };
        let successful_statement = CommandResult {
            diagnostics: vec![CommandDiagnostic {
                message: "success detail".to_string(),
                span: Some(2..7),
            }],
            ..CommandResult::new(
                CommandDisposition::Completed {
                    already_existed: true,
                },
                "created schema".to_string(),
            )
        };
        let failed_statement = CommandResult {
            diagnostics: vec![CommandDiagnostic::unlocated("failure detail".to_string())],
            ..CommandResult::new(CommandDisposition::Failed, "invalid relay".to_string())
        };
        let transaction = TransactionStatus::new(
            "command.request".to_string(),
            domain(),
            TransactionLifecycle::Failed {
                failing_operation: TransactionOperationNumber::from_index(0)
                    .assured("the first operation is addressable"),
                error: "retained detail".to_string(),
            },
            TransactionPosition::new(3),
            2,
        )
        .assured("two applied operations fit three accepted ones");
        let result = CommandResult {
            diagnostics: vec![CommandDiagnostic {
                message: "commit detail".to_string(),
                span: Some(0..9),
            }],
            statements: vec![successful_statement, failed_statement],
            transaction: Some(transaction),
            transaction_admission: Some(admission),
            ..CommandResult::new(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "committed".to_string(),
            )
        };

        let restored = command_result(
            durable_command_result(&result, &holder())
                .assured("the command has a terminal outcome"),
        );

        assert_eq!(restored, result);
    }

    #[test]
    fn a_completed_backup_records_the_node_process_that_retains_its_archive() {
        let summary = nervix_models::BackupArchiveSummary {
            total_bytes: std::num::NonZeroU64::new(4096).assured("4096 is not zero"),
            digest: nervix_models::ArchiveDigest::from_bytes([3; 32]),
            captured_at: Timestamp::from_unix_nanos(1_000),
            retained_until: Timestamp::from_unix_nanos(2_000),
            resources: BackupResources::Included,
            users: Some(1),
            domains: Vec::new(),
        };
        let result = CommandResult {
            backup: Some(Box::new(summary.clone())),
            ..CommandResult::new(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "backed up the cluster".to_string(),
            )
        };

        let durable = durable_command_result(&result, &holder())
            .assured("a completed backup has a terminal outcome");

        assert_eq!(
            durable.backup,
            Some(RecordedBackupArchive {
                summary,
                holder: holder(),
            })
        );
        assert_eq!(command_result(durable), result);
    }

    #[test]
    fn the_reports_of_a_drop_and_a_stop_and_memory_warnings_survive_the_durable_record() {
        let reorderer = NodeRef::new(
            ModelKind::Reorderer,
            ModelName::parse("held").assured("the test entity name is valid"),
        );
        let mut drop_report = DropReport::of([reorderer.clone()]);
        drop_report.add(DiscardedWork {
            entity_kind: reorderer.kind,
            entity: reorderer.identifier.clone(),
            kind: DiscardedWorkKind::HeldRows,
            items: 12,
        });
        drop_report.unreported.insert(
            ClusterNodeName::parse("node-3").assured("the test cluster node name is valid"),
        );
        let stop_report = StopReport {
            domain: domain(),
            ending: StopEnding::Enforced {
                by: StopRequestId::Operator(test_execution_reference()),
            },
            teardown: DomainStopReport {
                nodes: BTreeMap::from([(
                    ClusterNodeName::parse("node-1").assured("the test cluster node name is valid"),
                    NodeStopReport::Reported {
                        cuts: {
                            let mut cuts = StopCuts::default();
                            cuts.add(reorderer.clone(), StopCutKind::ReordererRows, 3);
                            cuts.add(reorderer.clone(), StopCutKind::NodeWorkInMotion, 1);
                            cuts
                        },
                    },
                )]),
            },
        };
        let memory_warnings = MemoryWarnings {
            awaiting: vec![AwaitingMemory {
                node: reorderer,
                planned: PlannedMemory::AtLeast(12),
                basis: PlanBasis::Maximum,
            }],
            ..MemoryWarnings::default()
        };
        let completed = || {
            CommandResult::new(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "the answer's text".to_string(),
            )
        };
        for result in [
            CommandResult {
                drop_report: Some(Box::new(drop_report)),
                ..completed()
            },
            CommandResult {
                stop_report: Some(Box::new(stop_report)),
                ..completed()
            },
            CommandResult {
                memory_warnings: Some(Box::new(memory_warnings)),
                ..completed()
            },
            completed(),
        ] {
            let durable = durable_command_result(&result, &holder())
                .assured("a completed command has a terminal outcome");

            assert_eq!(durable.drop_report.as_ref(), result.drop_report.as_deref());
            assert_eq!(durable.stop_report.as_ref(), result.stop_report.as_deref());
            assert_eq!(
                durable.memory_warnings.as_ref(),
                result.memory_warnings.as_deref()
            );
            assert_eq!(command_result(durable), result);
        }
    }

    #[test]
    fn an_unknown_command_outcome_remains_unfinished() {
        for cause in [
            OutcomeUnknownCause::LeadershipLost,
            OutcomeUnknownCause::StillApplying,
            OutcomeUnknownCause::WriteRefused(ApplyingRefusal::LogFull),
            OutcomeUnknownCause::NotYetAuthoritative,
        ] {
            let result = outcome_unknown(cause, "the admitted command needs recovery".to_string());
            assert!(command_awaits_recovery(&result));
            assert_eq!(
                durable_command_result(&result, &holder()),
                Err(Box::new(result))
            );
        }
    }

    #[test]
    fn a_command_kept_applying_by_a_refused_write_waits_for_what_clears_the_refusal() {
        let cases = [
            (OutcomeUnknownCause::StillApplying, StepFailure::Inputs),
            (
                OutcomeUnknownCause::WriteRefused(ApplyingRefusal::LogFull),
                StepFailure::LogRoom,
            ),
            (
                OutcomeUnknownCause::WriteRefused(ApplyingRefusal::Fatal(FatalCause::Storage)),
                StepFailure::Fatal(FatalCause::Storage),
            ),
            (
                OutcomeUnknownCause::WriteRefused(ApplyingRefusal::Fatal(
                    FatalCause::BrokenInvariant,
                )),
                StepFailure::Fatal(FatalCause::BrokenInvariant),
            ),
            (OutcomeUnknownCause::LeadershipLost, StepFailure::Leadership),
        ];
        for (cause, expected) in cases {
            let result =
                outcome_unknown(cause, "the admitted command is still applying".to_string());
            assert_eq!(
                command_failure(&result),
                expected,
                "a resumed command left {cause:?}"
            );
        }
    }

    #[test]
    fn routing_results_leave_the_admitted_command_applying() {
        for disposition in [
            CommandDisposition::NotLeader(
                crate::application::command_result::LeaderRedirect::NoLeader,
            ),
            CommandDisposition::NotLeader(
                crate::application::command_result::LeaderRedirect::UnconfirmedLease { term: 2 },
            ),
            CommandDisposition::TransactionDetached {
                transaction_id: "transaction-1".to_string(),
            },
        ] {
            let result = CommandResult::new(disposition, "not finished".to_string());
            assert!(command_awaits_recovery(&result));
            assert_eq!(
                durable_command_result(&result, &holder()),
                Err(Box::new(result))
            );
        }
    }

    #[test]
    fn a_recovered_stale_commit_still_reports_both_previews() {
        let result = CommandResult::new(
            CommandDisposition::PreviewStale {
                expected: preview(1, 3),
                current: preview(1, 9),
            },
            "transaction 'transaction-1' was planned from different inputs".to_string(),
        );

        let restored = command_result(
            durable_command_result(&result, &holder())
                .assured("the refused commit has a terminal outcome"),
        );

        assert_eq!(restored, result);
    }

    /// A failed reclamation of retained command history reports the proposal's whole cause chain,
    /// so an operator can tell a storage failure from a refused proposal, and keeps the history for
    /// a later pass.
    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn a_failed_command_history_reclamation_reports_its_whole_cause_chain() {
        let probe = ConsensusTestProbe::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_probe(true, probe.clone()).await;
        let mut subscriptions = SessionSubscriptions::new();
        let request = test_command_request("CREATE SCHEMA reclaimed ( user_id U32 )", "default");
        let reference = request.execution_reference.clone();
        let created = service.test_command(request, &mut subscriptions).await;
        assert!(
            created.succeeded(),
            "the persistent command finishes: {created:?}"
        );
        // A pass past this instant by the retry validity finds the command's history due.
        let finished_before = current_timestamp();
        let due = finished_before
            .checked_add(service.command_execution_policy().retry_validity())
            .assured("the fixture's retry validity keeps the instant representable");
        probe.storage_fault().fail_next(
            "reclaim-command-executions".to_string(),
            StorageBoundary::BeforeCommit,
        );

        let logs = CapturedLogs::default();
        // `#[nervix_primitives::test]` runs the whole future on the calling thread, so the
        // thread-local default the guard installs stays in force across the await.
        let guard = tracing::subscriber::set_default(logs.subscriber());
        service.run_leader_pass_at(due).await;
        drop(guard);
        let logs = logs.contents();

        // Read the reclamation's own report: the consensus engine also logs the fault it met.
        let warning = logs
            .lines()
            .find(|line| line.contains("failed to reclaim retained command execution history"));
        let Some(warning) = warning else {
            panic!("the failed reclamation must be reported: {logs}");
        };
        assert!(
            warning.contains("error=consensus storage failed: "),
            "the report must carry the reclamation's cause, not only its outermost context: \
             {warning}"
        );
        assert!(
            warning.contains("injected consensus storage failure"),
            "the report must reach the storage failure beneath the reclamation: {warning}"
        );
        assert!(
            service
                .inner
                .consensus
                .current_command_execution(&reference)
                .await
                .is_some(),
            "a reclamation that was not recorded keeps the command's history"
        );

        subscriptions.stop_all().await;
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}
