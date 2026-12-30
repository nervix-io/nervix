//! The outcomes of commands and transaction attachment.

use error_stack::Report;
use flatbuffers::WIPOffset;
use nervix_models::{
    BackupArchiveSummary, CommandExecutionReference, DropReport, MemoryWarnings,
    ResourceDescription, RestoreReport, StateChangeReport, StopReport, SyncReport,
    TransactionInspection, TransactionOperationAdmission, TransactionPreviewIdentity,
    TransactionStatus,
};

use crate::{
    backup::{decode_backup_archive, encode_backup_archive},
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    command_reads::{decode_command_reads, encode_command_reads},
    command_reports::{decode_command_reports, encode_command_reports},
    common::{Diagnostic, LeaderRedirect, OutcomeOrigin},
    restore::{decode_restore_report, encode_restore_report},
    transaction::{
        decode_operation_number, decode_preview_identity, decode_transaction_status,
        encode_operation_number, encode_preview_identity, encode_transaction_status,
    },
    wire,
};

/// Why a command's authoritative outcome is not known yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnknownOutcomeCause {
    /// After the command was durably admitted, or while its admission was being decided,
    /// leadership moved or the leader could not confirm its lease and may still lead.
    LeadershipLost,
    /// The command is durably admitted and still applying.
    StillApplying,
    /// The node is establishing live policy or waiting for a finished command's outcome to
    /// become authoritative on every live node.
    NotYetAuthoritative,
}

wire_enum!(ALL_UNKNOWN_OUTCOME_CAUSES: UnknownOutcomeCause => wire::UnknownOutcomeCause {
    LeadershipLost,
    StillApplying,
    NotYetAuthoritative,
});

/// How a reused execution reference differs from the command it already identifies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExecutionReferenceConflict {
    Content,
    Domain,
    Owner,
    Position,
}

wire_enum!(ALL_EXECUTION_REFERENCE_CONFLICTS: ExecutionReferenceConflict => wire::ExecutionReferenceConflictKind {
    Content,
    Domain,
    Owner,
    Position,
});

/// How an entered password failed the shared profile, without including its value or size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PasswordProfileRefusal {
    TooShort,
    TooLong,
}

wire_enum!(ALL_PASSWORD_PROFILE_REFUSALS: PasswordProfileRefusal => wire::PasswordProfileRefusal {
    TooShort,
    TooLong,
});

/// What became of a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandDisposition {
    Completed {
        /// The statement found the entity it creates already present and changed nothing.
        already_existed: bool,
    },
    /// The command was permitted and succeeded because the target already had the requested state.
    Unchanged,
    /// The command failed definitively; the outcome's message and diagnostics say why.
    Failed,
    UserNotFound(nervix_models::UserName),
    PasswordProfileRefused(PasswordProfileRefusal),
    UserAccessSelfTarget(nervix_models::UserName),
    LastEnabledUser,
    NotLeader(LeaderRedirect),
    /// The serving leader holds no binding for the session's transaction. Attach it again and
    /// retry.
    TransactionDetached {
        transaction_id: String,
    },
    /// Another session attached the transaction this session was bound to.
    TransactionTakenOver {
        transaction_id: String,
    },
    /// The command was durably admitted and its outcome is not known yet. Retry with the same
    /// execution reference to recover it.
    OutcomeUnknown(UnknownOutcomeCause),
    /// The execution reference already identifies a different command.
    ExecutionReferenceConflict(ExecutionReferenceConflict),
    /// The execution reference aged out of execution history; its outcome can no longer be
    /// recovered and the command was not executed again.
    ExecutionReferenceExpired,
    /// The COMMIT expected a preview that no longer describes the transaction. Nothing applied and
    /// the transaction stays open.
    PreviewStale {
        expected: TransactionPreviewIdentity,
        current: TransactionPreviewIdentity,
    },
}

impl CommandDisposition {
    fn encode(
        &self,
        encoder: &mut Encoder<'_>,
    ) -> Result<EncodedUnion<wire::CommandDisposition>, Report<WireEncodeError>> {
        let union = match self {
            Self::Completed { already_existed } => EncodedUnion::new(
                wire::CommandDisposition::CommandCompleted,
                encode_completed(encoder, *already_existed),
            ),
            Self::Unchanged => EncodedUnion::new(
                wire::CommandDisposition::CommandUnchanged,
                wire::CommandUnchanged::create(encoder.fbb(), &wire::CommandUnchangedArgs {}),
            ),
            Self::Failed => EncodedUnion::new(
                wire::CommandDisposition::RequestFailed,
                wire::RequestFailed::create(encoder.fbb(), &wire::RequestFailedArgs {}),
            ),
            Self::UserNotFound(user) => {
                let name = encoder.text("UserNotFound.name", user.as_str())?;
                let missing = wire::UserNotFound::create(
                    encoder.fbb(),
                    &wire::UserNotFoundArgs { name: Some(name) },
                );
                EncodedUnion::new(wire::CommandDisposition::UserNotFound, missing)
            }
            Self::PasswordProfileRefused(refusal) => {
                let profile = wire::PasswordProfileRefused::create(
                    encoder.fbb(),
                    &wire::PasswordProfileRefusedArgs {
                        reason: Some((*refusal).into()),
                    },
                );
                EncodedUnion::new(wire::CommandDisposition::PasswordProfileRefused, profile)
            }
            Self::UserAccessSelfTarget(user) => {
                let name = encoder.text("UserAccessSelfTarget.name", user.as_str())?;
                let self_target = wire::UserAccessSelfTarget::create(
                    encoder.fbb(),
                    &wire::UserAccessSelfTargetArgs { name: Some(name) },
                );
                EncodedUnion::new(wire::CommandDisposition::UserAccessSelfTarget, self_target)
            }
            Self::LastEnabledUser => EncodedUnion::new(
                wire::CommandDisposition::LastEnabledUser,
                wire::LastEnabledUser::create(encoder.fbb(), &wire::LastEnabledUserArgs {}),
            ),
            Self::NotLeader(redirect) => EncodedUnion::new(
                wire::CommandDisposition::LeaderRedirect,
                redirect.encode(encoder)?,
            ),
            Self::TransactionDetached { transaction_id } => {
                let transaction_id =
                    encoder.text("TransactionDetached.transaction_id", transaction_id)?;
                let detached = wire::TransactionDetached::create(
                    encoder.fbb(),
                    &wire::TransactionDetachedArgs {
                        transaction_id: Some(transaction_id),
                    },
                );
                EncodedUnion::new(wire::CommandDisposition::TransactionDetached, detached)
            }
            Self::TransactionTakenOver { transaction_id } => {
                let transaction_id =
                    encoder.text("TransactionTakenOver.transaction_id", transaction_id)?;
                let taken_over = wire::TransactionTakenOver::create(
                    encoder.fbb(),
                    &wire::TransactionTakenOverArgs {
                        transaction_id: Some(transaction_id),
                    },
                );
                EncodedUnion::new(wire::CommandDisposition::TransactionTakenOver, taken_over)
            }
            Self::OutcomeUnknown(cause) => {
                let unknown = wire::OutcomeUnknown::create(
                    encoder.fbb(),
                    &wire::OutcomeUnknownArgs {
                        cause: Some((*cause).into()),
                    },
                );
                EncodedUnion::new(wire::CommandDisposition::OutcomeUnknown, unknown)
            }
            Self::ExecutionReferenceConflict(conflict) => {
                let conflict = wire::ExecutionReferenceConflict::create(
                    encoder.fbb(),
                    &wire::ExecutionReferenceConflictArgs {
                        conflict: Some((*conflict).into()),
                    },
                );
                EncodedUnion::new(
                    wire::CommandDisposition::ExecutionReferenceConflict,
                    conflict,
                )
            }
            Self::ExecutionReferenceExpired => EncodedUnion::new(
                wire::CommandDisposition::ExecutionReferenceExpired,
                wire::ExecutionReferenceExpired::create(
                    encoder.fbb(),
                    &wire::ExecutionReferenceExpiredArgs {},
                ),
            ),
            Self::PreviewStale { expected, current } => {
                let expected = encode_preview_identity(encoder, expected)?;
                let current = encode_preview_identity(encoder, current)?;
                let stale = wire::PreviewStale::create(
                    encoder.fbb(),
                    &wire::PreviewStaleArgs {
                        expected: Some(expected),
                        current: Some(current),
                    },
                );
                EncodedUnion::new(wire::CommandDisposition::PreviewStale, stale)
            }
        };
        Ok(union)
    }

    fn decode(
        decoder: Decoder<'_>,
        outcome: wire::CommandOutcome<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        if let Some(completed) = outcome.disposition_as_command_completed() {
            return Ok(Self::Completed {
                already_existed: completed.already_existed(),
            });
        }
        if let Some(redirect) = outcome.disposition_as_leader_redirect() {
            return Ok(Self::NotLeader(LeaderRedirect::decode(decoder, redirect)?));
        }
        if let Some(detached) = outcome.disposition_as_transaction_detached() {
            let transaction_id = decoder.text(
                "TransactionDetached.transaction_id",
                detached.transaction_id(),
            )?;
            return Ok(Self::TransactionDetached { transaction_id });
        }
        if let Some(taken_over) = outcome.disposition_as_transaction_taken_over() {
            let transaction_id = decoder.text(
                "TransactionTakenOver.transaction_id",
                taken_over.transaction_id(),
            )?;
            return Ok(Self::TransactionTakenOver { transaction_id });
        }
        if let Some(unknown) = outcome.disposition_as_outcome_unknown() {
            let cause = decoder.required_enumeration("OutcomeUnknown.cause", unknown.cause())?;
            return Ok(Self::OutcomeUnknown(cause));
        }
        if let Some(conflict) = outcome.disposition_as_execution_reference_conflict() {
            let conflict = decoder
                .required_enumeration("ExecutionReferenceConflict.conflict", conflict.conflict())?;
            return Ok(Self::ExecutionReferenceConflict(conflict));
        }
        if let Some(stale) = outcome.disposition_as_preview_stale() {
            return Ok(Self::PreviewStale {
                expected: decode_preview_identity(decoder, stale.expected())?,
                current: decode_preview_identity(decoder, stale.current())?,
            });
        }
        if let Some(missing) = outcome.disposition_as_user_not_found() {
            let name = decoder.name("UserNotFound.name", missing.name())?;
            return Ok(Self::UserNotFound(name));
        }
        if let Some(profile) = outcome.disposition_as_password_profile_refused() {
            let reason =
                decoder.required_enumeration("PasswordProfileRefused.reason", profile.reason())?;
            return Ok(Self::PasswordProfileRefused(reason));
        }
        if let Some(self_target) = outcome.disposition_as_user_access_self_target() {
            let name = decoder.name("UserAccessSelfTarget.name", self_target.name())?;
            return Ok(Self::UserAccessSelfTarget(name));
        }
        match outcome.disposition_type() {
            wire::CommandDisposition::CommandUnchanged => Ok(Self::Unchanged),
            wire::CommandDisposition::RequestFailed => Ok(Self::Failed),
            wire::CommandDisposition::LastEnabledUser => Ok(Self::LastEnabledUser),
            wire::CommandDisposition::ExecutionReferenceExpired => {
                Ok(Self::ExecutionReferenceExpired)
            }
            undeclared => Err(decoder.unknown_union("CommandOutcome.disposition", undeclared.0)),
        }
    }
}

fn encode_completed<'fbb>(
    encoder: &mut Encoder<'fbb>,
    already_existed: bool,
) -> WIPOffset<wire::CommandCompleted<'fbb>> {
    wire::CommandCompleted::create(
        encoder.fbb(),
        &wire::CommandCompletedArgs { already_existed },
    )
}

/// What became of one statement of a multi-statement command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatementDisposition {
    Completed { already_existed: bool },
    Failed,
    NotLeader(LeaderRedirect),
}

/// The outcome of one statement of a multi-statement command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementOutcome {
    pub disposition: StatementDisposition,
    pub message: String,
    pub diagnostics: Vec<Diagnostic>,
}

impl StatementOutcome {
    fn encode<'fbb>(
        &self,
        encoder: &mut Encoder<'fbb>,
    ) -> Result<WIPOffset<wire::StatementOutcome<'fbb>>, Report<WireEncodeError>> {
        let disposition = match &self.disposition {
            StatementDisposition::Completed { already_existed } => EncodedUnion::new(
                wire::StatementDisposition::CommandCompleted,
                encode_completed(encoder, *already_existed),
            ),
            StatementDisposition::Failed => EncodedUnion::new(
                wire::StatementDisposition::RequestFailed,
                wire::RequestFailed::create(encoder.fbb(), &wire::RequestFailedArgs {}),
            ),
            StatementDisposition::NotLeader(redirect) => EncodedUnion::new(
                wire::StatementDisposition::LeaderRedirect,
                redirect.encode(encoder)?,
            ),
        };
        let message = encoder.text("StatementOutcome.message", &self.message)?;
        let diagnostics =
            Diagnostic::encode_all(encoder, "StatementOutcome.diagnostics", &self.diagnostics)?;
        Ok(wire::StatementOutcome::create(
            encoder.fbb(),
            &wire::StatementOutcomeArgs {
                disposition_type: disposition.discriminant,
                disposition: Some(disposition.value),
                message: Some(message),
                diagnostics: Some(diagnostics),
            },
        ))
    }

    fn decode(
        decoder: Decoder<'_>,
        outcome: wire::StatementOutcome<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let disposition = if let Some(completed) = outcome.disposition_as_command_completed() {
            StatementDisposition::Completed {
                already_existed: completed.already_existed(),
            }
        } else if let Some(redirect) = outcome.disposition_as_leader_redirect() {
            StatementDisposition::NotLeader(LeaderRedirect::decode(decoder, redirect)?)
        } else if let wire::StatementDisposition::RequestFailed = outcome.disposition_type() {
            StatementDisposition::Failed
        } else {
            return Err(
                decoder.unknown_union("StatementOutcome.disposition", outcome.disposition_type().0)
            );
        };
        let message = decoder.text("StatementOutcome.message", outcome.message())?;
        let diagnostics = Diagnostic::decode_all(
            decoder,
            "StatementOutcome.diagnostics",
            outcome.diagnostics(),
        )?;
        Ok(Self {
            disposition,
            message,
            diagnostics,
        })
    }
}

/// The outcome of a command request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutcome {
    /// The execution reference of the request this outcome answers.
    pub execution_reference: CommandExecutionReference,
    pub origin: OutcomeOrigin,
    pub disposition: CommandDisposition,
    pub message: String,
    pub diagnostics: Vec<Diagnostic>,
    /// The outcome of each statement of a multi-statement command, in written order. Empty for a
    /// single statement.
    pub statements: Vec<StatementOutcome>,
    /// The transaction this session was bound to while serving the command.
    pub transaction: Option<TransactionStatus>,
    /// Stable operation metadata when the command accepted one transaction append.
    pub transaction_admission: Option<TransactionOperationAdmission>,
    /// The read of a command that inspected a transaction, whatever format rendered its message.
    /// It may name a transaction other than `transaction`, which keeps describing this session's
    /// own binding.
    pub inspection: Option<Box<TransactionInspection>>,
    pub entity_labels: Option<Box<nervix_models::EntityLabelsInspection>>,
    pub node_inspection: Option<Box<nervix_models::NodeInspection>>,
    /// What is planned for the graph a DESCRIBE DOMAIN described and what every server holds for
    /// it. The message renders it too.
    pub domain_memory: Option<Box<nervix_models::DomainMemory>>,
    /// A bounded typed read of runtime state.
    pub state: Option<Box<crate::StateInspection>>,
    /// The versions, entries and bindings read by a description of every version of a resource,
    /// whichever text its message renders them as.
    pub resource: Option<Box<ResourceDescription>>,
    /// The archive a completed BACKUP assembled, which a download by this outcome's execution
    /// reference fetches.
    pub backup: Option<Box<BackupArchiveSummary>>,
    /// What a RESTORE that verified its archive applied, the step it failed at if one failed, or
    /// for a dry run what it would apply.
    pub restore: Option<Box<RestoreReport>>,
    /// What the nodes discarded for the entities a DROP, or the COMMIT of a transaction that
    /// dropped entities, dropped.
    pub drop_report: Option<Box<DropReport>>,
    /// How the stop a STOP requested ended and what it cut.
    pub stop_report: Option<Box<StopReport>>,
    /// What a statement that changes a state table changed, whether or not it finished.
    pub state_change: Option<Box<StateChangeReport>>,
    /// Where the graph a command changed is planned to hold more memory than its servers have room
    /// for, or not known to. The command succeeded all the same.
    pub memory_warnings: Option<Box<MemoryWarnings>>,
    /// What `SHOW CLUSTER STATUS` says of the node that answered it.
    pub cluster_status: Option<Box<nervix_models::ClusterStatus>>,
    /// How a SYNC that began ended, for each partition it covered, whether it reached its level,
    /// was called off or failed.
    pub sync_report: Option<Box<SyncReport>>,
    /// Typed cluster user directory, current login, single-user description, redacted creation
    /// declaration or refusal.
    pub user_inspection: Option<Box<nervix_models::UserInspection>>,
}

impl CommandOutcome {
    pub(crate) fn encode_body(
        &self,
        encoder: &mut Encoder<'_>,
    ) -> Result<EncodedUnion<wire::ReplyBody>, Report<WireEncodeError>> {
        let outcome = self.encode_table(encoder)?;
        Ok(EncodedUnion::new(wire::ReplyBody::CommandOutcome, outcome))
    }

    /// Encodes the outcome's own table, which a session reply and a restore reply each hold.
    pub(crate) fn encode_table<'fbb>(
        &self,
        encoder: &mut Encoder<'fbb>,
    ) -> Result<WIPOffset<wire::CommandOutcome<'fbb>>, Report<WireEncodeError>> {
        let execution_reference = encoder.text(
            "CommandOutcome.execution_reference",
            self.execution_reference.as_str(),
        )?;
        let disposition = self.disposition.encode(encoder)?;
        let message = encoder.text("CommandOutcome.message", &self.message)?;
        let diagnostics =
            Diagnostic::encode_all(encoder, "CommandOutcome.diagnostics", &self.diagnostics)?;
        let statements = encoder.table_vector(
            "CommandOutcome.statements",
            &self.statements,
            StatementOutcome::encode,
        )?;
        let transaction = match &self.transaction {
            Some(transaction) => Some(encode_transaction_status(encoder, transaction)?),
            None => None,
        };
        let transaction_admission = match &self.transaction_admission {
            Some(admission) => {
                let preview = encode_preview_identity(encoder, &admission.preview)?;
                Some(wire::TransactionOperationAdmission::create(
                    encoder.fbb(),
                    &wire::TransactionOperationAdmissionArgs {
                        operation: encode_operation_number(admission.operation),
                        preview: Some(preview),
                    },
                ))
            }
            None => None,
        };
        let reads = encode_command_reads(encoder, self)?;
        let backup = match &self.backup {
            Some(archive) => Some(encode_backup_archive(encoder, archive)?),
            None => None,
        };
        let restore = match &self.restore {
            Some(report) => Some(encode_restore_report(encoder, report)?),
            None => None,
        };
        let reports = encode_command_reports(encoder, self)?;
        Ok(wire::CommandOutcome::create(
            encoder.fbb(),
            &wire::CommandOutcomeArgs {
                execution_reference: Some(execution_reference),
                origin: Some(self.origin.into()),
                disposition_type: disposition.discriminant,
                disposition: Some(disposition.value),
                message: Some(message),
                diagnostics: Some(diagnostics),
                statements: Some(statements),
                transaction,
                transaction_admission,
                inspection: reads.inspection,
                entity_labels: reads.entity_labels,
                node_inspection: reads.node_inspection,
                domain_memory: reads.domain_memory,
                state: reads.state,
                resource: reads.resource,
                backup,
                restore,
                drop_report: reports.drop_report,
                stop_report: reports.stop_report,
                state_change: reports.state_change,
                memory_warnings: reports.memory_warnings,
                cluster_status: reads.cluster_status,
                sync_report: reports.sync_report,
                user_inspection: reads.user_inspection,
            },
        ))
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        outcome: wire::CommandOutcome<'_>,
        backing: &bytes::Bytes,
        limits: &crate::SessionLimits,
    ) -> Result<Self, Report<WireDecodeError>> {
        let execution_reference = decoder.check_text(
            "CommandOutcome.execution_reference",
            outcome.execution_reference(),
        )?;
        let execution_reference = match CommandExecutionReference::parse(execution_reference) {
            Ok(reference) => reference,
            Err(error) => {
                return Err(error.change_context(WireDecodeError::InvalidValue {
                    field: "CommandOutcome.execution_reference",
                    kind: "execution reference",
                }));
            }
        };
        let origin = decoder.required_enumeration("CommandOutcome.origin", outcome.origin())?;
        let disposition = CommandDisposition::decode(decoder, outcome)?;
        let message = decoder.text("CommandOutcome.message", outcome.message())?;
        let diagnostics =
            Diagnostic::decode_all(decoder, "CommandOutcome.diagnostics", outcome.diagnostics())?;
        let statements = decoder.table_vector(
            "CommandOutcome.statements",
            outcome.statements(),
            |statement| StatementOutcome::decode(decoder, statement),
        )?;
        let transaction = match outcome.transaction() {
            Some(transaction) => Some(decode_transaction_status(decoder, transaction)?),
            None => None,
        };
        let transaction_admission = match outcome.transaction_admission() {
            Some(admission) => Some(TransactionOperationAdmission {
                operation: decode_operation_number(
                    decoder,
                    "TransactionOperationAdmission.operation",
                    admission.operation(),
                )?,
                preview: decode_preview_identity(decoder, admission.preview())?,
            }),
            None => None,
        };
        let reads = decode_command_reads(decoder, outcome, backing, limits)?;
        let backup = match outcome.backup() {
            Some(archive) => Some(Box::new(decode_backup_archive(decoder, archive)?)),
            None => None,
        };
        let restore = match outcome.restore() {
            Some(report) => Some(Box::new(decode_restore_report(decoder, report)?)),
            None => None,
        };
        let reports = decode_command_reports(decoder, outcome)?;
        Ok(Self {
            execution_reference,
            origin,
            disposition,
            message,
            diagnostics,
            statements,
            transaction,
            transaction_admission,
            inspection: reads.inspection,
            entity_labels: reads.entity_labels,
            node_inspection: reads.node_inspection,
            domain_memory: reads.domain_memory,
            state: reads.state,
            resource: reads.resource,
            backup,
            restore,
            drop_report: reports.drop_report,
            stop_report: reports.stop_report,
            state_change: reports.state_change,
            memory_warnings: reports.memory_warnings,
            cluster_status: reads.cluster_status,
            sync_report: reports.sync_report,
            user_inspection: reads.user_inspection,
        })
    }
}

/// What became of an attach request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachDisposition {
    /// The transaction is now bound to this session.
    Attached(TransactionStatus),
    /// The transaction already finished; it stays unattached and its final status is reported.
    AlreadyFinished(TransactionStatus),
    /// The attach failed definitively; the outcome's message and diagnostics say why.
    Failed,
    NotLeader(LeaderRedirect),
}

/// The outcome of an attach request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachOutcome {
    pub disposition: AttachDisposition,
    pub message: String,
    pub diagnostics: Vec<Diagnostic>,
}

impl AttachOutcome {
    pub(crate) fn encode_body(
        &self,
        encoder: &mut Encoder<'_>,
    ) -> Result<EncodedUnion<wire::ReplyBody>, Report<WireEncodeError>> {
        let disposition = match &self.disposition {
            AttachDisposition::Attached(transaction) => {
                let transaction = encode_transaction_status(encoder, transaction)?;
                let attached = wire::TransactionAttached::create(
                    encoder.fbb(),
                    &wire::TransactionAttachedArgs {
                        transaction: Some(transaction),
                    },
                );
                EncodedUnion::new(wire::AttachDisposition::TransactionAttached, attached)
            }
            AttachDisposition::AlreadyFinished(transaction) => {
                let transaction = encode_transaction_status(encoder, transaction)?;
                let finished = wire::TransactionAlreadyFinished::create(
                    encoder.fbb(),
                    &wire::TransactionAlreadyFinishedArgs {
                        transaction: Some(transaction),
                    },
                );
                EncodedUnion::new(
                    wire::AttachDisposition::TransactionAlreadyFinished,
                    finished,
                )
            }
            AttachDisposition::Failed => EncodedUnion::new(
                wire::AttachDisposition::RequestFailed,
                wire::RequestFailed::create(encoder.fbb(), &wire::RequestFailedArgs {}),
            ),
            AttachDisposition::NotLeader(redirect) => EncodedUnion::new(
                wire::AttachDisposition::LeaderRedirect,
                redirect.encode(encoder)?,
            ),
        };
        let message = encoder.text("AttachOutcome.message", &self.message)?;
        let diagnostics =
            Diagnostic::encode_all(encoder, "AttachOutcome.diagnostics", &self.diagnostics)?;
        let outcome = wire::AttachOutcome::create(
            encoder.fbb(),
            &wire::AttachOutcomeArgs {
                disposition_type: disposition.discriminant,
                disposition: Some(disposition.value),
                message: Some(message),
                diagnostics: Some(diagnostics),
            },
        );
        Ok(EncodedUnion::new(wire::ReplyBody::AttachOutcome, outcome))
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        outcome: wire::AttachOutcome<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let disposition = if let Some(attached) = outcome.disposition_as_transaction_attached() {
            AttachDisposition::Attached(decode_transaction_status(decoder, attached.transaction())?)
        } else if let Some(finished) = outcome.disposition_as_transaction_already_finished() {
            AttachDisposition::AlreadyFinished(decode_transaction_status(
                decoder,
                finished.transaction(),
            )?)
        } else if let Some(redirect) = outcome.disposition_as_leader_redirect() {
            AttachDisposition::NotLeader(LeaderRedirect::decode(decoder, redirect)?)
        } else if let wire::AttachDisposition::RequestFailed = outcome.disposition_type() {
            AttachDisposition::Failed
        } else {
            return Err(
                decoder.unknown_union("AttachOutcome.disposition", outcome.disposition_type().0)
            );
        };
        let message = decoder.text("AttachOutcome.message", outcome.message())?;
        let diagnostics =
            Diagnostic::decode_all(decoder, "AttachOutcome.diagnostics", outcome.diagnostics())?;
        Ok(Self {
            disposition,
            message,
            diagnostics,
        })
    }
}
