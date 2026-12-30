//! The outcome of a statement, whichever request served it, and what an outcome asks of the
//! client before the request behind it is complete.
//!
//! - **Owns.** The outcome a caller receives for every statement, the conversions from each reply
//!   that can answer a statement, and the routing a reply calls for.
//! - **Depends on.** The wire contract's outcomes and the vocabulary's transaction state.
//! - **Must not know.** How a request is sent, retried or redirected.

use std::num::{NonZeroU32, NonZeroU64};

use meticulous::ResultExt as _;
use nervix_client_wire::{
    self as wire, AttachDisposition, AttachOutcome, CommandDisposition, Diagnostic,
    DomainClockAttachDisposition, DomainClockAttachOutcome, DomainClockDetachDisposition,
    DomainClockDetachOutcome, InspectionOutcome, LeaderRedirect, OutcomeOrigin,
    RestoreUploadFailure, SourceSpan, StatementOutcome, SubscribeDisposition, SubscribeOutcome,
    SubscriptionOpened, UnsubscribeDisposition, UnsubscribeOutcome, UploadDisposition,
    UploadFailure, UploadReply,
};
use nervix_models::{
    BackupArchiveSummary, ClusterStatus, CommandExecutionReference, DomainMemory, DropReport,
    MemoryWarnings, ResourceDescription, ResourceUploadIdentity, RestoreReport, StateChangeReport,
    StopReport, SyncReport, TransactionInspection, TransactionOperationAdmission,
    TransactionPreviewIdentity, TransactionStatus,
};
use url::Url;

/// What became of a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutcome {
    /// Stable identity of the logical server command across redirects and reconnects. `None` for
    /// a statement the client serves itself — `USE`, `LIST DOMAINS`, `ATTACH DOMAIN CLOCK`,
    /// `DETACH DOMAIN CLOCK` and `UPLOAD RESOURCE` — and for a subscription request.
    pub execution_reference: Option<CommandExecutionReference>,
    /// Whether the outcome was produced now or recovered from an earlier attempt of the same
    /// command. `None` when no command request produced it.
    pub origin: Option<OutcomeOrigin>,
    pub disposition: CommandDisposition,
    pub message: String,
    pub diagnostics: Vec<Diagnostic>,
    /// The outcome of each statement of a multi-statement command, in written order. Empty for a
    /// single statement.
    pub statements: Vec<StatementOutcome>,
    /// The transaction this session was bound to while serving the command.
    pub transaction: Option<TransactionStatus>,
    /// The preview an accepted append made current, which a later COMMIT fences against.
    pub transaction_admission: Option<TransactionOperationAdmission>,
    /// The transaction a `DESCRIBE TRANSACTION` read, whichever format rendered its message. It
    /// may name a transaction other than `transaction`, which stays this session's own binding.
    pub inspection: Option<Box<TransactionInspection>>,
    pub entity_labels: Option<Box<nervix_models::EntityLabelsInspection>>,
    /// The typed cluster node preview, independent of the presentation requested by the command.
    pub node_inspection: Option<Box<nervix_models::NodeInspection>>,
    /// The typed state a `SHOW ... STATE` read, whichever format rendered its message.
    pub state: Option<Box<nervix_client_wire::StateInspection>>,
    /// The versions, entries and bindings `DESCRIBE RESOURCE <name>` read, whichever text its
    /// message renders them as.
    pub resource: Option<Box<ResourceDescription>>,
    /// Present when the statement opened a subscription.
    pub subscription: Option<Box<SubscriptionOpened>>,
    pub resource_upload: Option<ResourceUploadOutcome>,
    /// The archive a completed `BACKUP` assembled, which the client downloaded to the file the
    /// statement names.
    pub backup: Option<Box<BackupArchiveSummary>>,
    /// What a `RESTORE` that verified its archive applied, the step it failed at if one failed, or
    /// for a dry run what it would apply.
    pub restore: Option<Box<RestoreReport>>,
    /// What the nodes discarded for the entities a `DROP`, or the `COMMIT` of a transaction that
    /// dropped entities, dropped. Present for a drop of any entity that runs on nodes, whatever was
    /// discarded for it.
    pub drop_report: Option<Box<DropReport>>,
    /// How the stop a `STOP` requested ended and what its teardown cut.
    pub stop_report: Option<Box<StopReport>>,
    /// What a statement that changes a state table, `DELETE … STATE` or `UPDATE … STATE`, changed in
    /// each partition. Present also when the statement was cancelled or failed on part of the table,
    /// so the caller learns what stays changed.
    pub state_change: Option<Box<StateChangeReport>>,
    /// Where the graph a change left is planned to hold more memory than its servers have room
    /// for, or not known to. Present for a change that succeeded and whose plan does not fit, or
    /// cannot be told to fit yet. The change is applied either way.
    pub memory_warnings: Option<Box<MemoryWarnings>>,
    /// What a `DESCRIBE DOMAIN` found the graph to hold on every server, beside what is planned
    /// for it, whatever text its message renders it as. Absent when the plan of the graph could
    /// not be calculated, which the message says.
    pub domain_memory: Option<Box<DomainMemory>>,
    /// What `SHOW CLUSTER STATUS` says of the node that answered it: the committed graphs it
    /// loaded, and why it could not load newer ones.
    pub cluster_status: Option<Box<ClusterStatus>>,
    /// How far each partition a `SYNC` covered came, and which state has no saved form. Present
    /// whether the statement completed, was cancelled or failed.
    pub sync_report: Option<Box<SyncReport>>,
    /// Typed cluster user directory, current login, single-user description, redacted creation
    /// declaration or refusal.
    pub user_inspection: Option<Box<nervix_models::UserInspection>>,
}

/// What became of a resource upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceUploadOutcome {
    pub identity: ResourceUploadIdentity,
    /// The installed version, or the version assigned before a failure, when there is one.
    pub version: Option<NonZeroU64>,
    /// Whether the call that answered installed the version, `Executed`, or found it already
    /// recorded under the same identity, `Recovered`, when the resource was installed.
    pub origin: Option<OutcomeOrigin>,
    /// Why the server failed the upload, when it did.
    pub failure: Option<UploadFailure>,
    /// How many calls the upload opened, the one that answered included. Every call carries the
    /// same identity and archive, so with more than one call a `Recovered` version can be the one
    /// an earlier call of this same upload installed, rather than an earlier upload's.
    pub calls: NonZeroU32,
}

impl CommandOutcome {
    /// Whether the statement completed.
    pub fn succeeded(&self) -> bool {
        matches!(
            self.disposition,
            CommandDisposition::Completed { .. } | CommandDisposition::Unchanged
        )
    }

    /// Whether the statement found the entity it creates already present and changed nothing.
    pub fn already_existed(&self) -> bool {
        matches!(
            self.disposition,
            CommandDisposition::Completed {
                already_existed: true
            }
        )
    }

    /// An outcome of a statement the client served itself.
    fn local(disposition: CommandDisposition, message: String) -> Self {
        Self {
            execution_reference: None,
            origin: None,
            disposition,
            message,
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            inspection: None,
            entity_labels: None,
            node_inspection: None,
            state: None,
            resource: None,
            subscription: None,
            resource_upload: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            state_change: None,
            memory_warnings: None,
            domain_memory: None,
            cluster_status: None,
            sync_report: None,
            user_inspection: None,
        }
    }

    pub(crate) fn completed_locally(message: String) -> Self {
        Self::local(
            CommandDisposition::Completed {
                already_existed: false,
            },
            message,
        )
    }

    pub(crate) fn failed_locally(message: String) -> Self {
        Self::local(CommandDisposition::Failed, message)
    }

    /// The outcome of a restore stream the leader refused before its restore ran.
    pub(crate) fn restore_refused(
        reference: CommandExecutionReference,
        failure: RestoreUploadFailure,
        message: String,
    ) -> Self {
        let mut outcome = Self::local(
            CommandDisposition::Failed,
            format!("restore refused ({failure:?}): {message}"),
        );
        outcome.execution_reference = Some(reference);
        outcome
    }

    /// The outcome of an upload whose reply the client checked against the identity it sent,
    /// answering the last of the `calls` the upload opened.
    pub(crate) fn from_upload(
        reply: UploadReply,
        identity: ResourceUploadIdentity,
        calls: NonZeroU32,
    ) -> Self {
        let mut resource_upload = ResourceUploadOutcome {
            identity,
            version: None,
            origin: None,
            failure: None,
            calls,
        };
        let disposition = match reply.disposition {
            UploadDisposition::Installed {
                version, origin, ..
            } => {
                resource_upload.version = Some(version);
                resource_upload.origin = Some(origin);
                CommandDisposition::Completed {
                    already_existed: false,
                }
            }
            UploadDisposition::Failed {
                failure,
                assigned_version,
                ..
            } => {
                resource_upload.version = assigned_version;
                resource_upload.failure = Some(failure);
                CommandDisposition::Failed
            }
            UploadDisposition::NotLeader(redirect) => CommandDisposition::NotLeader(redirect),
        };
        let mut outcome = Self::local(disposition, reply.message);
        outcome.diagnostics = reply.diagnostics;
        outcome.resource_upload = Some(resource_upload);
        outcome
    }

    /// Moves the diagnostics of a statement that was sent on its own, and that starts `offset`
    /// bytes into the query the caller passed, so their spans address that query.
    ///
    /// A span the query's offsets cannot express keeps its message and loses its location.
    pub(crate) fn locate_diagnostics_in_query(&mut self, offset: usize) {
        for diagnostic in &mut self.diagnostics {
            let Some(span) = diagnostic.span else {
                continue;
            };
            diagnostic.span = shifted_span(span, offset);
        }
    }

    /// What the outcome asks of the client before the command behind it is complete.
    pub(crate) fn routing(&self) -> Routing<'_> {
        match &self.disposition {
            CommandDisposition::NotLeader(redirect) => Routing::for_redirect(redirect),
            CommandDisposition::TransactionDetached { .. } => Routing::Detached,
            CommandDisposition::OutcomeUnknown(wire::UnknownOutcomeCause::LeadershipLost) => {
                Routing::AwaitLeader(LeaderRetryCause::UnknownOutcome)
            }
            CommandDisposition::OutcomeUnknown(_) => Routing::AwaitOutcome,
            CommandDisposition::Completed { .. }
            | CommandDisposition::Unchanged
            | CommandDisposition::Failed
            | CommandDisposition::UserNotFound(_)
            | CommandDisposition::PasswordProfileRefused(_)
            | CommandDisposition::UserAccessSelfTarget(_)
            | CommandDisposition::LastEnabledUser
            | CommandDisposition::TransactionTakenOver { .. }
            | CommandDisposition::ExecutionReferenceConflict(_)
            | CommandDisposition::ExecutionReferenceExpired
            | CommandDisposition::PreviewStale { .. } => Routing::Complete,
        }
    }

    /// The preview a later COMMIT should fence against, as this outcome reports it.
    ///
    /// An accepted append makes its own preview current. An inspection provides the whole
    /// transaction's reviewed basis. A stale refusal is deliberately excluded: the caller must
    /// inspect the changed plan before widening what a later COMMIT may apply.
    pub(crate) fn commit_basis(&self) -> Option<TransactionPreviewIdentity> {
        if let Some(admission) = &self.transaction_admission {
            return Some(admission.preview.clone());
        }
        if let Some(inspection) = &self.inspection {
            return Some(TransactionPreviewIdentity {
                transaction_id: inspection.transaction.transaction_id().to_string(),
                position: inspection.report.position(),
                planning_basis: inspection.report.planning_basis(),
            });
        }
        None
    }
}

impl From<wire::CommandOutcome> for CommandOutcome {
    fn from(outcome: wire::CommandOutcome) -> Self {
        Self {
            execution_reference: Some(outcome.execution_reference),
            origin: Some(outcome.origin),
            disposition: outcome.disposition,
            message: outcome.message,
            diagnostics: outcome.diagnostics,
            statements: outcome.statements,
            transaction: outcome.transaction,
            transaction_admission: outcome.transaction_admission,
            inspection: outcome.inspection,
            entity_labels: outcome.entity_labels,
            node_inspection: outcome.node_inspection,
            state: outcome.state,
            resource: outcome.resource,
            subscription: None,
            resource_upload: None,
            backup: outcome.backup,
            restore: outcome.restore,
            drop_report: outcome.drop_report,
            stop_report: outcome.stop_report,
            state_change: outcome.state_change,
            memory_warnings: outcome.memory_warnings,
            domain_memory: outcome.domain_memory,
            cluster_status: outcome.cluster_status,
            sync_report: outcome.sync_report,
            user_inspection: outcome.user_inspection,
        }
    }
}

impl From<AttachOutcome> for CommandOutcome {
    /// A finished transaction stays unattached: its final status is reported beside a failed
    /// disposition, so the caller learns how it ended without holding it.
    fn from(outcome: AttachOutcome) -> Self {
        let mut attached = Self::local(CommandDisposition::Failed, outcome.message);
        attached.diagnostics = outcome.diagnostics;
        match outcome.disposition {
            AttachDisposition::Attached(status) => {
                attached.disposition = CommandDisposition::Completed {
                    already_existed: false,
                };
                attached.transaction = Some(status);
            }
            AttachDisposition::AlreadyFinished(status) => attached.transaction = Some(status),
            AttachDisposition::Failed => {}
            AttachDisposition::NotLeader(redirect) => {
                attached.disposition = CommandDisposition::NotLeader(redirect);
            }
        }
        attached
    }
}

impl From<SubscribeOutcome> for CommandOutcome {
    fn from(outcome: SubscribeOutcome) -> Self {
        let mut subscribed = Self::local(CommandDisposition::Failed, outcome.message);
        subscribed.diagnostics = outcome.diagnostics;
        if let SubscribeDisposition::Opened(opened) = outcome.disposition {
            subscribed.disposition = CommandDisposition::Completed {
                already_existed: false,
            };
            subscribed.subscription = Some(opened);
        }
        subscribed
    }
}

impl From<UnsubscribeOutcome> for CommandOutcome {
    fn from(outcome: UnsubscribeOutcome) -> Self {
        let disposition = match outcome.disposition {
            UnsubscribeDisposition::Deleted(_) => CommandDisposition::Completed {
                already_existed: false,
            },
            UnsubscribeDisposition::Failed => CommandDisposition::Failed,
        };
        let mut unsubscribed = Self::local(disposition, outcome.message);
        unsubscribed.diagnostics = outcome.diagnostics;
        unsubscribed
    }
}

impl From<DomainClockAttachOutcome> for CommandOutcome {
    /// Only an attachment completes: a refusal, including one saying the session already follows
    /// the clock, fails with the server's reason.
    fn from(outcome: DomainClockAttachOutcome) -> Self {
        let disposition = match outcome.disposition {
            DomainClockAttachDisposition::Attached { .. } => CommandDisposition::Completed {
                already_existed: false,
            },
            DomainClockAttachDisposition::AlreadyAttached(_)
            | DomainClockAttachDisposition::DomainNotFound(_)
            | DomainClockAttachDisposition::Refused(_) => CommandDisposition::Failed,
        };
        Self::local(disposition, outcome.message)
    }
}

impl From<DomainClockDetachOutcome> for CommandOutcome {
    fn from(outcome: DomainClockDetachOutcome) -> Self {
        let disposition = match outcome.disposition {
            DomainClockDetachDisposition::Detached(_) => CommandDisposition::Completed {
                already_existed: false,
            },
            DomainClockDetachDisposition::NotAttached(_) | DomainClockDetachDisposition::Failed => {
                CommandDisposition::Failed
            }
        };
        Self::local(disposition, outcome.message)
    }
}

/// `span` moved `offset` bytes later, or `None` when an end of the moved span passes the largest
/// offset a span holds.
fn shifted_span(span: SourceSpan, offset: usize) -> Option<SourceSpan> {
    let offset = u32::try_from(offset).ok()?;
    let start = span.start().checked_add(offset)?;
    let end = span.end().checked_add(offset)?;
    let shifted = SourceSpan::new(start, end).assured(
        "a span starts at or before its end, and moving both ends by one offset keeps that order",
    );
    Some(shifted)
}

/// What a refusal establishes about the leadership needed to retry it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaderRetryCause {
    /// The serving node reports no usable route. A fresh announcement is needed.
    Election,
    /// The serving node reports an uncertain outcome. A different leader previously announced
    /// by this exchange can already help recover it.
    UnknownOutcome,
}

/// What a reply asks of the client before the request it answers is complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Routing<'a> {
    /// The reply is the request's outcome.
    Complete,
    /// The leader serves the request at this URI: move the session there and send it again.
    Redirect(&'a Url),
    /// A new leader or a write readiness notice lets the client send the same request again.
    AwaitLeader(LeaderRetryCause),
    /// The node serving the session holds no binding for its transaction. Attaching the
    /// transaction again restores the binding there, after which the command can run.
    Detached,
    /// The command was durably admitted and its outcome is not known yet. Sending it again with
    /// the same execution reference recovers the outcome. There is no session notice for it.
    AwaitOutcome,
}

impl<'a> Routing<'a> {
    pub(crate) fn for_redirect(redirect: &'a LeaderRedirect) -> Self {
        let Some(leader) = &redirect.leader else {
            return Self::AwaitLeader(LeaderRetryCause::Election);
        };
        match &leader.grpc_uri {
            Some(uri) => Self::Redirect(uri),
            None => Self::AwaitLeader(LeaderRetryCause::Election),
        }
    }

    pub(crate) fn for_attach(outcome: &'a AttachOutcome) -> Self {
        match &outcome.disposition {
            AttachDisposition::NotLeader(redirect) => Self::for_redirect(redirect),
            AttachDisposition::Attached(_)
            | AttachDisposition::AlreadyFinished(_)
            | AttachDisposition::Failed => Self::Complete,
        }
    }

    pub(crate) fn for_inspection(outcome: &'a InspectionOutcome) -> Self {
        match outcome {
            InspectionOutcome::NotLeader(redirect) => Self::for_redirect(redirect),
            InspectionOutcome::Inspected(_) | InspectionOutcome::Rejected { .. } => Self::Complete,
        }
    }
}
