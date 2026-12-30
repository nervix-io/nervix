//! The outcome of one session command, as the control plane decides it.
//!
//! Layer: control plane.
//!
//! - **Owns.** A command's typed disposition, its message and diagnostics, the outcomes of the
//!   statements of a multi-statement command, and the transaction binding, admitted operation,
//!   typed transaction or WASM-state inspection, typed resource description, domain memory report,
//!   backup archive summary, and drop, stop and sync reports a command reports.
//! - **Depends on.** The vocabulary for transaction status, admission, preview identity and
//!   inspections, cluster node names and service URLs, and consensus for the ways a reused
//!   execution reference can conflict and for the diagnostics its durable records keep.
//! - **Must not know.** How an outcome travels to a client, or how any transport encodes it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{num::NonZeroUsize, ops::Range};

use arch_into::ArchInto as _;
use nervix_client_wire::{DescribeRecord, PasswordProfileRefusal};
use nervix_consensus::{
    CommandExecutionDiagnostic, CommandExecutionRequestConflict, DiagnosticSpan,
    TransactionDiagnostic,
};
use nervix_models::{
    BackupArchiveSummary, ClusterNodeName, DomainMemory, DomainNodeRef, DropReport, MemoryWarnings,
    NodeServiceUrl, ResourceDescription, RestoreReport, StateChangeReport,
    StateInspectionRejection, StopReport, SyncReport, TransactionInspection,
    TransactionOperationAdmission, TransactionPreviewIdentity, TransactionStatus, UserName,
};

use super::{maintenance::ApplyingRefusal, memory_report::MemoryWarningText};

/// What became of a command, or of one statement of a multi-statement command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) enum CommandDisposition {
    Completed {
        /// The statement found the entity it creates already present and changed nothing.
        already_existed: bool,
    },
    /// The command was permitted and succeeded because the target already had the requested state.
    Unchanged,
    /// The command failed definitively; the message and diagnostics say why.
    Failed,
    /// A password or user access change named an account that did not exist.
    UserNotFound(UserName),
    /// A password change was refused before it could prepare a credential.
    PasswordProfileRefused(PasswordProfileRefusal),
    /// A user access change or restore attempted to disable the submitting user.
    UserAccessSelfTarget(UserName),
    /// A user access change or restore would leave zero enabled accounts.
    LastEnabledUser,
    /// The command needs the writable cluster leader, and this node cannot act as it: another
    /// node leads, no leader is known, or this node could not confirm its lease. Nothing was
    /// admitted.
    NotLeader(LeaderRedirect),
    /// The session names a transaction this leader holds no binding for.
    TransactionDetached { transaction_id: String },
    /// Another session attached the transaction this session was bound to.
    TransactionTakenOver { transaction_id: String },
    /// The command may have been durably admitted, and its authoritative outcome is not known
    /// yet. A retry with the same execution reference recovers it.
    OutcomeUnknown(OutcomeUnknownCause),
    /// The execution reference already identifies a different command.
    ExecutionReferenceConflict(CommandExecutionRequestConflict),
    /// The execution reference aged out of execution history. Its outcome cannot be recovered, and
    /// the command was not executed again.
    ExecutionReferenceExpired,
    /// The COMMIT expected a preview that no longer describes the transaction. Nothing applied,
    /// and the transaction stays open.
    PreviewStale {
        expected: TransactionPreviewIdentity,
        current: TransactionPreviewIdentity,
    },
}

/// Why a command's authoritative outcome is not known yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum OutcomeUnknownCause {
    /// After the command was durably admitted, or while its admission was being decided,
    /// leadership moved or the leader could not confirm its lease and may still lead.
    LeadershipLost,
    /// The command is durably admitted and still applying.
    StillApplying,
    /// The command is durably admitted and still applying, because consensus refused a write its
    /// application needs for a cause that no committed change announces clearing. A session sees
    /// the command as still applying.
    WriteRefused(ApplyingRefusal),
    /// The node cannot establish an authoritative outcome yet, during initialization or while
    /// waiting for a finished command's publication on every live node.
    NotYetAuthoritative,
}

/// Where a request that needs the leader should go instead, as far as the refusing node knows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) enum LeaderRedirect {
    /// Another node leads. Repeat the request there.
    Leader(NodeLocation),
    /// No leader is known, for example during an election.
    NoLeader,
    /// This node leads `term` but could not confirm its lease, so it refused the write before
    /// appending it. It may still lead.
    UnconfirmedLease { term: u64 },
}

impl LeaderRedirect {
    /// What became of this node's leadership, for a message saying why a command it served has no
    /// outcome yet. A lease this node could not confirm is never reported as a move.
    pub(in crate::application) fn leadership_change(&self) -> String {
        match self {
            Self::Leader(location) => format!("leadership moved to node '{}'", location.node),
            Self::NoLeader => "leadership moved, and no leader is known yet".to_string(),
            Self::UnconfirmedLease { term } => {
                format!("the leader could not confirm its lease in term {term} and may still lead")
            }
        }
    }
}

/// A cluster node and the endpoints it advertises to clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct NodeLocation {
    pub(in crate::application) node: ClusterNodeName,
    /// Absent while discovery has not established the node's session endpoint.
    pub(in crate::application) grpc_url: Option<NodeServiceUrl>,
    /// Absent while discovery has not established the node's console endpoint.
    pub(in crate::application) web_console_url: Option<NodeServiceUrl>,
}

/// One problem found while serving a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct CommandDiagnostic {
    pub(in crate::application) message: String,
    /// The byte range of the command's source text the problem is in, or `None` when it has no
    /// location there.
    pub(in crate::application) span: Option<Range<usize>>,
}

impl CommandDiagnostic {
    /// A diagnostic that points at no part of the source.
    pub(in crate::application) fn unlocated(message: String) -> Self {
        Self {
            message,
            span: None,
        }
    }
}

/// Whether a command's result was produced by this request or recovered from the durable record
/// of an earlier request with the same execution reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum CommandOrigin {
    Executed,
    Recovered,
}

/// A command's result and where it came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct CommandResponse {
    pub(in crate::application) result: CommandResult,
    pub(in crate::application) origin: CommandOrigin,
}

impl CommandResponse {
    /// A result this request produced.
    pub(in crate::application) fn executed(result: CommandResult) -> Self {
        Self {
            result,
            origin: CommandOrigin::Executed,
        }
    }
}

/// One logical state inspection and the caller's requested presentation. The edge carries the
/// presentation only through reply construction; the wire envelope is format independent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct RenderedStateInspection {
    pub(in crate::application) inspection: nervix_client_wire::StateInspection,
    pub(in crate::application) format: nervix_models::InspectionFormat,
}

/// One complete part of a command reply, written while the command is still running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) enum CommandRecord {
    WasmState(nervix_client_wire::WasmStateRecord),
    Describe(nervix_client_wire::DescribeRecord),
}

/// Writes one complete part of a command reply while the command is still running. A part written
/// under a deadline is refused as `deadline` once it passes; a part without one waits for the
/// session to take it for as long as the session lives.
pub(in crate::application) type CommandRecordOutput<'a> =
    dyn FnMut(
            CommandRecord,
            Option<nervix_primitives::time::Instant>,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<(), nervix_models::StateInspectionRejection>,
        > + Send
        + 'a;

pub(in crate::application) fn discard_command_record(
    _record: CommandRecord,
    _deadline: Option<nervix_primitives::time::Instant>,
) -> futures_util::future::BoxFuture<'static, Result<(), nervix_models::StateInspectionRejection>> {
    Box::pin(std::future::ready(Ok(())))
}

/// Writes DESCRIBE records under the command's request and outside any time limit.
pub(in crate::application) struct DescribeRecordWriter<'output, 'command> {
    output: &'output mut CommandRecordOutput<'command>,
    open: bool,
}

impl<'output, 'command> DescribeRecordWriter<'output, 'command> {
    pub(in crate::application) fn new(output: &'output mut CommandRecordOutput<'command>) -> Self {
        Self { output, open: true }
    }

    async fn send(&mut self, record: DescribeRecord) -> Result<(), StateInspectionRejection> {
        (self.output)(CommandRecord::Describe(record), None).await
    }

    pub(in crate::application) async fn write(&mut self, record: DescribeRecord) {
        if self.open && self.send(record).await.is_err() {
            self.open = false;
        }
    }

    /// Writes the description header before any owner records. A session with a small collection
    /// or transfer limit can still receive its lines in separate records.
    pub(in crate::application) async fn start_bounded(
        &mut self,
        entity: DomainNodeRef,
        unit_count: u64,
        lines: Vec<String>,
        max_entries: NonZeroUsize,
    ) {
        if lines.len() <= max_entries.get() {
            let started = DescribeRecord::Started {
                entity: entity.clone(),
                statement: 0,
                unit_count,
                lines: lines.clone(),
            };
            match self.send(started).await {
                Ok(()) => return,
                Err(StateInspectionRejection::ReplyTooLarge) => {}
                Err(_) => {
                    self.open = false;
                    return;
                }
            }
        }
        self.write(DescribeRecord::Started {
            entity,
            statement: 0,
            unit_count,
            lines: Vec::new(),
        })
        .await;
        self.write_chunks(&lines, max_entries, |chunk| DescribeRecord::Details {
            lines: chunk.to_vec(),
        })
        .await;
    }

    /// Sends consecutive pieces of one result. The entry limit bounds the first attempt.
    /// If the encoded bytes still exceed the transfer limit, the session rejects the record
    /// before queuing any frames. Try again from the same entry with a smaller piece.
    pub(in crate::application) async fn write_chunks<T>(
        &mut self,
        mut remaining: &[T],
        max_entries: NonZeroUsize,
        make_record: impl Fn(&[T]) -> DescribeRecord,
    ) {
        let mut limit = max_entries.get();
        while self.open && !remaining.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let count = remaining.len().min(limit);
            let (chunk, rest) = remaining.split_at(count);
            match self.send(make_record(chunk)).await {
                Ok(()) => remaining = rest,
                Err(StateInspectionRejection::ReplyTooLarge) if count > 1 => {
                    limit = count.div_ceil(2);
                }
                Err(_) => self.open = false,
            }
        }
    }
}

/// A typed cluster user inspection together with the presentation format requested for its
/// command message, so session encoding can replace an oversized reply in the same format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct RenderedUserInspection {
    pub(in crate::application) inspection: nervix_models::UserInspection,
    pub(in crate::application) format: nervix_models::InspectionFormat,
}

/// The outcome of one session command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct CommandResult {
    pub(in crate::application) disposition: CommandDisposition,
    pub(in crate::application) message: String,
    pub(in crate::application) diagnostics: Vec<CommandDiagnostic>,
    /// The outcome of each statement of a multi-statement command, in written order. Empty for a
    /// single statement.
    pub(in crate::application) statements: Vec<CommandResult>,
    /// The transaction this session was bound to while serving the command.
    pub(in crate::application) transaction: Option<TransactionStatus>,
    /// The operation the command accepted into the transaction, with the preview it made current.
    pub(in crate::application) transaction_admission: Option<TransactionOperationAdmission>,
    /// The read of a command that inspected a transaction. It may name a transaction other than
    /// `transaction`, which keeps describing this session's own binding.
    pub(in crate::application) inspection: Option<Box<TransactionInspection>>,
    pub(in crate::application) entity_labels: Option<Box<nervix_models::EntityLabelsInspection>>,
    pub(in crate::application) node_inspection: Option<Box<nervix_models::NodeInspection>>,
    /// What the graph of a described domain is planned to hold in memory, and what it holds on
    /// each server.
    pub(in crate::application) domain_memory: Option<Box<DomainMemory>>,
    pub(in crate::application) state: Option<Box<RenderedStateInspection>>,
    /// The versions, entries and bindings a resource description read.
    pub(in crate::application) resource: Option<Box<ResourceDescription>>,
    /// The archive a completed backup assembled and retains for download.
    pub(in crate::application) backup: Option<Box<BackupArchiveSummary>>,
    /// What a restore applied, the step it failed at if one failed, or for a dry run what it
    /// would apply.
    pub(in crate::application) restore: Option<Box<RestoreReport>>,
    /// What the nodes discarded for the entities the command dropped. A multi-statement command
    /// reports every entity its statements dropped together.
    pub(in crate::application) drop_report: Option<Box<DropReport>>,
    /// How the stop the command requested ended and what it cut.
    pub(in crate::application) stop_report: Option<Box<StopReport>>,
    /// What a change of a state table's rows did in each partition. A change that was cancelled
    /// or failed in some partitions reports what the others did as well.
    pub(in crate::application) state_change: Option<Box<StateChangeReport>>,
    /// Where the graph the command changed is planned to hold more memory than its servers had
    /// room for, or not known to. A multi-statement command reports what each of its statements
    /// is warned about, in written order.
    pub(in crate::application) memory_warnings: Option<Box<MemoryWarnings>>,
    /// What a cluster status says of this node.
    pub(in crate::application) cluster_status: Option<Box<nervix_models::ClusterStatus>>,
    /// How the `SYNC` the command ran ended and how far each partition came, whatever the
    /// disposition. It travels with the reply only: no durable record keeps it.
    pub(in crate::application) sync_report: Option<Box<SyncReport>>,
    /// Typed cluster user directory, current login, single-user description, redacted creation
    /// declaration or refusal.
    pub(in crate::application) user_inspection: Option<Box<RenderedUserInspection>>,
}

impl CommandResult {
    /// A result with `disposition` and `message` that reports nothing else.
    pub(in crate::application) fn new(disposition: CommandDisposition, message: String) -> Self {
        Self {
            disposition,
            message,
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            inspection: None,
            entity_labels: None,
            node_inspection: None,
            domain_memory: None,
            state: None,
            resource: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            state_change: None,
            memory_warnings: None,
            cluster_status: None,
            sync_report: None,
            user_inspection: None,
        }
    }

    /// The drops the statements of a multi-statement command reported, together, or `None` when
    /// none of them dropped an entity that runs on nodes.
    pub(in crate::application) fn statement_drops(
        statements: &[CommandResult],
    ) -> Option<Box<DropReport>> {
        let mut drops: Option<Box<DropReport>> = None;
        for statement in statements {
            let Some(reported) = &statement.drop_report else {
                continue;
            };
            match &mut drops {
                Some(drops) => drops.merge(reported),
                None => drops = Some(reported.clone()),
            }
        }
        drops
    }

    /// The memory warnings of a multi-statement command, one statement's after the other's, or
    /// `None` when none of its statements has any.
    pub(in crate::application) fn statement_memory_warnings(
        statements: &[CommandResult],
    ) -> Option<Box<MemoryWarnings>> {
        let mut warnings: Option<Box<MemoryWarnings>> = None;
        for statement in statements {
            let Some(reported) = &statement.memory_warnings else {
                continue;
            };
            match &mut warnings {
                Some(warnings) => warnings.append(reported),
                None => warnings = Some(reported.clone()),
            }
        }
        warnings
    }

    /// Whether the command completed, whatever it found already present.
    pub(in crate::application) fn succeeded(&self) -> bool {
        matches!(self.disposition, CommandDisposition::Completed { .. })
    }

    /// Whether the command completed by finding what it creates already present.
    pub(in crate::application) fn found_existing(&self) -> bool {
        matches!(
            self.disposition,
            CommandDisposition::Completed {
                already_existed: true
            }
        )
    }

    /// Whether the command needs the leader and was not admitted here.
    pub(in crate::application) fn is_not_leader(&self) -> bool {
        matches!(self.disposition, CommandDisposition::NotLeader(_))
    }

    /// This result with what the change it reports is warned about: the typed warnings, and their
    /// lines after the message.
    pub(in crate::application) fn with_memory_warnings(
        mut self,
        warnings: Option<MemoryWarnings>,
    ) -> Self {
        let Some(warnings) = warnings else {
            return self;
        };
        let text = MemoryWarningText {
            warnings: &warnings,
            domain: None,
        };
        for warning in text.messages() {
            if !self.message.is_empty() {
                self.message.push('\n');
            }
            self.message.push_str(&warning);
        }
        self.memory_warnings = Some(Box::new(warnings));
        self
    }

    /// Replaces the disposition and message with a definitive failure, keeping what else the
    /// result reports.
    pub(in crate::application) fn fail(&mut self, message: String) {
        self.disposition = CommandDisposition::Failed;
        self.message = message;
    }
}

impl CommandDiagnostic {
    /// The span as a durable record keeps it. Every source a session executes arrived in a frame
    /// the session limits hold below four gibibytes, so a span beyond that has no location a
    /// record, or a client, could name, and is kept without one.
    fn durable_span(&self) -> Option<DiagnosticSpan> {
        let span = self.span.as_ref()?;
        let start = u32::try_from(span.start).ok()?;
        let end = u32::try_from(span.end).ok()?;
        Some(DiagnosticSpan { start, end })
    }

    fn from_durable(message: &str, span: Option<DiagnosticSpan>) -> Self {
        let span = span.map(|span| span.start.arch_into()..span.end.arch_into());
        Self {
            message: message.to_string(),
            span,
        }
    }
}

impl From<&CommandDiagnostic> for TransactionDiagnostic {
    fn from(diagnostic: &CommandDiagnostic) -> Self {
        Self {
            message: diagnostic.message.clone(),
            span: diagnostic.durable_span(),
        }
    }
}

impl From<&TransactionDiagnostic> for CommandDiagnostic {
    fn from(diagnostic: &TransactionDiagnostic) -> Self {
        Self::from_durable(&diagnostic.message, diagnostic.span)
    }
}

impl From<&CommandDiagnostic> for CommandExecutionDiagnostic {
    fn from(diagnostic: &CommandDiagnostic) -> Self {
        Self {
            message: diagnostic.message.clone(),
            span: diagnostic.durable_span(),
        }
    }
}

impl From<&CommandExecutionDiagnostic> for CommandDiagnostic {
    fn from(diagnostic: &CommandExecutionDiagnostic) -> Self {
        Self::from_durable(&diagnostic.message, diagnostic.span)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "command result tests observe what statements reported"
    )
)]
mod tests {
    use std::collections::BTreeMap;

    use meticulous::ResultExt as _;
    use nervix_models::{
        AwaitingMemory, DiscardedWorkKind, DropReport, MemoryWarnings, ModelKind, ModelName,
        NodeRef, PlanBasis, PlannedMemory,
    };

    use super::{CommandDisposition, CommandResult};

    fn statement(drop_report: Option<DropReport>) -> CommandResult {
        CommandResult {
            drop_report: drop_report.map(Box::new),
            ..CommandResult::new(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "dropped".to_string(),
            )
        }
    }

    fn emitter(name: &str) -> NodeRef {
        NodeRef::new(
            ModelKind::Emitter,
            ModelName::parse(name).assured("the test entity name is valid"),
        )
    }

    fn discarded(entity: &NodeRef, items: u64) -> DropReport {
        DropReport {
            entities: BTreeMap::from([(
                entity.clone(),
                BTreeMap::from([(DiscardedWorkKind::UndeliveredRecords, items)]),
            )]),
            ..DropReport::default()
        }
    }

    #[test]
    fn a_multi_statement_command_reports_every_entity_its_statements_dropped() {
        let published = emitter("published");
        let archived = emitter("archived");
        let drops = CommandResult::statement_drops(&[
            statement(Some(discarded(&published, 2))),
            statement(None),
            statement(Some(discarded(&archived, 1))),
        ]);

        let mut expected = discarded(&published, 2);
        expected.merge(&discarded(&archived, 1));
        assert_eq!(drops.as_deref(), Some(&expected));
        assert_eq!(expected.entities.len(), 2);
    }

    #[test]
    fn a_multi_statement_command_keeps_the_memory_warnings_of_each_statement_in_order() {
        let warned = |names: &[&str]| CommandResult {
            memory_warnings: Some(Box::new(MemoryWarnings {
                awaiting: names
                    .iter()
                    .map(|name| AwaitingMemory {
                        node: emitter(name),
                        planned: PlannedMemory::NOTHING,
                        basis: PlanBasis::Maximum,
                    })
                    .collect(),
                ..MemoryWarnings::default()
            })),
            ..statement(None)
        };
        let warnings = CommandResult::statement_memory_warnings(&[
            warned(&["second"]),
            statement(None),
            warned(&["first", "second"]),
        ]);

        let expected = warned(&["second", "first", "second"]).memory_warnings;
        assert_eq!(warnings, expected);
        assert_eq!(
            CommandResult::statement_memory_warnings(&[statement(None)]),
            None
        );
    }

    #[test]
    fn statements_that_dropped_nothing_that_runs_report_no_drop() {
        assert_eq!(CommandResult::statement_drops(&[]), None);
        assert_eq!(
            CommandResult::statement_drops(&[statement(None), statement(None)]),
            None
        );
    }
}
