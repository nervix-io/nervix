//! One statement the CLI sends, typed at the prompt or given to `--command`, how it ends, and the
//! lines that print its outcome.
//!
//! Layer: edges.
//!
//! - **Owns.** Serving the statements the CLI runs itself, streaming an upload with its progress
//!   line, sending every other statement through the client, interrupting a statement on Ctrl-C,
//!   printing each outcome and its diagnostics, telling the operator how to recover an outcome that
//!   did not arrive, and repeating such a statement under its identity when it runs again at the
//!   prompt.
//! - **Depends on.** `nervix-client-core`, the language layer's client statement parser, and the
//!   backup, restore, interrupt and status modules of this crate.
//! - **Must not know.** The server. It speaks the session API through the client core and nothing
//!   else.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{convert::Infallible, io, io::Write, ops::Range, path::PathBuf};

use arch_into::ArchInto as _;
use ariadne::{Color, Config, IndexType, Label, Report, ReportKind, Source};
use byte_unit::{Byte, UnitType};
use error_stack::Report as StackReport;
use nervix_client_core::{
    Client, ClientError as CoreClientError, CommandDisposition, CommandExecutionReference,
    CommandOutcome, Diagnostic, ExecutionHandle, LeaderRedirect, ResourceUploadIdentity, Restore,
    SourceSpan, StatementDisposition, StatementOutcome, TransactionStatus, wire::CancellationStage,
};
use nervix_models::{StateChangeOperation, Statement, UploadResource};
use nervix_plexus::client_statement::{
    ClientStatement, parse_client_statements, parse_upload_resource_query,
};
use nervix_primitives::sync::{
    Arc, CancellationToken,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use nervix_recovery::{Discarded as _, Reported as _};

use super::{
    ClientError, backup,
    interrupt::{interrupted, unless_interrupted},
    operation_wait::OperationWait,
    restore,
    status::RunEnd,
};

/// Where the statements a runner sends come from, which decides how the CLI tells its operator to
/// recover an outcome that did not arrive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatementSource {
    /// Typed at the REPL's prompt, where running the same statement again repeats it.
    Prompt,
    /// Given to `--command` or sent by a node administration subcommand: the run ends with the
    /// statement, and the operator passes its reference or identity to the next run.
    Arguments,
}

/// The execution reference and upload identity an operator passed back to repeat a statement
/// whose earlier run did not learn its outcome.
#[derive(Debug, Clone, Default)]
pub(super) struct Repetition {
    pub(super) reference: Option<CommandExecutionReference>,
    pub(super) upload_identity: Option<ResourceUploadIdentity>,
}

/// Whether the server can still tell how a statement ended once its answer did not arrive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutcomeRecord {
    /// The server keeps the outcome under the statement's execution reference.
    Kept,
    /// The server keeps nothing of a statement that did this to state rows, so running it again is
    /// another change.
    NotKept(StateChangeOperation),
    /// The server keeps nothing of a `SYNC`. What it saved stays saved, and running it again is
    /// always safe.
    SyncNotKept,
}

impl OutcomeRecord {
    /// The record of `query` as sent while the session is bound to `transaction`, if to any. An
    /// active transaction refuses a `SYNC` and a statement that changes state rows, and the server
    /// records that refusal like the outcome of every other statement of the transaction.
    fn of(query: &str, transaction: Option<&TransactionStatus>) -> Self {
        if transaction.is_some_and(|transaction| transaction.lifecycle().is_active()) {
            return Self::Kept;
        }
        let Ok(statements) = parse_client_statements(query) else {
            return Self::Kept;
        };
        match statements.as_slice() {
            [ClientStatement::Server(Statement::ChangeState(statement))] => {
                Self::NotKept(statement.change.operation())
            }
            [ClientStatement::Server(Statement::SyncDomain(_))] => Self::SyncNotKept,
            _ => Self::Kept,
        }
    }
}

/// A statement whose outcome did not arrive when the REPL last ran it, kept so that running it
/// again repeats it rather than starting another command. Stores only a session-keyed digest of
/// the submitted text so plaintext credentials are not retained beside the execution handle.
struct UncertainStatement {
    /// Session-keyed HMAC-SHA-256 tag of the submitted statement without surrounding whitespace.
    tag: [u8; nervix_crypto::mac::TAG_LEN],
    execution: ExecutionHandle,
}

/// Runs the statements of one CLI session, and keeps the last one whose outcome did not arrive.
pub(super) struct StatementRunner {
    source: StatementSource,
    repetition: Repetition,
    retry_key: nervix_crypto::mac::LookupKey,
    uncertain: Option<UncertainStatement>,
}

impl StatementRunner {
    /// A runner for the statements typed at the REPL's prompt.
    pub(super) fn at_prompt() -> Self {
        let secret = nervix_crypto::secret::SecretBytes::random();
        Self {
            source: StatementSource::Prompt,
            repetition: Repetition::default(),
            retry_key: nervix_crypto::mac::LookupKey::new(&secret),
            uncertain: None,
        }
    }

    /// A runner for the one statement `--command` or a subcommand sends, repeated under
    /// `repetition` when the operator passed one back.
    pub(super) fn for_arguments(repetition: Repetition) -> Self {
        let secret = nervix_crypto::secret::SecretBytes::random();
        Self {
            source: StatementSource::Arguments,
            repetition,
            retry_key: nervix_crypto::mac::LookupKey::new(&secret),
            uncertain: None,
        }
    }

    fn statement_tag(&self, query: &str) -> [u8; nervix_crypto::mac::TAG_LEN] {
        self.retry_key.tag(query.trim().as_bytes())
    }

    /// Runs `query`, prints its outcome, and returns how it ended. At the prompt a failed request
    /// is printed too; for arguments it is returned, so the run ends with its whole report.
    pub(super) async fn run(
        &mut self,
        client: &Client,
        query: String,
    ) -> Result<RunEnd, StackReport<ClientError>> {
        if let Some(describe) = backup::describe_backup_statement(&query) {
            let described = backup::run_describe_backup(&describe);
            let end = match &described {
                Ok(()) => RunEnd::Completed,
                Err(_) => RunEnd::Failed,
            };
            described.discarded("describing an archive already printed why it failed");
            return Ok(end);
        }
        let record = OutcomeRecord::of(&query, client.transaction_status().await.as_ref());
        let execution = self.execution_for(client, &query).await;
        let end = if let Some(restore) = restore::restore_statement(&query) {
            self.run_restore(client, &execution, &restore).await?
        } else if let Ok(upload) = parse_upload_resource_query(&query) {
            self.run_upload(client, &execution, upload).await?
        } else {
            self.run_command(client, &execution, &query, record).await?
        };
        if let (RunEnd::Uncertain, OutcomeRecord::Kept) = (end, record) {
            self.uncertain = Some(UncertainStatement {
                tag: self.statement_tag(&query),
                execution,
            });
        }
        Ok(end)
    }

    /// The execution `query` runs under: the uncertain statement's own when `query` repeats it in
    /// the same domain, which recovers its outcome, and otherwise a new one under the identity the
    /// operator passed back, if any.
    async fn execution_for(&mut self, client: &Client, query: &str) -> ExecutionHandle {
        if let Some(uncertain) = self.uncertain.take() {
            let domain = client.domain().await;
            if self
                .retry_key
                .verify(query.trim().as_bytes(), &uncertain.tag)
                && uncertain.execution.domain() == domain.as_ref()
            {
                let repeated = uncertain.execution;
                if parse_upload_resource_query(query).is_ok() {
                    emit_terminal_line(format!(
                        "repeating the uncertain upload under upload identity {}",
                        repeated.upload_identity()
                    ));
                } else {
                    emit_terminal_line(format!(
                        "repeating the uncertain statement under execution reference {}",
                        repeated.reference()
                    ));
                }
                return repeated;
            }
            self.uncertain = Some(uncertain);
        }
        let mut execution = client.prepare_execution(query.to_string()).await;
        if let Some(reference) = self.repetition.reference.clone() {
            execution = execution.with_reference(reference);
        }
        if let Some(identity) = self.repetition.upload_identity.clone() {
            execution = execution.with_upload_identity(identity);
        }
        execution
    }

    /// Sends a statement the server runs, or the client serves itself, and prints its outcome.
    /// The first Ctrl-C calls off the operation the statement waits with, by its id, or asks the
    /// server to cancel a command that does not wait, and then waits for what the server decided;
    /// a second one stops waiting.
    async fn run_command(
        &self,
        client: &Client,
        execution: &ExecutionHandle,
        query: &str,
        record: OutcomeRecord,
    ) -> Result<RunEnd, StackReport<ClientError>> {
        let cancellation = CancellationToken::new();
        let wait = OperationWait::default();
        let observed = wait.clone();
        // A streamed DESCRIBE writes each part as soon as it arrives, so the final reply, which
        // repeats the whole description, is not printed again once a part was shown.
        let streamed = Arc::new(AtomicBool::new(false));
        let shown = streamed.clone();
        let execution = execution
            .clone()
            .with_wait_observer(move |waiting| observed.observe(&waiting))
            .with_describe_records(move |record| {
                shown.store(true, Ordering::Release);
                for line in record.lines() {
                    emit_terminal_line(line.clone());
                }
            });
        let mut running =
            std::pin::pin!(client.execute_prepared_with_cancellation(&execution, &cancellation));
        let result = nervix_primitives::select! {
            result = &mut running => result,
            interrupt = interrupted() => {
                interrupt?;
                let calling_off = async {
                    match wait.operation() {
                        Some(operation) => call_off(client, &operation).await,
                        None => cancellation.cancel(),
                    }
                    // Only the statement's own outcome, or another Ctrl-C, ends the wait for it.
                    std::future::pending::<Infallible>().await
                };
                nervix_primitives::select! {
                    result = &mut running => result,
                    never = calling_off => match never {},
                    interrupt = interrupted() => {
                        interrupt?;
                        emit_terminal_line("interrupted: stopped waiting for the server's answer");
                        emit_terminal_line(self.command_recovery(
                            record,
                            "the command may have been admitted",
                            execution.reference(),
                        ));
                        return Ok(RunEnd::Uncertain);
                    }
                }
            }
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(report) => return self.command_failed(record, report),
        };
        if streamed.load(Ordering::Acquire) && outcome.succeeded() {
            return Ok(RunEnd::of_command(&outcome.disposition));
        }
        Ok(self.print_command_outcome(&outcome, query, record))
    }

    /// Prints a command's outcome, of which the server keeps `record`, and returns the worst ending
    /// of its statements.
    fn print_command_outcome(
        &self,
        outcome: &CommandOutcome,
        query: &str,
        record: OutcomeRecord,
    ) -> RunEnd {
        let mut end = RunEnd::of_command(&outcome.disposition);
        if outcome.statements.is_empty() {
            print_outcome(&PrintedOutcome::of_command(outcome), query);
            print_node_inspection_diagnostics(outcome);
        } else {
            for statement in &outcome.statements {
                print_outcome(&PrintedOutcome::of_statement(statement), query);
                end = end.max(RunEnd::of_statement(&statement.disposition));
            }
        }
        if let (CommandDisposition::OutcomeUnknown(_), Some(reference)) =
            (&outcome.disposition, &outcome.execution_reference)
        {
            emit_terminal_line(self.command_recovery(
                record,
                "the command was admitted",
                reference,
            ));
        }
        end
    }

    /// Prints why a statement's call failed and returns how it ended: cancelled before the server
    /// admitted it, not known yet, or failed.
    fn command_failed(
        &self,
        record: OutcomeRecord,
        report: StackReport<CoreClientError>,
    ) -> Result<RunEnd, StackReport<ClientError>> {
        match report.current_context() {
            CoreClientError::RequestCancelled {
                stage: CancellationStage::BeforeAdmission,
                ..
            } => {
                emit_terminal_line(
                    "cancelled: the command was not admitted, so it changed nothing",
                );
                Ok(RunEnd::Cancelled)
            }
            CoreClientError::UncertainCommand { reference } => {
                emit_terminal_line(format!("error: {report:#}"));
                emit_terminal_line(self.command_recovery(
                    record,
                    "the command may have been admitted",
                    reference,
                ));
                Ok(RunEnd::Uncertain)
            }
            CoreClientError::BackupDownload { reference } => {
                emit_terminal_line(format!("error: {report:#}"));
                emit_terminal_line(self.archive_recovery(reference));
                Ok(RunEnd::Uncertain)
            }
            CoreClientError::UncertainUpload { identity } => {
                emit_terminal_line(format!("error: {report:#}"));
                emit_terminal_line(self.upload_recovery(identity));
                Ok(RunEnd::Uncertain)
            }
            CoreClientError::CallCancelled | CoreClientError::RequestCancelled { .. } => {
                emit_terminal_line(
                    "interrupted: stopped waiting for the statement, which may still take effect",
                );
                Ok(RunEnd::Uncertain)
            }
            _ => self.request_failed(report),
        }
    }

    /// A request that failed and changed nothing: printed at the prompt, and returned for
    /// arguments, which end the run with its whole report.
    fn request_failed(
        &self,
        report: StackReport<CoreClientError>,
    ) -> Result<RunEnd, StackReport<ClientError>> {
        match self.source {
            StatementSource::Prompt => {
                emit_terminal_line(format!("error: {report:#}"));
                Ok(RunEnd::Failed)
            }
            StatementSource::Arguments => Err(report.change_context(ClientError::Request)),
        }
    }

    /// Streams a directory as a version of a resource, with a progress line while it sends. Ctrl-C
    /// stops sending: no request can cancel an upload, and the server may already hold the whole
    /// archive.
    async fn run_upload(
        &self,
        client: &Client,
        execution: &ExecutionHandle,
        upload: UploadResource,
    ) -> Result<RunEnd, StackReport<ClientError>> {
        let identifier = upload.identifier.to_string();
        let directory = PathBuf::from(upload.source_path);
        let Some(domain) = execution.domain().cloned() else {
            return self.request_failed(StackReport::new(CoreClientError::NoActiveDomain));
        };
        let identity = execution.upload_identity();
        let progress = UploadProgress::start(&identifier);
        let uploading = client.upload_resource_from_directory_with_identity(
            &identifier,
            &directory,
            domain,
            identity.clone(),
            progress.counter(),
        );
        let uploaded = unless_interrupted(uploading).await;
        let sent = progress.finish().await;
        let Some(result) = uploaded? else {
            emit_terminal_line(
                "interrupted: stopped sending the upload, which the server may have received whole",
            );
            emit_terminal_line(self.upload_recovery(identity));
            return Ok(RunEnd::Uncertain);
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(report) => return self.command_failed(OutcomeRecord::Kept, report),
        };
        if outcome.succeeded() {
            emit_terminal_line(format!(
                "upload resource '{identifier}' finished: {} sent, installed on every live node",
                human_bytes(sent),
            ));
            emit_terminal_line(outcome.message);
            return Ok(RunEnd::Completed);
        }
        emit_terminal_line(format!(
            "upload resource '{identifier}' failed after sending {}",
            human_bytes(sent),
        ));
        emit_terminal_line(format!("error: {}", outcome.message));
        if outcome.diagnostics.is_empty() {
            emit_terminal_line("- no diagnostics provided");
        } else {
            let query_source = format!(
                "UPLOAD RESOURCE {identifier} VERSION '{}';",
                directory.display()
            );
            print_diagnostics("upload", &query_source, &outcome.diagnostics);
        }
        Ok(RunEnd::Failed)
    }

    /// Streams the archive a `RESTORE` names under the execution's reference and prints its
    /// report. Ctrl-C stops streaming: no request can cancel a restore stream, and the server may
    /// already hold the whole archive.
    async fn run_restore(
        &self,
        client: &Client,
        execution: &ExecutionHandle,
        restore: &Restore,
    ) -> Result<RunEnd, StackReport<ClientError>> {
        let Some(result) = restore::stream_restore(client, restore, execution.reference()).await?
        else {
            emit_terminal_line(
                "interrupted: stopped streaming the restore archive, which the server may have \
                 received whole",
            );
            emit_terminal_line(self.command_recovery(
                OutcomeRecord::Kept,
                "the restore may have been admitted",
                execution.reference(),
            ));
            return Ok(RunEnd::Uncertain);
        };
        match result {
            Ok(outcome) => Ok(restore::print_restore_outcome(&outcome)),
            Err(report) => self.command_failed(OutcomeRecord::Kept, report),
        }
    }

    /// How the operator recovers the outcome of a command that `admission` describes, or finds out
    /// what it did where no `record` of it is kept.
    fn command_recovery(
        &self,
        record: OutcomeRecord,
        admission: &str,
        reference: &CommandExecutionReference,
    ) -> String {
        match (record, self.source) {
            (OutcomeRecord::NotKept(StateChangeOperation::Delete), _) => format!(
                "outcome: not known; {admission}. The server keeps no outcome of a DELETE ... \
                 STATE, so execution reference {reference} recovers none. A SHOW with the same \
                 condition lists the rows that are left, and running the statement again deletes \
                 them."
            ),
            // An updated row may no longer match, and a SET list may read what it wrote.
            (OutcomeRecord::NotKept(StateChangeOperation::Update), _) => format!(
                "outcome: not known; {admission}. The server keeps no outcome of an UPDATE ... \
                 STATE, so execution reference {reference} recovers none. A SHOW of the same \
                 table lists the values its rows have now. Running the statement again updates \
                 every row that matches then, also one it has updated already."
            ),
            (OutcomeRecord::SyncNotKept, _) => format!(
                "outcome: not known; {admission}. The server keeps no outcome of a SYNC, so \
                 execution reference {reference} recovers none. What it saved stays saved, and \
                 running the statement again is always safe."
            ),
            (OutcomeRecord::Kept, StatementSource::Prompt) => format!(
                "outcome: not known yet; {admission}. Run the same statement again to recover its \
                 outcome under execution reference {reference}."
            ),
            (OutcomeRecord::Kept, StatementSource::Arguments) => format!(
                "outcome: not known yet; {admission}. Run it again with --execution-reference \
                 {reference} to recover its outcome."
            ),
        }
    }

    /// How the operator recovers an upload whose outcome did not arrive.
    fn upload_recovery(&self, identity: &ResourceUploadIdentity) -> String {
        match self.source {
            StatementSource::Prompt => format!(
                "upload outcome: not known yet; the server may have installed it. Run the same \
                 statement again to recover its outcome under upload identity {identity}."
            ),
            StatementSource::Arguments => format!(
                "upload outcome: not known yet; the server may have installed it. Run it again \
                 with --upload-identity {identity} to recover its outcome."
            ),
        }
    }

    /// How the operator downloads the archive of a backup that completed without delivering it.
    fn archive_recovery(&self, reference: &CommandExecutionReference) -> String {
        match self.source {
            StatementSource::Prompt => format!(
                "archive: not downloaded; the backup completed. Run the same statement again to \
                 download its archive under execution reference {reference}."
            ),
            StatementSource::Arguments => format!(
                "archive: not downloaded; the backup completed. Run it again with \
                 --execution-reference {reference} to download its archive."
            ),
        }
    }
}

/// Calls off the operation the running statement waits with. The statement's own outcome tells
/// what became of it, so only a refusal is printed here.
async fn call_off(client: &Client, operation: &CommandExecutionReference) {
    emit_terminal_line(format!("interrupted: CANCEL '{operation}'"));
    match client.execute(format!("CANCEL '{operation}';")).await {
        Ok(outcome) if outcome.succeeded() => {}
        Ok(outcome) => emit_terminal_line(format!("error: {}", outcome.message)),
        Err(report) => emit_terminal_line(format!("error: {report:#}")),
    }
}

/// How much of its archive an upload has sent, and whether it is done sending.
struct UploadProgressState {
    sent: AtomicU64,
    finished: AtomicBool,
}

/// The progress line an upload draws while it streams its archive.
struct UploadProgress {
    state: Arc<UploadProgressState>,
    drawing: nervix_primitives::task::JoinHandle<()>,
}

impl UploadProgress {
    /// How long each frame of the upload's spinner is shown.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the upload spinner's frame cadence is display design: it samples a local \
                      byte counter and never paces the transfer"
        )
    )]
    const FRAME_INTERVAL: std::time::Duration = std::time::Duration::from_millis(120);

    /// Starts drawing the progress of uploading a version of `identifier`.
    fn start(identifier: &str) -> Self {
        let state = Arc::new(UploadProgressState {
            sent: AtomicU64::new(0),
            finished: AtomicBool::new(false),
        });
        let drawn = Arc::clone(&state);
        let identifier = identifier.to_string();
        let drawing = nervix_primitives::task::spawn(async move {
            let mut interval = nervix_primitives::declare_timer!(
                measurement,
                "Upload spinner, samples a local byte counter",
                nervix_primitives::time::interval(Self::FRAME_INTERVAL)
            );
            let frames = ["|", "/", "-", "\\"];
            let mut frame_index = 0_usize;
            loop {
                interval.tick().await;
                let bytes = drawn.sent.load(Ordering::Relaxed);
                if drawn.finished.load(Ordering::Relaxed) {
                    break;
                }
                render_progress_line(format!(
                    "{} upload resource '{}' {} (streaming archive)",
                    frames[frame_index % frames.len()],
                    identifier,
                    human_bytes(bytes),
                ));
                frame_index += 1;
            }
        });
        Self { state, drawing }
    }

    /// What the upload tells each number of archive bytes it hands to the transport.
    fn counter(&self) -> impl Fn(u64) + Send + Sync + Clone + 'static {
        let state = Arc::clone(&self.state);
        move |bytes| {
            state.sent.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Stops drawing, clears the line, and returns how many bytes the upload sent.
    async fn finish(self) -> u64 {
        self.state.finished.store(true, Ordering::Relaxed);
        // The task only renders the progress line, and `finished` has already told it to stop.
        // Losing its join tells the operator nothing the upload outcome does not already say.
        self.drawing
            .await
            .reported("rendering the upload progress line");
        clear_progress_line();
        self.state.sent.load(Ordering::Relaxed)
    }
}

/// One statement's outcome as the terminal prints it.
struct PrintedOutcome<'a> {
    disposition: CommandDisposition,
    message: &'a str,
    diagnostics: &'a [Diagnostic],
    /// Whether the message itself tells how each part of the statement ended.
    tells_each_part: bool,
}

impl<'a> PrintedOutcome<'a> {
    fn of_command(outcome: &'a CommandOutcome) -> Self {
        Self {
            disposition: outcome.disposition.clone(),
            message: &outcome.message,
            diagnostics: &outcome.diagnostics,
            tells_each_part: outcome.state_change.is_some() || outcome.user_inspection.is_some(),
        }
    }

    fn of_statement(outcome: &'a StatementOutcome) -> Self {
        let disposition = match &outcome.disposition {
            StatementDisposition::Completed { already_existed } => CommandDisposition::Completed {
                already_existed: *already_existed,
            },
            StatementDisposition::Failed => CommandDisposition::Failed,
            StatementDisposition::NotLeader(redirect) => {
                CommandDisposition::NotLeader(redirect.clone())
            }
        };
        Self {
            disposition,
            message: &outcome.message,
            diagnostics: &outcome.diagnostics,
            tells_each_part: false,
        }
    }

    /// Whether an outcome that did not complete leaves its reader without a cause: it carries no
    /// diagnostics, and its message does not tell how each part of the statement ended.
    fn is_unexplained(&self) -> bool {
        self.diagnostics.is_empty() && !self.tells_each_part
    }

    /// The lines printed for the outcome ahead of its diagnostics.
    fn summary(&self) -> Vec<String> {
        match &self.disposition {
            CommandDisposition::Completed { .. } | CommandDisposition::Unchanged => {
                if self.message.is_empty() {
                    return Vec::new();
                }
                vec![self.message.to_string()]
            }
            CommandDisposition::NotLeader(redirect) => vec![not_leader_line(redirect)],
            // The runner follows the message with how to recover the outcome.
            CommandDisposition::OutcomeUnknown(_) => {
                if self.message.is_empty() {
                    return Vec::new();
                }
                vec![self.message.to_string()]
            }
            CommandDisposition::Failed
            | CommandDisposition::UserNotFound(_)
            | CommandDisposition::PasswordProfileRefused(_)
            | CommandDisposition::UserAccessSelfTarget(_)
            | CommandDisposition::LastEnabledUser
            | CommandDisposition::TransactionDetached { .. }
            | CommandDisposition::TransactionTakenOver { .. }
            | CommandDisposition::ExecutionReferenceConflict(_)
            | CommandDisposition::ExecutionReferenceExpired
            | CommandDisposition::PreviewStale { .. } => vec![format!("error: {}", self.message)],
        }
    }
}

/// The topology line of a statement the serving node could not run because it is not the leader.
fn not_leader_line(redirect: &LeaderRedirect) -> String {
    let Some(leader) = &redirect.leader else {
        return "topology: not-a-leader".to_string();
    };
    match &leader.grpc_uri {
        Some(uri) => format!(
            "topology: not-a-leader, retry on leader '{}' at {uri}",
            leader.node
        ),
        None => format!("topology: not-a-leader, retry on leader '{}'", leader.node),
    }
}

fn print_outcome(outcome: &PrintedOutcome<'_>, query_source: &str) {
    for line in outcome.summary() {
        emit_terminal_line(line);
    }
    match outcome.disposition {
        CommandDisposition::Completed { .. } | CommandDisposition::Unchanged => {}
        CommandDisposition::OutcomeUnknown(_) => {
            if !outcome.diagnostics.is_empty() {
                print_diagnostics("remote", query_source, outcome.diagnostics);
            }
        }
        CommandDisposition::Failed
        | CommandDisposition::UserNotFound(_)
        | CommandDisposition::PasswordProfileRefused(_)
        | CommandDisposition::UserAccessSelfTarget(_)
        | CommandDisposition::LastEnabledUser
        | CommandDisposition::NotLeader(_)
        | CommandDisposition::TransactionDetached { .. }
        | CommandDisposition::TransactionTakenOver { .. }
        | CommandDisposition::ExecutionReferenceConflict(_)
        | CommandDisposition::ExecutionReferenceExpired
        | CommandDisposition::PreviewStale { .. } => {
            if outcome.is_unexplained() {
                emit_terminal_line("- no diagnostics provided");
            }
            print_diagnostics("remote", query_source, outcome.diagnostics);
        }
    }
}

fn emit_terminal_line(line: impl Into<String>) {
    println!("{}", line.into());
}

pub(super) fn print_node_inspection_diagnostics(outcome: &CommandOutcome) {
    if outcome.node_inspection.is_some() && outcome.succeeded() {
        for diagnostic in &outcome.diagnostics {
            eprintln!("{}", diagnostic.message);
        }
    }
}

fn render_progress_line(line: impl AsRef<str>) {
    print!("\r\x1b[2K{}", line.as_ref());
    io::stdout()
        .flush()
        .discarded("the next update redraws the progress line a failed flush left behind");
}

fn clear_progress_line() {
    print!("\r\x1b[2K");
    io::stdout()
        .flush()
        .discarded("the next update redraws the progress line a failed flush left behind");
}

pub(super) fn human_bytes(bytes: u64) -> String {
    let adjusted = Byte::from_u64(bytes).get_appropriate_unit(UnitType::Binary);
    format!("{adjusted:.1}")
}

pub(super) fn print_diagnostics(source_id: &str, source: &str, diagnostics: &[Diagnostic]) {
    let redacted = nervix_plexus::user::redact_user_passwords(source);
    let safe_source = if redacted.whole_submission_redacted() {
        ""
    } else {
        redacted.text()
    };
    let config = Config::default().with_index_type(IndexType::Byte);
    for diagnostic in diagnostics {
        let range = if redacted.whole_submission_redacted() {
            None
        } else {
            diagnostic_range(safe_source, diagnostic.span)
        };
        let report = match range {
            Some(range) => Report::build(ReportKind::Error, (source_id, range.clone()))
                .with_config(config)
                .with_message("server parse error")
                .with_label(
                    Label::new((source_id, range))
                        .with_message(diagnostic.message.clone())
                        .with_color(Color::Red),
                )
                .finish(),
            // A diagnostic without a location in this source renders without an underline. A
            // report without a label prints no source section, so its message carries the
            // diagnostic.
            None => Report::build(ReportKind::Error, (source_id, 0..0))
                .with_config(config)
                .with_message(format!("server parse error: {}", diagnostic.message))
                .finish(),
        };

        if let Err(err) = report.eprint((source_id, Source::from(safe_source))) {
            eprintln!("failed to render diagnostic: {err}");
        }
    }
}

/// The byte range of `source` a diagnostic underlines: its span, when the span lies within the
/// source and both of its ends fall on character boundaries.
fn diagnostic_range(source: &str, span: Option<SourceSpan>) -> Option<Range<usize>> {
    let span = span?;
    let start: usize = span.start().arch_into();
    let end: usize = span.end().arch_into();
    // A span never ends before it starts, and an offset past the end of the source is never a
    // character boundary, so the two checks keep the whole range inside the source.
    if !source.is_char_boundary(start) || !source.is_char_boundary(end) {
        return None;
    }
    Some(start..end)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_client_core::{TransactionLifecycle, TransactionPosition};
    use nervix_models::{
        ClusterNodeName, DomainName, FailedBranchChanges, ModelKind, ModelName, NodeRef,
        PartitionChangeOutcome, PartitionStateChange, ProcessorStateSection,
        StateChangeCancellation, StateChangeCounts, StateChangeReport, StateTable, Unit,
    };

    use super::*;

    #[test]
    fn upload_resource_query_is_parsed_locally() {
        let parsed = parse_upload_resource_query("UPLOAD RESOURCE proto VERSION '/tmp/proto';")
            .expect("parse should succeed");
        assert_eq!(parsed.identifier.as_str(), "proto");
        assert_eq!(
            PathBuf::from(parsed.source_path),
            PathBuf::from("/tmp/proto")
        );
    }

    #[test]
    fn human_bytes_uses_human_units() {
        assert_eq!(human_bytes(999), "999 B");
        assert_eq!(human_bytes(2048), "2.0 KiB");
        assert_eq!(human_bytes(5 * 1024 * 1024), "5.0 MiB");
    }

    fn span(start: u32, end: u32) -> Option<SourceSpan> {
        Some(SourceSpan::new(start, end).assured("the test span starts before it ends"))
    }

    #[test]
    fn diagnostic_ranges_stay_within_the_source_on_character_boundaries() {
        // `é` occupies bytes 7 and 8 of the ten-byte source.
        let source = "CREATE é;";
        assert_eq!(diagnostic_range(source, span(0, 6)), Some(0..6));
        assert_eq!(diagnostic_range(source, span(7, 9)), Some(7..9));
        assert_eq!(diagnostic_range(source, span(10, 10)), Some(10..10));
        assert_eq!(
            diagnostic_range(source, span(8, 9)),
            None,
            "a span that starts inside a character underlines nothing"
        );
        assert_eq!(
            diagnostic_range(source, span(7, 8)),
            None,
            "a span that ends inside a character underlines nothing"
        );
        assert_eq!(
            diagnostic_range(source, span(0, 11)),
            None,
            "a span past the end of the source underlines nothing"
        );
        assert_eq!(diagnostic_range(source, None), None);
    }

    #[test]
    fn rendering_a_diagnostic_never_panics_whatever_its_span() {
        let diagnostics = [
            None,
            span(8, 9),
            span(0, 11),
            span(u32::MAX, u32::MAX),
            span(0, 10),
        ]
        .map(|span| Diagnostic {
            message: "unexpected token".to_string(),
            span,
        });
        print_diagnostics("remote", "CREATE é;", &diagnostics);
        print_diagnostics("remote", "", &diagnostics);
    }

    fn leader(grpc_uri: Option<&str>) -> LeaderRedirect {
        LeaderRedirect {
            leader: Some(nervix_client_core::NodeEndpoints {
                node: ClusterNodeName::parse("node-2").assured("a valid node name"),
                grpc_uri: grpc_uri
                    .map(|uri| url::Url::parse(uri).assured("the test URI is a valid URL")),
                web_console_uri: None,
            }),
        }
    }

    fn summary(disposition: CommandDisposition, message: &str) -> Vec<String> {
        PrintedOutcome {
            disposition,
            message,
            diagnostics: &[],
            tells_each_part: false,
        }
        .summary()
    }

    #[test]
    fn outcome_summaries_follow_their_disposition() {
        let completed = CommandDisposition::Completed {
            already_existed: false,
        };
        assert_eq!(summary(completed.clone(), "created"), ["created"]);
        assert!(summary(completed, "").is_empty());
        assert_eq!(
            summary(CommandDisposition::Failed, "unknown relay"),
            ["error: unknown relay"]
        );
        assert_eq!(
            summary(CommandDisposition::ExecutionReferenceExpired, "expired",),
            ["error: expired"]
        );
        assert_eq!(
            summary(
                CommandDisposition::NotLeader(leader(Some("http://127.0.0.1:47393"))),
                "",
            ),
            ["topology: not-a-leader, retry on leader 'node-2' at http://127.0.0.1:47393/"]
        );
        assert_eq!(
            summary(CommandDisposition::NotLeader(leader(None)), ""),
            ["topology: not-a-leader, retry on leader 'node-2'"]
        );
        assert_eq!(
            summary(
                CommandDisposition::NotLeader(LeaderRedirect { leader: None }),
                "",
            ),
            ["topology: not-a-leader"]
        );

        assert_eq!(
            summary(
                CommandDisposition::OutcomeUnknown(
                    nervix_client_core::UnknownOutcomeCause::StillApplying
                ),
                "the command is still applying",
            ),
            ["the command is still applying"]
        );
    }

    #[test]
    fn statement_outcomes_print_like_the_command_outcomes_they_are_part_of() {
        let statements = [
            StatementOutcome {
                disposition: StatementDisposition::Completed {
                    already_existed: true,
                },
                message: "domain 'orders' already exists".to_string(),
                diagnostics: Vec::new(),
            },
            StatementOutcome {
                disposition: StatementDisposition::Failed,
                message: "unknown schema 'order'".to_string(),
                diagnostics: Vec::new(),
            },
            StatementOutcome {
                disposition: StatementDisposition::NotLeader(leader(None)),
                message: String::new(),
                diagnostics: Vec::new(),
            },
        ];

        let lines = statements
            .iter()
            .map(|statement| PrintedOutcome::of_statement(statement).summary())
            .collect::<Vec<_>>();

        assert_eq!(
            lines,
            [
                vec!["domain 'orders' already exists".to_string()],
                vec!["error: unknown schema 'order'".to_string()],
                vec!["topology: not-a-leader, retry on leader 'node-2'".to_string()],
            ]
        );
    }

    const REFERENCE: &str = "01a1f3c2-7e4b-7a10-9c3d-5b2e8f6a1d00";

    fn reference() -> CommandExecutionReference {
        CommandExecutionReference::parse(REFERENCE).assured("the test reference is a UUID")
    }

    fn cancelled(stage: CancellationStage) -> StackReport<CoreClientError> {
        StackReport::new(CoreClientError::RequestCancelled {
            request: nervix_client_core::RequestKind::Command,
            stage,
        })
    }

    #[test]
    fn a_failed_call_ends_as_what_its_typed_cause_says_about_the_command() {
        let prompt = StatementRunner::at_prompt();
        let arguments = StatementRunner::for_arguments(Repetition::default());

        let not_admitted = arguments.command_failed(
            OutcomeRecord::Kept,
            cancelled(CancellationStage::BeforeAdmission),
        );
        assert_eq!(not_admitted.ok(), Some(RunEnd::Cancelled));

        let admitted = cancelled(CancellationStage::AfterAdmission).change_context(
            CoreClientError::UncertainCommand {
                reference: reference(),
            },
        );
        assert_eq!(
            arguments.command_failed(OutcomeRecord::Kept, admitted).ok(),
            Some(RunEnd::Uncertain)
        );

        let stopped = StackReport::new(CoreClientError::CallCancelled);
        assert_eq!(
            prompt.command_failed(OutcomeRecord::Kept, stopped).ok(),
            Some(RunEnd::Uncertain)
        );

        let undelivered = StackReport::new(CoreClientError::RetryDeadline).change_context(
            CoreClientError::BackupDownload {
                reference: reference(),
            },
        );
        assert_eq!(
            prompt.command_failed(OutcomeRecord::Kept, undelivered).ok(),
            Some(RunEnd::Uncertain)
        );

        let refused = StackReport::new(CoreClientError::RetryDeadline);
        assert_eq!(
            prompt.command_failed(OutcomeRecord::Kept, refused).ok(),
            Some(RunEnd::Failed)
        );
        let refused = StackReport::new(CoreClientError::RetryDeadline);
        let Err(report) = arguments.command_failed(OutcomeRecord::Kept, refused) else {
            panic!("a failed request ends a run of arguments with its whole report");
        };
        assert!(matches!(report.current_context(), ClientError::Request));
    }

    #[test]
    fn a_recovery_line_names_the_identity_and_how_its_source_repeats_it() {
        let prompt = StatementRunner::at_prompt();
        let arguments = StatementRunner::for_arguments(Repetition::default());
        let reference = reference();
        assert_eq!(
            arguments.command_recovery(
                OutcomeRecord::Kept,
                "the command may have been admitted",
                &reference
            ),
            format!(
                "outcome: not known yet; the command may have been admitted. Run it again with \
                 --execution-reference {REFERENCE} to recover its outcome."
            )
        );
        assert_eq!(
            prompt.command_recovery(OutcomeRecord::Kept, "the command was admitted", &reference),
            format!(
                "outcome: not known yet; the command was admitted. Run the same statement again \
                 to recover its outcome under execution reference {REFERENCE}."
            )
        );
        let identity =
            ResourceUploadIdentity::parse("upload-1").assured("the test identity is valid");
        assert_eq!(
            arguments.upload_recovery(&identity),
            "upload outcome: not known yet; the server may have installed it. Run it again with \
             --upload-identity upload-1 to recover its outcome."
        );
        assert_eq!(
            prompt.upload_recovery(&identity),
            "upload outcome: not known yet; the server may have installed it. Run the same \
             statement again to recover its outcome under upload identity upload-1."
        );
        assert!(arguments.archive_recovery(&reference).contains(&format!(
            "--execution-reference {REFERENCE} to download its archive"
        )));
    }

    /// The status of a session bound to a transaction in `lifecycle` that holds no statement.
    fn bound_to(lifecycle: TransactionLifecycle) -> TransactionStatus {
        TransactionStatus::new(
            "tx-1".to_string(),
            DomainName::parse("default").assured("the test domain name is valid"),
            lifecycle,
            TransactionPosition::new(0),
            0,
        )
        .assured("a transaction without statements is consistent")
    }

    #[test]
    fn a_state_change_whose_answer_was_lost_is_told_to_look_and_not_to_recover() {
        let deletion =
            "DELETE RELAY profiles MATERIALIZED STATE record WHERE branch.tenant = 'acme';";
        let update =
            "UPDATE RELAY profiles MATERIALIZED STATE record SET logins = state.logins + 1;";
        let ended = bound_to(TransactionLifecycle::Committed);
        for (unrecorded, operation) in [
            (deletion, StateChangeOperation::Delete),
            (
                "DELETE DEDUPLICATOR seen_txns STATE keys;",
                StateChangeOperation::Delete,
            ),
            (
                "DELETE INFERENCER running STATE state WHERE branch.tenant = 'acme';",
                StateChangeOperation::Delete,
            ),
            (update, StateChangeOperation::Update),
            (
                "UPDATE INFERENCER running STATE state SET total = [0.0, 0.0];",
                StateChangeOperation::Update,
            ),
        ] {
            for transaction in [None, Some(&ended)] {
                assert_eq!(
                    OutcomeRecord::of(unrecorded, transaction),
                    OutcomeRecord::NotKept(operation),
                    "{unrecorded} in {transaction:?}"
                );
            }
            // An open transaction refuses the statement, and the refusal can be recovered.
            for lifecycle in [TransactionLifecycle::Open, TransactionLifecycle::Committing] {
                let transaction = bound_to(lifecycle);
                assert_eq!(
                    OutcomeRecord::of(unrecorded, Some(&transaction)),
                    OutcomeRecord::Kept,
                    "{unrecorded} in {transaction:?}"
                );
            }
        }
        for recorded in [
            "CREATE RESOURCE orders_model;",
            "SHOW DEDUPLICATOR seen_txns STATE keys;",
            "BEGIN; DELETE DEDUPLICATOR seen_txns STATE keys; COMMIT;",
            "BEGIN; UPDATE RELAY profiles MATERIALIZED STATE record SET enabled = false; COMMIT;",
            "no statement",
        ] {
            assert_eq!(
                OutcomeRecord::of(recorded, None),
                OutcomeRecord::Kept,
                "{recorded}"
            );
        }
        for runner in [
            StatementRunner::at_prompt(),
            StatementRunner::for_arguments(Repetition::default()),
        ] {
            assert_eq!(
                runner.command_recovery(
                    OutcomeRecord::of(deletion, None),
                    "the command may have been admitted",
                    &reference(),
                ),
                format!(
                    "outcome: not known; the command may have been admitted. The server keeps no \
                     outcome of a DELETE ... STATE, so execution reference {REFERENCE} recovers \
                     none. A SHOW with the same condition lists the rows that are left, and \
                     running the statement again deletes them."
                )
            );
            assert_eq!(
                runner.command_recovery(
                    OutcomeRecord::of(update, None),
                    "the command may have been admitted",
                    &reference(),
                ),
                format!(
                    "outcome: not known; the command may have been admitted. The server keeps no \
                     outcome of an UPDATE ... STATE, so execution reference {REFERENCE} recovers \
                     none. A SHOW of the same table lists the values its rows have now. Running \
                     the statement again updates every row that matches then, also one it has \
                     updated already."
                )
            );
        }
    }

    #[test]
    fn a_sync_whose_answer_was_lost_is_told_to_run_again_and_not_to_recover() {
        let sync = "SYNC DURABLE TO ALL REPLICAS CANCEL AFTER 5m;";
        for transaction in [None, Some(bound_to(TransactionLifecycle::Committed))] {
            assert_eq!(
                OutcomeRecord::of(sync, transaction.as_ref()),
                OutcomeRecord::SyncNotKept,
                "{transaction:?}"
            );
        }
        // An open transaction refuses the statement, and the refusal can be recovered.
        let open = bound_to(TransactionLifecycle::Open);
        assert_eq!(OutcomeRecord::of(sync, Some(&open)), OutcomeRecord::Kept);
        assert_eq!(
            OutcomeRecord::of("BEGIN; SYNC DURABLE TO OWNER; COMMIT;", None),
            OutcomeRecord::Kept
        );
        for runner in [
            StatementRunner::at_prompt(),
            StatementRunner::for_arguments(Repetition::default()),
        ] {
            assert_eq!(
                runner.command_recovery(
                    OutcomeRecord::of(sync, None),
                    "the command may have been admitted",
                    &reference(),
                ),
                format!(
                    "outcome: not known; the command may have been admitted. The server keeps no \
                     outcome of a SYNC, so execution reference {REFERENCE} recovers none. What it \
                     saved stays saved, and running the statement again is always safe."
                )
            );
        }
    }

    /// A deletion that `CANCEL AFTER` ended once partition 0 was done and before partition 1 began.
    fn half_done_deletion() -> StateChangeReport {
        let name = ModelName::parse("seen_txns").assured("the test entity name is valid");
        StateChangeReport {
            target: NodeRef::new(ModelKind::Deduplicator, name),
            table: nervix_models::ChangedStateTable::Builtin(StateTable::Section(
                ProcessorStateSection::Keys,
            )),
            operation: StateChangeOperation::Delete,
            partitions: vec![
                PartitionStateChange {
                    unit: Unit::partition(0),
                    counts: StateChangeCounts {
                        branches_examined: 2,
                        branches_changed: 1,
                        rows_changed: 4,
                        rows_in_flight: 0,
                    },
                    outcome: PartitionChangeOutcome::Applied,
                },
                PartitionStateChange {
                    unit: Unit::partition(1),
                    counts: StateChangeCounts::default(),
                    outcome: PartitionChangeOutcome::Cancelled(
                        StateChangeCancellation::LimitPassed,
                    ),
                },
            ],
            failed_branches: FailedBranchChanges::default(),
        }
    }

    /// The outcome of a command that carries nothing beside its disposition and text.
    fn plain_outcome(disposition: CommandDisposition, message: &str) -> CommandOutcome {
        CommandOutcome {
            execution_reference: Some(reference()),
            origin: None,
            disposition,
            message: message.to_string(),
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

    #[test]
    fn a_command_of_several_statements_ends_as_its_worst_statement() {
        let statement = |disposition| StatementOutcome {
            disposition,
            message: String::new(),
            diagnostics: Vec::new(),
        };
        let completed = CommandDisposition::Completed {
            already_existed: false,
        };
        let mut outcome = plain_outcome(completed, "");
        outcome.statements = vec![
            statement(StatementDisposition::Completed {
                already_existed: false,
            }),
            statement(StatementDisposition::Failed),
        ];
        let runner = StatementRunner::for_arguments(Repetition::default());
        assert_eq!(
            runner.print_command_outcome(
                &outcome,
                "CREATE DOMAIN a; CREATE DOMAIN b;",
                OutcomeRecord::Kept,
            ),
            RunEnd::Failed
        );
    }

    #[test]
    fn a_state_change_that_stopped_part_way_fails_the_run_and_shows_every_partition() {
        let query = "DELETE DEDUPLICATOR seen_txns STATE keys CANCEL AFTER 10s;";
        let runner = StatementRunner::for_arguments(Repetition::default());

        let applied = "deleted 4 rows of table 'keys' of deduplicator 'seen_txns' in 1 of 2 \
                       examined branches\npartition 0: deleted 4 rows in 1 of 2 examined branches";
        let completed = CommandDisposition::Completed {
            already_existed: false,
        };
        let mut outcome = plain_outcome(completed, applied);
        let mut report = half_done_deletion();
        report.partitions.truncate(1);
        outcome.state_change = Some(Box::new(report));
        assert_eq!(PrintedOutcome::of_command(&outcome).summary(), [applied]);
        assert_eq!(
            runner.print_command_outcome(
                &outcome,
                query,
                OutcomeRecord::NotKept(StateChangeOperation::Delete),
            ),
            RunEnd::Completed
        );

        let cancelled = "cancelled in 1 of 2 partitions: the statement's CANCEL AFTER passed; \
                         deleted 4 rows of table 'keys' of deduplicator 'seen_txns' in 1 of 2 \
                         examined branches\npartition 0: deleted 4 rows in 1 of 2 examined \
                         branches\npartition 1: deleted 0 rows in 0 of 0 examined branches; \
                         cancelled: the statement's CANCEL AFTER passed";
        let mut outcome = plain_outcome(CommandDisposition::Failed, cancelled);
        outcome.state_change = Some(Box::new(half_done_deletion()));
        let printed = PrintedOutcome::of_command(&outcome);
        assert_eq!(printed.summary(), [format!("error: {cancelled}")]);
        // The message told how each partition ended, so no line says that a cause is missing.
        assert!(!printed.is_unexplained());
        assert_eq!(
            runner.print_command_outcome(
                &outcome,
                query,
                OutcomeRecord::NotKept(StateChangeOperation::Delete),
            ),
            RunEnd::Failed
        );

        let refused = plain_outcome(CommandDisposition::Failed, "the statement was refused");
        assert!(PrintedOutcome::of_command(&refused).is_unexplained());
    }

    #[test]
    fn cluster_status_shows_under_replicated_units_unchanged() {
        let message = "[schedule]\n- domain=orders kind=deduplicator name=ledger owner=node-1 \
                       replicas=- requested_replicas=1";
        let mut outcome = plain_outcome(
            CommandDisposition::Completed {
                already_existed: false,
            },
            message,
        );
        outcome.cluster_status = Some(Box::new(nervix_models::ClusterStatus {
            node: nervix_models::ClusterNodeName::parse("node-1")
                .assured("the test node name is valid"),
            graphs: nervix_models::NodeGraphs {
                loaded_revision: Some(1),
                refused: None,
            },
            under_replicated_units: vec![nervix_models::UnderReplicatedUnit {
                domain: nervix_models::DomainName::parse("orders")
                    .assured("the test domain name is valid"),
                node: NodeRef::new(
                    ModelKind::Deduplicator,
                    ModelName::parse("ledger").assured("the test entity name is valid"),
                ),
                unit: Unit::SINGLE,
                replicas: 0,
                requested_replicas: 1,
            }],
        }));

        assert_eq!(PrintedOutcome::of_command(&outcome).summary(), [message]);
        assert_eq!(
            outcome
                .cluster_status
                .as_deref()
                .map(|status| status.under_replicated_units.len()),
            Some(1)
        );
    }
}
