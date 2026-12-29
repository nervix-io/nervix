//! The client: one session with a server, the statements it executes, and the transaction it
//! holds.
//!
//! Layer: edges.
//!
//! - **Owns.** Sending requests on the current exchange, the redirects, retries and reconnects a
//!   reply calls for, the session's selected domain and transaction binding, the statements the
//!   client serves itself, and installing a new exchange, on which it restores what it holds before
//!   it attaches its transaction.
//! - **Depends on.** The exchange dispatcher, the restoration of a new exchange, the connector, the
//!   wire contract, and the language layer for splitting and classifying statements.
//! - **Must not know.** How a frame is routed off an exchange.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU32, path::PathBuf, time::Duration};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    AttachDisposition, AttachDomainClockRequest, AttachTransactionRequest, ClientMessage,
    ClientRequest, CommandDisposition, CommandRequest, DescribeRecord, DetachDomainClockRequest,
    DomainClockAttachOutcome, DomainClockDetachOutcome, DomainInfo, InspectTransactionRequest,
    InspectionOutcome, Leadership, ProgressInterval, ReplyBody, SubscribeRequest, SubscriptionType,
    UnsubscribeRequest, WaitingOperation, WasmStateRecord,
};
use nervix_models::{
    Backup, CommandExecutionReference, CreateSubscription, DomainName, ResourceUploadIdentity,
    Restore, Statement, SubscriptionName, TransactionInspectionTarget, TransactionOperationNumber,
    TransactionPosition, TransactionPreviewIdentity, TransactionStatus, UploadResource,
};
use nervix_plexus::client_statement::{
    ClientStatement, ClientStatementGrammar, ParsedClientStatement,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, Mutex, OwnedMutexGuard, StdArc as SharedClientArc},
    time::{Instant, sleep, uuid_v7},
};
use tonic::transport::Channel;
use url::Url;

#[cfg(feature = "autocomplete")]
use crate::events::{AutocompleteOutcome, AutocompleteSuggestion};
use crate::{
    call_deadline::CallDeadline,
    cancellation::CallCancellation,
    connection::{
        ConnectOptions, EndpointValidationError, GrpcConnector, ServerDirectory, TlsRequirement,
    },
    domain_clock::{AttachedDomainClock, ClockReadStep, DomainClockEvent},
    error::{ClientError, EventStreamKind, RequestKind},
    events::{ServerEvent, SubscriptionEvent, SubscriptionRequest},
    exchange::{
        DescribeRecordObserver, EventQueueError, Exchange, ExchangeRequests, RequestObservers,
        RequestSilence, SessionEvents, Takeover, WaitObserver, WasmRecordObserver,
    },
    outcome::{CommandOutcome, Routing},
    recovery_turns::RecoveryTurns,
    restoration::Restoration,
    subscriptions::{
        Cancellation, DeleteAttempt, DeletionResolution, DeletionTarget, DesiredSubscriptionEvent,
        RestoreAttempt, SubscriptionContract, SubscriptionLifecycle,
    },
};

nervix_primitives::thread_local! {
    /// The grammar this thread classifies and splits statements with. Building the grammar costs
    /// far more than parsing a statement with it, and it cannot move between threads, so each
    /// thread that prepares a command builds it once, for its first one.
    static STATEMENT_GRAMMAR: ClientStatementGrammar = ClientStatementGrammar::new();
}

/// Lends `read` the grammar this thread parses statements with.
pub(crate) fn with_statement_grammar<T>(read: impl FnOnce(&ClientStatementGrammar) -> T) -> T {
    STATEMENT_GRAMMAR.with(read)
}

/// What a command expects of the transaction it runs against.
///
/// A position fences an append to the queue it was written for; a preview fences a commit to the
/// transaction the caller actually read. Both travel together because a command carries at most
/// one of each and neither means anything without the attached transaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TransactionExpectation {
    /// The accepted-operation position an append expects.
    pub(crate) position: Option<TransactionPosition>,
    /// The whole-transaction preview a COMMIT expects to apply.
    pub(crate) preview: Option<TransactionPreviewIdentity>,
}

/// Why the client refuses a statement it serves itself, or a stream of its own, while the session
/// holds an active transaction: none of them is transaction content.
pub(crate) const LOCAL_STATEMENT_IN_TRANSACTION: &str =
    "client-local commands are not allowed while a transaction is active";

/// One prepared statement's identity and inputs. Keep this handle to retry a durable command
/// after a cancelled waiter or an uncertain transport result: every attempt uses the same domain,
/// transaction fence and durable execution reference. DELETE ... STATE and UPDATE ... STATE are not
/// durable: running their handle again changes the rows that match then. CREATE SUBSCRIPTION,
/// DELETE SUBSCRIPTION, ATTACH DOMAIN CLOCK and DETACH DOMAIN CLOCK are session-local requests.
/// Their reference is not a durable identity. Repeating any of these requests may be refused after
/// the first succeeded; for example, a repeated DELETE fails when the subscription is already
/// absent. Inspect the current session state to learn their effect.
#[derive(Clone)]
pub struct ExecutionHandle {
    query: String,
    route: StatementRoute,
    reference: CommandExecutionReference,
    domain: Option<DomainName>,
    expectation: TransactionExpectation,
    upload_identity: ResourceUploadIdentity,
    observers: RequestObservers,
}

impl std::fmt::Debug for ExecutionHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_query = nervix_plexus::user::redact_user_passwords(&self.query);
        formatter
            .debug_struct("ExecutionHandle")
            .field("query", &redacted_query.text())
            .field("route", &self.route)
            .field("reference", &self.reference)
            .field("domain", &self.domain)
            .field("expectation", &self.expectation)
            .field("upload_identity", &self.upload_identity)
            .field("observers", &self.observers)
            .finish()
    }
}

impl Drop for ExecutionHandle {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.query);
    }
}

impl ExecutionHandle {
    pub fn reference(&self) -> &CommandExecutionReference {
        &self.reference
    }

    pub fn domain(&self) -> Option<&DomainName> {
        self.domain.as_ref()
    }

    pub fn upload_identity(&self) -> &ResourceUploadIdentity {
        &self.upload_identity
    }

    /// The same durable command under `reference`, the execution reference an earlier run of it
    /// was given. Running a session-local request with this handle does not recover its earlier
    /// outcome under the reference.
    pub fn with_reference(mut self, reference: CommandExecutionReference) -> Self {
        self.reference = reference;
        self
    }

    /// The same upload under `identity`, the upload identity an earlier run of it was given.
    /// Running it with the same archive recovers that run's outcome rather than installing
    /// another version.
    pub fn with_upload_identity(mut self, identity: ResourceUploadIdentity) -> Self {
        self.upload_identity = identity;
        self
    }

    /// The same execution, calling `observe` with the operation its command waits with whenever the
    /// server reports that it waits, the first time as soon as the wait begins. Such a wait has no
    /// time limit of its own: `CANCEL '<id>'` calls the operation off, and `ENFORCE '<id>'` forces
    /// one through whose kind can be enforced, from this client or any other.
    ///
    /// The callback runs on the session reader and must return promptly. A report is repeated, so
    /// the callback may be called more than once for one wait.
    pub fn with_wait_observer(
        mut self,
        observe: impl Fn(WaitingOperation) + Send + Sync + 'static,
    ) -> Self {
        self.observers.waits = Some(Arc::new(WaitObserver::new(observe)));
        self
    }

    /// The same execution, calling `receive` with each part of a streamed `DESCRIBE` as soon as
    /// it arrives: first the description that needs no owner, then each unit's summary and the
    /// metrics in the order they became ready. The terminal outcome still carries the complete
    /// description, units in unit order.
    ///
    /// The callback runs on the session reader and must return promptly. Once it has received a
    /// part, a lost session ends the call rather than running the command again, so no part is
    /// shown twice.
    pub fn with_describe_records(
        mut self,
        receive: impl Fn(DescribeRecord) + Send + Sync + 'static,
    ) -> Self {
        self.observers.describe_records = Some(Arc::new(DescribeRecordObserver::new(receive)));
        self
    }

    pub(crate) fn can_have_admitted_command(&self) -> bool {
        matches!(
            self.route,
            StatementRoute::Command
                | StatementRoute::UpdateState
                | StatementRoute::ResolveOperation
                | StatementRoute::Backup(_)
                | StatementRoute::Restore(_)
        )
    }
}

/// Whether a lost session was replaced by a working one.
pub(crate) enum SessionRecovery {
    Unavailable,
    Ready,
}

/// Evidence retained across attempts of one logical command. A later local refusal cannot
/// establish the outcome of an earlier attempt whose admission or reply was lost.
#[derive(Default)]
struct CommandAttempts {
    last_unresolved_answer: Option<ClientError>,
    admission_possible: bool,
}

impl CommandAttempts {
    fn observe(&mut self, attempt: &error_stack::Result<CommandOutcome, ClientError>) {
        match attempt {
            Err(report) if report.current_context().can_hide_admitted_work() => {
                self.admission_possible = true;
            }
            Ok(outcome) => {
                self.admission_possible |=
                    matches!(outcome.disposition, CommandDisposition::OutcomeUnknown(_));
                if !matches!(outcome.routing(), Routing::Complete) {
                    self.last_unresolved_answer = Some(ClientError::LastUnresolvedAnswer {
                        disposition: outcome.disposition.clone(),
                        message: outcome.message.clone(),
                    });
                }
            }
            _ => {}
        }
    }

    /// Whether the latest attempt's result is the command's own, because another attempt could
    /// repeat what an earlier one did: the observers of `execution` would be given the same records
    /// again, or an `UPDATE ... STATE` that a server may have received would update its rows a
    /// second time. Only the caller can tell whether such a command may run again.
    fn forbid_another(&self, execution: &ExecutionHandle) -> bool {
        if execution.observers.delivered_records() {
            return true;
        }
        self.admission_possible && matches!(execution.route, StatementRoute::UpdateState)
    }
}

/// Whether recovery may reuse a session another request has already restored.
#[derive(Clone, Copy)]
pub(crate) enum RecoveryMode {
    IfClosed,
    Replace,
    TransportOnlyIfClosed,
}

/// When a session recovery stops reconnecting.
#[derive(Clone, Copy)]
pub(crate) enum RecoveryDeadline {
    /// The client's retry budget, counted from when the recovery starts to reconnect.
    RetryBudget,
    /// One attempt on every known server, within the client's retry budget.
    OneRound,
    /// The deadline of the call the recovery serves, which every redirect and reconnect of that
    /// call shares.
    Call(Instant),
}

impl RecoveryDeadline {
    /// The instant a recovery that starts to reconnect now gives up at.
    pub(crate) fn gives_up_at(self, connector: &GrpcConnector) -> Instant {
        match self {
            Self::RetryBudget | Self::OneRound => Instant::now() + connector.retry_timeout(),
            Self::Call(deadline) => deadline,
        }
    }
}

/// How the client serves a query.
#[derive(Debug, Clone)]
enum StatementRoute {
    /// A statement the client answers itself.
    Local(LocalStatement),
    /// A CREATE SUBSCRIPTION statement, sent as a subscribe request carrying its exact source,
    /// which starts `offset` bytes into the query.
    Subscribe {
        create: CreateSubscription,
        statement: String,
        offset: usize,
    },
    /// A DELETE SUBSCRIPTION statement, sent as an unsubscribe request.
    Unsubscribe(SubscriptionName),
    /// A batch the client refuses to send, for the reason given.
    Refused(&'static str),
    /// Statements the server executes as one command.
    Command,
    /// One `UPDATE ... STATE` alone, which the server executes as a command and keeps no outcome
    /// of. A second run would compute its values from the ones the first one wrote, so the client
    /// sends it again only while no earlier attempt can have reached a server.
    UpdateState,
    /// One `CANCEL '<id>'` or `ENFORCE '<id>'` alone, which the server serves beside the commands
    /// the session waits for, so the client sends it beside its own commands too.
    ResolveOperation,
    /// A BACKUP statement: the server executes it as a command, and the client downloads the
    /// archive it assembled to the file the statement names.
    Backup(Backup),
    /// A RESTORE statement: the client streams the archive its statement names to the leader,
    /// which runs the restore as a command under the execution's reference.
    Restore(Restore),
}

/// A statement the client serves itself, without sending it as a command.
#[derive(Debug, Clone)]
enum LocalStatement {
    UseDomain(DomainName),
    ListDomains,
    /// Sent as an attach request for the active domain.
    AttachDomainClock,
    /// Sent as a detach request for the active domain.
    DetachDomainClock,
    UploadResource(UploadResource),
}

impl StatementRoute {
    fn wait_timeout(&self, connector: &GrpcConnector) -> Duration {
        match self {
            Self::Backup(_) => connector.backup_wait_timeout(),
            _ => connector.retry_timeout(),
        }
    }

    /// How many routing attempts the retry budget allows at the initial backoff.
    /// Session announcements are bounded by the deadline instead.
    fn routing_attempts(&self, connector: &GrpcConnector) -> NonZeroU32 {
        let capabilities = connector.capabilities();
        match self {
            Self::Backup(_) => capabilities.backup_routing_attempts(),
            _ => capabilities.routing_attempts(),
        }
    }

    /// When a session recovery made for this route's call, which ends at `call` unless a progress
    /// report restarts it, gives up. A backup's wait is one deadline that every redirect and
    /// reconnect of the backup shares; any other call recovers within the retry budget, which is
    /// also what bounds the call itself. A backup whose deadline no instant can hold recovers
    /// within the retry budget too.
    fn recovery_deadline(&self, call: &CallDeadline) -> RecoveryDeadline {
        match (self, call.current()) {
            (Self::Backup(_), Some(until)) => RecoveryDeadline::Call(until),
            _ => RecoveryDeadline::RetryBudget,
        }
    }

    /// Whether the client serves this route beside its commands, rather than one at a time with
    /// them.
    fn runs_beside_commands(&self) -> bool {
        matches!(
            self,
            Self::Subscribe { .. } | Self::Unsubscribe(_) | Self::ResolveOperation
        )
    }

    /// Classifies the statements `query` parsed into.
    fn of(query: &str, statements: Vec<ParsedClientStatement>) -> Self {
        if statements.len() > 1 {
            let serves_locally = statements
                .iter()
                .any(|parsed| parsed.statement.requires_local_handling());
            if serves_locally {
                return Self::Refused("client-local commands must be executed separately");
            }
            let manages_subscriptions = statements.iter().any(|parsed| {
                matches!(
                    parsed.statement,
                    ClientStatement::CreateSubscription(_) | ClientStatement::DeleteSubscription(_)
                )
            });
            if manages_subscriptions {
                return Self::Refused("subscription commands must be executed separately");
            }
            return Self::Command;
        }
        let Some(parsed) = statements.into_iter().next() else {
            return Self::Command;
        };
        if parsed.statement.updates_state_rows() {
            return Self::UpdateState;
        }
        let statement = parsed.source(query).to_string();
        let offset = parsed.span.start;
        match parsed.statement {
            ClientStatement::UseDomain(domain) => Self::Local(LocalStatement::UseDomain(domain)),
            ClientStatement::ListDomains => Self::Local(LocalStatement::ListDomains),
            ClientStatement::AttachDomainClock => Self::Local(LocalStatement::AttachDomainClock),
            ClientStatement::DetachDomainClock => Self::Local(LocalStatement::DetachDomainClock),
            ClientStatement::UploadResource(upload) => {
                Self::Local(LocalStatement::UploadResource(upload))
            }
            ClientStatement::CreateSubscription(create) => Self::Subscribe {
                create,
                statement,
                offset,
            },
            ClientStatement::DeleteSubscription(subscription) => {
                Self::Unsubscribe(subscription.name)
            }
            ClientStatement::DescribeBackup(_) => Self::Refused(
                "DESCRIBE BACKUP reads an archive file on this machine and is served by nervix-cli",
            ),
            ClientStatement::Server(Statement::Backup(backup)) => Self::Backup(backup),
            ClientStatement::Server(Statement::Restore(restore)) => Self::Restore(restore),
            ClientStatement::Server(Statement::ResolveOperation(_)) => Self::ResolveOperation,
            ClientStatement::BeginTransaction
            | ClientStatement::CommitTransaction
            | ClientStatement::RevertTransaction
            | ClientStatement::Server(_) => Self::Command,
        }
    }
}

/// The right to replace the client's exchange, which one reconnect has at a time.
///
/// The installation of a session shares it with the call that opened the session, and so keeps it
/// when that call goes away.
#[derive(Clone)]
pub(crate) struct ReconnectGuard {
    _held: Arc<OwnedMutexGuard<()>>,
}

pub(crate) struct ClientInner {
    pub(crate) domain: Mutex<Option<DomainName>>,
    pub(crate) servers: Mutex<ServerDirectory>,
    pub(crate) connector: GrpcConnector,
    pub(crate) exchange: Mutex<Exchange>,
    /// What a [`ReconnectGuard`] holds. Tokio's owned guard takes the standard `Arc`.
    pub(crate) reconnect_lock: SharedClientArc<Mutex<()>>,
    /// The turns of the recoveries no call waits for.
    recovery_turns: RecoveryTurns,
    pub(crate) command_lock: Mutex<()>,
    /// Identified previews keyed by target transaction and accepted-operation position. A newer
    /// position replaces an older one; a stale refusal never updates this cache.
    pub(crate) previews: Mutex<BTreeMap<(String, TransactionPosition), TransactionPreviewIdentity>>,
    pub(crate) events: SessionEvents,
}

#[derive(Clone)]
pub struct Client {
    pub(crate) inner: SharedClientArc<ClientInner>,
}

impl Client {
    /// Runs `wait` on the session unless a panic in the client's own code poisoned it, and ends
    /// it with the fatal failure once the session is poisoned while it waits.
    pub(crate) async fn unless_poisoned<T>(
        &self,
        wait: impl Future<Output = error_stack::Result<T, ClientError>>,
    ) -> error_stack::Result<T, ClientError> {
        let poison = &self.inner.events.emitters.poison;
        poison.check()?;
        nervix_primitives::select! {
            biased;
            report = poison.poisoned() => Err(report),
            result = wait => result,
        }
    }

    /// The work whose panic poisoned this client's session, if one did. Every call on a poisoned
    /// session fails with [`ClientError::Fatal`].
    pub fn poisoned_by(&self) -> Option<&'static str> {
        self.inner.events.emitters.poison.poisoned_by()
    }

    /// Poisons this client's session because a panic in `work`, code that serves the session from
    /// outside the client, such as a host binding's, passed through it.
    pub fn poison(&self, work: &'static str) {
        self.inner.events.emitters.poison.poison(work);
    }

    /// Resolves once the session is poisoned, with the failure every call on it then ends with.
    pub async fn poisoned(&self) -> error_stack::Report<ClientError> {
        self.inner.events.emitters.poison.poisoned().await
    }
}

impl Client {
    pub async fn connect(
        server: impl AsRef<str>,
        domain: Option<DomainName>,
    ) -> error_stack::Result<Self, ClientError> {
        Self::connect_with_options(server, domain, ConnectOptions::default()).await
    }

    pub async fn connect_with_options(
        server: impl AsRef<str>,
        domain: Option<DomainName>,
        mut options: ConnectOptions,
    ) -> error_stack::Result<Self, ClientError> {
        let server = Url::parse(server.as_ref())
            .map_err(|error| Report::new(ClientError::InvalidServerUrl(error)))?;
        if options.seed_servers.len() > ConnectOptions::MAX_SEED_SERVERS {
            return Err(Report::new(ClientError::TooManySeedServers {
                count: options.seed_servers.len(),
            }));
        }
        if server.scheme() == "https" {
            // A client that began over TLS cannot silently reconnect over plaintext, even when
            // the caller did not explicitly request TLS for every seed and redirect.
            options.tls_requirement = Some(TlsRequirement::Required);
        }
        let mut connector = GrpcConnector::new(options)?;
        connector
            .validate_server(&server)
            .map_err(EndpointValidationError::into_client)?;
        for seed in connector.seed_servers() {
            connector
                .validate_server(seed)
                .map_err(EndpointValidationError::into_client)?;
        }
        connector.load_dns().await?;
        let mut servers = ServerDirectory::with_seeds(server, connector.seed_servers());
        let events = SessionEvents::new(connector.capabilities());
        let mut last_error = None;
        let deadline = Instant::now() + connector.retry_timeout();
        for candidate in servers.reconnect_candidates() {
            nervix_primitives::task::consume_budget().await;
            let attempt = async {
                let channel = connector.connect(&candidate).await?;
                Exchange::open(channel, &connector, events.emitters.clone()).await
            };
            match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                nervix_primitives::time::timeout_at(deadline, attempt)
            )
            .await
            {
                Err(_) => {
                    return Err(
                        last_error.unwrap_or_else(|| Report::new(ClientError::RetryDeadline))
                    );
                }
                Ok(Err(report)) => {
                    if matches!(report.current_context(), ClientError::StartSession(status) if status.code() == tonic::Code::Unauthenticated)
                    {
                        return Err(report);
                    }
                    last_error = Some(report);
                }
                Ok(Ok(exchange)) => {
                    servers.connected(&candidate);
                    return Ok(Self::assemble(exchange, events, connector, domain, servers));
                }
            }
        }
        Err(last_error.assured("the primary server is always one configured candidate"))
    }

    /// A client whose session starts on `channel`. It can follow advertised redirects and later
    /// reconnect to servers it has learned, but it has no initial server address or seed.
    pub async fn from_channel(
        channel: Channel,
        domain: Option<DomainName>,
    ) -> error_stack::Result<Self, ClientError> {
        let mut connector = GrpcConnector::new(ConnectOptions::default())?;
        connector.load_dns().await?;
        let events = SessionEvents::new(connector.capabilities());
        let exchange = Exchange::open(channel, &connector, events.emitters.clone()).await?;
        Ok(Self::assemble(
            exchange,
            events,
            connector,
            domain,
            ServerDirectory::connected_to(None),
        ))
    }

    pub(crate) fn assemble(
        exchange: Exchange,
        events: SessionEvents,
        connector: GrpcConnector,
        domain: Option<DomainName>,
        servers: ServerDirectory,
    ) -> Self {
        let recovery_turns = RecoveryTurns::new(connector.capabilities());
        Self {
            inner: SharedClientArc::new(ClientInner {
                domain: Mutex::new(domain),
                servers: Mutex::new(servers),
                connector,
                exchange: Mutex::new(exchange),
                reconnect_lock: SharedClientArc::new(Mutex::new(())),
                recovery_turns,
                command_lock: Mutex::new(()),
                previews: Mutex::new(BTreeMap::new()),
                events,
            }),
        }
    }

    pub async fn domain(&self) -> Option<DomainName> {
        self.inner.domain.lock().await.clone()
    }

    pub async fn set_domain(&self, domain: Option<DomainName>) {
        *self.inner.domain.lock().await = domain;
    }

    pub async fn transaction_status(&self) -> Option<TransactionStatus> {
        self.inner.events.emitters.transaction.borrow().clone()
    }

    /// The leadership the serving node last observed, when it has reported any.
    pub fn leadership(&self) -> Option<Leadership> {
        let observed = self.inner.events.leadership.borrow();
        Option::clone(&observed)
    }

    /// Records the transaction the server reports and adopts the domain it is bound to. A session
    /// that attaches or reconnects must follow the transaction's domain, because `USE` is rejected
    /// while a transaction is active and every queued statement must select that domain.
    pub(crate) async fn adopt_transaction_status(&self, status: TransactionStatus) {
        self.set_domain(Some(status.domain().clone())).await;
        self.inner.events.emitters.publish_transaction(Some(status));
    }

    pub(crate) async fn active_transaction_status(&self) -> Option<TransactionStatus> {
        self.inner
            .events
            .emitters
            .transaction
            .borrow()
            .clone()
            .filter(|status| status.lifecycle().is_active())
    }

    pub async fn execute(
        &self,
        query: impl Into<String>,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        self.execute_with_wasm_observer(query.into(), None).await
    }

    /// Executes a command and passes each complete WASM state record to the caller as it arrives.
    ///
    /// The callback runs on the session reader and must return promptly. Once it has received a
    /// record, a lost session ends the call so that delivered records are never replayed
    /// transparently. The command still returns its terminal success or typed refusal.
    pub async fn execute_with_wasm_state_records(
        &self,
        query: impl Into<String>,
        output: impl Fn(WasmStateRecord) + Send + Sync + 'static,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        self.execute_with_wasm_observer(
            query.into(),
            Some(Arc::new(WasmRecordObserver::new(output))),
        )
        .await
    }

    async fn execute_with_wasm_observer(
        &self,
        query: String,
        output: Option<Arc<WasmRecordObserver>>,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let route = Self::route(&query);
        let deadline = CallDeadline::starting_now(route.wait_timeout(&self.inner.connector));
        if route.runs_beside_commands() {
            let execution = self.prepare_execution_with_route(query, route).await;
            return self
                .execute_prepared_after_lock(&execution, &deadline, CallCancellation::NONE)
                .await;
        }
        let _command_guard = deadline
            .bound(self.inner.command_lock.lock())
            .await
            .map_err(|_| Report::new(ClientError::RetryDeadline))?;
        let mut execution = self.prepare_execution_with_route(query, route).await;
        execution.observers.wasm_records = output;
        self.execute_prepared_after_lock(&execution, &deadline, CallCancellation::NONE)
            .await
    }

    /// Captures the exact identity and inputs before a statement is awaited. A caller can retain
    /// the returned handle across cancellation and retry a durable command explicitly. Repeating
    /// a session-local request does not recover its earlier outcome under this reference.
    pub async fn prepare_execution(&self, query: impl Into<String>) -> ExecutionHandle {
        let query = query.into();
        let route = Self::route(&query);
        self.prepare_execution_with_route(query, route).await
    }

    /// Recovers a BACKUP under its existing durable reference. Keep the original selected domain,
    /// scope, resource inclusion and capture options; the local destination may change.
    pub async fn prepare_backup_with_reference(
        &self,
        backup: &Backup,
        reference: &CommandExecutionReference,
    ) -> ExecutionHandle {
        let mut execution = self
            .prepare_execution_with_route(
                backup.to_canonical_plexus(),
                StatementRoute::Backup(backup.clone()),
            )
            .await;
        execution.reference = reference.clone();
        execution
    }

    fn route(query: &str) -> StatementRoute {
        let parsed = with_statement_grammar(|grammar| grammar.parse_sources(query));
        match parsed {
            Ok(statements) => StatementRoute::of(query, statements),
            Err(_) => StatementRoute::Command,
        }
    }

    async fn prepare_execution_with_route(
        &self,
        query: String,
        route: StatementRoute,
    ) -> ExecutionHandle {
        let reference = CommandExecutionReference::parse(uuid_v7().to_string()).assured(
            "a hyphenated UUID is 36 ASCII hex digits and hyphens, within the execution reference \
             grammar",
        );
        let expectation = match route {
            // An operation command is no part of the session's transaction.
            StatementRoute::ResolveOperation => TransactionExpectation::default(),
            _ => self.transaction_expectation().await,
        };
        ExecutionHandle {
            query,
            route,
            reference,
            domain: self.domain().await,
            expectation,
            upload_identity: ResourceUploadIdentity::parse(uuid_v7().to_string())
                .assured("a UUID string satisfies the upload identity grammar"),
            observers: RequestObservers::default(),
        }
    }

    /// Runs a prepared statement under the identity its handle captured. A durable command can
    /// recover its outcome under that identity; a session-local request may be refused after an
    /// earlier attempt succeeded.
    ///
    /// The server keeps no outcome of a `SYNC`. When its session is lost, it is sent again, which is
    /// always safe. The server keeps none of a statement that changes state rows either. When its
    /// session is lost, a `DELETE ... STATE` is sent again and removes the rows that match then. An
    /// `UPDATE ... STATE` that may have reached the server is not, because a second run would
    /// compute its values from the ones the first one wrote: the call fails with
    /// [`ClientError::UncertainCommand`]. An answer that leaves its outcome unknown is returned as
    /// it is.
    ///
    /// The call is the prepared execution itself rather than a future that awaits it, so a host
    /// blocking on it carries no extra frame on its thread's stack.
    pub fn execute_prepared(
        &self,
        execution: &ExecutionHandle,
    ) -> impl Future<Output = error_stack::Result<CommandOutcome, ClientError>> {
        self.execute_prepared_until(execution, CallCancellation::NONE)
    }

    /// Runs a prepared statement as [`execute_prepared`](Self::execute_prepared) does, and stops
    /// once `cancellation` is cancelled before the outcome arrives.
    ///
    /// A command the server runs, `BACKUP` included, is cancelled with `CancelRequest` while it
    /// waits for its reply, and the call keeps waiting for the reply that ends it. A command the
    /// server cancelled before admitting it fails with [`ClientError::RequestCancelled`] at
    /// [`CancellationStage::BeforeAdmission`](nervix_client_wire::CancellationStage), and had no
    /// effect. One it had admitted keeps running, so the call fails with
    /// [`ClientError::UncertainCommand`] above the cancellation; a command that finished first
    /// returns its outcome, and so does a `SYNC`, a `DELETE ... STATE` or an `UPDATE ... STATE`
    /// that had begun, which the cancellation ends. Every other wait of the call stops at once: a
    /// call cancelled between attempts, or while it opens a session or follows a redirect, sends
    /// nothing more and fails with [`ClientError::CallCancelled`], beneath `UncertainCommand` for a
    /// command it may already have sent. A statement the client serves itself or streams on a call
    /// of its own stops where it waits, as when its caller drops the future: an upload fails with
    /// [`ClientError::UncertainUpload`] and a restore with `UncertainCommand` above
    /// `CallCancelled`. The archive download of a `BACKUP` that completed is not stopped.
    pub fn execute_prepared_with_cancellation(
        &self,
        execution: &ExecutionHandle,
        cancellation: &CancellationToken,
    ) -> impl Future<Output = error_stack::Result<CommandOutcome, ClientError>> {
        self.execute_prepared_until(execution, CallCancellation::by(cancellation))
    }

    async fn execute_prepared_until(
        &self,
        execution: &ExecutionHandle,
        cancellation: CallCancellation<'_>,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let deadline =
            CallDeadline::starting_now(execution.route.wait_timeout(&self.inner.connector));
        if execution.route.runs_beside_commands() {
            return self
                .execute_prepared_after_lock(execution, &deadline, cancellation)
                .await;
        }
        let lock = std::pin::pin!(self.inner.command_lock.lock());
        let locking = cancellation.unless_requested(lock);
        let locked = deadline
            .bound(locking)
            .await
            .map_err(|_| Report::new(ClientError::RetryDeadline))?;
        let _command_guard = locked?;
        self.execute_prepared_after_lock(execution, &deadline, cancellation)
            .await
    }

    async fn execute_prepared_after_lock(
        &self,
        execution: &ExecutionHandle,
        deadline: &CallDeadline,
        cancellation: CallCancellation<'_>,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        if let StatementRoute::Restore(restore) = &execution.route {
            // A client bound to a transaction refuses a restore, as it refuses every client-local
            // statement.
            if self.active_transaction_status().await.is_some() {
                return Ok(CommandOutcome::failed_locally(
                    LOCAL_STATEMENT_IN_TRANSACTION.to_string(),
                ));
            }
            // An archive may take far longer to send than the retry deadline allows a command, so
            // a restore bounds each frame and each reply instead.
            let restoring =
                std::pin::pin!(self.restore_with_reference(restore, &execution.reference, |_| {}));
            return match cancellation.unless_requested(restoring).await {
                Ok(restored) => restored,
                Err(cancelled) => Err(cancelled.change_context(ClientError::UncertainCommand {
                    reference: execution.reference.clone(),
                })),
            };
        }
        let mut attempts = CommandAttempts::default();
        let result = deadline
            .bound(self.execute_prepared_within_budget(
                execution,
                deadline,
                cancellation,
                &mut attempts,
            ))
            .await;
        let result = match result {
            Ok(result) => result,
            Err(_) => Err(Report::new(ClientError::RetryDeadline)),
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(report)
                if execution.can_have_admitted_command()
                    && (attempts.admission_possible
                        || report.current_context().can_hide_admitted_work()) =>
            {
                let report = match attempts.last_unresolved_answer {
                    Some(answer)
                        if matches!(report.current_context(), ClientError::RetryDeadline) =>
                    {
                        report.change_context(answer)
                    }
                    _ => report,
                };
                return Err(report.change_context(ClientError::UncertainCommand {
                    reference: execution.reference.clone(),
                }));
            }
            Err(report) => return Err(report),
        };
        match self.download_backup_of(execution, outcome).await {
            Ok(outcome) => Ok(outcome),
            Err(report) => Err(report.change_context(ClientError::BackupDownload {
                reference: execution.reference.clone(),
            })),
        }
    }

    /// Downloads the archive a completed BACKUP assembled to the file its statement names. The
    /// download runs after the command's deadline has done its work, because an archive may take
    /// far longer to transfer than a command to run; its own frames bound it instead.
    async fn download_backup_of(
        &self,
        execution: &ExecutionHandle,
        mut outcome: CommandOutcome,
    ) -> Result<CommandOutcome, Report<crate::backup::BackupDownloadError>> {
        let StatementRoute::Backup(backup) = &execution.route else {
            return Ok(outcome);
        };
        if !outcome.succeeded() {
            return Ok(outcome);
        }
        let Some(summary) = outcome.backup.as_deref() else {
            return Ok(outcome);
        };
        let destination = PathBuf::from(&backup.destination);
        self.fetch_backup(summary, &execution.reference, &destination)
            .await?;
        outcome.message = format!(
            "{}; archive written to '{}'",
            outcome.message, backup.destination
        );
        Ok(outcome)
    }

    async fn execute_prepared_within_budget(
        &self,
        execution: &ExecutionHandle,
        deadline: &CallDeadline,
        cancellation: CallCancellation<'_>,
        attempts: &mut CommandAttempts,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let outcome = self
            .execute_with_redirects(execution, deadline, cancellation, attempts)
            .await?;
        attempts.last_unresolved_answer = None;
        self.record_commit_basis(&outcome).await;
        if let Some(transaction) = outcome.transaction.clone() {
            self.adopt_transaction_status(transaction).await;
        }
        Ok(outcome)
    }

    /// Updates the basis a later COMMIT fences against from what the server just reported.
    pub(crate) async fn record_commit_basis(&self, outcome: &CommandOutcome) {
        let Some(basis) = outcome.commit_basis() else {
            return;
        };
        self.record_preview(basis).await;
    }

    /// The command lock serializes replies at equal positions. A response for an older queue
    /// position cannot displace the newer identified preview for that transaction.
    async fn record_preview(&self, preview: TransactionPreviewIdentity) {
        let mut cached = self.inner.previews.lock().await;
        let first = (preview.transaction_id.clone(), TransactionPosition::new(0));
        let last = (
            preview.transaction_id.clone(),
            TransactionPosition::new(usize::MAX),
        );
        let previous = cached
            .range(first..=last)
            .next_back()
            .map(|(key, _)| key.clone());
        if let Some(previous) = &previous
            && previous.1 > preview.position
        {
            return;
        }
        if let Some(previous) = previous {
            cached.remove(&previous);
        }
        let key = (preview.transaction_id.clone(), preview.position);
        cached.insert(key, preview);
    }

    /// What this session expects of the transaction the next command runs against.
    ///
    /// The cached basis fences a commit only while it still names the attached transaction, so a
    /// basis obtained for a different transaction can never decide this one's commit.
    pub(crate) async fn transaction_expectation(&self) -> TransactionExpectation {
        let Some(status) = self.active_transaction_status().await else {
            return TransactionExpectation::default();
        };
        let key = (
            status.transaction_id().to_string(),
            status.accepted_operations(),
        );
        let preview = self.inner.previews.lock().await.get(&key).cloned();
        TransactionExpectation {
            position: Some(status.accepted_operations()),
            preview,
        }
    }

    pub async fn attach_transaction(
        &self,
        id: impl Into<String>,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let id = id.into();
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(self.inner.connector.retry_timeout(), async {
                let _command_guard = self.inner.command_lock.lock().await;
                let outcome = self.attach_with_redirects(&id).await?;
                let outcome = CommandOutcome::from(outcome);
                if let Some(transaction) = outcome.transaction.clone() {
                    self.adopt_transaction_status(transaction).await;
                }
                Ok(outcome)
            })
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(Report::new(ClientError::RetryDeadline)),
        }
    }

    pub async fn list_domains(&self) -> error_stack::Result<Vec<DomainInfo>, ClientError> {
        let body = self.request(ClientRequest::ListDomains, None, None).await?;
        match body {
            ReplyBody::DomainList(list) => Ok(list.domains),
            other => Err(Report::new(ClientError::unexpected_reply(
                RequestKind::ListDomains,
                other,
            ))),
        }
    }

    /// Reads a transaction's impact report without attaching or changing it, following the
    /// leader when the serving node is not the leader.
    pub async fn inspect_transaction(
        &self,
        target: TransactionInspectionTarget,
        operation: Option<TransactionOperationNumber>,
    ) -> error_stack::Result<InspectionOutcome, ClientError> {
        let inspected = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(self.inner.connector.retry_timeout(), async {
                let _command_guard = self.inner.command_lock.lock().await;
                let routing_attempts = self.inner.connector.capabilities().routing_attempts();
                let mut attempts = 0..routing_attempts.get();
                while let Some(attempt) = attempts.next() {
                    nervix_primitives::task::consume_budget().await;
                    let mut leadership = self.observe_leader_retry().await;
                    let request = ClientRequest::InspectTransaction(InspectTransactionRequest {
                        target: target.clone(),
                        operation,
                    });
                    let body = match self.request(request, None, None).await {
                        Ok(body) => body,
                        Err(report) if report.current_context().retryable_session_failure() => {
                            match self
                                .recover_session(
                                    RecoveryMode::IfClosed,
                                    RecoveryDeadline::RetryBudget,
                                )
                                .await?
                            {
                                SessionRecovery::Ready => continue,
                                SessionRecovery::Unavailable => return Err(report),
                            }
                        }
                        Err(report) => return Err(report),
                    };
                    let outcome = match body {
                        ReplyBody::Inspection(outcome) => outcome,
                        other => {
                            return Err(Report::new(ClientError::unexpected_reply(
                                RequestKind::InspectTransaction,
                                other,
                            )));
                        }
                    };
                    match Routing::for_inspection(&outcome) {
                        Routing::Redirect(leader)
                            if Self::retries_remain(attempt, routing_attempts) =>
                        {
                            self.follow_leader(leader, RecoveryDeadline::RetryBudget)
                                .await?;
                        }
                        Routing::AwaitLeader(cause)
                            if leadership
                                .resume(
                                    self,
                                    RecoveryDeadline::RetryBudget,
                                    RecoveryMode::IfClosed,
                                    cause,
                                )
                                .await? =>
                        {
                            attempts.start = attempt;
                        }
                        _ => {
                            if let InspectionOutcome::Inspected(inspection) = &outcome {
                                let preview = TransactionPreviewIdentity {
                                    transaction_id: inspection
                                        .transaction
                                        .transaction_id()
                                        .to_string(),
                                    position: inspection.report.position(),
                                    planning_basis: inspection.report.planning_basis(),
                                };
                                self.record_preview(preview).await;
                            }
                            return Ok(outcome);
                        }
                    }
                }
                // Only a session that closed again on the last attempt leaves the loop.
                Err(Report::new(ClientError::SessionClosed))
            })
        )
        .await;
        match inspected {
            Ok(result) => result,
            Err(_) => Err(Report::new(ClientError::RetryDeadline)),
        }
    }

    /// Executes a command until it has an outcome to report, following redirects and recovering
    /// lost sessions on the way. The call it serves ends at `deadline`.
    async fn execute_with_redirects(
        &self,
        execution: &ExecutionHandle,
        deadline: &CallDeadline,
        cancellation: CallCancellation<'_>,
        attempts: &mut CommandAttempts,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let routing_attempts = execution.route.routing_attempts(&self.inner.connector);
        let mut routing = 0..routing_attempts.get();
        let mut sent = false;
        while let Some(attempt) = routing.next() {
            nervix_primitives::task::consume_budget().await;
            // A call cancelled after an attempt sends nothing more. Its first attempt still goes
            // out, so the server's answer to the cancellation decides what became of it.
            if sent && cancellation.is_requested() {
                return Err(Report::new(ClientError::CallCancelled));
            }
            sent = true;
            // A progress report restarts the call's deadline, so a recovery reads where it ends
            // only when it begins.
            let recovery = execution.route.recovery_deadline(deadline);
            let mut leadership = self.observe_leader_retry().await;
            let result = self.execute_once(execution, deadline, cancellation).await;
            attempts.observe(&result);
            if attempts.forbid_another(execution) {
                return result;
            }
            let outcome = match result {
                Ok(outcome) => outcome,
                Err(report) if report.current_context().retryable_session_failure() => {
                    let recovering =
                        std::pin::pin!(self.recover_session(RecoveryMode::IfClosed, recovery));
                    match cancellation.unless_requested(recovering).await?? {
                        SessionRecovery::Ready => continue,
                        SessionRecovery::Unavailable => return Err(report),
                    }
                }
                Err(report) => return Err(report),
            };
            match outcome.routing() {
                Routing::Complete => return Ok(outcome),
                Routing::Detached if self.active_transaction_status().await.is_some() => {
                    let attaching = std::pin::pin!(self.restore_transaction_binding());
                    cancellation.unless_requested(attaching).await??;
                }
                Routing::Detached => return Ok(outcome),
                Routing::Redirect(leader) => {
                    let following = std::pin::pin!(self.follow_leader(leader, recovery));
                    cancellation.unless_requested(following).await??;
                }
                Routing::AwaitLeader(cause) => {
                    let announcement_deadline = match deadline.current() {
                        Some(until) => RecoveryDeadline::Call(until),
                        None => recovery,
                    };
                    let retrying = std::pin::pin!(leadership.resume(
                        self,
                        announcement_deadline,
                        RecoveryMode::IfClosed,
                        cause,
                    ));
                    if !cancellation.unless_requested(retrying).await?? {
                        return Ok(outcome);
                    }
                    // A session announcement does not spend a backoff step.
                    routing.start = attempt;
                }
                Routing::AwaitOutcome => {
                    let retrying = std::pin::pin!(self.await_retry(attempt, routing_attempts));
                    let waited = cancellation.unless_requested(retrying).await?;
                    if !waited {
                        return Ok(outcome);
                    }
                }
            }
        }
        if cancellation.is_requested() {
            return Err(Report::new(ClientError::CallCancelled));
        }
        self.execute_once(execution, deadline, cancellation).await
    }

    /// Serves a query once: locally, as a subscription request, or as a command. A command the
    /// caller cancels while it waits is cancelled on the server; every other wait stops where it
    /// is.
    async fn execute_once(
        &self,
        execution: &ExecutionHandle,
        deadline: &CallDeadline,
        cancellation: CallCancellation<'_>,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let query = execution.query.as_str();
        let route = &execution.route;
        if let StatementRoute::Local(_) = route
            && self.active_transaction_status().await.is_some()
        {
            return Ok(CommandOutcome::failed_locally(
                LOCAL_STATEMENT_IN_TRANSACTION.to_string(),
            ));
        }
        match route {
            StatementRoute::Refused(reason) => {
                Ok(CommandOutcome::failed_locally(reason.to_string()))
            }
            StatementRoute::Local(LocalStatement::UseDomain(domain)) => {
                let message = format!("using domain '{}'", domain.as_str());
                self.set_domain(Some(domain.clone())).await;
                Ok(CommandOutcome::completed_locally(message))
            }
            StatementRoute::Local(LocalStatement::ListDomains) => {
                let listing = std::pin::pin!(self.list_domains());
                let domains = cancellation.unless_requested(listing).await??;
                Ok(CommandOutcome::completed_locally(format_domain_list(
                    &domains,
                )))
            }
            StatementRoute::Local(LocalStatement::AttachDomainClock) => {
                let Some(domain) = execution.domain.clone() else {
                    return Err(Report::new(ClientError::NoActiveDomain));
                };
                let request = ClientRequest::AttachDomainClock(AttachDomainClockRequest { domain });
                let attaching = std::pin::pin!(self.clock_request_once(&request));
                match cancellation.unless_requested(attaching).await?? {
                    ReplyBody::DomainClockAttach(outcome) => Ok(CommandOutcome::from(outcome)),
                    other => Err(Report::new(ClientError::unexpected_reply(
                        RequestKind::AttachDomainClock,
                        other,
                    ))),
                }
            }
            StatementRoute::Local(LocalStatement::DetachDomainClock) => {
                let Some(domain) = execution.domain.clone() else {
                    return Err(Report::new(ClientError::NoActiveDomain));
                };
                let request = ClientRequest::DetachDomainClock(DetachDomainClockRequest { domain });
                let detaching = std::pin::pin!(self.clock_request_once(&request));
                match cancellation.unless_requested(detaching).await?? {
                    ReplyBody::DomainClockDetach(outcome) => Ok(CommandOutcome::from(outcome)),
                    other => Err(Report::new(ClientError::unexpected_reply(
                        RequestKind::DetachDomainClock,
                        other,
                    ))),
                }
            }
            StatementRoute::Local(LocalStatement::UploadResource(upload)) => {
                let Some(domain) = execution.domain.clone() else {
                    return Err(Report::new(ClientError::NoActiveDomain));
                };
                let uploading = std::pin::pin!(self.upload_resource_from_directory_with_identity(
                    upload.identifier.as_str(),
                    PathBuf::from(&upload.source_path),
                    domain,
                    execution.upload_identity.clone(),
                    |_| {},
                ));
                // The server may already hold the whole archive of an upload stopped while it
                // waits, so its outcome is uncertain.
                match cancellation.unless_requested(uploading).await {
                    Ok(uploaded) => uploaded,
                    Err(cancelled) => Err(cancelled.change_context(ClientError::UncertainUpload {
                        identity: execution.upload_identity.clone(),
                    })),
                }
            }
            StatementRoute::Subscribe {
                create,
                statement,
                offset,
            } => {
                let Some(domain) = execution.domain.clone() else {
                    return Err(Report::new(ClientError::NoActiveDomain));
                };
                let contract = SubscriptionContract {
                    domain,
                    subscription_type: SubscriptionType::Row,
                    create: create.clone(),
                };
                let exchange = self.inner.exchange.lock().await;
                let generation = exchange.generation.clone();
                let requests = exchange.requests();
                drop(exchange);
                let Some(attempt) = self
                    .inner
                    .events
                    .emitters
                    .desired
                    .begin(contract, generation)
                else {
                    return Ok(CommandOutcome::failed_locally(format!(
                        "subscription '{}' is already desired or awaiting deletion",
                        create.name.as_str()
                    )));
                };
                let client = self.clone();
                let statement = statement.clone();
                let offset = *offset;
                // The creation completes even when the caller stops waiting for it.
                let poison = self.inner.events.emitters.poison.clone();
                let creating =
                    std::pin::pin!(poison.spawn("a subscription's creation", async move {
                        client
                            .create_subscription(attempt, requests, statement, offset)
                            .await
                    }));
                cancellation
                    .unless_requested(creating)
                    .await?
                    .map_err(|error| Report::new(ClientError::SubscriptionTask(error)))?
            }
            StatementRoute::Unsubscribe(subscription) => {
                let exchange = self.inner.exchange.lock().await;
                let requests = exchange.requests();
                let generation = exchange.generation.clone();
                drop(exchange);
                let deletion = self
                    .inner
                    .events
                    .emitters
                    .desired
                    .cancel(subscription, generation);
                let attempt = match deletion {
                    Cancellation::InFlight => {
                        return Ok(CommandOutcome::failed_locally(format!(
                            "subscription '{}' is already being deleted",
                            subscription.as_str()
                        )));
                    }
                    Cancellation::Closed => {
                        return Ok(Self::held_by_no_session(subscription));
                    }
                    Cancellation::Ended => {
                        return Ok(Self::ended_by_the_server(subscription));
                    }
                    Cancellation::Delete(attempt) => attempt,
                };
                let client = self.clone();
                // The deletion completes even when the caller stops waiting for it.
                let poison = self.inner.events.emitters.poison.clone();
                let deleting =
                    std::pin::pin!(poison.spawn("a subscription's deletion", async move {
                        client.delete_subscription(attempt, requests).await
                    }));
                cancellation
                    .unless_requested(deleting)
                    .await?
                    .map_err(|error| Report::new(ClientError::SubscriptionTask(error)))?
            }
            StatementRoute::Restore(restore) => {
                let restoring =
                    std::pin::pin!(self.run_restore(restore, &execution.reference, |_| {}));
                cancellation.unless_requested(restoring).await?
            }
            StatementRoute::Command
            | StatementRoute::UpdateState
            | StatementRoute::ResolveOperation
            | StatementRoute::Backup(_) => {
                let request = ClientRequest::Command(CommandRequest {
                    query: query.to_string(),
                    domain: execution.domain.clone(),
                    execution_reference: execution.reference.clone(),
                    expected_transaction_position: execution.expectation.position,
                    expected_preview: execution.expectation.preview.clone(),
                });
                let wait = match &execution.route {
                    StatementRoute::Backup(_) => Some(self.inner.connector.backup_wait_timeout()),
                    _ => None,
                };
                match self
                    .request_until_observed(
                        request,
                        None,
                        wait,
                        cancellation,
                        Some(deadline),
                        &execution.observers,
                    )
                    .await?
                {
                    ReplyBody::Command(outcome) => Ok(CommandOutcome::from(*outcome)),
                    other => Err(Report::new(ClientError::unexpected_reply(
                        RequestKind::Command,
                        other,
                    ))),
                }
            }
        }
    }

    /// The outcome of deleting a subscription that no open session holds.
    fn held_by_no_session(subscription: &SubscriptionName) -> CommandOutcome {
        CommandOutcome::completed_locally(format!(
            "subscription '{}' deleted; no open session held it",
            subscription.as_str()
        ))
    }

    /// The outcome of deleting a subscription whose generation the server ended.
    fn ended_by_the_server(subscription: &SubscriptionName) -> CommandOutcome {
        CommandOutcome::completed_locally(format!(
            "subscription '{}' deleted; the server had already ended it",
            subscription.as_str()
        ))
    }

    /// The outcome of deleting a subscription whose session ended, and the subscription with it.
    fn closed_with_session(subscription: &SubscriptionName) -> CommandOutcome {
        CommandOutcome::completed_locally(format!(
            "subscription '{}' closed with its session",
            subscription.as_str()
        ))
    }

    /// Completes a registered creation even if its caller stops waiting. The contract, ticket and
    /// exchange generation decide whether the acknowledgement can make it desired.
    async fn create_subscription(
        &self,
        attempt: RestoreAttempt,
        exchange: Arc<ExchangeRequests>,
        statement: String,
        offset: usize,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let request = ClientRequest::Subscribe(SubscribeRequest {
            domain: attempt.contract.domain.clone(),
            statement,
            subscription_type: attempt.contract.subscription_type,
            expected_schema: None,
        });
        let response = self.request(request, Some(exchange), None).await;
        let outcome = match response {
            Ok(ReplyBody::Subscribe(outcome)) => outcome,
            Ok(other) => {
                self.inner.events.emitters.desired.created(&attempt, None);
                return Err(Report::new(ClientError::unexpected_reply(
                    RequestKind::Subscribe,
                    other,
                )));
            }
            Err(report) => {
                self.inner.events.emitters.desired.created(&attempt, None);
                return Err(report);
            }
        };
        let opened = match &outcome.disposition {
            nervix_client_wire::SubscribeDisposition::Opened(opened) => Some(&**opened),
            nervix_client_wire::SubscribeDisposition::Refused { .. } => None,
        };
        self.inner.events.emitters.desired.created(&attempt, opened);
        let mut outcome = CommandOutcome::from(outcome);
        outcome.locate_diagnostics_in_query(offset);
        Ok(outcome)
    }

    /// Completes deletion even when its caller is cancelled. Waiting for an in-flight creation
    /// keeps the exchange reader draining, and avoids deleting before a late success is known.
    ///
    /// A subscription whose session ends before the deletion is answered ended with it, so that
    /// deletion is complete. A name the client never held is asked about on a new session.
    async fn delete_subscription(
        &self,
        attempt: DeleteAttempt,
        exchange: Arc<ExchangeRequests>,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        let desired = &self.inner.events.emitters.desired;
        let mut changed = desired.watch();
        while desired.deletion_waits(&attempt) {
            nervix_primitives::task::consume_budget().await;
            changed
                .changed()
                .await
                .assured("the client holds the sender of its own subscription notifications");
        }
        match desired.deletion_target(&attempt) {
            DeletionTarget::SessionEnded => return Ok(Self::closed_with_session(&attempt.name)),
            DeletionTarget::NotOpened => return Ok(Self::held_by_no_session(&attempt.name)),
            DeletionTarget::Server => {}
        }
        let request = ClientRequest::Unsubscribe(UnsubscribeRequest {
            subscription: attempt.name.clone(),
        });
        let response = self.request(request, Some(exchange), None).await;
        match response {
            Ok(ReplyBody::Unsubscribe(outcome)) => {
                let outcome = CommandOutcome::from(outcome);
                let resolution = if outcome.succeeded() {
                    DeletionResolution::Deleted
                } else {
                    DeletionResolution::Refused
                };
                desired.deleted(&attempt, resolution);
                Ok(outcome)
            }
            Ok(other) => {
                desired.deleted(&attempt, DeletionResolution::Refused);
                Err(Report::new(ClientError::unexpected_reply(
                    RequestKind::Unsubscribe,
                    other,
                )))
            }
            Err(report) if report.current_context().retryable_session_failure() => {
                desired.deleted(&attempt, DeletionResolution::SessionEnded);
                if attempt.tracked {
                    return Ok(Self::closed_with_session(&attempt.name));
                }
                Err(report)
            }
            Err(report) => {
                desired.deleted(&attempt, DeletionResolution::Refused);
                Err(report)
            }
        }
    }

    async fn attach_with_redirects(
        &self,
        transaction_id: &str,
    ) -> error_stack::Result<nervix_client_wire::AttachOutcome, ClientError> {
        let routing_attempts = self.inner.connector.capabilities().routing_attempts();
        let announcement_deadline = RecoveryDeadline::Call(
            RecoveryDeadline::RetryBudget.gives_up_at(&self.inner.connector),
        );
        let mut attempts = 0..routing_attempts.get();
        while let Some(attempt) = attempts.next() {
            nervix_primitives::task::consume_budget().await;
            let mut leadership = self.observe_leader_retry().await;
            let request = ClientRequest::AttachTransaction(AttachTransactionRequest {
                transaction_id: transaction_id.to_string(),
            });
            let body = match self.request(request, None, None).await {
                Ok(body) => body,
                Err(report) if report.current_context().retryable_session_failure() => {
                    match Box::pin(self.recover_session(
                        RecoveryMode::TransportOnlyIfClosed,
                        RecoveryDeadline::RetryBudget,
                    ))
                    .await?
                    {
                        SessionRecovery::Ready => continue,
                        SessionRecovery::Unavailable => return Err(report),
                    }
                }
                Err(report) => return Err(report),
            };
            let outcome = match body {
                ReplyBody::Attach(outcome) => outcome,
                other => {
                    return Err(Report::new(ClientError::unexpected_reply(
                        RequestKind::AttachTransaction,
                        other,
                    )));
                }
            };
            match Routing::for_attach(&outcome) {
                Routing::Redirect(leader) if Self::retries_remain(attempt, routing_attempts) => {
                    self.redirect_transport(leader).await?;
                }
                Routing::AwaitLeader(cause)
                    if leadership
                        .resume(
                            self,
                            announcement_deadline,
                            RecoveryMode::TransportOnlyIfClosed,
                            cause,
                        )
                        .await? =>
                {
                    attempts.start = attempt;
                }
                _ => return Ok(outcome),
            }
        }
        // Only a session that closed again on the last attempt leaves the loop.
        Err(Report::new(ClientError::SessionClosed))
    }

    /// Attaches the session's active transaction again on the node now serving it.
    async fn restore_transaction_binding(&self) -> error_stack::Result<(), ClientError> {
        let Some(previous) = self.active_transaction_status().await else {
            return Ok(());
        };
        let outcome = self
            .attach_with_redirects(previous.transaction_id())
            .await?;
        match outcome.disposition {
            AttachDisposition::Attached(status) | AttachDisposition::AlreadyFinished(status) => {
                self.adopt_transaction_status(status).await;
                Ok(())
            }
            AttachDisposition::Failed | AttachDisposition::NotLeader(_) => {
                self.inner.events.emitters.publish_transaction(None);
                Err(Report::new(ClientError::AttachTransaction(outcome.message)))
            }
        }
    }

    /// The current exchange, once everything the client restores on it was sent. Whatever may give
    /// the session a transaction is sent only then: a session that holds one refuses to open
    /// anything else.
    async fn restored_exchange(&self) -> Arc<ExchangeRequests> {
        let exchange = self.inner.exchange.lock().await.requests();
        if !matches!(exchange.pending.lock().takeover(), Takeover::Restoring) {
            return exchange;
        }
        // Whoever restores it holds the reconnect lock until it sent everything.
        let _restored = self.inner.reconnect_lock.lock().await;
        self.inner.exchange.lock().await.requests()
    }

    /// The exchange to send a request on whose answer depends on the client's transaction, or that
    /// may begin one.
    ///
    /// A session opened in place of a lost one holds the transaction only once it attached it. A
    /// recovery that serves a call attaches it at once; any other leaves it to the first such
    /// request, whose caller then learns when the transaction is gone.
    async fn exchange_with_transaction(
        &self,
        cancellation: CallCancellation<'_>,
    ) -> error_stack::Result<Arc<ExchangeRequests>, ClientError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let exchange = {
                let mut restored = std::pin::pin!(self.restored_exchange());
                cancellation.unless_requested(restored.as_mut()).await?
            };
            let takeover = exchange.pending.lock().takeover();
            if matches!(takeover, Takeover::Complete)
                || self.active_transaction_status().await.is_none()
            {
                return Ok(exchange);
            }
            #[expect(
                clippy::unnecessary_box_pin,
                reason = "attaching calls request, whose transaction-routed request kinds call \
                          this method. The box breaks the recursive future type."
            )]
            let mut attaching = Box::pin(self.restore_transaction_binding());
            cancellation.unless_requested(attaching.as_mut()).await??;
        }
    }

    /// Sends a request and waits for the reply that names it. A captured exchange keeps a
    /// subscription attempt on its registered generation. Read-only requests on the current
    /// exchange may reopen a lost session and be replayed within one deadline.
    async fn request(
        &self,
        request: ClientRequest,
        captured: Option<Arc<ExchangeRequests>>,
        timeout: Option<Duration>,
    ) -> error_stack::Result<ReplyBody, ClientError> {
        self.request_until(request, captured, timeout, CallCancellation::NONE, None)
            .await
    }

    /// Sends a request as [`request`](Self::request) does. When the caller cancels the call while
    /// the request waits for its reply, the client asks the server to cancel it and keeps waiting:
    /// the reply that ends the request, `RequestCancelled` or the reply it finished with first, is
    /// the answer.
    async fn request_until(
        &self,
        request: ClientRequest,
        captured: Option<Arc<ExchangeRequests>>,
        timeout: Option<Duration>,
        cancellation: CallCancellation<'_>,
        call: Option<&CallDeadline>,
    ) -> error_stack::Result<ReplyBody, ClientError> {
        self.request_until_observed(
            request,
            captured,
            timeout,
            cancellation,
            call,
            &RequestObservers::default(),
        )
        .await
    }

    async fn request_until_observed(
        &self,
        request: ClientRequest,
        captured: Option<Arc<ExchangeRequests>>,
        timeout: Option<Duration>,
        cancellation: CallCancellation<'_>,
        call: Option<&CallDeadline>,
        observers: &RequestObservers,
    ) -> error_stack::Result<ReplyBody, ClientError> {
        let kind = RequestKind::from(&request);
        let read_only = matches!(
            kind,
            RequestKind::ListDomains | RequestKind::Suggest | RequestKind::Choice
        );
        // A read-only request may reopen a lost session and be sent again, all within one budget
        // of the call's own that the server's progress reports restart like any call's.
        let read_only_call;
        let call = match call {
            Some(call) => Some(call),
            None if read_only => {
                read_only_call = CallDeadline::starting_now(self.inner.connector.retry_timeout());
                Some(&read_only_call)
            }
            None => None,
        };
        // How long the request may go without its reply or a report that the server still serves
        // it. The request asks for reports often enough that this wait and the call's never pass
        // while the server keeps serving it.
        let wait = timeout.unwrap_or(self.inner.connector.request_timeout());
        let reported_wait = match call {
            Some(call) => wait.min(call.budget()),
            None => wait,
        };
        let progress = ProgressInterval::within(reported_wait);
        loop {
            nervix_primitives::task::consume_budget().await;
            let sent = async {
                let exchange = match (&captured, kind) {
                    (Some(exchange), _) => exchange.clone(),
                    (None, RequestKind::AttachTransaction) => self.restored_exchange().await,
                    (
                        None,
                        RequestKind::Command
                        | RequestKind::Suggest
                        | RequestKind::Choice
                        | RequestKind::InspectTransaction,
                    ) => self.exchange_with_transaction(cancellation).await?,
                    (None, _) => self.inner.exchange.lock().await.requests(),
                };
                // Register before sending so a prompt reply always finds its waiter.
                let Some(mut registered) = exchange.register_observed(&request, observers.clone())
                else {
                    return Err(Report::new(exchange.pending.lock().failure()));
                };
                let message = ClientMessage {
                    request_id: registered.request_id,
                    request: request.clone(),
                    progress: Some(progress),
                };
                let frame = message
                    .encode(&exchange.limits)
                    .change_context(ClientError::EncodeRequest { request: kind })?;
                match nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    nervix_primitives::time::timeout(wait, exchange.frames.send(frame))
                )
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        exchange.pending.lock().close();
                        return Err(Report::new(exchange.pending.lock().failure()));
                    }
                    Err(_) => {
                        exchange.pending.lock().close();
                        return Err(Report::new(ClientError::RequestDeadline { request: kind }));
                    }
                }
                // The request's wait restarts at every report that the server still serves it.
                let mut silence = RequestSilence::starting_now(wait);
                // The server still ends a cancelled request with a terminal reply of its own, so
                // the cancellation's own waiter only has to outlive the wait for that reply.
                let mut cancellation_waiter = None;
                let waited = loop {
                    nervix_primitives::task::consume_budget().await;
                    // A reply that has already arrived answers the request; only a request still
                    // waiting for one is cancelled.
                    nervix_primitives::select! {
                        biased;
                        waited = registered.reply_within(&mut silence, call) => break waited,
                        () = cancellation.requested(), if cancellation_waiter.is_none() => {
                            cancellation_waiter =
                                Some(exchange.cancel(registered.request_id).await);
                        }
                    }
                };
                drop(cancellation_waiter);
                let Ok(reply) = waited else {
                    exchange.pending.lock().close();
                    return Err(Report::new(ClientError::RequestDeadline { request: kind }));
                };
                match reply {
                    Some(body) => {
                        exchange.pending.lock().observe_transaction(&body);
                        Ok(body)
                    }
                    None => match exchange.pending.lock().failure() {
                        ClientError::SessionClosed => {
                            Err(Report::new(ClientError::RequestInterrupted {
                                request: kind,
                            }))
                        }
                        failure @ (ClientError::AuthenticationRevoked
                        | ClientError::ExecutionReferenceMismatch { .. }
                        | ClientError::ReplyKindMismatch { .. }) => Err(Report::new(failure)
                            .change_context(ClientError::RequestInterrupted { request: kind })),
                        failure => Err(Report::new(failure)),
                    },
                }
            };
            if !read_only {
                return sent.await;
            }
            let read_only_call =
                call.verified("a read-only request took a call budget of its own above");
            let sent = read_only_call
                .bound(sent)
                .await
                .map_err(|_| Report::new(ClientError::RetryDeadline))?;
            match sent {
                Ok(body) => return Ok(body),
                Err(report) if report.current_context().retryable_session_failure() => {
                    let recovered = read_only_call
                        .bound(Box::pin(self.recover_session(
                            RecoveryMode::IfClosed,
                            RecoveryDeadline::RetryBudget,
                        )))
                        .await
                        .map_err(|_| Report::new(ClientError::RetryDeadline))??;
                    if let SessionRecovery::Unavailable = recovered {
                        return Err(report);
                    }
                }
                Err(report) => return Err(report),
            }
        }
    }

    pub async fn subscribe(
        &self,
        request: &SubscriptionRequest,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        self.execute(request.to_query()).await
    }

    pub async fn unsubscribe(
        &self,
        name: &str,
    ) -> error_stack::Result<CommandOutcome, ClientError> {
        self.execute(nervix_plexus::subscribe::delete_subscription_query(name))
            .await
    }

    /// The lifecycle currently retained for a desired subscription name. A subscription the server
    /// ended reads [`SubscriptionLifecycle::Ended`] until it is subscribed again under its name or
    /// deleted.
    pub fn subscription_lifecycle(&self, name: &SubscriptionName) -> Option<SubscriptionLifecycle> {
        self.inner.events.emitters.desired.lifecycle(name)
    }

    /// Waits for the next event of a subscription the client holds.
    ///
    /// The stream outlives the session. When the session ends, it reports
    /// [`SubscriptionEvent::Interrupted`] for every subscription the session held that the server
    /// had not ended, opens a new session, and opens each of them again as a new generation that
    /// expects the schema the generation it replaces announced. An opening that session refuses
    /// because the relay or its domain no longer exists, or because the relay announces another
    /// schema, ends the subscription with [`SubscriptionEvent::Ended`] as the server's end would.
    /// An opening it refuses for another reason while the session stays open is reported as
    /// [`SubscriptionEvent::RestorationFailed`] with its cause and sent again after a growing wait.
    /// An opening left unanswered past the request timeout ends that session and wakes the reader
    /// to open another. A subscription the server ended is never opened again, and its
    /// [`SubscriptionEvent::Ended`] is reported
    /// once, after the events before it, even when its session ended before it was read. With
    /// nothing to restore it waits for the next session the client opens, and delivers the events
    /// of the subscriptions opened there. A failure to open a session is returned, and the next
    /// call tries again; [`ClientError::SessionClosed`] means the session ended and the client
    /// knows no server to open another on.
    pub async fn next_subscription(&self) -> error_stack::Result<SubscriptionEvent, ClientError> {
        self.unless_poisoned(async {
            let authentication = &self.inner.connector.authentication;
            let mut revoked = std::pin::pin!(authentication.revoked());
            loop {
                nervix_primitives::task::consume_budget().await;
                authentication.check()?;
                let mut desired_changed =
                    match self.inner.events.emitters.desired.next_event_or_changes() {
                        DesiredSubscriptionEvent::Event(event) => return Ok(event),
                        DesiredSubscriptionEvent::Waiting(changes) => changes,
                    };
                let result = nervix_primitives::select! {
                    () = revoked.as_mut() => return Err(Report::new(ClientError::AuthenticationRevoked)),
                    result = self.inner.events.emitters.subscriptions.next() => result,
                    changed = desired_changed.changed() => {
                        changed.assured(
                            "the client holds the sender of its own subscription notifications",
                        );
                        continue;
                    }
                };
                authentication.check()?;
                match result {
                    Ok(event) => {
                        let generation = self.inner.exchange.lock().await.generation.clone();
                        if self
                            .inner
                            .events
                            .emitters
                            .desired
                            .admit(&event, &generation)
                        {
                            return Ok(event);
                        }
                    }
                    Err(report) if *report.current_context() == EventQueueError::Overflow => {
                        return Err(report.change_context(ClientError::EventOverflow {
                            stream: EventStreamKind::Subscription,
                        }));
                    }
                    Err(report) => {
                        if let Some(event) = self.inner.events.emitters.desired.take_event() {
                            return Ok(event);
                        }
                        if self
                            .inner
                            .events
                            .emitters
                            .desired
                            .has_acknowledged_desired()
                        {
                            match self
                                .recover_session(RecoveryMode::IfClosed, RecoveryDeadline::RetryBudget)
                                .await?
                            {
                                SessionRecovery::Ready => continue,
                                SessionRecovery::Unavailable => {
                                    return Err(report.change_context(ClientError::SessionClosed));
                                }
                            }
                        }
                        // Nothing waits to be restored, so the stream follows whichever session the
                        // client opens next.
                        if !self.can_reconnect().await {
                            return Err(report.change_context(ClientError::SessionClosed));
                        }
                        nervix_primitives::select! {
                            biased;
                            () = revoked.as_mut() => return Err(Report::new(ClientError::AuthenticationRevoked)),
                            () = self.inner.events.emitters.subscriptions.resumed() => {}
                            changed = desired_changed.changed() => {
                                changed.assured(
                                    "the client holds the sender of its own subscription notifications",
                                );
                            }
                        }
                    }
                }
            }
        })
        .await
    }

    /// Waits for the next server notice.
    ///
    /// The stream outlives the session. Notices end with the session that delivered them,
    /// including the ones not read yet, and the stream continues with the notices of the next
    /// session the client opens; reading notices never opens a session itself.
    /// [`ClientError::EventOverflow`] reports that notices arrived faster than they were read and
    /// the ones the client held were dropped; the next call returns the notices that arrived after
    /// that gap. [`ClientError::SessionClosed`] means the session ended and the client knows no
    /// server to open another on.
    pub async fn next_server_event(&self) -> error_stack::Result<ServerEvent, ClientError> {
        self.unless_poisoned(async {
            let notices = &self.inner.events.emitters.notices;
            let mut revoked = std::pin::pin!(self.inner.connector.authentication.revoked());
            loop {
                nervix_primitives::task::consume_budget().await;
                let next = nervix_primitives::select! {
                    biased;
                    () = revoked.as_mut() => return Err(Report::new(ClientError::AuthenticationRevoked)),
                    next = notices.next() => next,
                };
                match next {
                    Ok(event) => return Ok(event),
                    Err(report) if *report.current_context() == EventQueueError::Overflow => {
                        return Err(report.change_context(ClientError::EventOverflow {
                            stream: EventStreamKind::ServerNotice,
                        }));
                    }
                    Err(_) => {}
                }
                self.inner.connector.authentication.check()?;
                if !self.can_reconnect().await {
                    return Err(Report::new(ClientError::SessionClosed));
                }
                nervix_primitives::select! {
                    biased;
                    () = revoked.as_mut() => return Err(Report::new(ClientError::AuthenticationRevoked)),
                    () = notices.resumed() => {}
                }
            }
        })
        .await
    }

    /// Whether the client knows a server to open a new session on.
    async fn can_reconnect(&self) -> bool {
        self.inner.connector.authentication.check().is_ok()
            && self.inner.servers.lock().await.can_reconnect()
    }

    /// Attaches the session to the clock of `domain`, which it follows until it detaches, even
    /// across reconnects.
    ///
    /// An attached outcome carries the clock as the serving node has it installed.
    /// [`Client::domain_clock`] answers from the latest clock from then on, and
    /// [`Client::next_domain_clock_event`] reports state changes and accepted ticks after the reply.
    pub async fn attach_domain_clock(
        &self,
        domain: DomainName,
    ) -> error_stack::Result<DomainClockAttachOutcome, ClientError> {
        let request = ClientRequest::AttachDomainClock(AttachDomainClockRequest { domain });
        match self.clock_request(request).await? {
            ReplyBody::DomainClockAttach(outcome) => Ok(outcome),
            other => Err(Report::new(ClientError::unexpected_reply(
                RequestKind::AttachDomainClock,
                other,
            ))),
        }
    }

    /// Detaches the session from the clock of `domain`. Nothing about the domain's clock follows
    /// the reply.
    pub async fn detach_domain_clock(
        &self,
        domain: DomainName,
    ) -> error_stack::Result<DomainClockDetachOutcome, ClientError> {
        let request = ClientRequest::DetachDomainClock(DetachDomainClockRequest { domain });
        match self.clock_request(request).await? {
            ReplyBody::DomainClockDetach(outcome) => Ok(outcome),
            other => Err(Report::new(ClientError::unexpected_reply(
                RequestKind::DetachDomainClock,
                other,
            ))),
        }
    }

    /// The latest clock of a domain the session follows, with the arithmetic that projects it.
    /// `None` when the session does not follow the domain's clock.
    pub fn domain_clock(&self, domain: &DomainName) -> Option<AttachedDomainClock> {
        self.inner.events.emitters.clocks.latest(domain)
    }

    /// Waits for the next event about the domain clocks the session follows.
    ///
    /// Events are coalesced per domain, so a caller that reads late receives the newest state and
    /// tick, with the state first, rather than every intermediate observation. When the session
    /// holding an attachment ends, this reopens a session and attaches every followed clock again.
    /// An attach that session refuses is reported as [`DomainClockEvent::RestorationFailed`] and
    /// sent again on it after a growing wait. An attach it leaves unanswered past the request
    /// timeout ends it instead, and a caller waiting here then opens the next session. A failure to
    /// open a session is returned while the clocks keep waiting to be restored, and the next call
    /// tries again.
    /// A client that follows no clock waits until it attaches to one.
    pub async fn next_domain_clock_event(
        &self,
    ) -> error_stack::Result<DomainClockEvent, ClientError> {
        self.unless_poisoned(async {
            let clocks = &self.inner.events.emitters.clocks;
            let authentication = &self.inner.connector.authentication;
            let mut revoked = std::pin::pin!(authentication.revoked());
            loop {
                nervix_primitives::task::consume_budget().await;
                authentication.check()?;
                let mut changed = clocks.watch();
                match clocks.read_step() {
                    ClockReadStep::Report(event) => return Ok(event),
                    ClockReadStep::Restore => {
                        let exchange = self.inner.exchange.lock().await.requests();
                        let open = exchange.pending.lock().is_open();
                        if !open {
                            let recovered = self
                                .recover_session(
                                    RecoveryMode::IfClosed,
                                    RecoveryDeadline::RetryBudget,
                                )
                                .await?;
                            if let SessionRecovery::Unavailable = recovered {
                                return Err(Report::new(ClientError::SessionClosed));
                            }
                            continue;
                        }
                    }
                    ClockReadStep::Wait => {}
                }
                nervix_primitives::select! {
                    biased;
                    () = revoked.as_mut() => return Err(Report::new(ClientError::AuthenticationRevoked)),
                    changed = changed.changed() => changed.assured("the client holds the sender of its own clock notifications"),
                }
            }
        })
        .await
    }

    /// Sends a domain clock request, reopening a lost session and sending the request again
    /// within the retry deadline.
    async fn clock_request(
        &self,
        request: ClientRequest,
    ) -> error_stack::Result<ReplyBody, ClientError> {
        let answered = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(self.inner.connector.retry_timeout(), async {
                let routing_attempts = self.inner.connector.capabilities().routing_attempts();
                for _ in 0..routing_attempts.get() {
                    nervix_primitives::task::consume_budget().await;
                    match self.clock_request_once(&request).await {
                        Ok(body) => return Ok(body),
                        Err(report) if report.current_context().retryable_session_failure() => {
                            match self
                                .recover_session(
                                    RecoveryMode::IfClosed,
                                    RecoveryDeadline::RetryBudget,
                                )
                                .await?
                            {
                                SessionRecovery::Ready => {}
                                SessionRecovery::Unavailable => return Err(report),
                            }
                        }
                        Err(report) => return Err(report),
                    }
                }
                // Only a session that closed again on the last attempt leaves the loop.
                Err(Report::new(ClientError::SessionClosed))
            })
        )
        .await;
        match answered {
            Ok(result) => result,
            Err(_) => Err(Report::new(ClientError::RetryDeadline)),
        }
    }

    /// Sends a domain clock request once, on the current exchange, and waits for its reply.
    ///
    /// A detach first registers its release of the clock, so no restoration attaches the clock
    /// while the detach is in flight, and waits until every restoration attach decided before it is
    /// sent. The detach then reaches each session that receives one of those attaches behind it,
    /// and releases what it attached.
    async fn clock_request_once(
        &self,
        request: &ClientRequest,
    ) -> error_stack::Result<ReplyBody, ClientError> {
        let release = match request {
            ClientRequest::DetachDomainClock(detach) => {
                let release = self.inner.events.emitters.clocks.release(&detach.domain);
                release.settled().await;
                Some(release)
            }
            _ => None,
        };
        let reply = self.request(request.clone(), None, None).await;
        drop(release);
        reply
    }

    /// Waits for the next complete domain list the server observes. Only the latest list is kept,
    /// so a caller that reads late gets the current list rather than every list in between.
    pub async fn next_domain_list(&self) -> error_stack::Result<Vec<DomainInfo>, ClientError> {
        self.unless_poisoned(async {
            let authentication = &self.inner.connector.authentication;
            authentication.check()?;
            let mut observed = self.inner.events.domains.lock().await;
            let mut revoked = std::pin::pin!(authentication.revoked());
            loop {
                nervix_primitives::task::consume_budget().await;
                let changed = nervix_primitives::select! {
                    biased;
                    () = revoked.as_mut() => return Err(Report::new(ClientError::AuthenticationRevoked)),
                    changed = observed.changed() => changed,
                };
                if changed.is_err() {
                    return Err(Report::new(ClientError::SessionClosed));
                }
                let latest = Option::clone(&observed.borrow_and_update());
                if let Some(domains) = latest {
                    return Ok(domains);
                }
            }
        })
        .await
    }

    #[cfg(feature = "autocomplete")]
    pub async fn suggest(
        &self,
        input: impl Into<String>,
        cursor: usize,
        page_size: u16,
        continuation: Option<String>,
    ) -> error_stack::Result<AutocompleteOutcome, ClientError> {
        let input = input.into();
        let length = input.len();
        let domain = self.domain().await;
        let request = nervix_client_wire::SuggestRequest::new(input, cursor, domain)
            .change_context(ClientError::InvalidCursor { cursor, length })?;
        let request = request
            .with_page(page_size, continuation)
            .change_context(ClientError::InvalidCompletionPageSize { size: page_size })?;
        match self
            .request(ClientRequest::Suggest(request), None, None)
            .await?
        {
            ReplyBody::Suggest(outcome) => Ok(AutocompleteOutcome {
                status: outcome.status,
                continuation: outcome.continuation,
                suggestions: outcome
                    .suggestions
                    .into_iter()
                    .map(AutocompleteSuggestion::from)
                    .collect(),
            }),
            other => Err(Report::new(ClientError::unexpected_reply(
                RequestKind::Suggest,
                other,
            ))),
        }
    }

    /// Resolves one structured form control into typed, revision-fenced choices.
    pub async fn lookup_choices(
        &self,
        request: nervix_client_wire::ChoiceLookupRequest,
    ) -> error_stack::Result<nervix_client_wire::ChoiceOutcome, ClientError> {
        match self
            .request(ClientRequest::Choice(request), None, None)
            .await?
        {
            ReplyBody::Choice(outcome) => Ok(outcome),
            other => Err(Report::new(ClientError::unexpected_reply(
                RequestKind::Choice,
                other,
            ))),
        }
    }

    /// The channel the current exchange runs on.
    pub(crate) async fn current_channel(&self) -> Channel {
        self.inner.exchange.lock().await.channel.clone()
    }

    /// Whether a routed request may be sent again after `attempt`, counting from zero, when its
    /// call makes at most `routing_attempts`.
    pub(crate) fn retries_remain(attempt: u32, routing_attempts: NonZeroU32) -> bool {
        let Some(next) = attempt.checked_add(1) else {
            return false;
        };
        next < routing_attempts.get()
    }

    /// Waits before the request is sent again, and says whether it may be when its call makes at
    /// most `routing_attempts`.
    pub(crate) async fn await_retry(&self, attempt: u32, routing_attempts: NonZeroU32) -> bool {
        if !Self::retries_remain(attempt, routing_attempts) {
            return false;
        }
        nervix_primitives::declare_timer!(
            retry,
            "A failed transfer or an unresolved outcome whose recovery has no session announcement",
            setting = "retry-backoff, retry-max-backoff" => sleep(self.inner.connector.capabilities().retry_delay(attempt))
        )
        .await;
        true
    }

    /// Moves only the transport for an attachment that is already restoring its transaction.
    pub(crate) async fn redirect_transport(
        &self,
        leader: &Url,
    ) -> error_stack::Result<(), ClientError> {
        self.inner
            .connector
            .validate_server(leader)
            .map_err(EndpointValidationError::into_client)?;
        self.inner.servers.lock().await.remember(leader);
        self.reconnect(leader).await
    }

    /// Moves the session to the leader at `leader`, so the request that needs it can be sent
    /// again there. When the leader cannot be reached, the session is recovered on the servers the
    /// client knows until `deadline`.
    pub(crate) async fn follow_leader(
        &self,
        leader: &Url,
        deadline: RecoveryDeadline,
    ) -> error_stack::Result<(), ClientError> {
        self.inner
            .connector
            .validate_server(leader)
            .map_err(EndpointValidationError::into_client)?;
        self.inner.servers.lock().await.remember(leader);
        match self.reconnect(leader).await {
            Ok(()) => self.restore_transaction_binding().await,
            Err(report) => match self
                .recover_session(RecoveryMode::Replace, deadline)
                .await?
            {
                SessionRecovery::Ready => Ok(()),
                SessionRecovery::Unavailable => Err(report),
            },
        }
    }

    /// Replaces the exchange with a new one on `server`. Every request still waiting on the
    /// previous exchange observes the closed session.
    async fn reconnect(&self, server: &Url) -> error_stack::Result<(), ClientError> {
        let guard = self.reconnect_guard().await;
        self.reconnect_guarded(server, &guard).await
    }

    /// Waits for the right to replace the exchange.
    pub(crate) async fn reconnect_guard(&self) -> ReconnectGuard {
        let held = SharedClientArc::clone(&self.inner.reconnect_lock)
            .lock_owned()
            .await;
        ReconnectGuard {
            _held: Arc::new(held),
        }
    }

    async fn reconnect_guarded(
        &self,
        server: &Url,
        guard: &ReconnectGuard,
    ) -> error_stack::Result<(), ClientError> {
        self.inner.connector.authentication.check()?;
        let channel = self.inner.connector.connect(server).await?;
        let exchange = Exchange::open(
            channel,
            &self.inner.connector,
            self.inner.events.emitters.clone(),
        )
        .await?;
        self.inner.servers.lock().await.connected(server);
        self.install(exchange, guard).await
    }

    /// Runs `restoration`, a task of the session named `work`, to its end even when the caller stops
    /// waiting for it: one stopped halfway would leave what the client holds interrupted on a
    /// session that goes on. A panic in it poisons the session, and the caller's wait ends with the
    /// fatal failure.
    pub(crate) async fn run_to_its_end<T: Send + 'static>(
        &self,
        work: &'static str,
        restoration: impl Future<Output = T> + Send + 'static,
    ) -> error_stack::Result<T, ClientError> {
        self.inner
            .events
            .emitters
            .poison
            .run_to_its_end(work, restoration)
            .await
    }

    /// Makes `exchange` the client's exchange. The installation keeps `guard` until it ends, also
    /// when its caller stops waiting for it.
    pub(crate) async fn install(
        &self,
        exchange: Exchange,
        guard: &ReconnectGuard,
    ) -> error_stack::Result<(), ClientError> {
        let client = self.clone();
        let guard = guard.clone();
        self.run_to_its_end("the move to a new exchange", async move {
            client.take_over(exchange).await;
            drop(guard);
        })
        .await
    }

    /// Moves the client to `exchange`, restores on it what the client holds, and ends the exchange
    /// it replaces.
    ///
    /// Every restoration request is sent before this returns. What may give the session a
    /// transaction waits until then, because a session that holds one refuses them. The exchange
    /// owes the client's transaction until a reply on it shows that its session holds it.
    async fn take_over(&self, exchange: Exchange) {
        let requests = exchange.requests();
        requests.pending.lock().take_over();
        let mut restoration = Restoration::new(&exchange, self.inner.connector.capabilities());
        restoration.attach_followed_clocks().await;
        let previous = std::mem::replace(&mut *self.inner.exchange.lock().await, exchange);
        restoration.published();
        previous.close().await;
        restoration.attach_interrupted_clocks().await;
        restoration.open_subscriptions().await;
        restoration.open_producers().await;
        restoration.open_consumers().await;
        requests.pending.lock().restoration_sent();
        restoration.follow();
    }

    /// Reuses the session recovery owner when an endpoint moved while its exchange stayed open.
    /// The reconnect lock serializes this with installing a replacement exchange; each desired
    /// handle starts at most one open on the chosen exchange.
    pub(crate) async fn restore_interrupted_endpoints(
        &self,
    ) -> error_stack::Result<(), ClientError> {
        let client = self.clone();
        self.run_to_its_end("the restoration of moved endpoints", async move {
            let guard = client.reconnect_guard().await;
            let mut restoration = {
                let exchange = client.inner.exchange.lock().await;
                Restoration::new(&exchange, client.inner.connector.capabilities())
            };
            restoration.open_producers().await;
            restoration.open_consumers().await;
            restoration.follow();
            drop(guard);
        })
        .await
    }

    /// Restores a lost session, and the producers and consumers that wait for one, when it is the
    /// caller's turn and it is still `wanted`. This serves what the client holds and no call acts
    /// for, such as a batch that was never sent.
    pub(crate) async fn restore_in_turn(
        &self,
        wanted: impl Fn() -> bool,
    ) -> error_stack::Result<SessionRecovery, ClientError> {
        let Some(turn) = self.inner.recovery_turns.next(wanted).await else {
            return Ok(SessionRecovery::Ready);
        };
        let client = self.clone();
        self.run_to_its_end("the recovery of a lost session", async move {
            let restored = client.restore_once().await;
            drop(turn);
            restored
        })
        .await?
    }

    /// Tries every known server once for a session in place of a lost one, and restores there the
    /// producers and consumers that wait for one. The client's transaction is left to the next
    /// request that depends on it: only a call can report that the transaction is gone.
    async fn restore_once(&self) -> error_stack::Result<SessionRecovery, ClientError> {
        let recovered = self
            .recover_session(
                RecoveryMode::TransportOnlyIfClosed,
                RecoveryDeadline::OneRound,
            )
            .await?;
        if let SessionRecovery::Ready = recovered {
            self.restore_interrupted_endpoints().await?;
        }
        Ok(recovered)
    }

    /// Reconnects a lost session and attaches its transaction again. Reconnecting gives up at
    /// `deadline`.
    pub(crate) async fn recover_session(
        &self,
        mode: RecoveryMode,
        deadline: RecoveryDeadline,
    ) -> error_stack::Result<SessionRecovery, ClientError> {
        let poison = &self.inner.events.emitters.poison;
        poison.check()?;
        self.inner.connector.authentication.check()?;
        let recovered = 'recovery: {
            let guard = self.reconnect_guard().await;
            poison.check()?;
            let exchange = self.inner.exchange.lock().await.requests();
            if !matches!(mode, RecoveryMode::Replace) && exchange.pending.lock().is_open() {
                break 'recovery SessionRecovery::Ready;
            }
            if let Some(Leadership::Remote(endpoints)) = self.leadership()
                && let Some(endpoint) = endpoints.grpc_uri
                && self.inner.connector.validate_server(&endpoint).is_ok()
            {
                self.inner.servers.lock().await.remember(&endpoint);
            }
            let one_round = matches!(deadline, RecoveryDeadline::OneRound);
            let deadline = deadline.gives_up_at(&self.inner.connector);
            let mut delay = self.inner.connector.capabilities().retry_backoff();
            let mut last_error = None;
            loop {
                nervix_primitives::task::consume_budget().await;
                poison.check()?;
                let candidates = self.inner.servers.lock().await.reconnect_candidates();
                if candidates.is_empty() {
                    break 'recovery SessionRecovery::Unavailable;
                }
                for server in candidates {
                    nervix_primitives::task::consume_budget().await;
                    let attempt = nervix_primitives::select! {
                        biased;
                        fatal = poison.poisoned() => return Err(fatal),
                        attempt = nervix_primitives::declare_timer!(
                            deadline,
                            "Bounds the wait by the operation's deadline",
                            nervix_primitives::time::timeout_at(
                                deadline,
                                self.reconnect_guarded(&server, &guard),
                            )
                        ) => attempt,
                    };
                    match attempt {
                        Ok(Ok(())) => break 'recovery SessionRecovery::Ready,
                        Ok(Err(report)) => {
                            if matches!(
                                report.current_context(),
                                ClientError::Fatal { .. } | ClientError::AuthenticationRevoked
                            ) {
                                return Err(report);
                            }
                            last_error = Some(report);
                        }
                        Err(_) => {
                            poison.check()?;
                            return Err(last_error
                                .unwrap_or_else(|| Report::new(ClientError::RetryDeadline)));
                        }
                    }
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if one_round || remaining.is_zero() {
                    poison.check()?;
                    return Err(
                        last_error.unwrap_or_else(|| Report::new(ClientError::RetryDeadline))
                    );
                }
                nervix_primitives::select! {
                    biased;
                    fatal = poison.poisoned() => return Err(fatal),
                    () = self.inner.connector.authentication.revoked() => return Err(Report::new(ClientError::AuthenticationRevoked)),
                    () = nervix_primitives::declare_timer!(retry, "Reconnect loop over every known server", setting = "retry-backoff, retry-max-backoff" => sleep(delay.min(remaining))) => {}
                }
                let doubled = nervix_primitives::expect_lint!(
                    nervix::hidden_tunable,
                    "the connect retry delay keeps doubling until its repair task decides how it \
                     grows https://app.clickup.com/t/86bd8j4cq",
                    delay.checked_mul(2)
                );
                delay = doubled
                    .assured("a validated delay capped at one day doubles within Duration's range")
                    .min(self.inner.connector.capabilities().retry_max_backoff());
            }
        };
        let SessionRecovery::Ready = recovered else {
            return Ok(SessionRecovery::Unavailable);
        };
        if !matches!(mode, RecoveryMode::TransportOnlyIfClosed) {
            self.restore_transaction_binding().await?;
        }
        Ok(SessionRecovery::Ready)
    }
}

/// The text `LIST DOMAINS` answers with.
fn format_domain_list(domains: &[DomainInfo]) -> String {
    if domains.is_empty() {
        return "no domains registered".to_string();
    }
    let mut lines = Vec::with_capacity(domains.len());
    lines.push("domains:".to_string());
    for domain in domains {
        lines.push(format!(
            "{} pace={} status={} start_version={}",
            domain.domain,
            domain.pace.as_ref(),
            domain.status.as_ref(),
            domain.start_version,
        ));
    }
    lines.join("\n")
}
