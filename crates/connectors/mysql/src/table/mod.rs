//! MySQL emitter connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The MySQL driver pool and how it counts and hands over connections for the
//!   host's minimum maintenance, the multi-row insert every write
//!   becomes under the emitter's `BATCH` limits and the placeholders one statement binds, its bind
//!   parameters and their exact encoded size, the `ON DUPLICATE KEY` clause of a conflict action,
//!   TLS file installation, configured operation deadlines, the classification of every server
//!   answer by the outcomes the entity declares and of a login the driver cannot complete, and the
//!   check of its table and mapped columns by preparing the insert it writes with.
//! - **Depends on.** The connector contract, vocabulary values, Arrow arrays, the node's bounded
//!   executor, `error-stack`, Tokio and the `mysql_async` driver.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        executor,
        metrics,
        pool,
        reason = "the MySQL table emitter writes through the pool its host leased for it, which \
                  looks at refused TLS files on the node's bounded executor, and records the \
                  inserts it prepares"
    )
)]

use std::{collections::BTreeSet, future::Future, num::NonZeroUsize, ops::Range, time::Duration};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use chrono::{DateTime, Datelike as _, Timelike as _};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use mysql_async::{
    ClientIdentity, Conn, DriverError, Opts, OptsBuilder, Params, Pool as DriverPool,
    PoolConstraints, TxOpts, Value, prelude::Queryable as _,
};
use nervix_connector::{
    ClientConfigError, ClientConfigReader, ClientConfigReaderExt as _, ClientPlaces,
    ConfiguredDeadline, ConnectorDeclarations, ConnectorDefinedNames, EmitterFinish,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError, EmitterRecordPosition,
    EmitterStartResult, EmitterWriteError, EmitterWriteResult, EntityVerification,
    EntityVerificationError, KeptPool, MappedEmitterMember, MappedEmitterRows, MappedSqlDecimal,
    MeasuredRequest, MissingExternalEntity, PerRecordOutcome, PoolMinimum, PooledClient,
    PooledClientHost, PooledClientLease, RejectedEmitterMember, RowEmitter, RowRequest,
    RowRequestLimits, client_tls_paths,
};
use nervix_connector_mysql_declarations::{self as mysql_decl, MySqlDeclarations};
use nervix_execution::Executor;
use nervix_models::{
    ClientConfigEntry, ClientPoolBounds, ConnectorKind, ConnectorOutcome, EmitterBatchPolicy,
    ExternalErrorCode, ExternalResponseCode, FieldPath, MYSQL_MAX_PLACEHOLDERS,
    MYSQL_SERVER_ERROR_CODES, MySqlTableName, Timestamp,
};
use nervix_primitives::{
    sync::{OwnedSemaphorePermit, StdArc, atomic::Ordering},
    time::{Instant, timeout},
};
use tracing::{debug, trace};

mod decimals;
mod pool_policy;
mod tls_files;

impl ConnectorDeclarations for MySqlTableEmitter {
    const DEFINED_NAMES: ConnectorDefinedNames = MySqlDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for MySqlTableEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = MySqlTableEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod client_tests;

use decimals::{DecimalColumn, DecimalDestinationError, decimal_command};
use pool_policy::MySqlPoolPolicy;
use tls_files::MySqlTlsFiles;

/// The connector every error, rejection and log of this emitter names, as its kind displays it.
const MYSQL: ConnectorKind = MySqlPool::CONNECTOR;

/// What separates one row's placeholders from the next in a multi-row insert.
const ROW_SEPARATOR: &str = ", ";

/// The kind a missing table is reported as, beside the name its emitter declares for it.
const TABLE: &str = "table";

/// The kind a missing mapped column is reported as, named within its table.
const COLUMN: &str = "column";

/// The names of the columns the table the client's user may see holds: the database part of its
/// name, or the connection's own database for a one-part name, and its table part.
const TABLE_COLUMNS_SQL: &str = "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE \
                                 TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ?";

/// The node's shared MySQL pool and its configured minimum-connection policy.
pub struct MySqlPool {
    pool: ConfiguredPool,
    minimum: Option<NonZeroUsize>,
    maintenance_interval: Duration,
}

/// One connection borrowed from the shared pool, returned to it when this is dropped.
pub struct MySqlConnection {
    connection: Conn,
    // Return the driver connection before another borrower receives this place.
    _place: OwnedSemaphorePermit,
    timeout: Option<ConfiguredDeadline>,
}

/// The pool, checkout bound and optional operation bound shared by writers and the minimum keeper.
#[derive(Clone)]
struct ConfiguredPool {
    driver: DriverPool,
    places: StdArc<ClientPlaces>,
    timeout: Option<ConfiguredDeadline>,
    checkout: ConfiguredDeadline,
    /// The TLS files the driver reads for the connections it opens.
    tls_files: MySqlTlsFiles,
}

impl ConfiguredPool {
    async fn connection(&self) -> error_stack::Result<MySqlConnection, MySqlWriteError> {
        let place = self.places.acquire().await;
        let acquisition = self.driver.get_conn();
        let acquired = match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.checkout.bound(), acquisition)
        )
        .await
        {
            Ok(acquired) => acquired,
            Err(_) => {
                return Err(MySqlWriteError::report_deadline(
                    self.checkout,
                    "checking out a connection",
                ));
            }
        };
        let connection = match acquired {
            Ok(connection) => connection,
            Err(source) => {
                let failure = match self.tls_files.refusal(&source).await {
                    Some(refusal) => refusal.change_context(MySqlWriteError::CheckOut),
                    None => Report::new(source).change_context(MySqlWriteError::CheckOut),
                };
                return Err(failure);
            }
        };
        Ok(MySqlConnection {
            connection,
            _place: place,
            timeout: self.timeout,
        })
    }
}

impl MySqlConnection {
    /// Execute an insert on this borrow, retaining it for any record-error isolation that follows.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the external MySQL driver owns statement execution")
    )]
    async fn insert(
        &mut self,
        statement: &MultiRowInsert,
        rows: usize,
        params: Vec<Value>,
    ) -> error_stack::Result<u64, MySqlWriteError> {
        let execution = self
            .connection
            .exec_drop(statement.sql(rows), Params::Positional(params));
        let executed = match self.timeout {
            Some(deadline) => match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(deadline.bound(), execution)
            )
            .await
            {
                Ok(executed) => executed,
                // Cancelling mysql_async's command routine leaves the connection disconnected;
                // its recycler discards it instead of waiting for this unanswered command.
                Err(_) => {
                    return Err(MySqlWriteError::report_deadline(deadline, "the insert"));
                }
            },
            None => execution.await,
        };
        executed.map_err(MySqlWriteError::report_execute)?;
        Ok(self.connection.affected_rows())
    }

    /// Prepare `sql` on this borrow, as MySQL prepares a statement before it runs it, without
    /// running it. MySQL answers a prepared insert as it would the insert itself: it names a missing
    /// table or column, and a privilege the insert needs, while it stores nothing.
    ///
    /// A prepare binds no value, so MySQL's own answer stays beneath the failure with its message.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the external MySQL driver owns statement preparation")
    )]
    async fn prepare(&mut self, sql: String) -> error_stack::Result<(), MySqlLookupError> {
        let preparation = self.connection.prep(sql);
        let prepared = match self.timeout {
            Some(deadline) => match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(deadline.bound(), preparation)
            )
            .await
            {
                Ok(prepared) => prepared,
                Err(_) => {
                    return Err(
                        MySqlWriteError::report_deadline(deadline, "preparing the insert")
                            .change_context(MySqlLookupError::Prepare),
                    );
                }
            },
            None => preparation.await,
        };
        match prepared {
            Ok(_statement) => Ok(()),
            Err(error) => Err(Report::new(error).change_context(MySqlLookupError::Prepare)),
        }
    }

    /// The names of the columns `table` holds that the client's user may see.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the external MySQL driver owns the lookup's execution")
    )]
    async fn table_columns(
        &mut self,
        table: &MySqlTableName,
    ) -> error_stack::Result<Vec<String>, MySqlLookupError> {
        let lookup = self
            .connection
            .exec::<String, _, _>(TABLE_COLUMNS_SQL, table_location(table));
        let looked_up = match self.timeout {
            Some(deadline) => match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(deadline.bound(), lookup)
            )
            .await
            {
                Ok(looked_up) => looked_up,
                Err(_) => {
                    return Err(MySqlWriteError::report_deadline(
                        deadline,
                        "reading the table's columns",
                    )
                    .change_context(MySqlLookupError::Columns));
                }
            },
            None => lookup.await,
        };
        looked_up.change_context(MySqlLookupError::Columns)
    }
}

fn table_location(table: &MySqlTableName) -> (Option<&str>, &str) {
    let mut parts = table.parts();
    let first = parts
        .next()
        .assured("a validated MySQL table name has at least one part");
    match parts.next() {
        Some(name) => (Some(first), name),
        None => (None, first),
    }
}

/// Where this emitter checks its connections out: the pool its host leased for it, or the stand-in
/// of a test that opens no connection.
#[async_trait]
trait ConnectionCheckout: Send + Sync + 'static {
    /// Borrow for one insert and its row isolation, with the wait published while the pool hands
    /// no connection over.
    async fn connection(&self) -> EmitterWriteResult<MySqlConnection>;
}

#[async_trait]
impl ConnectionCheckout for PooledClientLease<MySqlPool> {
    /// Borrow a connection for one insert, publishing the wait until the pool hands one over.
    ///
    /// The borrow covers one bounded insert and its row-by-row isolation when the database refuses
    /// a record. It returns to the shared pool before the next insert, flush interval or retry
    /// backoff.
    async fn connection(&self) -> EmitterWriteResult<MySqlConnection> {
        self.checkout(self.client().connection()).await
    }
}

impl ConnectorDeclarations for MySqlPool {
    const DEFINED_NAMES: ConnectorDefinedNames = MySqlDeclarations::DEFINED_NAMES;
}

/// The node's shared pool is the pooled client of a MySQL `CLIENT`, which the host opens once and
/// leases to every local emitter of that client.
#[async_trait]
impl PooledClient for MySqlPool {
    const CONNECTOR: ConnectorKind = ConnectorKind::MySql;

    type Bounds = ClientPoolBounds;
    type OpenError = EmitterOpenError;

    /// The driver resolves and dials the server itself, so the pool takes from its node only the
    /// executor that looks at the TLS files the driver refused.
    async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
        host: &PooledClientHost,
    ) -> EmitterStartResult<Self> {
        Self::open(config, bounds, host.executor()).await
    }

    fn minimum_maintenance(&self) -> Option<impl Future<Output = ()> + Send + 'static> {
        let minimum = self.minimum?;
        // The driver retains returned idle connections up to MIN. The host runs the additional
        // checkouts that bring an idle pool below MIN back to its declared size.
        let maintenance = PoolMinimum::new(self.pool.clone(), minimum, self.maintenance_interval);
        Some(maintenance.run())
    }
}

/// What one MySQL emitter inserts with, from its typed emitter plan.
///
/// The pool it borrows its connections from reaches the emitter through its host handle, which
/// carries the lease its host took on the node's instance of the emitter's client.
pub struct MySqlTableEmitterConfig {
    pub table: MySqlTableName,
    /// The columns the emitter's `VALUES` map, in their order, which every insert names and the
    /// check of the table before the emitter writes prepares.
    pub columns: Vec<String>,
    pub decimals: Vec<MappedSqlDecimal>,
    pub conflict_action: MySqlConflictAction,
    /// The emitter's `BATCH` limits, which bound the rows and the measured bytes of every insert.
    pub batch: EmitterBatchPolicy,
}

/// What an insert does with a row the target table already holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MySqlConflictAction {
    None,
    DoNothing,
    DoUpdate,
}

/// The MySQL emitter, which binds each mapped row as the parameters of one multi-row insert.
pub struct MySqlTableEmitter {
    host: EmitterHost,
    connections: Box<dyn ConnectionCheckout>,
    table: MySqlTableName,
    columns: Vec<String>,
    decimals: Vec<MappedSqlDecimal>,
    /// Whether MySQL has prepared the emitter's insert since it opened or since an insert's answer
    /// said its setup was wrong, so the table and every mapped column are there for it.
    verified: bool,
    conflict_action: MySqlConflictAction,
    limits: RowRequestLimits,
}

#[derive(Debug, thiserror::Error)]
enum MySqlWriteError {
    #[error(transparent)]
    DecimalDestination(DecimalDestinationError),
    #[error("{MYSQL} ON CONFLICT DO NOTHING requires at least one VALUES column")]
    MissingInsertColumn,
    #[error("{MYSQL} ON CONFLICT DO UPDATE requires at least one VALUES column")]
    MissingUpdateColumn,
    #[error("borrowing the {MYSQL} connection failed")]
    Pool,
    #[error("checking out the {MYSQL} connection failed")]
    CheckOut,
    #[error("validating the {MYSQL} connection failed")]
    Validate,
    #[error("the {MYSQL} operation deadline expired")]
    Deadline,
    #[error("{MYSQL} insert failed with SQLSTATE {state} and code {code}")]
    Server { state: String, code: u16 },
    #[error("{MYSQL} insert failed")]
    Execute,
    /// One row of the mapped columns needs more placeholders than one statement binds, so no
    /// insert can carry it. The operator's mapping has to change, which the emitter declares a
    /// misconfiguration.
    #[error(
        "a {MYSQL} insert of {columns} columns binds more than the {MYSQL_MAX_PLACEHOLDERS} \
         placeholders one statement accepts"
    )]
    Placeholders { columns: usize },
}

/// Why the emitter's check of its table answered nothing it can keep.
#[derive(Debug, thiserror::Error)]
enum MySqlLookupError {
    /// Preparing the emitter's insert failed. MySQL's answer, the driver's cause or the deadline it
    /// ran out of is beneath.
    #[error("preparing the {MYSQL} insert failed")]
    Prepare,
    /// Reading the names of the table's columns failed. The driver's cause or the deadline it ran
    /// out of is beneath.
    #[error("reading the {MYSQL} table's columns failed")]
    Columns,
}

/// What MySQL's refusal to prepare the emitter's insert says about its table.
enum PreparationRefusal {
    /// The answer decides the check: the table is missing, refused to the client, unable to take
    /// the insert, or undecided.
    Decided(Report<EntityVerificationError>),
    /// A mapped column does not exist. The table's columns name which one; MySQL's answer is kept
    /// beneath.
    MissingColumn(Report<MySqlLookupError>),
}

/// What MySQL answered a request with: its error number and its SQLSTATE. The answer's message is
/// not kept, since the server's text can repeat a value the request bound.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ServerAnswer {
    code: u16,
    state: String,
}

impl ServerAnswer {
    /// The answer beneath `report`: the server error a write kept, or the driver's error that
    /// carries it, such as a checkout the server refused or an insert it would not prepare.
    fn beneath<C>(report: &Report<C>) -> Option<Self> {
        for frame in report.frames() {
            if let Some(MySqlWriteError::Server { state, code }) =
                frame.downcast_ref::<MySqlWriteError>()
            {
                return Some(Self {
                    code: *code,
                    state: state.clone(),
                });
            }
            if let Some(mysql_async::Error::Server(answer)) =
                frame.downcast_ref::<mysql_async::Error>()
            {
                return Some(Self {
                    code: answer.code,
                    state: answer.state.clone(),
                });
            }
        }
        None
    }

    /// What this answer means for the rows of an insert, as the emitter declares it in
    /// [`MYSQL_SERVER_ERROR_CODES`]: by the error number where the declaration names it, by the
    /// SQLSTATE's class otherwise, and transient where it names neither.
    fn outcome(&self) -> ConnectorOutcome {
        let declared = MYSQL_SERVER_ERROR_CODES;
        let number = ExternalResponseCode::Number(u32::from(self.code));
        if let Some(outcome) = declared.outcome_of(number) {
            return outcome;
        }
        match declared.outcome_of(ExternalResponseCode::Code(&self.state)) {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// The answer as `error.external_code` holds it: the error number, then the SQLSTATE in
    /// parentheses, as MySQL itself writes an error, such as `3819 (HY000)`.
    fn external_code(&self) -> Option<ExternalErrorCode> {
        ExternalErrorCode::new(format!("{} ({})", self.code, self.state))
    }

    /// How the emitter describes a connection the server refused with this answer.
    fn refused_connection(&self) -> String {
        format!(
            "{MYSQL} refused the connection with error {} ({})",
            self.code, self.state
        )
    }
}

/// A login the driver could not complete because MySQL asked the client to log in with an
/// authentication method it does not use. No later attempt logs in until the operator changes the
/// account or the client's address, so the emitter takes it for a login refused as the client is
/// configured.
///
/// MySQL does not refuse an account that does not exist outright: it asks for an authentication
/// method it chooses at random for each account name among its own, so that a login does not reveal
/// which accounts exist. Where that method is one the driver does not implement, such as
/// `sha256_password`, this is how MySQL refuses a missing account.
#[derive(Debug, Clone, PartialEq, Eq)]
enum UnusableLogin {
    /// A method the driver does not implement, by the name MySQL asked for.
    Unsupported { method: String },
    /// `mysql_clear_password`, which the client sends only where its address sets
    /// `enable_cleartext_plugin`.
    Cleartext,
    /// `mysql_old_password`, which the client sends only where its address turns `secure_auth`
    /// off.
    OldPassword,
}

impl UnusableLogin {
    /// The login the driver could not complete beneath `report`, such as the one of a connection
    /// a checkout or the pool's first validation opened.
    fn beneath<C>(report: &Report<C>) -> Option<Self> {
        for frame in report.frames() {
            let Some(mysql_async::Error::Driver(failure)) =
                frame.downcast_ref::<mysql_async::Error>()
            else {
                continue;
            };
            let unusable = match failure {
                DriverError::UnknownAuthPlugin { name } => Self::Unsupported {
                    method: name.clone(),
                },
                DriverError::CleartextPluginDisabled => Self::Cleartext,
                DriverError::MysqlOldPasswordDisabled => Self::OldPassword,
                // Every other failure of the driver says nothing about how the account logs in.
                _ => continue,
            };
            return Some(unusable);
        }
        None
    }

    /// The authentication method MySQL asked the client to log in with.
    fn method(&self) -> &str {
        match self {
            Self::Unsupported { method } => method,
            Self::Cleartext => "mysql_clear_password",
            Self::OldPassword => "mysql_old_password",
        }
    }

    /// How the emitter describes a connection that could not log in for this reason.
    fn refused_connection(&self) -> String {
        let reason = match self {
            Self::Unsupported { .. } => "which it cannot use",
            Self::Cleartext | Self::OldPassword => "which its address does not enable",
        };
        format!(
            "{MYSQL} asked the client to log in with '{}', {reason}",
            self.method()
        )
    }
}

/// What refused a request: MySQL's own answer, or a login the driver could not complete because
/// MySQL asked for an authentication method the client does not use.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Refusal {
    Answered(ServerAnswer),
    UnusableLogin(UnusableLogin),
}

impl Refusal {
    /// The refusal beneath `report`: MySQL's answer where it sent one, which says first why it
    /// refused, and otherwise a login the driver could not complete.
    fn beneath<C>(report: &Report<C>) -> Option<Self> {
        if let Some(answer) = ServerAnswer::beneath(report) {
            return Some(Self::Answered(answer));
        }
        UnusableLogin::beneath(report).map(Self::UnusableLogin)
    }

    /// What this refusal means for the rows of a write: an answer means what the emitter declares
    /// it to, and a login the driver cannot complete is refused as the client is configured.
    fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::Answered(answer) => answer.outcome(),
            Self::UnusableLogin(_) => ConnectorOutcome::Misconfiguration,
        }
    }

    /// The answer as `error.external_code` holds it. MySQL answered nothing to a login the driver
    /// could not complete, so it has none.
    fn external_code(&self) -> Option<ExternalErrorCode> {
        match self {
            Self::Answered(answer) => answer.external_code(),
            Self::UnusableLogin(_) => None,
        }
    }

    /// How the emitter describes a connection this refusal stopped.
    fn refused_connection(&self) -> String {
        match self {
            Self::Answered(answer) => answer.refused_connection(),
            Self::UnusableLogin(unusable) => unusable.refused_connection(),
        }
    }
}

impl MySqlWriteError {
    /// Retain the typed cause and project its safe operation and bound for host diagnostics.
    fn report_deadline(deadline: ConfiguredDeadline, operation: &'static str) -> Report<Self> {
        let elapsed = deadline.elapsed(operation);
        Report::new(elapsed)
            .change_context(Self::Deadline)
            .attach_printable(elapsed.to_string())
    }

    fn report_execute(error: mysql_async::Error) -> Report<Self> {
        match error {
            // Server text can repeat a rejected parameter; its state and code are safe.
            mysql_async::Error::Server(error) => Report::new(Self::Server {
                state: error.state,
                code: error.code,
            }),
            error => Report::new(error).change_context(Self::Execute),
        }
    }

    /// The server's answer this failure names, when the server answered the insert.
    fn answer(&self) -> Option<ServerAnswer> {
        match self {
            Self::Server { state, code } => Some(ServerAnswer {
                code: *code,
                state: state.clone(),
            }),
            Self::MissingInsertColumn
            | Self::MissingUpdateColumn
            | Self::Placeholders { .. }
            | Self::Pool
            | Self::CheckOut
            | Self::Validate
            | Self::Deadline
            | Self::DecimalDestination(_)
            | Self::Execute => None,
        }
    }

    /// Whether the server refused the insert for its rows, which the emitter declares a record
    /// rejection.
    fn is_record_error(&self) -> bool {
        match self.answer() {
            Some(answer) => answer.outcome() == ConnectorOutcome::RecordRejection,
            None => false,
        }
    }

    /// Whether the server refused the insert because the emitter's setup is wrong, which the
    /// emitter declares a misconfiguration: its table, a mapped column or a privilege the insert
    /// needs is gone, or the table cannot take the insert. The emitter checks its table again
    /// before its next insert.
    fn refuses_setup(&self) -> bool {
        if let Self::DecimalDestination(_) = self {
            return true;
        }
        match self.answer() {
            Some(answer) => answer.outcome() == ConnectorOutcome::Misconfiguration,
            None => false,
        }
    }

    /// The rejection of the row this record error refused, carrying the server's error number and
    /// SQLSTATE as the code its error route reads as `error.external_code`. A row whose packet is
    /// above the server's `max_allowed_packet` is over the destination's limit.
    fn record_rejection(
        &self,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        let mut external_code = None;
        let mut above_packet_limit = false;
        if let Some(answer) = self.answer() {
            external_code = answer.external_code();
            above_packet_limit = answer.code == ER_NET_PACKET_TOO_LARGE;
        }
        if above_packet_limit {
            return RejectedEmitterMember::over_destination_limit(
                position,
                occurred_at,
                self.record_reason(),
                external_code,
            );
        }
        RejectedEmitterMember::external(position, occurred_at, self.record_reason(), external_code)
    }

    fn record_reason(&self) -> String {
        let server_error = match self {
            Self::Server { state, code } => Some((state, code)),
            _ => None,
        };
        match server_error {
            Some((state, code)) => format!(
                "{MYSQL} rejected record with SQLSTATE {} and code {}",
                state, code
            ),
            None => format!("{MYSQL} rejected record"),
        }
    }

    /// The emitter's failure for `report`, a write to `table`, which keeps the server's code where
    /// the server answered, so a write the emitter gives up on names it as `error.external_code`.
    ///
    /// A declared setup refusal or an unsupported login method fails the write as
    /// `misconfigured:`. The host shows this and retries with a delay that grows from `BACKOFF`
    /// to `MAX`. Other failures reported here are transient. The report keeps the declared name
    /// of a missing table and the reason a server or driver refused a connection.
    fn into_report(report: Report<Self>, table: &MySqlTableName) -> Report<EmitterWriteError> {
        let refusal = Refusal::beneath(&report);
        let reason = match report.current_context() {
            Self::MissingInsertColumn | Self::MissingUpdateColumn => {
                Some(report.current_context().to_string())
            }
            Self::DecimalDestination(error) => Some(error.to_string()),
            Self::Server { state, code } => Some(format!(
                "{MYSQL} request failed with SQLSTATE {} and code {}",
                state, code
            )),
            // The pool describes a checkout neither the server nor the driver refused beneath this
            // context.
            Self::Pool | Self::CheckOut => refusal.as_ref().map(Refusal::refused_connection),
            // The column count is the context's own field, rendered with it.
            Self::Execute | Self::Validate | Self::Deadline | Self::Placeholders { .. } => None,
        };
        let mut outcome = ConnectorOutcome::Transient;
        let mut external_code = None;
        if let Some(refusal) = &refusal {
            outcome = refusal.outcome();
            external_code = refusal.external_code();
        } else if let Self::DecimalDestination(_) = report.current_context() {
            outcome = ConnectorOutcome::Misconfiguration;
        }
        let missing_table = match report.current_context() {
            Self::Server { code, .. } => TABLE_MISSING_ANSWERS.contains(code),
            Self::MissingInsertColumn
            | Self::MissingUpdateColumn
            | Self::Placeholders { .. }
            | Self::Pool
            | Self::CheckOut
            | Self::Validate
            | Self::Deadline
            | Self::DecimalDestination(_)
            | Self::Execute => false,
        };
        let failed = match outcome {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: MYSQL.keyword(),
            },
            // A row's refusal ends no write: the insert isolates its rows instead.
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish {
                    connector: MYSQL.keyword(),
                }
            }
        };
        let mut report = if missing_table {
            report
                .change_context(MissingExternalEntity {
                    kind: TABLE,
                    name: table.as_str().to_string(),
                })
                .change_context(failed)
        } else {
            report.change_context(failed)
        };
        if let Some(code) = external_code {
            report = report.attach(code);
        }
        match reason {
            Some(reason) => report.attach_printable(reason),
            None => report,
        }
    }
}

/// The error number of `ER_NET_PACKET_TOO_LARGE`, which the server answers a packet above its
/// `max_allowed_packet` with.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the MySQL server error message reference assigns ER_NET_PACKET_TOO_LARGE the \
                  error number 1153"
    )
)]
const ER_NET_PACKET_TOO_LARGE: u16 = 1153;

/// The error number of `ER_NO_SUCH_TABLE`, which the server answers a statement naming a table
/// that does not exist with.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the MySQL server error message reference assigns ER_NO_SUCH_TABLE the error \
                  number 1146"
    )
)]
const ER_NO_SUCH_TABLE: u16 = 1146;

/// The error number of `ER_BAD_DB_ERROR`, which the server answers a statement naming a database
/// that does not exist with, such as the first part of a two-part table name.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the MySQL server error message reference assigns ER_BAD_DB_ERROR the error \
                  number 1049"
    )
)]
const ER_BAD_DB_ERROR: u16 = 1049;

/// The error number of `ER_BAD_FIELD_ERROR`, which the server answers a statement naming a column
/// its table does not have with.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the MySQL server error message reference assigns ER_BAD_FIELD_ERROR the error \
                  number 1054"
    )
)]
const ER_BAD_FIELD_ERROR: u16 = 1054;

/// The error number of `ER_NO_DEFAULT_FOR_FIELD`, which the server answers an insert that leaves
/// out a NOT NULL column without a default with.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the MySQL server error message reference assigns ER_NO_DEFAULT_FOR_FIELD the \
                  error number 1364"
    )
)]
const ER_NO_DEFAULT_FOR_FIELD: u16 = 1364;

/// The error number of `ER_NON_INSERTABLE_TABLE`, which the server answers an insert into a view
/// it cannot insert into with.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the MySQL server error message reference assigns ER_NON_INSERTABLE_TABLE the \
                  error number 1471"
    )
)]
const ER_NON_INSERTABLE_TABLE: u16 = 1471;

/// The error number of `ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN`, which the server answers an
/// insert that writes a generated column with.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the MySQL server error message reference assigns \
                  ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN the error number 3105"
    )
)]
const ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN: u16 = 3105;

/// The answers that say the emitter's table is gone: the table itself, or the database a two-part
/// table name begins with.
const TABLE_MISSING_ANSWERS: [u16; 2] = [ER_NO_SUCH_TABLE, ER_BAD_DB_ERROR];

/// The answers that say the table exists but cannot take the insert the emitter makes: a NOT NULL
/// column without a default the insert leaves out, a view that takes no insert and a generated
/// column the insert writes.
const TABLE_INCOMPATIBLE_ANSWERS: [u16; 3] = [
    ER_NO_DEFAULT_FOR_FIELD,
    ER_NON_INSERTABLE_TABLE,
    ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN,
];

/// The driver's pool as the keeper of its declared minimum counts and draws on it.
impl KeptPool for ConfiguredPool {
    const CONNECTOR: ConnectorKind = MySqlPool::CONNECTOR;
    type Checkout = MySqlConnection;
    type CheckoutError = MySqlWriteError;

    /// The driver counts a connection from the moment it starts opening it until it closes it,
    /// whether the connection is idle, checked out or being recycled.
    fn established(&self) -> usize {
        self.driver
            .metrics()
            .connection_count
            .load(Ordering::Relaxed)
    }

    /// The driver hands over a connection it holds idle before it opens a new one.
    async fn check_out(&self) -> Result<MySqlConnection, Report<MySqlWriteError>> {
        self.connection().await
    }
}

impl MySqlPool {
    /// Open the node's shared MySQL pool for one named client, sized by its declared bounds.
    ///
    /// The bounds are the driver's own constraints, so the ceiling is enforced by the pool that
    /// hands out connections rather than by any emitter counting its own. Initialization validates
    /// one authenticated connection before the first user becomes operational, and returns it
    /// immediately. When the driver refuses the client's TLS files, `executor` looks at them.
    pub async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
        executor: &Executor,
    ) -> EmitterStartResult<Self> {
        let invalid = || {
            Report::new(EmitterOpenError::InvalidConfiguration {
                connector: MYSQL.keyword(),
            })
        };
        let initialized = || EmitterOpenError::Initialize {
            connector: MYSQL.keyword(),
        };
        let reader = ClientConfigReader::for_connector::<MySqlDeclarations>(config);
        let builder = Self::options(reader)?;
        let policy = MySqlPoolPolicy::read(reader).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: MYSQL.keyword(),
            },
        )?;
        let operation_timeout = ConfiguredDeadline::timeout(reader).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: MYSQL.keyword(),
            },
        )?;
        let minimum = usize::try_from(bounds.minimum()).map_err(|_| {
            invalid().attach_printable("POOL SIZE MIN exceeds this platform's pointer width")
        })?;
        let maximum = usize::try_from(bounds.maximum().get()).map_err(|_| {
            invalid().attach_printable("POOL SIZE MAX exceeds this platform's pointer width")
        })?;
        let constraints = PoolConstraints::new(minimum, maximum).ok_or_else(|| {
            invalid().attach_printable(format!(
                "driver rejected pool bounds MIN {minimum} MAX {maximum}"
            ))
        })?;
        let pool = ConfiguredPool {
            driver: DriverPool::new(builder.pool_opts(policy.pool_options(constraints))),
            places: StdArc::new(ClientPlaces::new(bounds.maximum())),
            timeout: operation_timeout,
            checkout: policy.checkout(operation_timeout),
            tls_files: MySqlTlsFiles::new(client_tls_paths(reader), executor.clone()),
        };
        let validation = async {
            let mut connection = pool.connection().await?;
            connection
                .connection
                .query_drop("SELECT 1")
                .await
                .change_context(MySqlWriteError::Validate)?;
            Ok::<(), Report<MySqlWriteError>>(())
        };
        let validated = match operation_timeout {
            Some(deadline) => match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(deadline.bound(), validation)
            )
            .await
            {
                Ok(validated) => validated,
                Err(_) => {
                    return Err(MySqlWriteError::report_deadline(
                        deadline,
                        "initializing the connection",
                    )
                    .change_context(initialized()));
                }
            },
            None => validation.await,
        };
        if let Err(failure) = validated {
            return Err(Self::open_failure(failure));
        }
        Ok(Self {
            pool,
            minimum: NonZeroUsize::new(minimum),
            maintenance_interval: policy.maintenance_interval(),
        })
    }

    /// The pool's failure to open for `failure`, the failed validation of its first connection.
    ///
    /// When the server refuses the configured connection or the driver cannot use the requested
    /// authentication method, the pool reports `misconfigured:` and needs an operator to repair
    /// the setup. The host retries with a delay that grows from `BACKOFF` to `MAX`. Other failures
    /// leave the pool to initialize again. The report keeps the server's code and the reason for
    /// the refusal.
    fn open_failure(failure: Report<MySqlWriteError>) -> Report<EmitterOpenError> {
        let Some(refusal) = Refusal::beneath(&failure) else {
            return failure.change_context(EmitterOpenError::Initialize {
                connector: MYSQL.keyword(),
            });
        };
        let context = match refusal.outcome() {
            ConnectorOutcome::Misconfiguration => EmitterOpenError::DestinationMisconfigured {
                connector: MYSQL.keyword(),
            },
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterOpenError::Initialize {
                    connector: MYSQL.keyword(),
                }
            }
        };
        let mut report = failure.change_context(context);
        if let Some(code) = refusal.external_code() {
            report = report.attach(code);
        }
        report.attach_printable(refusal.refused_connection())
    }

    /// Borrow one connection, which returns to the pool when the borrow is dropped.
    pub async fn connection(&self) -> EmitterWriteResult<MySqlConnection> {
        self.pool
            .connection()
            .await
            .change_context(EmitterWriteError::NotInitialized {
                connector: MYSQL.keyword(),
            })
    }

    /// Preserve the URL's TLS policy while installing the explicitly declared files.
    fn options(reader: ClientConfigReader<'_>) -> EmitterStartResult<OptsBuilder> {
        let invalid = || EmitterOpenError::InvalidConfiguration {
            connector: MYSQL.keyword(),
        };
        let address = reader
            .required_config(&mysql_decl::ADDR)
            .change_context(invalid())?;
        let options = Opts::from_url(address).change_context(invalid())?;
        let paths = client_tls_paths(reader);
        if paths.is_empty() {
            return Ok(OptsBuilder::from_opts(options));
        }
        let mut tls = match options.ssl_opts() {
            Some(tls) => tls.clone(),
            None => mysql_async::SslOpts::default(),
        };
        if let Some(ca_file) = paths.ca_file {
            tls = tls.with_root_certs(vec![ca_file.into()]);
        }
        match (paths.cert_file, paths.key_file) {
            (Some(certificate), Some(key)) => {
                tls = tls.with_client_identity(Some(ClientIdentity::new(
                    certificate.into(),
                    key.into(),
                )));
            }
            (None, None) => {}
            _ => {
                return Err(
                    Report::new(ClientConfigError::IncompleteTlsIdentity).change_context(invalid())
                );
            }
        }
        Ok(OptsBuilder::from_opts(options).ssl_opts(Some(tls)))
    }
}

impl MySqlTableEmitter {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and MySQL driver insertion own their effects"
        )
    )]
    fn prepare(config: MySqlTableEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        let MySqlTableEmitterConfig {
            table,
            columns,
            decimals,
            conflict_action,
            batch,
        } = config;
        let pool = host
            .pool::<MySqlPool>()
            .change_context(EmitterOpenError::Initialize {
                connector: MYSQL.keyword(),
            })?;
        Ok(Self {
            connections: Box::new(pool),
            table,
            columns,
            decimals,
            verified: false,
            conflict_action,
            limits: RowRequestLimits::from(batch),
            host,
        })
    }

    fn quote_ident(identifier: &str) -> String {
        format!("`{}`", identifier.replace('`', "``"))
    }

    /// The statement every insert of a write executes, around the placeholders of its rows.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "visits the vocabulary's opaque iterator over at most two \
                                   immutable table parts bounded to 128 bytes total; local \
                                   quoting callbacks remain analyzed")
    )]
    fn insert_statement(
        &self,
        columns: &[String],
    ) -> error_stack::Result<MultiRowInsert, MySqlWriteError> {
        let quoted_table = self
            .table
            .parts()
            .map(Self::quote_ident)
            .collect::<Vec<_>>()
            .join(".");
        let quoted_columns = columns
            .iter()
            .map(|column| Self::quote_ident(column))
            .collect::<Vec<_>>();
        let columns_sql = quoted_columns.join(", ");
        let row = format!(
            "({})",
            std::iter::repeat_n("?", quoted_columns.len())
                .collect::<Vec<_>>()
                .join(", ")
        );
        let suffix = Self::conflict_clause(&quoted_columns, self.conflict_action)?;
        Ok(MultiRowInsert {
            prefix: format!("INSERT INTO {} ({columns_sql}) VALUES ", quoted_table),
            row,
            suffix,
        })
    }

    /// Borrow once for a bounded insert and the isolation of any rows the database refuses.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the leased pool owns external driver-pool acquisition, and \
                                   its lease the publication of the wait")
    )]
    async fn connection(&self) -> error_stack::Result<MySqlConnection, MySqlWriteError> {
        match self.connections.connection().await {
            Ok(connection) => Ok(connection),
            Err(error) => Err(error.change_context(MySqlWriteError::Pool)),
        }
    }

    /// Checks that the table exists and takes the insert the emitter writes, by preparing that
    /// insert for one row, on one borrowed connection and within the client's `timeout_ms`.
    ///
    /// MySQL answers a prepared insert as it would the insert itself while it stores nothing, so a
    /// missing table or mapped column, a privilege the insert needs, including UPDATE for
    /// `ON CONFLICT`, and a table that cannot take the insert all show before a row is sent. A
    /// missing table, or the missing database of a two-part name, is named; a missing column is
    /// named after the table's columns are read; another answer the emitter declares a
    /// misconfiguration refuses the client access, or rules the table out where it cannot take the
    /// insert; and every other failure leaves the table undecided.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the host's pool lease and the MySQL driver own the check's effects"
        )
    )]
    async fn verify_table(&self) -> Result<(), Report<EntityVerificationError>> {
        let mut connection = match self.connections.connection().await {
            Ok(connection) => connection,
            Err(failure) => return Err(self.undecided_check(failure)),
        };
        let statement = match self.insert_statement(&self.columns) {
            Ok(statement) => statement,
            Err(failure) => return Err(failure.change_context(self.incompatible_table())),
        };
        let failure = match connection.prepare(statement.sql(1)).await {
            Ok(()) => {
                if self.decimals.is_empty() {
                    return Ok(());
                }
                let timeout = connection.timeout;
                let destinations = self
                    .decimal_destinations(&mut connection.connection, timeout)
                    .await;
                return match destinations {
                    Ok(_) => Ok(()),
                    Err(error) if error.current_context().refuses_setup() => {
                        Err(error.change_context(self.incompatible_table()))
                    }
                    Err(error) => Err(self.undecided_check(error)),
                };
            }
            Err(failure) => failure,
        };
        match self.prepared_insert_refusal(failure) {
            PreparationRefusal::Decided(verification) => Err(verification),
            PreparationRefusal::MissingColumn(failure) => {
                let columns = match connection.table_columns(&self.table).await {
                    Ok(columns) => columns,
                    Err(lookup) => return Err(lookup.change_context(self.undecided_table())),
                };
                match self.first_missing_column(columns) {
                    Some(missing) => {
                        Err(failure.change_context(EntityVerificationError::Missing(missing)))
                    }
                    // The column appeared since MySQL answered, so the check decided nothing.
                    None => Err(failure.change_context(self.undecided_table())),
                }
            }
        }
    }

    /// What MySQL's refusal to prepare the emitter's insert, `failure`, says about the table: a
    /// missing table, or the missing database of a two-part name, is named; an answer that a mapped
    /// column does not exist needs the table's columns to name it; another answer the emitter
    /// declares a misconfiguration refuses the client access, or rules the table out where it cannot
    /// take the insert; and every other failure leaves the table undecided.
    fn prepared_insert_refusal(&self, failure: Report<MySqlLookupError>) -> PreparationRefusal {
        let Some(answer) = ServerAnswer::beneath(&failure) else {
            return PreparationRefusal::Decided(failure.change_context(self.undecided_table()));
        };
        if TABLE_MISSING_ANSWERS.contains(&answer.code) {
            let missing = MissingExternalEntity {
                kind: TABLE,
                name: self.table.as_str().to_string(),
            };
            let verification = EntityVerificationError::Missing(missing);
            return PreparationRefusal::Decided(failure.change_context(verification));
        }
        if answer.code == ER_BAD_FIELD_ERROR {
            return PreparationRefusal::MissingColumn(failure);
        }
        let verification = match answer.outcome() {
            ConnectorOutcome::Misconfiguration => {
                if TABLE_INCOMPATIBLE_ANSWERS.contains(&answer.code) {
                    self.incompatible_table()
                } else {
                    self.refused_table()
                }
            }
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                self.undecided_table()
            }
        };
        PreparationRefusal::Decided(failure.change_context(verification))
    }

    /// The first mapped column, in the order the emitter maps them, that `columns`, the columns the
    /// table holds as the client's user may see them, does not name, within its table.
    fn first_missing_column(&self, columns: Vec<String>) -> Option<MissingExternalEntity> {
        // MySQL compares column names regardless of their case.
        let mut present = BTreeSet::new();
        for column in columns {
            present.insert(column.to_lowercase());
        }
        for column in &self.columns {
            if !present.contains(&column.to_lowercase()) {
                return Some(MissingExternalEntity {
                    kind: COLUMN,
                    name: format!("{}.{column}", self.table.as_str()),
                });
            }
        }
        None
    }

    /// What a check the emitter could not start, `failure`, says about the table: the client was
    /// refused where the server refused its connection as the client is configured, which the
    /// emitter declares a misconfiguration, or the driver could not log in with the authentication
    /// method MySQL asked for, and nothing otherwise.
    fn undecided_check<C>(&self, failure: Report<C>) -> Report<EntityVerificationError> {
        let refused = match Refusal::beneath(&failure) {
            Some(refusal) => refusal.outcome() == ConnectorOutcome::Misconfiguration,
            None => false,
        };
        let verification = if refused {
            self.refused_table()
        } else {
            self.undecided_table()
        };
        failure.change_context(verification)
    }

    /// The failure an insert that MySQL answered with `error` ends the write with. An insert MySQL
    /// refused because the setup is wrong makes the emitter check its table again before its next
    /// insert.
    fn failed_insert(&mut self, error: Report<MySqlWriteError>) -> Report<EmitterWriteError> {
        if error.current_context().refuses_setup() {
            self.verified = false;
        }
        MySqlWriteError::into_report(error, &self.table)
    }

    /// The table refused the client access to it, by its declared name.
    fn refused_table(&self) -> EntityVerificationError {
        EntityVerificationError::Refused {
            kind: TABLE,
            name: self.table.as_str().to_string(),
        }
    }

    /// The table cannot take the insert the emitter makes, by its declared name.
    fn incompatible_table(&self) -> EntityVerificationError {
        EntityVerificationError::Incompatible {
            kind: TABLE,
            name: self.table.as_str().to_string(),
        }
    }

    /// The check decided nothing about the table, by its declared name.
    fn undecided_table(&self) -> EntityVerificationError {
        EntityVerificationError::Unavailable {
            kind: TABLE,
            name: self.table.as_str().to_string(),
        }
    }

    fn conflict_clause(
        quoted_columns: &[String],
        conflict_action: MySqlConflictAction,
    ) -> error_stack::Result<String, MySqlWriteError> {
        match conflict_action {
            MySqlConflictAction::None => Ok(String::new()),
            MySqlConflictAction::DoNothing => {
                let Some(column) = quoted_columns.first() else {
                    return Err(Report::new(MySqlWriteError::MissingInsertColumn));
                };
                Ok(format!(" ON DUPLICATE KEY UPDATE {column} = {column}"))
            }
            MySqlConflictAction::DoUpdate => {
                if quoted_columns.is_empty() {
                    return Err(Report::new(MySqlWriteError::MissingUpdateColumn));
                }
                let updates = quoted_columns
                    .iter()
                    .map(|column| format!("{column} = VALUES({column})"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Ok(format!(" ON DUPLICATE KEY UPDATE {updates}"))
            }
        }
    }
}

impl MySqlTableEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::MySql(nervix_models::MySqlEmitterEntity::Table);
}

#[async_trait]
impl EmitterLifecycle for MySqlTableEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// The emitter writes only once MySQL has prepared its insert, so after an insert MySQL refused
    /// because the setup is wrong it checks its table again before it writes more.
    fn needs_resume(&mut self) -> bool {
        !self.verified
    }

    /// Prepares the emitter's insert for one row while the emitter has not: when it opens, and
    /// after an insert MySQL refused because the setup is wrong. A missing table or mapped column
    /// is reported by its name, an answer that refuses the client or rules the table out is shown
    /// as a misconfiguration, and any other failure leaves the table undecided. A prepared insert
    /// stays good until an insert's answer says otherwise, so a resume after an outage prepares
    /// nothing.
    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        if self.verified {
            return None;
        }
        Some(Box::pin(async move {
            self.verify_table().await?;
            self.verified = true;
            Ok(())
        }))
    }

    /// Each insert completes before the publish returns, so the pool holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RowEmitter for MySqlTableEmitter {
    /// Writes the rows of every carrier in multi-row inserts of at most `MAX MESSAGES` rows and as
    /// many as fit the placeholders one statement binds, whose statement and bound values measure
    /// at most `MAX SIZE` bytes.
    async fn publish(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> PerRecordOutcome<EmitterRecordPosition> {
        if self.decimals.is_empty() {
            self.publish_columns::<StandardColumn<'_>>(rows).await
        } else {
            self.publish_columns::<MappedMySqlColumn<'_>>(rows).await
        }
    }
}

impl MySqlTableEmitter {
    async fn publish_columns<'a, C: ParameterColumn<'a>>(
        &mut self,
        rows: MappedEmitterRows<'a>,
    ) -> PerRecordOutcome<EmitterRecordPosition> {
        let members = rows.members();
        let mut outcome = PerRecordOutcome::with_capacity(members.len());
        let mut carriers = Vec::with_capacity(rows.carriers.len());
        for carrier in &rows.carriers {
            match MappedMySqlColumns::<C>::new(carrier.batch, rows.target_columns) {
                Ok(columns) => carriers.push(columns),
                Err(error) => {
                    outcome.fail(error.change_context(EmitterWriteError::Publish {
                        connector: MYSQL.keyword(),
                    }));
                    return outcome;
                }
            }
        }
        let column_count = rows.target_columns.len();
        let Some(rows_per_statement) = MultiRowInsert::rows_per_statement(column_count) else {
            outcome.fail(
                Report::new(MySqlWriteError::Placeholders {
                    columns: column_count,
                })
                .change_context(EmitterWriteError::Misconfigured {
                    connector: MYSQL.keyword(),
                }),
            );
            return outcome;
        };
        let statement = match self.insert_statement(rows.target_columns) {
            Ok(statement) => statement,
            Err(error) => {
                outcome.fail(MySqlWriteError::into_report(error, &self.table));
                return outcome;
            }
        };
        let mut values = BoundValues::bind(&carriers, &members, column_count);
        let limits = self.limits.with_native_rows(rows_per_statement);
        let requests = limits.divide(members.len(), |candidate| MeasuredRequest {
            size: statement.measure(&values, candidate),
            request: (),
        });
        if requests.subdivisions > 0 {
            self.host.record_payload_subdivisions(requests.subdivisions);
            debug!(
                table = self.table.as_str(),
                subdivisions = requests.subdivisions,
                "halved {MYSQL} inserts that exceeded MAX SIZE"
            );
        }
        for request in requests.requests {
            nervix_primitives::task::consume_budget().await;
            let written = match request {
                RowRequest::Write {
                    members: written,
                    size,
                    ..
                } => {
                    if C::CHECK_DECIMAL_COLUMNS {
                        let mut input = DecimalInsert {
                            statement: &statement,
                            carriers: &carriers,
                            members: &members,
                            rows: &rows,
                            values: &mut values,
                            outcome: &mut outcome,
                        };
                        if let Err(error) = self.insert_decimals(&mut input, written).await {
                            outcome.fail(self.failed_insert(error));
                            return outcome;
                        }
                        continue;
                    }
                    self.host.record_prepared_payload(
                        nervix_connector::EmitterPayloadMeasurement::sized(
                            u64::try_from(written.len())
                                .assured("a request's row count fits the addressable range"),
                            size,
                        ),
                    );
                    written
                }
                RowRequest::Oversize { member, oversize } => {
                    let member = members[member];
                    outcome.reject(oversize.rejected(
                        rows.position(member),
                        rows.occurred_at(member),
                        format_args!("{} insert", Self::KIND),
                    ));
                    continue;
                }
            };
            let params = values.take(written.clone());
            let mut connection = match self.connection().await {
                Ok(connection) => connection,
                Err(error) => {
                    outcome.fail(MySqlWriteError::into_report(error, &self.table));
                    return outcome;
                }
            };
            match connection.insert(&statement, written.len(), params).await {
                Ok(_) => {
                    for index in written {
                        outcome.deliver(rows.position(members[index]));
                    }
                }
                // A record-specific failure of a multi-row insert is isolated by inserting each of
                // its rows alone, so healthy rows land and only the rejected ones follow the error
                // policy. Retain this insert's connection so isolation does not queue behind a
                // different writer. Bind the failed insert's values again from the row's columns.
                Err(error) if error.current_context().is_record_error() && written.len() > 1 => {
                    for index in written {
                        nervix_primitives::task::consume_budget().await;
                        let member = members[index];
                        let params = carriers
                            .get(member.carrier)
                            .assured("every carrier of the write was mapped before it was bound")
                            .row_values(member.row);
                        match connection.insert(&statement, 1, params).await {
                            Ok(_) => outcome.deliver(rows.position(member)),
                            Err(error) if error.current_context().is_record_error() => {
                                outcome.reject(error.current_context().record_rejection(
                                    rows.position(member),
                                    rows.occurred_at(member),
                                ));
                            }
                            Err(error) => {
                                outcome.fail(self.failed_insert(error));
                                return outcome;
                            }
                        }
                    }
                }
                Err(error) if error.current_context().is_record_error() => {
                    let member = members[written.start];
                    outcome.reject(
                        error
                            .current_context()
                            .record_rejection(rows.position(member), rows.occurred_at(member)),
                    );
                }
                Err(error) => {
                    outcome.fail(self.failed_insert(error));
                    return outcome;
                }
            }
        }
        trace!(
            table = self.table.as_str(),
            rows = members.len(),
            "emitter published mysql rows"
        );
        outcome
    }
}

/// The members and the measured values of one bounded insert.
struct DecimalInsert<'a, 'b, C> {
    statement: &'a MultiRowInsert,
    carriers: &'a [MappedMySqlColumns<C>],
    members: &'a [MappedEmitterMember],
    rows: &'a MappedEmitterRows<'b>,
    values: &'a mut BoundValues,
    outcome: &'a mut PerRecordOutcome<EmitterRecordPosition>,
}

struct DecimalInsertResult {
    delivered: Vec<MappedEmitterMember>,
    rejected: Vec<RejectedEmitterMember<EmitterRecordPosition>>,
}

impl MySqlTableEmitter {
    async fn insert_decimals<'a, C: ParameterColumn<'a>>(
        &self,
        input: &mut DecimalInsert<'_, 'a, C>,
        written: Range<usize>,
    ) -> error_stack::Result<(), MySqlWriteError> {
        let mut connection = self.connection().await?;
        let deadline = connection.timeout;
        let mut transaction = decimal_command(
            deadline,
            "beginning the decimal insert",
            connection.connection.start_transaction(TxOpts::default()),
        )
        .await?;

        // EXPLAIN acquires the insert's metadata lock on both MySQL and MariaDB without writing
        // a row or requiring a separate read privilege. It holds the column definitions through
        // commit, including when an ALTER would otherwise race the check against the insert.
        let explain = format!("EXPLAIN {}", input.statement.sql(1));
        let unused = Params::Positional(vec![Value::NULL; self.columns.len()]);
        decimal_command(
            deadline,
            "locking the decimal insert's column definitions",
            transaction.exec_drop(explain, unused),
        )
        .await?;
        let destinations = self
            .decimal_destinations(&mut transaction, deadline)
            .await?;
        let mut accepted = Vec::with_capacity(written.len());
        let mut params = Vec::new();
        for index in written {
            let mapped = input.members[index];
            let values = input.values.row(index);
            let refusal = destinations.iter().find_map(|destination| {
                match destination.check(&values[destination.index]) {
                    Ok(()) => None,
                    Err(error) => Some((destination.index, error)),
                }
            });
            if let Some((column, error)) = refusal {
                let name = &self.columns[column];
                let keyword = MYSQL.keyword();
                let mut field = format!("{keyword}.{name}");
                field[..keyword.len()].make_ascii_lowercase();
                input.outcome.reject(RejectedEmitterMember::invalid(
                    input.rows.position(mapped),
                    input.rows.occurred_at(mapped),
                    format!("{MYSQL} TABLE VALUES column '{name}': {error}"),
                    [FieldPath::new(field)],
                ));
                continue;
            }
            accepted.push(mapped);
            input.values.append_row(index, &mut params);
        }
        if accepted.is_empty() {
            return decimal_command(
                deadline,
                "ending an empty decimal insert",
                transaction.rollback(),
            )
            .await;
        }
        let sql = input.statement.sql(accepted.len());
        self.observe_decimal_insert(sql.len(), accepted.len(), &params);
        let attempt = decimal_command(
            deadline,
            "the decimal insert",
            transaction.exec_drop(sql, Params::Positional(params)),
        )
        .await;
        let result = match attempt {
            Ok(()) => DecimalInsertResult {
                delivered: accepted,
                rejected: Vec::new(),
            },
            Err(error) if error.current_context().is_record_error() => {
                input
                    .isolate_decimal_rows(&mut transaction, accepted, deadline, error)
                    .await?
            }
            Err(error) => return Err(error),
        };
        decimal_command(
            deadline,
            "committing the decimal insert",
            transaction.commit(),
        )
        .await?;
        for member in result.delivered {
            input.outcome.deliver(input.rows.position(member));
        }
        for rejection in result.rejected {
            input.outcome.reject(rejection);
        }
        Ok(())
    }

    fn observe_decimal_insert(&self, statement_bytes: usize, rows: usize, params: &[Value]) {
        let mut bytes = u64::try_from(statement_bytes).assured("the statement fits in memory");
        for parameter in params {
            bytes = bytes
                .checked_add(parameter.bin_len())
                .assured("the request fits in memory");
        }
        self.host
            .record_prepared_payload(nervix_connector::EmitterPayloadMeasurement::sized(
                u64::try_from(rows).assured("the request rows fit in memory"),
                bytes,
            ));
    }
}

impl<'a, C: ParameterColumn<'a>> DecimalInsert<'_, 'a, C> {
    async fn isolate_decimal_rows(
        &self,
        transaction: &mut mysql_async::Transaction<'_>,
        rows: Vec<MappedEmitterMember>,
        deadline: Option<ConfiguredDeadline>,
        failure: Report<MySqlWriteError>,
    ) -> error_stack::Result<DecimalInsertResult, MySqlWriteError> {
        if rows.len() == 1 {
            let member = rows[0];
            return Ok(DecimalInsertResult {
                delivered: Vec::new(),
                rejected: vec![self.rejection(member, failure.current_context())],
            });
        }
        let mut delivered = Vec::with_capacity(rows.len());
        let mut rejected = Vec::new();
        for member in rows {
            nervix_primitives::task::consume_budget().await;
            let params = self.carriers[member.carrier].row_values(member.row);
            let result = decimal_command(
                deadline,
                "isolating a decimal row",
                transaction.exec_drop(self.statement.sql(1), Params::Positional(params)),
            )
            .await;
            match result {
                Ok(()) => delivered.push(member),
                Err(error) if error.current_context().is_record_error() => {
                    rejected.push(self.rejection(member, error.current_context()));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(DecimalInsertResult {
            delivered,
            rejected,
        })
    }

    fn rejection(
        &self,
        member: MappedEmitterMember,
        failure: &MySqlWriteError,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        failure.record_rejection(self.rows.position(member), self.rows.occurred_at(member))
    }
}

/// The statement of a multi-row insert, which repeats one placeholder group per row it carries.
struct MultiRowInsert {
    /// `INSERT INTO <table> (<columns>) VALUES `.
    prefix: String,
    /// One row's placeholder group, such as `(?, ?)`.
    row: String,
    /// The duplicate-key clause of the conflict action, when it has one.
    suffix: String,
}

impl MultiRowInsert {
    /// How many rows of `column_count` placeholders each fit one statement, or nothing when not
    /// even one row does.
    fn rows_per_statement(column_count: usize) -> Option<NonZeroUsize> {
        let rows = MYSQL_MAX_PLACEHOLDERS.checked_div(column_count)?;
        NonZeroUsize::new(rows)
    }

    /// The statement an insert of `rows` rows executes.
    fn sql(&self, rows: usize) -> String {
        let placeholders = std::iter::repeat_n(self.row.as_str(), rows)
            .collect::<Vec<_>>()
            .join(ROW_SEPARATOR);
        format!("{}{placeholders}{}", self.prefix, self.suffix)
    }

    /// The exact size an insert of `members` is measured at: its statement text and every value
    /// it binds, as the binary protocol encodes it. The packet headers and the statement's
    /// parameter types and null bitmap are framing outside the measure.
    fn measure(&self, values: &BoundValues, members: Range<usize>) -> u64 {
        let rows = members.len();
        let separators = rows
            .checked_sub(1)
            .assured("an insert carries at least one row")
            .checked_mul(ROW_SEPARATOR.len())
            .assured("the separators of one statement are held in memory");
        let groups = rows
            .checked_mul(self.row.len())
            .assured("the placeholders of one statement are held in memory");
        let mut statement = self.prefix.len();
        for part in [groups, separators, self.suffix.len()] {
            statement = statement
                .checked_add(part)
                .assured("one statement's text is held in memory");
        }
        let statement = u64::try_from(statement)
            .assured("Nervix builds for 64-bit targets only, where u64 holds usize");
        statement
            .checked_add(values.measure(members))
            .assured("every term measures bytes this node holds in memory")
    }
}

/// The values every row of one write binds, row by row in the order the write carries its rows,
/// with the running size those values add to an insert.
struct BoundValues {
    /// Each row's values in mapping order, rows in the write's order. An insert takes the values of
    /// its rows when it runs.
    values: Vec<Value>,
    column_count: usize,
    /// The bytes the values of the first `n + 1` rows encode to, for each `n`.
    value_ends: Vec<u64>,
}

impl BoundValues {
    fn bind<'a, C: ParameterColumn<'a>>(
        carriers: &[MappedMySqlColumns<C>],
        members: &[MappedEmitterMember],
        column_count: usize,
    ) -> Self {
        let mut values = Vec::with_capacity(
            members
                .len()
                .checked_mul(column_count)
                .assured("the values of one write are held in memory"),
        );
        let mut value_ends = Vec::with_capacity(members.len());
        let mut encoded = 0_u64;
        for member in members {
            let mapped = carriers
                .get(member.carrier)
                .assured("every carrier of the write was mapped before its rows were bound");
            for column in &mapped.values {
                let value = column.value(member.row);
                encoded = encoded
                    .checked_add(value.bin_len())
                    .assured("the values one write binds are held in memory");
                values.push(value);
            }
            value_ends.push(encoded);
        }
        Self {
            values,
            column_count,
            value_ends,
        }
    }

    /// The bytes the values of `members` encode to in the binary protocol.
    fn measure(&self, members: Range<usize>) -> u64 {
        let start = match members.start.checked_sub(1) {
            Some(previous) => *self
                .value_ends
                .get(previous)
                .assured("an insert starts at a row the write bound"),
            None => 0,
        };
        let last = members
            .end
            .checked_sub(1)
            .assured("an insert carries at least one row");
        let end = *self
            .value_ends
            .get(last)
            .assured("an insert ends at a row the write bound");
        end.checked_sub(start)
            .assured("the running size of later rows is at least that of earlier ones")
    }

    /// The values of `members`, taken for the insert that binds them. Every row travels in at most
    /// one insert of the write, and a row isolated after a failed insert is bound again from its
    /// columns.
    fn take(&mut self, members: Range<usize>) -> Vec<Value> {
        let start = members
            .start
            .checked_mul(self.column_count)
            .assured("a row's first value sits inside the write's values");
        let end = members
            .end
            .checked_mul(self.column_count)
            .assured("a row's last value sits inside the write's values");
        let taken = self
            .values
            .get_mut(start..end)
            .assured("an insert takes the values of rows the write bound");
        let mut params = Vec::with_capacity(taken.len());
        for value in taken {
            params.push(std::mem::replace(value, Value::NULL));
        }
        params
    }

    fn row_indices(&self, index: usize) -> Range<usize> {
        let start = index
            .checked_mul(self.column_count)
            .assured("a row's first value is held within the bound values");
        let end = start
            .checked_add(self.column_count)
            .assured("a row's last value is held within the bound values");
        start..end
    }

    fn row(&self, index: usize) -> &[Value] {
        &self.values[self.row_indices(index)]
    }

    fn append_row(&mut self, index: usize, params: &mut Vec<Value>) {
        let range = self.row_indices(index);
        for value in &mut self.values[range] {
            params.push(std::mem::replace(value, Value::NULL));
        }
    }
}

/// A mapped column this emitter cannot bind, named with the exact type it carries.
#[derive(Debug, thiserror::Error)]
#[error("{MYSQL} VALUES column '{column}' has unsupported exact type {data_type}")]
struct UnsupportedMappedColumn {
    column: String,
    data_type: arrow_schema::DataType,
}

/// The mapped columns of one batch, downcast once so every row binds from the column that holds it.
struct MappedMySqlColumns<C> {
    values: Vec<C>,
}

impl<'a, C: ParameterColumn<'a>> MappedMySqlColumns<C> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and MySQL driver insertion own their effects"
        )
    )]
    fn new(
        batch: &'a RecordBatch,
        target_columns: &[String],
    ) -> error_stack::Result<Self, UnsupportedMappedColumn> {
        let mut values = Vec::with_capacity(target_columns.len());
        for (index, column) in target_columns.iter().enumerate() {
            let array = batch.column(index);
            let mapped = C::map(array).ok_or_else(|| {
                Report::new(UnsupportedMappedColumn {
                    column: column.clone(),
                    data_type: array.data_type().clone(),
                })
            })?;
            values.push(mapped);
        }
        Ok(Self { values })
    }

    /// The values one row binds, in mapping order.
    fn row_values(&self, row: usize) -> Vec<Value> {
        let mut values = Vec::with_capacity(self.values.len());
        for column in &self.values {
            values.push(column.value(row));
        }
        values
    }
}

/// The ordinary insert uses the original native encoders. An insert with mapped decimals uses
/// the decimal-aware encoders and verifies the remote destinations.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the emitter maps each batch and encodes each row during publishing"
    )
)]
trait ParameterColumn<'a>: Sized + Send + Sync {
    const CHECK_DECIMAL_COLUMNS: bool;
    fn map(array: &'a ArrayRef) -> Option<Self>;
    fn value(&self, row: usize) -> Value;
}

/// One mapped column, held as the typed Arrow array it arrived in.
enum MappedMySqlColumn<'a> {
    Standard(StandardColumn<'a>),
    Decimal(DecimalColumn<'a>),
}

impl<'a> ParameterColumn<'a> for MappedMySqlColumn<'a> {
    const CHECK_DECIMAL_COLUMNS: bool = true;

    fn map(array: &'a ArrayRef) -> Option<Self> {
        let array = array.as_ref();
        if let Some(decimal) = DecimalColumn::new(array) {
            return Some(Self::Decimal(decimal));
        }
        StandardColumn::new(array).map(Self::Standard)
    }

    fn value(&self, row: usize) -> Value {
        match self {
            Self::Standard(values) => values.value(row),
            Self::Decimal(values) => values.value(row),
        }
    }
}

impl<'a> ParameterColumn<'a> for StandardColumn<'a> {
    const CHECK_DECIMAL_COLUMNS: bool = false;

    fn map(array: &'a ArrayRef) -> Option<Self> {
        Self::new(array.as_ref())
    }

    fn value(&self, row: usize) -> Value {
        Self::value(self, row)
    }
}

#[inline]
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "Arrow reads the value that the encoder binds to a MySQL parameter")
)]
fn scalar_parameter<A: arrow_array::ArrayAccessor>(
    array: A,
    row: usize,
    encode: impl FnOnce(A::Item) -> Value,
) -> Value {
    if array.is_null(row) {
        Value::NULL
    } else {
        encode(array.value(row))
    }
}

enum StandardColumn<'a> {
    Bool(&'a BooleanArray),
    U8(&'a UInt8Array),
    I8(&'a Int8Array),
    U16(&'a UInt16Array),
    I16(&'a Int16Array),
    U32(&'a UInt32Array),
    I32(&'a Int32Array),
    U64(&'a UInt64Array),
    I64(&'a Int64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    String(&'a StringArray),
    /// Octets, bound as they are, which a binary column stores unchanged.
    Bytes(&'a BinaryArray),
    Datetime(&'a TimestampNanosecondArray),
    List {
        offsets: &'a ListArray,
        elements: Box<Self>,
    },
    /// A fixed-size array, such as an array literal, whose rows all hold the same element count.
    FixedList {
        list: &'a FixedSizeListArray,
        elements: Box<Self>,
    },
}

impl<'a> StandardColumn<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and MySQL driver insertion own their effects"
        )
    )]
    fn new(array: &'a dyn Array) -> Option<Self> {
        if let Some(values) = array.as_any().downcast_ref::<BooleanArray>() {
            return Some(Self::Bool(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<UInt8Array>() {
            return Some(Self::U8(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Int8Array>() {
            return Some(Self::I8(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<UInt16Array>() {
            return Some(Self::U16(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Int16Array>() {
            return Some(Self::I16(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<UInt32Array>() {
            return Some(Self::U32(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
            return Some(Self::I32(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<UInt64Array>() {
            return Some(Self::U64(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
            return Some(Self::I64(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Float32Array>() {
            return Some(Self::F32(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<Float64Array>() {
            return Some(Self::F64(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
            return Some(Self::String(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<BinaryArray>() {
            return Some(Self::Bytes(values));
        }
        if let Some(values) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
            return Some(Self::Datetime(values));
        }
        if let Some(list) = array.as_any().downcast_ref::<FixedSizeListArray>() {
            let elements = Self::new(list.values().as_ref())?;
            return Some(Self::FixedList {
                list,
                elements: Box::new(elements),
            });
        }
        let values = array.as_any().downcast_ref::<ListArray>()?;
        let elements = Self::new(values.values().as_ref())?;
        Some(Self::List {
            offsets: values,
            elements: Box::new(elements),
        })
    }

    /// The bind parameter for one row, read from the column that holds it.
    fn value(&self, row: usize) -> Value {
        match self {
            Self::Bool(values) => {
                scalar_parameter(*values, row, |value| Value::Int(i64::from(value)))
            }
            Self::U8(values) => {
                scalar_parameter(*values, row, |value| Value::Int(i64::from(value)))
            }
            Self::I8(values) => {
                scalar_parameter(*values, row, |value| Value::Int(i64::from(value)))
            }
            Self::U16(values) => {
                scalar_parameter(*values, row, |value| Value::Int(i64::from(value)))
            }
            Self::I16(values) => {
                scalar_parameter(*values, row, |value| Value::Int(i64::from(value)))
            }
            Self::U32(values) => {
                scalar_parameter(*values, row, |value| Value::Int(i64::from(value)))
            }
            Self::I32(values) => {
                scalar_parameter(*values, row, |value| Value::Int(i64::from(value)))
            }
            Self::U64(values) => {
                scalar_parameter(*values, row, |value| match i64::try_from(value) {
                    Ok(signed) => Value::Int(signed),
                    Err(_) => Value::UInt(value),
                })
            }
            Self::I64(values) => scalar_parameter(*values, row, Value::Int),
            Self::F32(values) => {
                scalar_parameter(*values, row, |value| Value::Double(f64::from(value)))
            }
            Self::F64(values) => scalar_parameter(*values, row, Value::Double),
            Self::String(values) => scalar_parameter(*values, row, |value| {
                Value::Bytes(value.as_bytes().to_vec())
            }),
            Self::Bytes(values) => {
                scalar_parameter(*values, row, |value| Value::Bytes(value.to_vec()))
            }
            Self::Datetime(values) => scalar_parameter(*values, row, |value| {
                let timestamp = DateTime::from_timestamp_nanos(value);
                let year = u16::try_from(timestamp.year())
                    .assured("i64-nanosecond timestamps cover years 1677 through 2262");
                let month = u8::try_from(timestamp.month())
                    .assured("a Gregorian month is between one and twelve");
                let day = u8::try_from(timestamp.day())
                    .assured("a Gregorian day is between one and thirty-one");
                let hour = u8::try_from(timestamp.hour())
                    .assured("an hour is between zero and twenty-three");
                let minute = u8::try_from(timestamp.minute())
                    .assured("a minute is between zero and fifty-nine");
                let second = u8::try_from(timestamp.second())
                    .assured("a second is between zero and fifty-nine");
                Value::Date(
                    year,
                    month,
                    day,
                    hour,
                    minute,
                    second,
                    timestamp.timestamp_subsec_micros(),
                )
            }),
            // A list binds as the JSON text of its elements, which is what a JSON column reads and
            // a text column stores.
            Self::List { .. } | Self::FixedList { .. } => {
                let json = self.json_value(row);
                if json.is_null() {
                    Value::NULL
                } else {
                    Value::Bytes(json.to_string().into_bytes())
                }
            }
        }
    }

    fn json_value(&self, row: usize) -> serde_json::Value {
        if self.is_null(row) {
            return serde_json::Value::Null;
        }
        match self {
            Self::Bool(values) => serde_json::Value::from(values.value(row)),
            Self::U8(values) => serde_json::Value::from(values.value(row)),
            Self::I8(values) => serde_json::Value::from(values.value(row)),
            Self::U16(values) => serde_json::Value::from(values.value(row)),
            Self::I16(values) => serde_json::Value::from(values.value(row)),
            Self::U32(values) => serde_json::Value::from(values.value(row)),
            Self::I32(values) => serde_json::Value::from(values.value(row)),
            Self::U64(values) => serde_json::Value::from(values.value(row)),
            Self::I64(values) => serde_json::Value::from(values.value(row)),
            Self::F32(values) => serde_json::Value::from(values.value(row)),
            Self::F64(values) => serde_json::Value::from(values.value(row)),
            Self::String(values) => serde_json::Value::from(values.value(row)),
            // Inside JSON, octets are the canonical padded base64 text every Nervix JSON value
            // carries them as.
            Self::Bytes(values) => serde_json::Value::from(BASE64.encode(values.value(row))),
            Self::Datetime(values) => serde_json::Value::from(
                DateTime::from_timestamp_nanos(values.value(row))
                    .fixed_offset()
                    .to_rfc3339(),
            ),
            Self::List { offsets, elements } => {
                let offsets = offsets.value_offsets();
                let non_negative = "Arrow builds list offsets as non-negative element positions";
                let start = usize::try_from(offsets[row]).assured(non_negative);
                let end = usize::try_from(
                    offsets[row.checked_add(1).assured(
                        "a list array holds one offset more than it holds rows, so the position \
                         after the last row is addressable",
                    )],
                )
                .assured(non_negative);
                elements.json_array(start..end)
            }
            Self::FixedList { list, elements } => {
                let non_negative = "Arrow builds fixed-size list offsets and widths as \
                                    non-negative element counts";
                let start = usize::try_from(list.value_offset(row)).assured(non_negative);
                let width = usize::try_from(list.value_length()).assured(non_negative);
                let end = start
                    .checked_add(width)
                    .assured("a fixed-size list row ends inside its element array");
                elements.json_array(start..end)
            }
        }
    }

    /// The elements `elements` of this column as one JSON array.
    fn json_array(&self, elements: Range<usize>) -> serde_json::Value {
        let mut items = Vec::with_capacity(elements.len());
        for element in elements {
            items.push(self.json_value(element));
        }
        serde_json::Value::Array(items)
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Bool(values) => values.is_null(row),
            Self::U8(values) => values.is_null(row),
            Self::I8(values) => values.is_null(row),
            Self::U16(values) => values.is_null(row),
            Self::I16(values) => values.is_null(row),
            Self::U32(values) => values.is_null(row),
            Self::I32(values) => values.is_null(row),
            Self::U64(values) => values.is_null(row),
            Self::I64(values) => values.is_null(row),
            Self::F32(values) => values.is_null(row),
            Self::F64(values) => values.is_null(row),
            Self::String(values) => values.is_null(row),
            Self::Bytes(values) => values.is_null(row),
            Self::Datetime(values) => values.is_null(row),
            Self::List { offsets, .. } => offsets.is_null(row),
            Self::FixedList { list, .. } => list.is_null(row),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
