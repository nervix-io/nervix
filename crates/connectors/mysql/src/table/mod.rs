//! MySQL emitter connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The MySQL driver pool and how it counts and hands over connections for the
//!   host's minimum maintenance, the multi-row insert every write
//!   becomes under the emitter's `BATCH` limits and the placeholders one statement binds, its bind
//!   parameters and their exact encoded size, the `ON DUPLICATE KEY` clause of a conflict action,
//!   TLS file installation, configured operation deadlines and server-error classification.
//! - **Depends on.** The connector contract, vocabulary values, Arrow arrays, `error-stack`, Tokio
//!   and the `mysql_async` driver.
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
        metrics,
        pool,
        reason = "the MySQL table emitter writes through the pool its host leased for it and \
                  records the inserts it prepares"
    )
)]

use std::{future::Future, num::NonZeroUsize, ops::Range, time::Duration};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use chrono::DateTime;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use mysql_async::{
    ClientIdentity, Conn, Opts, OptsBuilder, Params, Pool as DriverPool, PoolConstraints, Value,
    prelude::Queryable as _,
};
use nervix_connector::{
    ClientConfigError, ConfiguredDeadline, EmitterFinish, EmitterFinishResult, EmitterHost,
    EmitterLifecycle, EmitterOpenError, EmitterRecordPosition, EmitterStartResult,
    EmitterWriteError, EmitterWriteResult, KeptPool, MappedEmitterMember, MappedEmitterRows,
    MeasuredRequest, PerRecordOutcome, PoolMinimum, PooledClient, PooledClientHost,
    PooledClientLease, RejectedEmitterMember, RowEmitter, RowRequest, RowRequestLimits,
    client_config_value, client_tls_paths,
};
use nervix_models::{
    ClientConfigEntry, ClientPoolBounds, ConnectorKind, EmitterBatchPolicy, ExternalErrorCode,
    MYSQL_MAX_PLACEHOLDERS, MySqlTableName, Timestamp,
};
use nervix_primitives::{
    sync::atomic::Ordering,
    time::{Instant, timeout},
};
use tracing::{debug, trace};

mod pool_policy;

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

use pool_policy::MySqlPoolPolicy;

const MYSQL: &str = "mysql";

/// What `MAX SIZE` measures on a MySQL write, which an oversized row's rejection names.
const MEASURED_REQUEST: &str = "MySQL insert";

/// What separates one row's placeholders from the next in a multi-row insert.
const ROW_SEPARATOR: &str = ", ";

/// The node's shared MySQL pool and its configured minimum-connection policy.
pub struct MySqlPool {
    pool: ConfiguredPool,
    minimum: Option<NonZeroUsize>,
    maintenance_interval: Duration,
}

/// One connection borrowed from the shared pool, returned to it when this is dropped.
pub struct MySqlConnection {
    connection: Conn,
    timeout: Option<ConfiguredDeadline>,
}

/// The pool, checkout bound and optional operation bound shared by writers and the minimum keeper.
#[derive(Clone)]
struct ConfiguredPool {
    driver: DriverPool,
    timeout: Option<ConfiguredDeadline>,
    checkout: ConfiguredDeadline,
}

impl ConfiguredPool {
    async fn connection(&self) -> error_stack::Result<Conn, MySqlWriteError> {
        let acquisition = self.driver.get_conn();
        let acquired = match timeout(self.checkout.bound(), acquisition).await {
            Ok(acquired) => acquired,
            Err(_) => {
                return Err(MySqlWriteError::report_deadline(
                    self.checkout,
                    "checking out a MySQL connection",
                ));
            }
        };
        acquired.change_context(MySqlWriteError::CheckOut)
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
            Some(deadline) => match timeout(deadline.bound(), execution).await {
                Ok(executed) => executed,
                // Cancelling mysql_async's command routine leaves the connection disconnected;
                // its recycler discards it instead of waiting for this unanswered command.
                Err(_) => {
                    return Err(MySqlWriteError::report_deadline(
                        deadline,
                        "the MySQL insert",
                    ));
                }
            },
            None => execution.await,
        };
        executed.map_err(MySqlWriteError::report_execute)?;
        Ok(self.connection.affected_rows())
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

/// The node's shared pool is the pooled client of a MySQL `CLIENT`, which the host opens once and
/// leases to every local emitter of that client.
#[async_trait]
impl PooledClient for MySqlPool {
    const CONNECTOR: ConnectorKind = ConnectorKind::MySql;

    type OpenError = EmitterOpenError;

    /// The driver resolves and dials the server itself, so the pool takes nothing from its node.
    async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
        _host: &PooledClientHost,
    ) -> EmitterStartResult<Self> {
        Self::open(config, bounds).await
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
    conflict_action: MySqlConflictAction,
    limits: RowRequestLimits,
}

#[derive(Debug, thiserror::Error)]
enum MySqlWriteError {
    #[error("MySQL ON CONFLICT DO NOTHING requires at least one VALUES column")]
    MissingInsertColumn,
    #[error("MySQL ON CONFLICT DO UPDATE requires at least one VALUES column")]
    MissingUpdateColumn,
    #[error("borrowing the MySQL connection failed")]
    Pool,
    #[error("checking out the MySQL connection failed")]
    CheckOut,
    #[error("validating the MySQL connection failed")]
    Validate,
    #[error("the MySQL operation deadline expired")]
    Deadline,
    #[error("MySQL insert failed with SQLSTATE {state} and code {code}")]
    Server { state: String, code: u16 },
    #[error("MySQL insert failed")]
    Execute,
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

    fn is_record_error(&self) -> bool {
        let Self::Server { state, code } = self else {
            return false;
        };
        is_record_server_error(state, *code)
    }

    /// The rejection of the row this record error refused, carrying the server's error number and
    /// SQLSTATE as the code its error route reads as `error.external_code`. A row whose packet is
    /// above the server's `max_allowed_packet` is over the destination's limit.
    fn record_rejection(
        &self,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        let (external_code, above_packet_limit) = match self {
            Self::Server { state, code } => {
                (server_code(*code, state), *code == ER_NET_PACKET_TOO_LARGE)
            }
            _ => (None, false),
        };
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

    /// The code the server answered the failure `report` describes with: the one its own context
    /// names, or the one of a connection checkout the server refused, whose driver error is
    /// beneath the context.
    fn failure_code(report: &Report<Self>) -> Option<ExternalErrorCode> {
        if let Self::Server { state, code } = report.current_context() {
            return server_code(*code, state);
        }
        let Some(mysql_async::Error::Server(refused)) = report.downcast_ref::<mysql_async::Error>()
        else {
            return None;
        };
        server_code(refused.code, &refused.state)
    }

    fn record_reason(&self) -> String {
        let server_error = match self {
            Self::Server { state, code } => Some((state, code)),
            _ => None,
        };
        match server_error {
            Some((state, code)) => format!(
                "MySQL rejected record with SQLSTATE {} and code {}",
                state, code
            ),
            None => "MySQL rejected record".to_string(),
        }
    }

    /// The emitter's failure for `report`, which keeps the server's code where the server
    /// answered, so a write the emitter gives up on names it as `error.external_code`.
    fn into_report(report: Report<Self>) -> Report<EmitterWriteError> {
        let code = Self::failure_code(&report);
        let reason = match report.current_context() {
            Self::MissingInsertColumn | Self::MissingUpdateColumn => {
                Some(report.current_context().to_string())
            }
            Self::Server { state, code } => Some(format!(
                "MySQL request failed with SQLSTATE {} and code {}",
                state, code
            )),
            Self::Execute | Self::Pool | Self::CheckOut | Self::Validate | Self::Deadline => None,
        };
        let mut report = report.change_context(EmitterWriteError::Publish { connector: MYSQL });
        if let Some(code) = code {
            report = report.attach(code);
        }
        match reason {
            Some(reason) => report.attach_printable(reason),
            None => report,
        }
    }
}

/// A server error as `error.external_code` holds it: the error number, then the SQLSTATE in
/// parentheses, as MySQL itself writes an error, such as `3819 (HY000)`.
fn server_code(code: u16, state: &str) -> Option<ExternalErrorCode> {
    ExternalErrorCode::new(format!("{code} ({state})"))
}

/// A SQLSTATE and error code the server reports for a row it will never accept.
///
/// Besides data exceptions and integrity violations, a packet above `max_allowed_packet`, a value
/// its column cannot hold, and a violated `CHECK` constraint name the rows of one insert, although
/// the server reports the last two under the generic SQLSTATE `HY000`.
fn is_record_server_error(state: &str, code: u16) -> bool {
    state.starts_with("22")
        || state.starts_with("23")
        || matches!(code, ER_NET_PACKET_TOO_LARGE | 1366 | 3819)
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

/// The driver's pool as the keeper of its declared minimum counts and draws on it.
impl KeptPool for ConfiguredPool {
    const CONNECTOR: ConnectorKind = MySqlPool::CONNECTOR;
    type Checkout = Conn;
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
    async fn check_out(&self) -> Result<Conn, Report<MySqlWriteError>> {
        self.connection().await
    }
}

impl MySqlPool {
    /// Open the node's shared MySQL pool for one named client, sized by its declared bounds.
    ///
    /// The bounds are the driver's own constraints, so the ceiling is enforced by the pool that
    /// hands out connections rather than by any emitter counting its own. Initialization validates
    /// one authenticated connection before the first user becomes operational, and returns it
    /// immediately.
    pub async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
    ) -> EmitterStartResult<Self> {
        let invalid = || Report::new(EmitterOpenError::InvalidConfiguration { connector: MYSQL });
        let initialized = || EmitterOpenError::Initialize { connector: MYSQL };
        let builder = Self::options(config)?;
        let policy = MySqlPoolPolicy::read(config)
            .change_context(EmitterOpenError::InvalidConfiguration { connector: MYSQL })?;
        let operation_timeout = ConfiguredDeadline::timeout(config)
            .change_context(EmitterOpenError::InvalidConfiguration { connector: MYSQL })?;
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
            timeout: operation_timeout,
            checkout: policy.checkout(operation_timeout),
        };
        let validation = async {
            let mut connection = pool.connection().await?;
            connection
                .query_drop("SELECT 1")
                .await
                .change_context(MySqlWriteError::Validate)?;
            Ok::<(), Report<MySqlWriteError>>(())
        };
        let validated = match operation_timeout {
            Some(deadline) => match timeout(deadline.bound(), validation).await {
                Ok(validated) => validated,
                Err(_) => {
                    return Err(MySqlWriteError::report_deadline(
                        deadline,
                        "initializing the MySQL connection",
                    )
                    .change_context(initialized()));
                }
            },
            None => validation.await,
        };
        validated.change_context(initialized())?;
        Ok(Self {
            pool,
            minimum: NonZeroUsize::new(minimum),
            maintenance_interval: policy.maintenance_interval(),
        })
    }

    /// Borrow one connection, which returns to the pool when the borrow is dropped.
    pub async fn connection(&self) -> EmitterWriteResult<MySqlConnection> {
        let connection = self
            .pool
            .connection()
            .await
            .change_context(EmitterWriteError::NotInitialized { connector: MYSQL })?;
        Ok(MySqlConnection {
            connection,
            timeout: self.pool.timeout,
        })
    }

    /// Preserve the URL's TLS policy while installing the explicitly declared files.
    fn options(config: &[ClientConfigEntry]) -> EmitterStartResult<OptsBuilder> {
        let invalid = || EmitterOpenError::InvalidConfiguration { connector: MYSQL };
        let address =
            client_config_value(config, "addr", ConnectorKind::MySql).change_context(invalid())?;
        let options = Opts::from_url(&address).change_context(invalid())?;
        let paths = client_tls_paths(config);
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
            conflict_action,
            batch,
        } = config;
        let pool = host
            .pool::<MySqlPool>()
            .change_context(EmitterOpenError::Initialize { connector: MYSQL })?;
        Ok(Self {
            connections: Box::new(pool),
            table,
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
    fn insert_statement(&self, columns: &[String]) -> EmitterWriteResult<MultiRowInsert> {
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
        let suffix = Self::conflict_clause(&quoted_columns, self.conflict_action)
            .map_err(MySqlWriteError::into_report)?;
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
        let members = rows.members();
        let mut outcome = PerRecordOutcome::with_capacity(members.len());
        let mut carriers = Vec::with_capacity(rows.carriers.len());
        for carrier in &rows.carriers {
            match MappedMySqlColumns::new(carrier.batch, rows.target_columns) {
                Ok(columns) => carriers.push(columns),
                Err(error) => {
                    outcome.fail(
                        error.change_context(EmitterWriteError::Publish { connector: MYSQL }),
                    );
                    return outcome;
                }
            }
        }
        let column_count = rows.target_columns.len();
        let Some(rows_per_statement) = MultiRowInsert::rows_per_statement(column_count) else {
            outcome.fail(
                Report::new(EmitterWriteError::Misconfigured { connector: MYSQL })
                    .attach_printable(format!(
                        "a MySQL insert of {column_count} columns binds more than the \
                         {MYSQL_MAX_PLACEHOLDERS} placeholders one statement accepts"
                    )),
            );
            return outcome;
        };
        let statement = match self.insert_statement(rows.target_columns) {
            Ok(statement) => statement,
            Err(error) => {
                outcome.fail(error);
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
                "halved MySQL inserts that exceeded MAX SIZE"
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
                        MEASURED_REQUEST,
                    ));
                    continue;
                }
            };
            let params = values.take(written.clone());
            let mut connection = match self.connection().await {
                Ok(connection) => connection,
                Err(error) => {
                    outcome.fail(MySqlWriteError::into_report(error));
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
                                outcome.fail(MySqlWriteError::into_report(error));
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
                    outcome.fail(MySqlWriteError::into_report(error));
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
    fn bind(
        carriers: &[MappedMySqlColumns<'_>],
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
}

/// A mapped column this emitter cannot bind, named with the exact type it carries.
#[derive(Debug, thiserror::Error)]
#[error("MySQL VALUES column '{column}' has unsupported exact type {data_type}")]
struct UnsupportedMappedColumn {
    column: String,
    data_type: arrow_schema::DataType,
}

/// The mapped columns of one batch, downcast once so every row binds from the column that holds it.
struct MappedMySqlColumns<'a> {
    values: Vec<MappedMySqlColumn<'a>>,
}

impl<'a> MappedMySqlColumns<'a> {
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
            let mapped = MappedMySqlColumn::new(array).ok_or_else(|| {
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

/// One mapped column, held as the typed Arrow array it arrived in.
enum MappedMySqlColumn<'a> {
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
        elements: Box<MappedMySqlColumn<'a>>,
    },
    /// A fixed-size array, such as an array literal, whose rows all hold the same element count.
    FixedList {
        list: &'a FixedSizeListArray,
        elements: Box<MappedMySqlColumn<'a>>,
    },
}

impl<'a> MappedMySqlColumn<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and MySQL driver insertion own their effects"
        )
    )]
    fn new(array: &'a ArrayRef) -> Option<Self> {
        let array = array.as_ref();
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
            let elements = Self::new(list.values())?;
            return Some(Self::FixedList {
                list,
                elements: Box::new(elements),
            });
        }
        let values = array.as_any().downcast_ref::<ListArray>()?;
        let elements = Self::new(values.values())?;
        Some(Self::List {
            offsets: values,
            elements: Box::new(elements),
        })
    }

    /// The bind parameter for one row, read from the column that holds it.
    fn value(&self, row: usize) -> Value {
        if self.is_null(row) {
            return Value::NULL;
        }
        match self {
            Self::Bool(values) => Value::Int(i64::from(values.value(row))),
            Self::U8(values) => Value::Int(i64::from(values.value(row))),
            Self::I8(values) => Value::Int(i64::from(values.value(row))),
            Self::U16(values) => Value::Int(i64::from(values.value(row))),
            Self::I16(values) => Value::Int(i64::from(values.value(row))),
            Self::U32(values) => Value::Int(i64::from(values.value(row))),
            Self::I32(values) => Value::Int(i64::from(values.value(row))),
            Self::U64(values) => match i64::try_from(values.value(row)) {
                Ok(value) => Value::Int(value),
                Err(_) => Value::UInt(values.value(row)),
            },
            Self::I64(values) => Value::Int(values.value(row)),
            Self::F32(values) => Value::Double(f64::from(values.value(row))),
            Self::F64(values) => Value::Double(values.value(row)),
            Self::String(values) => Value::Bytes(values.value(row).as_bytes().to_vec()),
            Self::Bytes(values) => Value::Bytes(values.value(row).to_vec()),
            Self::Datetime(values) => Value::Bytes(
                DateTime::from_timestamp_nanos(values.value(row))
                    .fixed_offset()
                    .to_rfc3339()
                    .into_bytes(),
            ),
            // A list binds as the JSON text of its elements, which is what a JSON column reads and
            // a text column stores.
            Self::List { .. } | Self::FixedList { .. } => {
                Value::Bytes(self.json_value(row).to_string().into_bytes())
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
