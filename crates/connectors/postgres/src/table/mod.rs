//! Postgres emitter connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The node's shared Postgres pool, the policy its client's keys declare for it and its
//!   connection options, the verification of the emitter's table and mapped columns and the column
//!   types it keeps until an answer says they changed, the one borrowed connection each insert runs
//!   on together with the row-by-row isolation of a refused insert, the self-checking `unnest`
//!   insert every write becomes under the emitter's `BATCH` limits and the size of one protocol
//!   message, its parameters and their exact encoded size, the `ON CONFLICT` clause of a conflict
//!   action, statement deadlines and the classification of every answer by its declared SQLSTATE.
//! - **Depends on.** The connector contract, vocabulary values, Arrow arrays, the node's bounded
//!   executor, `error-stack`, Tokio and the `sqlx` driver.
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
        reason = "the Postgres table emitter writes through the pool its host leased for it, \
                  which looks at refused TLS files on the node's bounded executor, and records \
                  the inserts it prepares"
    )
)]

use std::{ops::Range, time::Duration};

use async_trait::async_trait;
use error_stack::{Context, Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    ClientConfigError, ClientConfigKey, ClientConfigReader, ClientConfigReaderExt as _,
    ClientPlaces, ConfiguredDeadline, ConnectorDeclarations, ConnectorDefinedNames, EmitterFinish,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError, EmitterRecordPosition,
    EmitterStartResult, EmitterWriteError, EmitterWriteResult, EntityVerification,
    EntityVerificationError, MappedEmitterMember, MappedEmitterRows, MappedSqlDecimal,
    MeasuredRequest, MissingExternalEntity, PerRecordOutcome, PooledClient, PooledClientHost,
    PooledClientLease, RejectedEmitterMember, RowEmitter, RowRequest, RowRequestLimits,
    SqlDecimalDigits, SqlDecimalShape, client_tls_paths,
};
use nervix_connector_postgres_declarations::{
    self as postgres_decl, POSTGRES_DRIVER_URL, PostgresDeclarations, PostgresSslMode,
};
use nervix_execution::Executor;
use nervix_models::{
    ClientConfigEntry, ClientConfigSchemaError, ClientDeadline, ClientPoolBounds, ConnectorKind,
    ConnectorOutcome, EmitterBatchPolicy, ExternalErrorCode, ExternalResponseCode, FieldPath,
    POSTGRES_MESSAGE_SIZE_MAXIMUM, POSTGRES_SQLSTATE_CODES, PostgresTableName, Timestamp,
};
use nervix_primitives::{sync::OwnedSemaphorePermit, time::Instant};
use sqlx::{
    AssertSqlSafe, ConnectOptions as _, Row as _,
    pool::PoolConnection,
    postgres::{PgBindIterExt, PgConnectOptions, PgPoolOptions, PgRow, PgSslMode, Postgres},
};
use tracing::{debug, trace};
use url::Url;

mod bindings;
mod decimals;
mod statement_deadline;
mod tls_files;

use bindings::{Bindings, BindingsSql, add_bytes, count};
use decimals::{NumericColumn, NumericColumnRequired};
use statement_deadline::PostgresStatementDeadline;
use tls_files::PostgresTlsFiles;

const POSTGRES: ConnectorKind = PostgresPool::CONNECTOR;

/// The binary header of a one-dimensional array parameter: its dimension count, flags, element
/// type, length and lower bound, four bytes each.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "PostgreSQL's binary array format heads a one-dimensional array with five \
                  four-byte words: its dimension count, flags, element type, length and lower \
                  bound"
    )
)]
const ARRAY_HEADER_BYTES: u64 = 20;

/// The length word before every element of an array parameter, which alone encodes a NULL.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "PostgreSQL's binary array format precedes each element with a four-byte length, \
                  which alone encodes a NULL"
    )
)]
const ELEMENT_LENGTH_BYTES: u64 = 4;

/// The node's shared Postgres pool for one named client.
pub struct PostgresPool {
    connections: sqlx::postgres::PgPool,
    places: ClientPlaces,
    /// The deadline each checkout keeps, which one that runs out of it names.
    checkout: ConfiguredDeadline,
    statement: Option<PostgresStatementDeadline>,
    /// The TLS files the driver reads for every connection it opens.
    tls_files: PostgresTlsFiles,
}

/// One connection borrowed from the shared pool, returned to it when this is dropped.
pub struct PostgresConnection {
    connection: PoolConnection<Postgres>,
    // Return the driver connection before another borrower receives this place.
    _place: OwnedSemaphorePermit,
    statement: Option<PostgresStatementDeadline>,
}

/// Driver options and the statement bound validated together before opening the pool.
pub(crate) struct PostgresConnectionOptions {
    driver: PgConnectOptions,
    statement: Option<PostgresStatementDeadline>,
}

/// Value-free diagnostics the host may display when the driver's options cannot be prepared.
#[derive(Debug, Clone, Copy, thiserror::Error)]
enum PostgresConfigurationError {
    #[error("invalid addr: {0}")]
    Address(url::ParseError),
    #[error("invalid addr: the PostgreSQL driver refused a connection option")]
    DriverOptions,
    #[error("TLS files require sslmode=verify-full on the client addr")]
    TlsFilesRequireVerification,
}

/// Where this emitter checks its connections out: the pool its host leased for it, or the stand-in
/// of a test that opens no connection.
#[async_trait]
trait ConnectionCheckout: Send + Sync + 'static {
    /// Borrow one connection for one operation, with the wait published while the pool hands no
    /// connection over.
    async fn connection(&self) -> EmitterWriteResult<PostgresConnection>;
}

#[async_trait]
impl ConnectionCheckout for PooledClientLease<PostgresPool> {
    /// Borrow a connection for one insert, publishing the wait until the pool hands one over.
    ///
    /// The borrow covers one bounded insert, together with the write's metadata lookup on its first
    /// insert and the isolation of the rows of an insert the database refused, and no more: between
    /// inserts, and across a flush interval or a retry backoff, this emitter holds no connection.
    async fn connection(&self) -> EmitterWriteResult<PostgresConnection> {
        self.checkout(self.client().connection()).await
    }
}

impl ConnectorDeclarations for PostgresPool {
    const DEFINED_NAMES: ConnectorDefinedNames = PostgresDeclarations::DEFINED_NAMES;
}

/// The node's shared pool is the pooled client of a Postgres `CLIENT`, which the host opens once
/// and leases to every local emitter of that client.
#[async_trait]
impl PooledClient for PostgresPool {
    const CONNECTOR: ConnectorKind = ConnectorKind::Postgres;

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
}

/// What one Postgres emitter inserts with, from its typed emitter plan.
///
/// The pool it borrows its connections from reaches the emitter through its host handle, which
/// carries the lease its host took on the node's instance of the emitter's client.
pub struct PostgresTableEmitterConfig {
    pub table: PostgresTableName,
    /// The columns the emitter's `VALUES` maps, in the order every write carries their values.
    pub columns: Vec<String>,
    pub decimals: Vec<MappedSqlDecimal>,
    pub conflict_action: PostgresConflictAction,
    /// The emitter's `BATCH` limits, which bound the rows and the measured bytes of every insert.
    pub batch: EmitterBatchPolicy,
}

/// What an insert does with a row the target table already holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostgresConflictAction {
    None,
    DoNothing { target: Vec<String> },
    DoUpdate { target: Vec<String> },
}

/// The Postgres emitter, which binds mapped values in typed arrays for each insert.
pub struct PostgresTableEmitter {
    host: EmitterHost,
    connections: Box<dyn ConnectionCheckout>,
    table: PostgresTableName,
    /// The columns the emitter's `VALUES` maps, in the order every write carries their values.
    columns: Vec<String>,
    decimals: Vec<MappedSqlDecimal>,
    /// The declared type of each mapped column, in the order of `columns`, as the emitter last read
    /// them from its table, or nothing until it reads them again: when it opens, and after an
    /// answer that says the table, a mapped column or a type its insert names is gone.
    column_types: Option<Vec<ColumnType>>,
    conflict_action: PostgresConflictAction,
    /// The emitter's `BATCH` limits, narrowed to the longest protocol message the Postgres server
    /// reads, which the vocabulary declares as the largest `BATCH MAX SIZE` a Postgres emitter
    /// accepts. A Bind message above it closes the connection.
    ///
    /// A write's measured size — its statement text and the arrays it binds — is never smaller
    /// than the Bind message that carries those arrays: the statement names every column several
    /// times, while the message adds a few bytes per parameter around them. Keeping the measured
    /// size within that limit therefore keeps every message within it, and every bound array within
    /// the 1 GB a single value may hold.
    limits: RowRequestLimits,
}

#[derive(Debug, thiserror::Error)]
enum PostgresWriteError {
    /// The emitter writes only with the column types it read from its table, and it has not read
    /// them since it last had to; its host verifies the table again before the next attempt.
    #[error("the {POSTGRES} emitter has not read its table's columns since they last changed")]
    Unverified,
    /// An insert's answer names no type for a mapped column, so the table changed after the insert
    /// was planned; the emitter reads its table again before it writes more.
    #[error("a mapped column of the {POSTGRES} table has no type in the insert's answer")]
    ColumnGone,
    /// The types of the table's columns changed again while the emitter wrote with the types the
    /// previous change left, so the write is retried with whatever its next attempt reads.
    #[error("the types of the {POSTGRES} table's columns changed twice during one write")]
    ColumnTypesChangedAgain,
    #[error("{POSTGRES} ON CONFLICT DO UPDATE requires a conflict target")]
    MissingConflictTarget,
    #[error(
        "{POSTGRES} ON CONFLICT DO UPDATE requires at least one non-conflict VALUES column to \
         update"
    )]
    MissingUpdateColumn,
    #[error("{POSTGRES} ON CONFLICT target columns must not be empty")]
    EmptyConflictColumn,
    #[error("{POSTGRES} insert failed with SQLSTATE {code:?}")]
    Server { code: Option<String> },
    #[error("{POSTGRES} insert failed")]
    Execute(#[source] sqlx::Error),
    /// The pool handed no connection over; what it reported is beneath this context.
    #[error("failed to borrow a {POSTGRES} connection")]
    Pool,
    #[error("{POSTGRES} statement response deadline expired")]
    Deadline,
    #[error("{POSTGRES} statement canceled with SQLSTATE 57014 ({deadline} configured)")]
    StatementCanceled { deadline: PostgresStatementDeadline },
}

/// Why the emitter's lookup of its table answered nothing it can keep.
#[derive(Debug, thiserror::Error)]
enum PostgresLookupError {
    /// The request failed; the driver's cause, or the deadline it ran out of, is beneath.
    #[error("the {POSTGRES} table lookup failed")]
    Request,
    /// The server answered with something other than one type for each mapped column.
    #[error(
        "the {POSTGRES} table lookup answered {found} column types for {mapped} mapped columns"
    )]
    Shape { mapped: usize, found: usize },
}

/// What PostgreSQL's answer `code` means for the rows of an insert, as the emitter declares it in
/// [`POSTGRES_SQLSTATE_CODES`]. An answer the declaration does not name is transient.
///
/// A cardinality violation, which the declaration counts among a row's refusals, is how
/// `ON CONFLICT DO UPDATE` refuses one insert whose rows share a conflict key; the same rows
/// inserted one at a time each update what the one before them wrote.
fn sqlstate_outcome(code: &str) -> ConnectorOutcome {
    match POSTGRES_SQLSTATE_CODES.outcome_of(ExternalResponseCode::Code(code)) {
        Some(outcome) => outcome,
        None => ConnectorOutcome::Transient,
    }
}

/// The answers that say the table, a mapped column or a type the emitter's insert names is not
/// what the emitter last read, so it reads its table again before it writes more: an undefined
/// table (`42P01`), schema (`3F000`), column (`42703`) or type (`42704`), and a column whose type
/// no longer takes the value the insert casts for it (`42804`, `datatype_mismatch`), which
/// Postgres answers before the insert's own check of the types can run.
const TABLE_CHANGED_ANSWERS: [&str; 5] = ["42P01", "3F000", "42703", "42704", "42804"];

/// The answers that say the emitter's table itself is gone: an undefined table, and an undefined
/// schema, which is the first part of a two-part table name.
const TABLE_MISSING_ANSWERS: [&str; 2] = ["42P01", "3F000"];

/// The kind a missing table is reported as, beside the name its emitter declares for it.
const TABLE: &str = "table";

/// The kind a missing mapped column is reported as, named within its table.
const COLUMN: &str = "column";

/// The declared type of each column `$2` names, in the order it names them, of the relation `$1`
/// names: one element for each column, `NULL` for a column the relation does not have and for every
/// column when no relation has that name. The table's verification and every insert read the types
/// through this one query, so an insert compares exactly what verification kept.
macro_rules! column_types_sql {
    () => {
        column_types_sql!("a.atttypid::regtype::text")
    };
    ($name:literal) => {
        concat!(
            "SELECT array_agg(",
            $name,
            " ORDER BY c.number), ",
            "array_agg(COALESCE(t.typcategory = 'A' OR t.typndims > 0, false) ORDER BY c.number) \
             FROM unnest($2::text[]) WITH ORDINALITY AS c(name, number) LEFT JOIN \
             pg_catalog.pg_attribute a ON a.attrelid = to_regclass($1) AND a.attname = c.name AND \
             a.attnum > 0 AND NOT a.attisdropped LEFT JOIN pg_catalog.pg_type t ON t.oid = \
             a.atttypid"
        )
    };
}

/// A decimal emitter's guard also compares numeric precision and scale. Other destination types
/// keep their usual casts, and an emitter with no decimals keeps its original catalog query.
macro_rules! decimal_column_types_sql {
    () => {
        column_types_sql!(
            "CASE WHEN a.atttypid IN ('pg_catalog.numeric'::regtype, \
             'pg_catalog.numeric[]'::regtype) THEN pg_catalog.format_type(a.atttypid, \
             a.atttypmod) ELSE a.atttypid::regtype::text END"
        )
    };
}

/// The table's verification: whether the relation `$1` names exists, and the declared type of
/// each mapped column `$2` names.
const TABLE_LOOKUP_SQL: &str = concat!(
    "WITH \"column types\"(types, arrays) AS (",
    column_types_sql!(),
    ") SELECT to_regclass($1) IS NOT NULL, types, arrays FROM \"column types\""
);

const DECIMAL_TABLE_LOOKUP_SQL: &str = concat!(
    "WITH \"column types\"(types, arrays) AS (",
    decimal_column_types_sql!(),
    ") SELECT to_regclass($1) IS NOT NULL, types, arrays FROM \"column types\""
);

/// The guard parameters every insert binds before its values: the table, its mapped columns,
/// and those columns' assumed type names and array flags.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the self-checking insert's check reads the table as $1, its mapped columns as \
                  $2 and the types it assumes as $3 and $4, so the value bindings start at $5"
    )
)]
const GUARD_PARAMETERS: usize = 4;

/// The SQLSTATE PostgreSQL answers a statement it canceled with, `query_canceled`.
const QUERY_CANCELED: &str = "57014";

/// The SQLSTATE of a driver error the server answered, in the server's own spelling.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "SQLx's external database-error trait provides the SQLSTATE")
)]
fn database_code(error: &sqlx::Error) -> Option<ExternalErrorCode> {
    let database = error.as_database_error()?;
    let code = database.code()?;
    ExternalErrorCode::new(code.into_owned())
}

impl PostgresWriteError {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "SQLx's external database-error trait provides the SQLSTATE")
    )]
    fn report_cancellation(
        error: &sqlx::Error,
        deadline: Option<PostgresStatementDeadline>,
    ) -> Option<Report<Self>> {
        let deadline = deadline?;
        let database = error.as_database_error()?;
        let code = database.code()?;
        if code == QUERY_CANCELED {
            return Some(Report::new(Self::StatementCanceled { deadline }));
        }
        None
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "SQLx's external database-error trait provides the SQLSTATE")
    )]
    fn report_execute(
        error: sqlx::Error,
        deadline: Option<PostgresStatementDeadline>,
    ) -> Report<Self> {
        if let Some(canceled) = Self::report_cancellation(&error, deadline) {
            return canceled;
        }
        match error {
            // A database response can quote rejected values. Retain its safe SQLSTATE only.
            sqlx::Error::Database(error) => Report::new(Self::Server {
                code: error.code().map(|code| code.into_owned()),
            }),
            error => Report::new(Self::Execute(error)),
        }
    }

    fn is_record_error(&self) -> bool {
        let Self::Server { code: Some(code) } = self else {
            return false;
        };
        sqlstate_outcome(code) == ConnectorOutcome::RecordRejection
    }

    /// Whether this failure says the table, a mapped column or a type the insert names is not what
    /// the emitter last read, so the emitter reads its table again before it writes more.
    fn changes_the_table(&self) -> bool {
        match self {
            Self::Server { code: Some(code) } => TABLE_CHANGED_ANSWERS.contains(&code.as_str()),
            Self::ColumnGone | Self::Unverified => true,
            _ => false,
        }
    }

    /// The rejection of the row this record error refused, carrying the server's SQLSTATE as the
    /// code its error route reads as `error.external_code`.
    fn record_rejection(
        &self,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        RejectedEmitterMember::external(
            position,
            occurred_at,
            self.record_reason(),
            self.server_code(),
        )
    }

    /// The SQLSTATE the server answered this failure with, which an error route reads as
    /// `error.external_code`, where the server answered at all.
    fn server_code(&self) -> Option<ExternalErrorCode> {
        match self {
            Self::Server { code: Some(code) } => ExternalErrorCode::new(code.clone()),
            Self::StatementCanceled { .. } => ExternalErrorCode::new(QUERY_CANCELED),
            _ => None,
        }
    }

    /// The SQLSTATE the server answered the failure `report` describes with: the one its own
    /// context names, or the one of a connection checkout the server refused, whose driver error is
    /// beneath the context.
    fn failure_code(report: &Report<Self>) -> Option<ExternalErrorCode> {
        if let Some(code) = report.current_context().server_code() {
            return Some(code);
        }
        let driver = report.downcast_ref::<sqlx::Error>()?;
        database_code(driver)
    }

    fn record_reason(&self) -> String {
        let code = match self {
            Self::Server { code } => code.as_deref(),
            _ => None,
        };
        match code {
            Some(code) => format!("{POSTGRES} rejected record with SQLSTATE {code}"),
            None => format!("{POSTGRES} rejected record"),
        }
    }

    /// The emitter's failure for `report`, a write to `table`, which keeps the server's SQLSTATE
    /// where the server answered, so a write the emitter gives up on names it as
    /// `error.external_code`.
    ///
    /// A SQLSTATE for a declared setup refusal fails the write as `misconfigured:`. The host
    /// shows this and retries with a delay that grows from `BACKOFF` to `MAX`. Other failures
    /// reported here are transient. If the server says the table is gone, the report keeps the
    /// table's declared name.
    fn into_report(report: Report<Self>, table: &PostgresTableName) -> Report<EmitterWriteError> {
        let code = Self::failure_code(&report);
        let reason = match report.current_context() {
            Self::Server { code } => {
                let code = code.as_deref().unwrap_or("unknown");
                Some(format!("{POSTGRES} request failed with SQLSTATE {code}"))
            }
            Self::Execute(_) => Some(format!("{POSTGRES} request failed with SQLSTATE unknown")),
            // The pool describes its own failure beneath this context.
            Self::Pool | Self::Deadline => None,
            error => Some(error.to_string()),
        };
        let mut outcome = ConnectorOutcome::Transient;
        let mut missing_table = false;
        if let Some(code) = &code {
            outcome = sqlstate_outcome(code.as_str());
            missing_table = TABLE_MISSING_ANSWERS.contains(&code.as_str());
        }
        let failed = match outcome {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: POSTGRES.keyword(),
            },
            // A row's refusal ends no write: the insert isolates its rows instead.
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish {
                    connector: POSTGRES.keyword(),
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
        if let Some(code) = code {
            report = report.attach(code);
        }
        match reason {
            Some(reason) => report.attach_printable(reason),
            None => report,
        }
    }
}

/// How the pool treats its connections, as the client's effective configuration declares it: an
/// omitted key takes the default the client schema declares for it.
///
/// SQLx closes a connection idle for `idle`, the ones it keeps for the declared minimum included,
/// and one that has lived `maximum` when it is returned or while it is idle, then opens connections
/// again to keep the minimum. It checks its idle connections as often as the shorter lifetime.
#[derive(Debug, Clone, Copy)]
struct PostgresPoolPolicy {
    /// `pool_acquire_timeout_ms`: how long one checkout may take, the wait for the pool, opening a
    /// connection and testing one included. Independent of how long an accepted query then runs.
    checkout: ConfiguredDeadline,
    /// `pool_idle_timeout_ms`: how long a connection may sit idle in the pool.
    idle: Duration,
    /// `pool_max_lifetime_ms`: how old a connection may become.
    maximum: Duration,
    /// `pool_test_before_acquire`: whether a checkout tests an idle connection before handing it
    /// over.
    test_before_acquire: bool,
}

impl PostgresPoolPolicy {
    /// The policy `reader` reads, each value held to its rule again before the pool opens.
    fn read(reader: ClientConfigReader<'_>) -> EmitterStartResult<Self> {
        let invalid = || EmitterOpenError::InvalidConfiguration {
            connector: POSTGRES.keyword(),
        };
        let checkout = ConfiguredDeadline::pool_acquire(reader)
            .change_context_lazy(invalid)?
            .assured("the schema supplies every defaulted key");
        let test_before_acquire = reader
            .optional_bool_config(&postgres_decl::POOL_TEST_BEFORE_ACQUIRE)
            .change_context_lazy(invalid)?
            .assured("the schema supplies every defaulted key");
        let idle = Self::lifetime(reader, &postgres_decl::POOL_IDLE_TIMEOUT)
            .change_context_lazy(invalid)?;
        let maximum = Self::lifetime(reader, &postgres_decl::POOL_MAX_LIFETIME)
            .change_context_lazy(invalid)?;
        Ok(Self {
            checkout,
            idle,
            maximum,
            test_before_acquire,
        })
    }

    /// The lifetime the declared `key` sets in `reader`, held to the rule of its value.
    fn lifetime(
        reader: ClientConfigReader<'_>,
        key: &ClientConfigKey,
    ) -> Result<Duration, Report<ClientConfigError>> {
        let value = reader.defaulted(key);
        let lifetime = ClientDeadline::parse(value)
            .change_context(ClientConfigError::InvalidDeadline { key: key.name })?;
        Ok(lifetime.duration())
    }

    /// The driver's pool options for a client sized by `bounds`.
    fn pool_options(self, bounds: ClientPoolBounds) -> PgPoolOptions {
        PgPoolOptions::new()
            .min_connections(bounds.minimum())
            .max_connections(bounds.maximum().get())
            .acquire_timeout(self.checkout.bound())
            .idle_timeout(Some(self.idle))
            .max_lifetime(Some(self.maximum))
            .test_before_acquire(self.test_before_acquire)
    }
}

impl PostgresPool {
    /// Open the node's shared Postgres pool for one named client, sized by its declared bounds.
    ///
    /// SQLx's own pool enforces the ceiling and treats its connections as [`PostgresPoolPolicy`]
    /// describes, retiring them within the same maximum. When the driver refuses the client's TLS
    /// files, `executor` looks at them.
    pub async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
        executor: &Executor,
    ) -> EmitterStartResult<Self> {
        let reader = ClientConfigReader::for_connector::<PostgresDeclarations>(config);
        let Some(addr) = reader.optional(&postgres_decl::ADDR) else {
            let cause = ClientConfigSchemaError::MissingRequired {
                key: postgres_decl::ADDR.name,
            };
            return Err(Report::new(cause.clone())
                .change_context(EmitterOpenError::InvalidConfiguration {
                    connector: POSTGRES.keyword(),
                })
                .attach_printable(cause));
        };
        let PostgresConnectionOptions { driver, statement } = connect_options(addr, reader)?;
        let policy = PostgresPoolPolicy::read(reader)?;
        let tls_files = PostgresTlsFiles::new(&driver, executor.clone());
        let opened = policy.pool_options(bounds).connect_with(driver).await;
        match opened {
            Ok(connections) => Ok(Self {
                connections,
                places: ClientPlaces::new(bounds.maximum()),
                checkout: policy.checkout,
                statement,
                tls_files,
            }),
            Err(source) => {
                let failed = if refuses_setup(&source) {
                    EmitterOpenError::DestinationMisconfigured {
                        connector: POSTGRES.keyword(),
                    }
                } else {
                    EmitterOpenError::Initialize {
                        connector: POSTGRES.keyword(),
                    }
                };
                match tls_files.refusal(&source).await {
                    Some(refusal) => Err(refusal.change_context(failed)),
                    None => Err(checkout_failure(source, policy.checkout, failed)),
                }
            }
        }
    }

    /// Borrow one connection, which returns to the pool when the borrow is dropped.
    pub async fn connection(&self) -> EmitterWriteResult<PostgresConnection> {
        let place = self.places.acquire().await;
        let acquired = self.connections.acquire().await;
        match acquired {
            Ok(connection) => Ok(PostgresConnection {
                connection,
                _place: place,
                statement: self.statement,
            }),
            Err(source) => {
                let failed = if refuses_setup(&source) {
                    EmitterWriteError::Misconfigured {
                        connector: POSTGRES.keyword(),
                    }
                } else {
                    EmitterWriteError::NotInitialized {
                        connector: POSTGRES.keyword(),
                    }
                };
                match self.tls_files.refusal(&source).await {
                    Some(refusal) => Err(refusal.change_context(failed)),
                    None => Err(checkout_failure(source, self.checkout, failed)),
                }
            }
        }
    }
}

/// Whether the server refused a connection as the client is configured, such as a login it refuses
/// or a database that does not exist: an answer whose SQLSTATE the emitter declares a
/// misconfiguration.
fn refuses_setup(source: &sqlx::Error) -> bool {
    match database_code(source) {
        Some(code) => sqlstate_outcome(code.as_str()) == ConnectorOutcome::Misconfiguration,
        None => false,
    }
}

/// Why a checkout handed no connection over, beneath `context`: the deadline it ran out of, or the
/// driver's typed cause. Its description is attached too, which is how an emitter reports a failure.
fn checkout_failure<C: Context>(
    source: sqlx::Error,
    checkout: ConfiguredDeadline,
    context: C,
) -> Report<C> {
    match source {
        sqlx::Error::PoolTimedOut => {
            let elapsed = checkout.elapsed("checking out a Postgres connection");
            Report::new(elapsed)
                .change_context(context)
                .attach_printable(elapsed.to_string())
        }
        source => {
            let description = source.to_string();
            Report::new(source)
                .change_context(context)
                .attach_printable(description)
        }
    }
}

/// The connection options one Postgres client connects with.
///
/// The URL carries the endpoint, the user and the database explicitly, and selects one of two TLS
/// policies. Mounted files are the client's TLS-file interface: an opportunistic fallback and an
/// encrypted connection without peer verification are both refused rather than silently allowed.
pub(crate) fn connect_options(
    addr: &str,
    reader: ClientConfigReader<'_>,
) -> EmitterStartResult<PostgresConnectionOptions> {
    let invalid = || EmitterOpenError::InvalidConfiguration {
        connector: POSTGRES.keyword(),
    };
    let url = match Url::parse(addr) {
        Ok(url) => url,
        Err(cause) => {
            return Err(Report::new(cause)
                .change_context(invalid())
                .attach_printable(PostgresConfigurationError::Address(cause)));
        }
    };
    if let Err(report) = POSTGRES_DRIVER_URL.validate_scheme(postgres_decl::ADDR.name, &url) {
        let description = report.current_context().clone();
        return Err(report
            .change_context(invalid())
            .attach_printable(description));
    }
    let ssl_mode = PostgresSslMode::of_address(&url).change_context_lazy(invalid)?;
    let mut options = PgConnectOptions::from_url(&url)
        .change_context_lazy(invalid)
        .attach_printable(PostgresConfigurationError::DriverOptions)?;
    let verify_full = ssl_mode == PostgresSslMode::VerifyFull;
    let driver_mode = match ssl_mode {
        PostgresSslMode::Disable => PgSslMode::Disable,
        PostgresSslMode::VerifyFull => PgSslMode::VerifyFull,
    };
    options = options.ssl_mode(driver_mode);

    let tls = client_tls_paths(reader);
    if !tls.is_empty() && !verify_full {
        let cause = PostgresConfigurationError::TlsFilesRequireVerification;
        return Err(Report::new(cause)
            .change_context(invalid())
            .attach_printable(cause));
    }
    match (&tls.cert_file, &tls.key_file) {
        (Some(cert_file), Some(key_file)) => {
            options = options.ssl_client_cert(cert_file).ssl_client_key(key_file);
        }
        (None, None) => {}
        _ => {
            return Err(Report::new(ClientConfigError::IncompleteTlsIdentity)
                .change_context(invalid())
                .attach_printable(ClientConfigError::IncompleteTlsIdentity));
        }
    }
    if let Some(ca_file) = &tls.ca_file {
        options = options.ssl_root_cert(ca_file);
    }
    let statement = PostgresStatementDeadline::read(reader).change_context_lazy(invalid)?;
    if let Some(deadline) = statement {
        options = deadline.configure(options);
    }
    Ok(PostgresConnectionOptions {
        driver: options,
        statement,
    })
}

impl PostgresTableEmitter {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and PostgreSQL driver preparation own their effects"
        )
    )]
    fn prepare(config: PostgresTableEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        let PostgresTableEmitterConfig {
            table,
            columns,
            decimals,
            conflict_action,
            batch,
        } = config;
        let pool = host
            .pool::<PostgresPool>()
            .change_context(EmitterOpenError::Initialize {
                connector: POSTGRES.keyword(),
            })?;
        Ok(Self {
            connections: Box::new(pool),
            table,
            columns,
            decimals,
            column_types: None,
            conflict_action,
            limits: RowRequestLimits::from(batch)
                .with_native_bytes(POSTGRES_MESSAGE_SIZE_MAXIMUM.bytes()),
            host,
        })
    }

    fn quote_ident(identifier: &str) -> String {
        format!("\"{}\"", identifier.replace('"', "\"\""))
    }

    /// The table as one SQL name, each declared part quoted as its own identifier, so the insert,
    /// its check and the table's lookup name the same case-preserved relation.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "visits the vocabulary's opaque iterator over at most two \
                                   immutable table parts bounded to 128 bytes total; local \
                                   quoting callbacks remain analyzed")
    )]
    fn table_sql(&self) -> String {
        let parts: Vec<String> = self.table.parts().map(Self::quote_ident).collect();
        parts.join(".")
    }

    /// One connection from the node's pool, returned to it when the borrow is dropped.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the host's pool lease hands out the borrowed connection")
    )]
    async fn borrow(&self) -> error_stack::Result<PostgresConnection, PostgresWriteError> {
        self.connections
            .connection()
            .await
            .change_context(PostgresWriteError::Pool)
    }

    /// Reads whether the table exists and the declared type of each mapped column, on one borrowed
    /// connection and within the client's `timeout_ms`: the lookup the emitter's verification runs
    /// before it first writes, and again after an answer that says the table changed.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the host's pool lease and the PostgreSQL driver own the lookup's effects"
        )
    )]
    async fn look_up_table(&self) -> Result<Vec<ColumnType>, Report<EntityVerificationError>> {
        let mut connection = match self.connections.connection().await {
            Ok(connection) => connection,
            Err(failure) => return Err(self.undecided_lookup(failure)),
        };
        let statement = connection.statement;
        let lookup = if self.decimals.is_empty() {
            TABLE_LOOKUP_SQL
        } else {
            DECIMAL_TABLE_LOOKUP_SQL
        };
        let reading = sqlx::query(lookup)
            .bind(self.table_sql())
            .bind(self.columns.as_slice())
            .fetch_one(&mut *connection.connection);
        let response = match statement {
            Some(deadline) => match deadline.wait("the table's lookup", reading).await {
                Ok(response) => response,
                Err(elapsed) => {
                    // SQLx bounds close-on-drop by five seconds and retains the pool permit
                    // through closing. A pending response must never return to the idle pool.
                    connection.connection.close_on_drop();
                    return Err(
                        self.undecided_lookup(elapsed.change_context(PostgresLookupError::Request))
                    );
                }
            },
            None => reading.await,
        };
        let row = match response {
            Ok(row) => row,
            Err(error) => {
                let failure = Report::new(error).change_context(PostgresLookupError::Request);
                return Err(self.undecided_lookup(failure));
            }
        };
        let exists: bool = match row.try_get(0) {
            Ok(exists) => exists,
            Err(error) => {
                let failure = Report::new(error).change_context(PostgresLookupError::Request);
                return Err(self.undecided_lookup(failure));
            }
        };
        let catalog = match CatalogColumns::read(&row, 1) {
            Ok(catalog) => catalog,
            Err(error) => {
                let failure = Report::new(error).change_context(PostgresLookupError::Request);
                return Err(self.undecided_lookup(failure));
            }
        };
        TableLookup { exists, catalog }.column_types(&self.table, &self.columns)
    }

    fn decimal_digits(
        &self,
        columns: &[ColumnType],
    ) -> Result<Vec<Option<SqlDecimalDigits>>, Report<EntityVerificationError>> {
        let mut digits = vec![None; self.columns.len()];
        for mapped in &self.decimals {
            let Some(numeric) = columns[mapped.index].numeric(mapped.shape) else {
                let required = match mapped.shape {
                    SqlDecimalShape::Scalar => "a PostgreSQL numeric column for a DECIMAL",
                    SqlDecimalShape::List => "a PostgreSQL numeric array column for a decimal list",
                };
                let detail = NumericColumnRequired {
                    column: self.columns[mapped.index].clone(),
                    required,
                };
                return Err(Report::new(detail).change_context(
                    EntityVerificationError::Incompatible {
                        kind: TABLE,
                        name: self.table.as_str().to_string(),
                    },
                ));
            };
            if let NumericColumn::Constrained(constraint) = numeric {
                digits[mapped.index] = Some(constraint);
            }
        }
        Ok(digits)
    }

    /// What a lookup that gave no answer it can keep means for the table's verification: a refused
    /// access where the server refused the client as it is configured, and an undecided lookup
    /// otherwise, with `failure` beneath either.
    fn undecided_lookup<C: Context>(&self, failure: Report<C>) -> Report<EntityVerificationError> {
        let name = self.table.as_str().to_string();
        let mut refused = false;
        if let Some(driver) = failure.downcast_ref::<sqlx::Error>() {
            refused = refuses_setup(driver);
        }
        let verification = if refused {
            EntityVerificationError::Refused { kind: TABLE, name }
        } else {
            EntityVerificationError::Unavailable { kind: TABLE, name }
        };
        failure.change_context(verification)
    }

    /// The insert uses native SQLx parameters and checks the live table's types in the same
    /// statement. If a column changed, it stores nothing and answers with the current types.
    fn insert_sql(&self, columns: &[String], layout: &BindingsSql) -> EmitterWriteResult<String> {
        let insert_columns = columns
            .iter()
            .map(|column| Self::quote_ident(column))
            .collect::<Vec<_>>()
            .join(", ");
        let select_columns = layout.select.join(", ");
        let param_refs = layout.unnest.join(", ");
        let unnest_columns = layout.aliases.join(", ");
        let conflict_clause = Self::conflict_clause(columns, &self.conflict_action)
            .map_err(|error| PostgresWriteError::into_report(error, &self.table))?;
        // The CTE's name has a space; the table name the emitter accepts cannot shadow it.
        Ok(format!(
            "WITH \"column types\"(types, arrays) AS ({}), written AS (INSERT INTO {} \
             ({insert_columns}) SELECT {select_columns} FROM unnest({param_refs}) AS \
             t({unnest_columns}) WHERE (SELECT types FROM \"column types\") IS NOT DISTINCT FROM \
             $3::text[] AND (SELECT arrays FROM \"column types\") IS NOT DISTINCT FROM \
             $4::boolean[]{conflict_clause}) SELECT types, arrays FROM \"column types\"",
            if self.decimals.is_empty() {
                column_types_sql!()
            } else {
                decimal_column_types_sql!()
            },
            self.table_sql(),
        ))
    }

    fn insert_statement(
        &self,
        column_types: Vec<ColumnType>,
        bindings: &Bindings<'_>,
    ) -> EmitterWriteResult<InsertStatement> {
        let layout = bindings.sql(&column_types);
        let sql = self.insert_sql(&self.columns, &layout)?;
        Ok(InsertStatement::new(
            sql,
            self.table_sql(),
            &self.columns,
            column_types,
            layout.header_bytes(),
        ))
    }

    /// A list mapping requires an array column. Recheck a mismatched catalog before refusing any
    /// rows so an operator can correct the table while the emitter stays open.
    async fn check_array_columns(
        &mut self,
        column_types: Vec<ColumnType>,
        bindings: &Bindings<'_>,
    ) -> EmitterWriteResult<Vec<ColumnType>> {
        if bindings
            .array_columns()
            .all(|index| column_types[index].is_array)
        {
            return Ok(column_types);
        }
        let current = self
            .look_up_table()
            .await
            .change_context(EmitterWriteError::Publish {
                connector: POSTGRES.keyword(),
            })?;
        self.column_types = Some(current.clone());
        Ok(current)
    }

    /// One insert of `members` on `connection`, and what Postgres answered it: that the insert ran
    /// with the column types it assumed, or the types the table's mapped columns have now.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and PostgreSQL driver preparation own their effects"
        )
    )]
    async fn insert(
        &self,
        connection: &mut PostgresConnection,
        inserts: &UnnestInserts<'_>,
        members: Range<usize>,
    ) -> error_stack::Result<InsertAnswer, PostgresWriteError> {
        // The projection contains only generated aliases, verified database type names and
        // placeholders. Every value is bound by the driver.
        let query = sqlx::query(AssertSqlSafe(inserts.statement.sql.as_str()))
            .bind(inserts.statement.table.as_str())
            .bind(self.columns.as_slice())
            .bind(
                inserts
                    .statement
                    .column_types
                    .iter()
                    .map(|ty| ty.name.as_str())
                    .bind_iter(),
            )
            .bind(
                inserts
                    .statement
                    .column_types
                    .iter()
                    .map(|ty| ty.is_array)
                    .bind_iter(),
            );
        let query = inserts.bindings.bind(query, members);
        let statement = connection.statement;
        let execution = query.fetch_one(&mut *connection.connection);
        let response = match statement {
            Some(deadline) => match deadline.wait("the insert", execution).await {
                Ok(response) => response,
                Err(error) => {
                    connection.connection.close_on_drop();
                    return Err(error.change_context(PostgresWriteError::Deadline));
                }
            },
            None => execution.await,
        };
        let row = response.map_err(|error| PostgresWriteError::report_execute(error, statement))?;
        let current = CatalogColumns::read(&row, 0)
            .map_err(|error| Report::new(PostgresWriteError::Execute(error)))?;
        InsertAnswer::of(current, &inserts.statement.column_types)
    }

    /// Writes the rows `written` names in one insert on `connection`, answering for each of them,
    /// and returns the failure that ends the write when the insert fails for every row alike.
    ///
    /// When the server refuses a multi-row insert for one of its rows, each row is inserted alone
    /// on the same connection: healthy rows land, only the refused ones follow the error arms,
    /// and the write learns which rows those are without waiting on the pool again, where a shared
    /// client's other borrowers or a new connection's establishment could hold it for long. When an
    /// insert finds that a mapped column's type changed, it stored nothing, and the rows from that
    /// insert on are left for the write to send again with the types the answer named.
    async fn write_insert(
        &self,
        connection: &mut PostgresConnection,
        inserts: &UnnestInserts<'_>,
        written: Range<usize>,
        rows: &MappedEmitterRows<'_>,
        members: &[MappedEmitterMember],
        outcome: &mut PerRecordOutcome<EmitterRecordPosition>,
    ) -> error_stack::Result<WriteProgress, PostgresWriteError> {
        let error = match self.insert(connection, inserts, written.clone()).await {
            Ok(InsertAnswer::Ran) => {
                for index in written {
                    outcome.deliver(rows.position(members[index]));
                }
                return Ok(WriteProgress::Answered);
            }
            Ok(InsertAnswer::Retyped { column_types }) => {
                return Ok(WriteProgress::Retyped {
                    first: written.start,
                    column_types,
                });
            }
            Err(error) => error,
        };
        if !error.current_context().is_record_error() {
            return Err(error);
        }
        if written.len() == 1 {
            let member = members[written.start];
            outcome.reject(
                error
                    .current_context()
                    .record_rejection(rows.position(member), rows.occurred_at(member)),
            );
            return Ok(WriteProgress::Answered);
        }
        for index in written {
            nervix_primitives::task::consume_budget().await;
            let member = members[index];
            let alone = index
                .checked_add(1)
                .assured("a row of the write is followed by at most its end");
            match self.insert(connection, inserts, index..alone).await {
                Ok(InsertAnswer::Ran) => outcome.deliver(rows.position(member)),
                Ok(InsertAnswer::Retyped { column_types }) => {
                    return Ok(WriteProgress::Retyped {
                        first: index,
                        column_types,
                    });
                }
                Err(error) if error.current_context().is_record_error() => {
                    outcome.reject(
                        error
                            .current_context()
                            .record_rejection(rows.position(member), rows.occurred_at(member)),
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(WriteProgress::Answered)
    }

    fn conflict_clause(
        columns: &[String],
        action: &PostgresConflictAction,
    ) -> error_stack::Result<String, PostgresWriteError> {
        match action {
            PostgresConflictAction::None => Ok(String::new()),
            PostgresConflictAction::DoNothing { target } => {
                let target = Self::conflict_target_sql(target)?;
                Ok(format!(" ON CONFLICT{target} DO NOTHING"))
            }
            PostgresConflictAction::DoUpdate { target } => {
                if target.is_empty() {
                    return Err(Report::new(PostgresWriteError::MissingConflictTarget));
                }
                let assignments = columns
                    .iter()
                    .filter(|column| !target.contains(column))
                    .map(|column| {
                        let quoted = Self::quote_ident(column);
                        format!("{quoted} = EXCLUDED.{quoted}")
                    })
                    .collect::<Vec<_>>();
                if assignments.is_empty() {
                    return Err(Report::new(PostgresWriteError::MissingUpdateColumn));
                }
                let target = Self::conflict_target_sql(target)?;
                Ok(format!(
                    " ON CONFLICT{target} DO UPDATE SET {}",
                    assignments.join(", ")
                ))
            }
        }
    }

    fn conflict_target_sql(target: &[String]) -> error_stack::Result<String, PostgresWriteError> {
        if target.is_empty() {
            Ok(String::new())
        } else if target.iter().any(|column| column.is_empty()) {
            Err(Report::new(PostgresWriteError::EmptyConflictColumn))
        } else {
            Ok(format!(
                " ({})",
                target
                    .iter()
                    .map(|column| Self::quote_ident(column))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        }
    }
}

impl PostgresTableEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Postgres(nervix_models::PostgresEmitterEntity::Table);

    /// Use the same lowercase connector namespace as the host's mapped-value diagnostics.
    fn mapped_field(name: &str) -> FieldPath {
        let keyword = POSTGRES.keyword();
        let mut path = format!("{keyword}.{name}");
        path[..keyword.len()].make_ascii_lowercase();
        FieldPath::new(path)
    }
}

#[async_trait]
impl EmitterLifecycle for PostgresTableEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// The emitter writes only with the column types it read from its table, so after an answer
    /// that said the table changed it is verified again before it writes more.
    fn needs_resume(&mut self) -> bool {
        self.column_types.is_none()
    }

    /// Reads the table and the declared type of each mapped column while the emitter has none it
    /// can write with: when it opens, and after an answer that said the table, a mapped column or
    /// a type its insert names is gone. A missing table or column is reported by its name, a
    /// lookup the server refuses as the client is configured is a refused access, and any other
    /// failure leaves the table undecided. The types it reads stay until an answer says the table
    /// changed, so a resume after an outage reads nothing.
    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        if self.column_types.is_some() {
            return None;
        }
        Some(Box::pin(async move {
            let column_types = self.look_up_table().await?;
            if !self.decimals.is_empty() {
                self.decimal_digits(&column_types)?;
            }
            self.column_types = Some(column_types);
            Ok(())
        }))
    }

    /// Each insert completes before the publish returns, so the pool holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RowEmitter for PostgresTableEmitter {
    /// Writes the rows of every carrier in `unnest` inserts of at most `MAX MESSAGES` rows whose
    /// statement, parameters and bound arrays measure at most `MAX SIZE` bytes.
    ///
    /// Each insert borrows one connection and returns it before the next, so other local emitters
    /// of the client get through between inserts, and a refused insert isolates its rows on the
    /// connection it ran on. Every insert casts with the column types the emitter read from its
    /// table and checks them within the same statement. When it finds a type changed, it stored
    /// nothing, and the rows it and the inserts after it carried are divided again and written
    /// with the types its answer named, at once; a second change during the same write fails it,
    /// so its next attempt writes with whatever the table then has.
    async fn publish(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> PerRecordOutcome<EmitterRecordPosition> {
        let mut outcome = PerRecordOutcome::with_capacity(rows.member_count());
        let PreparedWrite {
            mut column_types,
            mut bindings,
        } = match self.prepare_write(&rows, &mut outcome).await {
            Ok(write) => write,
            Err(error) => {
                outcome.fail(error);
                return outcome;
            }
        };
        let with_decimals = !self.decimals.is_empty();
        if bindings.members.is_empty() {
            return outcome;
        }
        // The first row of the write with no answer yet, from which a write the table's changed
        // column types interrupted is divided again.
        let mut first = 0;
        let mut retyped = false;
        'write: while first < bindings.members.len() {
            nervix_primitives::task::consume_budget().await;
            if !with_decimals {
                column_types = match self.check_array_columns(column_types, &bindings).await {
                    Ok(types) => types,
                    Err(error) => {
                        self.column_types = None;
                        outcome.fail(error);
                        return outcome;
                    }
                };
            }
            if let Some(index) = bindings
                .array_columns()
                .find(|index| !column_types[*index].is_array)
            {
                let name = &self.columns[index];
                for member in &bindings.members[first..] {
                    outcome.reject(RejectedEmitterMember::invalid(
                        rows.position(*member),
                        rows.occurred_at(*member),
                        format!(
                            "{} VALUES column '{name}' requires a Postgres array column",
                            Self::KIND
                        ),
                        [Self::mapped_field(name)],
                    ));
                }
                return outcome;
            }
            let statement = match self.insert_statement(column_types, &bindings) {
                Ok(statement) => statement,
                Err(error) => {
                    outcome.fail(error);
                    return outcome;
                }
            };
            let inserts = UnnestInserts {
                statement,
                bindings: &bindings,
            };
            let members = &bindings.members;
            let remaining = members
                .len()
                .checked_sub(first)
                .assured("the loop runs while rows from `first` on are left");
            let requests = self.limits.divide(remaining, |candidate| MeasuredRequest {
                size: inserts.measure(offset(candidate, first)),
                request: (),
            });
            if requests.subdivisions > 0 {
                self.host.record_payload_subdivisions(requests.subdivisions);
                debug!(
                    table = self.table.as_str(),
                    subdivisions = requests.subdivisions,
                    "halved Postgres inserts that exceeded their byte limit"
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
                        offset(written, first)
                    }
                    RowRequest::Oversize { member, oversize } => {
                        let member = members[member
                            .checked_add(first)
                            .assured("an oversize row is one of the rows left to write")];
                        outcome.reject(oversize.rejected(
                            rows.position(member),
                            rows.occurred_at(member),
                            format_args!("{} insert", Self::KIND),
                        ));
                        continue;
                    }
                };
                let mut connection = match self.borrow().await {
                    Ok(connection) => connection,
                    Err(error) => {
                        outcome.fail(PostgresWriteError::into_report(error, &self.table));
                        return outcome;
                    }
                };
                // The connection returns to the pool when this insert ends, before the next borrows.
                let written = self
                    .write_insert(
                        &mut connection,
                        &inserts,
                        written,
                        &rows,
                        members,
                        &mut outcome,
                    )
                    .await;
                match written {
                    Ok(WriteProgress::Answered) => {}
                    Ok(WriteProgress::Retyped {
                        first: unanswered,
                        column_types: current,
                    }) => {
                        self.column_types = Some(current.clone());
                        if retyped {
                            let again = Report::new(PostgresWriteError::ColumnTypesChangedAgain);
                            outcome.fail(PostgresWriteError::into_report(again, &self.table));
                            return outcome;
                        }
                        retyped = true;
                        debug!(
                            table = self.table.as_str(),
                            "a mapped Postgres column changed its type; writing with the current \
                             types"
                        );
                        column_types = current;
                        if with_decimals {
                            let remaining = bindings.members[unanswered..].iter().copied();
                            bindings = match self.bind_decimals(
                                &rows,
                                &mut outcome,
                                remaining,
                                &column_types,
                            ) {
                                Ok(bindings) => bindings,
                                Err(error) => {
                                    self.column_types = None;
                                    outcome.fail(error);
                                    return outcome;
                                }
                            };
                            first = 0;
                        } else {
                            first = unanswered;
                        }
                        continue 'write;
                    }
                    Err(error) => {
                        if error.current_context().changes_the_table() {
                            self.column_types = None;
                        }
                        outcome.fail(PostgresWriteError::into_report(error, &self.table));
                        return outcome;
                    }
                }
            }
            break;
        }
        trace!(
            table = self.table.as_str(),
            rows = bindings.members.len(),
            "emitter published postgres rows"
        );
        outcome
    }
}

struct PreparedWrite<'a> {
    column_types: Vec<ColumnType>,
    bindings: Bindings<'a>,
}

impl PostgresTableEmitter {
    async fn prepare_write<'a>(
        &mut self,
        rows: &MappedEmitterRows<'a>,
        outcome: &mut PerRecordOutcome<EmitterRecordPosition>,
    ) -> EmitterWriteResult<PreparedWrite<'a>> {
        let Some(verified) = &self.column_types else {
            let unverified = Report::new(PostgresWriteError::Unverified);
            return Err(PostgresWriteError::into_report(unverified, &self.table));
        };
        if self.decimals.is_empty() {
            let bindings =
                Bindings::new(rows, outcome).change_context(EmitterWriteError::Publish {
                    connector: POSTGRES.keyword(),
                })?;
            return Ok(PreparedWrite {
                column_types: verified.clone(),
                bindings,
            });
        }

        // Read before rejecting any rows. A wider column could take a row that the cached
        // catalog would refuse, and the insert's guard catches a change after this read.
        let column_types = match self.look_up_table().await {
            Ok(columns) => columns,
            Err(error) => {
                self.column_types = None;
                let context = match error.current_context().outcome() {
                    ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                        connector: POSTGRES.keyword(),
                    },
                    _ => EmitterWriteError::Publish {
                        connector: POSTGRES.keyword(),
                    },
                };
                return Err(error.change_context(context));
            }
        };
        let bindings = match self.bind_decimals(rows, outcome, rows.members(), &column_types) {
            Ok(bindings) => bindings,
            Err(error) => {
                self.column_types = None;
                return Err(error);
            }
        };
        self.column_types = Some(column_types.clone());
        Ok(PreparedWrite {
            column_types,
            bindings,
        })
    }

    fn bind_decimals<'a>(
        &self,
        rows: &MappedEmitterRows<'a>,
        outcome: &mut PerRecordOutcome<EmitterRecordPosition>,
        members: impl IntoIterator<Item = MappedEmitterMember>,
        columns: &[ColumnType],
    ) -> EmitterWriteResult<Bindings<'a>> {
        let digits =
            self.decimal_digits(columns)
                .change_context(EmitterWriteError::Misconfigured {
                    connector: POSTGRES.keyword(),
                })?;
        Bindings::for_members(rows, outcome, members, &digits).change_context(
            EmitterWriteError::Publish {
                connector: POSTGRES.keyword(),
            },
        )
    }
}

/// `members`, a range of the rows left from `first` on, as the range of the write's rows it is.
fn offset(members: Range<usize>, first: usize) -> Range<usize> {
    let start = members
        .start
        .checked_add(first)
        .assured("a range of the rows left starts inside the write");
    let end = members
        .end
        .checked_add(first)
        .assured("a range of the rows left ends inside the write");
    start..end
}

/// The declared SQL type of a column and whether it accepts a PostgreSQL array.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ColumnType {
    name: String,
    is_array: bool,
}

/// The catalog query returns one type name and one array flag per mapped column, in the order
/// it received the names. A missing column gives a NULL type name.
struct CatalogColumns {
    types: Vec<Option<String>>,
    arrays: Vec<bool>,
}

impl CatalogColumns {
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(library, reason = "this boundary returns SQLx's row decode error")
    )]
    fn read(row: &PgRow, first: usize) -> Result<Self, sqlx::Error> {
        let next = first
            .checked_add(1)
            .assured("the query returns its catalog in two columns");
        let types: Option<Vec<Option<String>>> = row.try_get(first)?;
        let arrays: Option<Vec<bool>> = row.try_get(next)?;
        Ok(Self {
            types: types.unwrap_or_default(),
            arrays: arrays.unwrap_or_default(),
        })
    }

    fn typed(self) -> impl Iterator<Item = Option<ColumnType>> {
        self.types
            .into_iter()
            .zip(self.arrays)
            .map(|(name, is_array)| name.map(|name| ColumnType { name, is_array }))
    }

    fn matches_count(&self, count: usize) -> bool {
        self.types.len() == count && self.arrays.len() == count
    }
}

#[derive(Debug, PartialEq, Eq)]
enum InsertAnswer {
    Ran,
    Retyped { column_types: Vec<ColumnType> },
}

impl InsertAnswer {
    fn of(
        current: CatalogColumns,
        assumed: &[ColumnType],
    ) -> error_stack::Result<Self, PostgresWriteError> {
        if !current.matches_count(assumed.len()) {
            return Err(Report::new(PostgresWriteError::ColumnGone));
        }
        let column_types: Option<Vec<_>> = current.typed().collect();
        let column_types =
            column_types.ok_or_else(|| Report::new(PostgresWriteError::ColumnGone))?;
        if column_types == assumed {
            Ok(Self::Ran)
        } else {
            Ok(Self::Retyped { column_types })
        }
    }
}

/// How far the inserts of one run of rows got.
enum WriteProgress {
    Answered,
    Retyped {
        first: usize,
        column_types: Vec<ColumnType>,
    },
}

struct TableLookup {
    exists: bool,
    catalog: CatalogColumns,
}

impl TableLookup {
    fn column_types(
        self,
        table: &PostgresTableName,
        columns: &[String],
    ) -> Result<Vec<ColumnType>, Report<EntityVerificationError>> {
        if !self.exists {
            return Err(Report::new(EntityVerificationError::Missing(
                MissingExternalEntity {
                    kind: TABLE,
                    name: table.as_str().to_string(),
                },
            )));
        }
        if !self.catalog.matches_count(columns.len()) {
            return Err(Report::new(PostgresLookupError::Shape {
                mapped: columns.len(),
                found: self.catalog.types.len(),
            })
            .change_context(EntityVerificationError::Unavailable {
                kind: TABLE,
                name: table.as_str().to_string(),
            }));
        }
        let mut column_types = Vec::with_capacity(columns.len());
        for (column, ty) in columns.iter().zip(self.catalog.typed()) {
            let Some(ty) = ty else {
                return Err(Report::new(EntityVerificationError::Missing(
                    MissingExternalEntity {
                        kind: COLUMN,
                        name: format!("{}.{column}", table.as_str()),
                    },
                )));
            };
            column_types.push(ty);
        }
        Ok(column_types)
    }
}

struct InsertStatement {
    sql: String,
    table: String,
    column_types: Vec<ColumnType>,
    /// Encoded size of the catalog guard parameters.
    guard_bytes: u64,
    /// Headers of the typed array parameters. The number of headers is independent of row count.
    header_bytes: u64,
}

impl InsertStatement {
    fn new(
        sql: String,
        table: String,
        columns: &[String],
        column_types: Vec<ColumnType>,
        header_bytes: u64,
    ) -> Self {
        let columns = columns.iter().map(String::as_str);
        let types = column_types.iter().map(|ty| ty.name.as_str());
        let array_flags = count(column_types.len())
            .checked_mul(add_bytes(ELEMENT_LENGTH_BYTES, 1))
            .assured("each flag is one length word and one boolean");
        let guard_bytes = add_bytes(
            add_bytes(
                count(table.len()),
                add_bytes(ARRAY_HEADER_BYTES, array_flags),
            ),
            add_bytes(
                Self::text_array_bytes(columns),
                Self::text_array_bytes(types),
            ),
        );
        Self {
            sql,
            table,
            column_types,
            guard_bytes,
            header_bytes,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller iterates mapped column names or catalog type names")
    )]
    fn text_array_bytes<'a>(texts: impl Iterator<Item = &'a str>) -> u64 {
        let mut bytes = ARRAY_HEADER_BYTES;
        for text in texts {
            bytes = add_bytes(bytes, add_bytes(ELEMENT_LENGTH_BYTES, count(text.len())));
        }
        bytes
    }
}

struct UnnestInserts<'a> {
    statement: InsertStatement,
    bindings: &'a Bindings<'a>,
}

impl UnnestInserts<'_> {
    /// The SQL text, guard parameters and native bindings, as the driver encodes them.
    /// The protocol messages around them are outside the configured payload measure.
    fn measure(&self, members: Range<usize>) -> u64 {
        let statement = add_bytes(count(self.statement.sql.len()), self.statement.guard_bytes);
        let framed = add_bytes(statement, self.statement.header_bytes);
        add_bytes(framed, self.bindings.element_bytes(members))
    }
}

impl ConnectorDeclarations for PostgresTableEmitter {
    const DEFINED_NAMES: ConnectorDefinedNames = PostgresDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for PostgresTableEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = PostgresTableEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
