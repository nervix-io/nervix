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
//! - **Depends on.** The connector contract, vocabulary values, Arrow arrays, `error-stack`, Tokio
//!   and the `sqlx` driver.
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
        reason = "the Postgres table emitter writes through the pool its host leased for it and \
                  records the inserts it prepares"
    )
)]

use std::{ops::Range, time::Duration};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use chrono::DateTime;
use error_stack::{Context, Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    ClientConfigError, ClientPlaces, ConfiguredDeadline, EmitterFinish, EmitterFinishResult,
    EmitterHost, EmitterLifecycle, EmitterOpenError, EmitterRecordPosition, EmitterStartResult,
    EmitterWriteError, EmitterWriteResult, EntityVerification, EntityVerificationError,
    MappedEmitterMember, MappedEmitterRows, MeasuredRequest, MissingExternalEntity,
    PerRecordOutcome, PooledClient, PooledClientHost, PooledClientLease, RejectedEmitterMember,
    RowEmitter, RowRequest, RowRequestLimits, client_tls_paths, optional_bool_client_config_value,
    optional_client_config_value,
};
use nervix_models::{
    ClientConfigEntry, ClientDeadline, ClientPoolBounds, ConnectorKind, ConnectorOutcome,
    EmitterBatchPolicy, ExternalErrorCode, ExternalResponseCode, POSTGRES_MESSAGE_SIZE_MAXIMUM,
    POSTGRES_SQLSTATE_CODES, PostgresSslMode, PostgresTableName, Timestamp,
};
use nervix_primitives::{sync::OwnedSemaphorePermit, time::Instant};
use sqlx::{
    AssertSqlSafe, Row as _,
    pool::PoolConnection,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode, Postgres},
};
use tracing::{debug, trace};
use url::Url;

mod statement_deadline;

use statement_deadline::PostgresStatementDeadline;

const POSTGRES: &str = "postgres";

/// What `MAX SIZE` measures on a Postgres write, which an oversized row's rejection names.
const MEASURED_REQUEST: &str = "Postgres insert";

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

/// The node's shared pool is the pooled client of a Postgres `CLIENT`, which the host opens once
/// and leases to every local emitter of that client.
#[async_trait]
impl PooledClient for PostgresPool {
    const CONNECTOR: ConnectorKind = ConnectorKind::Postgres;

    type OpenError = EmitterOpenError;

    /// The driver resolves and dials the server itself, so the pool takes nothing from its node.
    async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
        _host: &PooledClientHost,
    ) -> EmitterStartResult<Self> {
        Self::open(config, bounds).await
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

/// The Postgres emitter, which binds each mapped column as one text array of an `unnest` insert.
pub struct PostgresTableEmitter {
    host: EmitterHost,
    connections: Box<dyn ConnectionCheckout>,
    table: PostgresTableName,
    /// The columns the emitter's `VALUES` maps, in the order every write carries their values.
    columns: Vec<String>,
    /// The declared type of each mapped column, in the order of `columns`, as the emitter last read
    /// them from its table, or nothing until it reads them again: when it opens, and after an
    /// answer that says the table, a mapped column or a type its insert names is gone.
    column_types: Option<Vec<String>>,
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
    #[error("the Postgres emitter has not read its table's columns since they last changed")]
    Unverified,
    /// An insert's answer names no type for a mapped column, so the table changed after the insert
    /// was planned; the emitter reads its table again before it writes more.
    #[error("a mapped column of the Postgres table has no type in the insert's answer")]
    ColumnGone,
    /// The types of the table's columns changed again while the emitter wrote with the types the
    /// previous change left, so the write is retried with whatever its next attempt reads.
    #[error("the types of the Postgres table's columns changed twice during one write")]
    ColumnTypesChangedAgain,
    #[error("Postgres ON CONFLICT DO UPDATE requires a conflict target")]
    MissingConflictTarget,
    #[error(
        "Postgres ON CONFLICT DO UPDATE requires at least one non-conflict VALUES column to update"
    )]
    MissingUpdateColumn,
    #[error("Postgres ON CONFLICT target columns must not be empty")]
    EmptyConflictColumn,
    #[error("Postgres insert failed with SQLSTATE {code:?}")]
    Server { code: Option<String> },
    #[error("Postgres insert failed")]
    Execute(#[source] sqlx::Error),
    /// The pool handed no connection over; what it reported is beneath this context.
    #[error("failed to borrow a Postgres connection")]
    Pool,
    #[error("{} statement response deadline expired", ConnectorKind::Postgres)]
    Deadline,
    #[error(
        "{} statement canceled with SQLSTATE 57014 ({deadline} configured)",
        ConnectorKind::Postgres
    )]
    StatementCanceled { deadline: PostgresStatementDeadline },
}

/// Why the emitter's lookup of its table answered nothing it can keep.
#[derive(Debug, thiserror::Error)]
enum PostgresLookupError {
    /// The request failed; the driver's cause, or the deadline it ran out of, is beneath.
    #[error("the lookup of the Postgres table failed")]
    Request,
    /// The server answered with something other than one type for each mapped column.
    #[error(
        "the lookup of the Postgres table answered {found} column types for {mapped} mapped \
         columns"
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
        "SELECT array_agg(a.atttypid::regtype::text ORDER BY c.number) FROM unnest($2::text[]) \
         WITH ORDINALITY AS c(name, number) LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = \
         to_regclass($1) AND a.attname = c.name AND a.attnum > 0 AND NOT a.attisdropped"
    };
}

/// The table's verification: whether the relation `$1` names exists, and the declared type of
/// each mapped column `$2` names.
const TABLE_LOOKUP_SQL: &str = concat!(
    "SELECT to_regclass($1) IS NOT NULL, (",
    column_types_sql!(),
    ")"
);

/// The parameters every insert binds before its arrays: the table, its mapped columns and the
/// types the insert assumes they have.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the self-checking insert's check reads the table as $1, its mapped columns as \
                  $2 and the types it assumes as $3, so its arrays start at $4"
    )
)]
const GUARD_PARAMETERS: usize = 3;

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
            Some(code) => format!("Postgres rejected record with SQLSTATE {code}"),
            None => "Postgres rejected record".to_string(),
        }
    }

    /// The emitter's failure for `report`, a write to `table`, which keeps the server's SQLSTATE
    /// where the server answered, so a write the emitter gives up on names it as
    /// `error.external_code`.
    ///
    /// A SQLSTATE the emitter declares a misconfiguration fails the write as one, which its host
    /// shows and retries at the retry policy's maximum delay; every other failure is transient. An
    /// answer that the table itself is gone keeps the table beneath, by its declared name.
    fn into_report(report: Report<Self>, table: &PostgresTableName) -> Report<EmitterWriteError> {
        let code = Self::failure_code(&report);
        let reason = match report.current_context() {
            Self::Server { code } => {
                let code = code.as_deref().unwrap_or("unknown");
                Some(format!("Postgres request failed with SQLSTATE {code}"))
            }
            Self::Execute(_) => Some("Postgres request failed with SQLSTATE unknown".to_string()),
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
                connector: POSTGRES,
            },
            // A row's refusal ends no write: the insert isolates its rows instead.
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish {
                    connector: POSTGRES,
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
    /// The policy `config` declares, each value held to its rule again before the pool opens.
    fn read(config: &[ClientConfigEntry]) -> EmitterStartResult<Self> {
        let invalid = || EmitterOpenError::InvalidConfiguration {
            connector: POSTGRES,
        };
        let effective = ConnectorKind::Postgres
            .client()
            .assured("the Postgres connector declares a configured client")
            .config
            .effective_entries(config);
        let checkout = ConfiguredDeadline::pool_acquire(&effective)
            .change_context_lazy(invalid)?
            .assured("the effective configuration supplies every defaulted key");
        let test_before_acquire =
            optional_bool_client_config_value(&effective, "pool_test_before_acquire")
                .change_context_lazy(invalid)?
                .assured("the effective configuration supplies every defaulted key");
        let idle =
            Self::lifetime(&effective, "pool_idle_timeout_ms").change_context_lazy(invalid)?;
        let maximum =
            Self::lifetime(&effective, "pool_max_lifetime_ms").change_context_lazy(invalid)?;
        Ok(Self {
            checkout,
            idle,
            maximum,
            test_before_acquire,
        })
    }

    /// The lifetime the declared key `name` sets in `effective`, held to the rule of its value.
    fn lifetime(
        effective: &[ClientConfigEntry],
        name: &'static str,
    ) -> Result<Duration, Report<ClientConfigError>> {
        let value = optional_client_config_value(effective, name)
            .assured("the effective configuration supplies every defaulted key");
        let lifetime = ClientDeadline::parse(value)
            .change_context(ClientConfigError::InvalidDeadline { key: name })?;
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
    /// describes, retiring them within the same maximum.
    pub async fn open(
        config: &[ClientConfigEntry],
        bounds: ClientPoolBounds,
    ) -> EmitterStartResult<Self> {
        let Some(addr) = optional_client_config_value(config, "addr") else {
            return Err(Report::new(EmitterOpenError::InvalidConfiguration {
                connector: POSTGRES,
            })
            .attach_printable("missing Postgres client config key 'addr'"));
        };
        let PostgresConnectionOptions { driver, statement } = connect_options(addr, config)?;
        let policy = PostgresPoolPolicy::read(config)?;
        let opened = policy.pool_options(bounds).connect_with(driver).await;
        match opened {
            Ok(connections) => Ok(Self {
                connections,
                places: ClientPlaces::new(bounds.maximum()),
                checkout: policy.checkout,
                statement,
            }),
            Err(source) => {
                let failed = if refuses_setup(&source) {
                    EmitterOpenError::DestinationMisconfigured {
                        connector: POSTGRES,
                    }
                } else {
                    EmitterOpenError::Initialize {
                        connector: POSTGRES,
                    }
                };
                Err(checkout_failure(source, policy.checkout, failed))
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
                        connector: POSTGRES,
                    }
                } else {
                    EmitterWriteError::NotInitialized {
                        connector: POSTGRES,
                    }
                };
                Err(checkout_failure(source, self.checkout, failed))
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
    config: &[ClientConfigEntry],
) -> EmitterStartResult<PostgresConnectionOptions> {
    let invalid = |reason: String| {
        Report::new(EmitterOpenError::InvalidConfiguration {
            connector: POSTGRES,
        })
        .attach_printable(reason)
    };
    let url = Url::parse(addr).map_err(|source| invalid(format!("invalid addr: {source}")))?;
    if url.scheme() != "postgres" && url.scheme() != "postgresql" {
        return Err(invalid(format!(
            "addr must be a postgres:// or postgresql:// URL, found '{}'",
            url.scheme()
        )));
    }
    let mut options: PgConnectOptions = addr
        .parse()
        .map_err(|source| invalid(format!("invalid addr: {source}")))?;

    let ssl_mode = PostgresSslMode::of_address(&url).change_context(
        EmitterOpenError::InvalidConfiguration {
            connector: POSTGRES,
        },
    )?;
    let verify_full = ssl_mode == PostgresSslMode::VerifyFull;
    let driver_mode = match ssl_mode {
        PostgresSslMode::Disable => PgSslMode::Disable,
        PostgresSslMode::VerifyFull => PgSslMode::VerifyFull,
    };
    options = options.ssl_mode(driver_mode);

    let tls = client_tls_paths(config);
    if !tls.is_empty() && !verify_full {
        return Err(invalid(
            "TLS files require sslmode=verify-full on the client addr".to_string(),
        ));
    }
    match (&tls.cert_file, &tls.key_file) {
        (Some(cert_file), Some(key_file)) => {
            options = options.ssl_client_cert(cert_file).ssl_client_key(key_file);
        }
        (None, None) => {}
        _ => {
            return Err(invalid(
                "TLS client authentication requires both 'tls_cert_file' and 'tls_key_file'"
                    .to_string(),
            ));
        }
    }
    if let Some(ca_file) = &tls.ca_file {
        options = options.ssl_root_cert(ca_file);
    }
    let statement = PostgresStatementDeadline::read(config).change_context(
        EmitterOpenError::InvalidConfiguration {
            connector: POSTGRES,
        },
    )?;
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
            conflict_action,
            batch,
        } = config;
        let pool = host
            .pool::<PostgresPool>()
            .change_context(EmitterOpenError::Initialize {
                connector: POSTGRES,
            })?;
        Ok(Self {
            connections: Box::new(pool),
            table,
            columns,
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
    async fn look_up_table(&self) -> Result<Vec<String>, Report<EntityVerificationError>> {
        let mut connection = match self.connections.connection().await {
            Ok(connection) => connection,
            Err(failure) => return Err(self.undecided_lookup(failure)),
        };
        let statement = connection.statement;
        let reading = sqlx::query(TABLE_LOOKUP_SQL)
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
        let types: Option<Vec<Option<String>>> = match row.try_get(1) {
            Ok(types) => types,
            Err(error) => {
                let failure = Report::new(error).change_context(PostgresLookupError::Request);
                return Err(self.undecided_lookup(failure));
            }
        };
        TableLookup { exists, types }.column_types(&self.table, &self.columns)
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

    /// The self-checking insert of `columns`, whose declared types are `column_types`, in the same
    /// order.
    ///
    /// It binds the table, its mapped columns and those types as its first three parameters, then
    /// one text array per mapped column however many rows the insert carries, and casts each text
    /// to its column's type. It stores its rows only while every mapped column still has the type
    /// it casts to: Postgres reads the columns' types again within the same statement, under the
    /// same snapshot as the insert, so an insert that finds a type changed stores nothing, and its
    /// answer is always the types the columns have.
    fn insert_sql(
        &self,
        columns: &[String],
        column_types: &[String],
    ) -> EmitterWriteResult<String> {
        let mut arrays = Vec::with_capacity(columns.len());
        for index in 1..=columns.len() {
            let parameter = index
                .checked_add(GUARD_PARAMETERS)
                .assured("a write maps far fewer columns than a usize counts");
            arrays.push(format!("${parameter}::text[]"));
        }
        let param_refs = arrays.join(", ");
        let unnest_columns = columns
            .iter()
            .map(|column| Self::quote_ident(column))
            .collect::<Vec<_>>()
            .join(", ");
        let select_columns = columns
            .iter()
            .zip(column_types.iter())
            .map(|(column, ty)| format!("t.{}::{}", Self::quote_ident(column), ty))
            .collect::<Vec<_>>()
            .join(", ");
        let insert_columns = unnest_columns.clone();
        let conflict_clause = Self::conflict_clause(columns, &self.conflict_action)
            .map_err(|error| PostgresWriteError::into_report(error, &self.table))?;
        // A table name the emitter accepts holds no space, so no table it inserts into is named by
        // the query of the columns' types, which an insert names before its own target.
        Ok(format!(
            "WITH \"column types\"(types) AS ({}), written AS (INSERT INTO {} ({insert_columns}) \
             SELECT {select_columns} FROM unnest({param_refs}) AS t({unnest_columns}) WHERE \
             (SELECT types FROM \"column types\") IS NOT DISTINCT FROM \
             $3::text[]{conflict_clause}) SELECT types FROM \"column types\"",
            column_types_sql!(),
            self.table_sql(),
        ))
    }

    /// The insert every write runs while the table's mapped columns have `column_types`, with the
    /// parameters its check binds.
    fn insert_statement(&self, column_types: Vec<String>) -> EmitterWriteResult<InsertStatement> {
        let sql = self.insert_sql(&self.columns, &column_types)?;
        Ok(InsertStatement::new(
            sql,
            self.table_sql(),
            &self.columns,
            column_types,
        ))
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
        inserts: &UnnestInserts,
        members: Range<usize>,
    ) -> error_stack::Result<InsertAnswer, PostgresWriteError> {
        // Every value is a bound parameter and every identifier went through `quote_ident`, so the
        // only things interpolated into this statement are quoted names, the types the table's
        // lookup returned and positional placeholders.
        let mut query = sqlx::query(AssertSqlSafe(inserts.statement.sql.as_str()))
            .bind(inserts.statement.table.as_str())
            .bind(self.columns.as_slice())
            .bind(inserts.statement.column_types.as_slice());
        for column in &inserts.columns {
            let texts = column
                .get(members.clone())
                .assured("an insert carries rows of the write whose texts were bound");
            query = query.bind(texts);
        }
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
        let current: Option<Vec<Option<String>>> = row
            .try_get(0)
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
        inserts: &UnnestInserts,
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
        let members = rows.members();
        let mut outcome = PerRecordOutcome::with_capacity(members.len());
        let mut carriers = Vec::with_capacity(rows.carriers.len());
        for carrier in &rows.carriers {
            match MappedTextColumns::new(carrier.batch, rows.target_columns) {
                Ok(columns) => carriers.push(columns),
                Err(error) => {
                    outcome.fail(
                        Report::new(EmitterWriteError::Publish {
                            connector: POSTGRES,
                        })
                        .attach_printable(error.to_string()),
                    );
                    return outcome;
                }
            }
        }
        let Some(column_types) = self.column_types.clone() else {
            let unverified = Report::new(PostgresWriteError::Unverified);
            outcome.fail(PostgresWriteError::into_report(unverified, &self.table));
            return outcome;
        };
        let statement = match self.insert_statement(column_types) {
            Ok(statement) => statement,
            Err(error) => {
                outcome.fail(error);
                return outcome;
            }
        };
        let mut inserts =
            UnnestInserts::bind(statement, &carriers, &members, rows.target_columns.len());
        // The first row of the write with no answer yet, from which a write the table's changed
        // column types interrupted is divided again.
        let mut first = 0;
        let mut retyped = false;
        'write: while first < members.len() {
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
                            MEASURED_REQUEST,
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
                        &members,
                        &mut outcome,
                    )
                    .await;
                match written {
                    Ok(WriteProgress::Answered) => {}
                    Ok(WriteProgress::Retyped {
                        first: unanswered,
                        column_types,
                    }) => {
                        if retyped {
                            self.column_types = Some(column_types);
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
                        let statement = match self.insert_statement(column_types.clone()) {
                            Ok(statement) => statement,
                            Err(error) => {
                                outcome.fail(error);
                                return outcome;
                            }
                        };
                        self.column_types = Some(column_types);
                        inserts.statement = statement;
                        first = unanswered;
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
            rows = members.len(),
            "emitter published postgres rows"
        );
        outcome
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

/// What Postgres answered an insert that ran: that it stored its rows with the column types it
/// assumed, or that the table's mapped columns have other types now, which it names.
#[derive(Debug, PartialEq, Eq)]
enum InsertAnswer {
    Ran,
    Retyped { column_types: Vec<String> },
}

impl InsertAnswer {
    /// The answer the insert's check of `current` types gives, which `assumed` were.
    fn of(
        current: Option<Vec<Option<String>>>,
        assumed: &[String],
    ) -> error_stack::Result<Self, PostgresWriteError> {
        let Some(current) = current else {
            return Err(Report::new(PostgresWriteError::ColumnGone));
        };
        if current.len() != assumed.len() {
            return Err(Report::new(PostgresWriteError::ColumnGone));
        }
        let mut column_types = Vec::with_capacity(current.len());
        for ty in current {
            let Some(ty) = ty else {
                return Err(Report::new(PostgresWriteError::ColumnGone));
            };
            column_types.push(ty);
        }
        if column_types == assumed {
            Ok(Self::Ran)
        } else {
            Ok(Self::Retyped { column_types })
        }
    }
}

/// How far the inserts of one run of rows got.
enum WriteProgress {
    /// Every row of the run has its answer.
    Answered,
    /// The rows from `first` on have no answer yet, because the table's mapped columns have other
    /// types than the insert assumed: `column_types`, which the rest is written with.
    Retyped {
        first: usize,
        column_types: Vec<String>,
    },
}

/// What the table's lookup answered: whether the relation exists, and the declared type of each
/// mapped column it has, in their order, `None` for one it does not have.
struct TableLookup {
    exists: bool,
    types: Option<Vec<Option<String>>>,
}

impl TableLookup {
    /// The declared type of every one of `columns` of `table`, or the table, or the first of the
    /// columns, that the lookup found missing.
    fn column_types(
        self,
        table: &PostgresTableName,
        columns: &[String],
    ) -> Result<Vec<String>, Report<EntityVerificationError>> {
        if !self.exists {
            return Err(Report::new(EntityVerificationError::Missing(
                MissingExternalEntity {
                    kind: TABLE,
                    name: table.as_str().to_string(),
                },
            )));
        }
        // `array_agg` answers NULL only when it aggregates no row, which is no mapped column.
        let types = self.types.unwrap_or_default();
        if types.len() != columns.len() {
            return Err(Report::new(PostgresLookupError::Shape {
                mapped: columns.len(),
                found: types.len(),
            })
            .change_context(EntityVerificationError::Unavailable {
                kind: TABLE,
                name: table.as_str().to_string(),
            }));
        }
        let mut column_types = Vec::with_capacity(types.len());
        for (column, ty) in columns.iter().zip(types) {
            match ty {
                Some(ty) => column_types.push(ty),
                None => {
                    return Err(Report::new(EntityVerificationError::Missing(
                        MissingExternalEntity {
                            kind: COLUMN,
                            name: format!("{}.{column}", table.as_str()),
                        },
                    )));
                }
            }
        }
        Ok(column_types)
    }
}

/// The insert a write runs, and what its check binds before the arrays: the table, its mapped
/// columns and the types the insert assumes they have.
struct InsertStatement {
    sql: String,
    /// The table as the statement names it, which the check looks its columns up by.
    table: String,
    /// The declared type of each mapped column the insert casts to and checks.
    column_types: Vec<String>,
    /// The bytes the check's three parameters add to every insert, as the extended-query protocol
    /// encodes them: the table's name, then the mapped columns and their types as text arrays.
    guard_bytes: u64,
}

impl InsertStatement {
    fn new(sql: String, table: String, columns: &[String], column_types: Vec<String>) -> Self {
        let table_bytes = u64::try_from(table.len())
            .assured("Nervix builds for 64-bit targets only, where u64 holds usize");
        let named = table_bytes
            .checked_add(UnnestInserts::array_bytes(columns))
            .assured("the names of a table and its mapped columns are held in memory");
        let guard_bytes = named
            .checked_add(UnnestInserts::array_bytes(&column_types))
            .assured("the names and types of a table's mapped columns are held in memory");
        Self {
            sql,
            table,
            column_types,
            guard_bytes,
        }
    }
}

/// The inserts of one write: the one `unnest` statement they all execute, the text every mapped
/// column binds for each of the write's rows, and the size those texts add to an insert.
struct UnnestInserts {
    statement: InsertStatement,
    /// One text per row for each mapped column, in the order the write carries its rows.
    columns: Vec<Vec<Option<String>>>,
    /// The bytes the elements of the first `n + 1` rows add to the arrays an insert binds, for
    /// each `n`.
    element_ends: Vec<u64>,
}

impl UnnestInserts {
    fn bind(
        statement: InsertStatement,
        carriers: &[MappedTextColumns<'_>],
        members: &[MappedEmitterMember],
        column_count: usize,
    ) -> Self {
        let mut columns = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            columns.push(Vec::with_capacity(members.len()));
        }
        let mut element_ends = Vec::with_capacity(members.len());
        let mut elements = 0_u64;
        for member in members {
            let mapped = carriers
                .get(member.carrier)
                .assured("every carrier of the write was mapped before its rows were bound");
            for (column, values) in columns.iter_mut().zip(&mapped.values) {
                let text = values.text(member.row);
                elements = elements
                    .checked_add(Self::element_bytes(text.as_deref()))
                    .assured("the texts one write binds are held in memory");
                column.push(text);
            }
            element_ends.push(elements);
        }
        Self {
            statement,
            columns,
            element_ends,
        }
    }

    /// The bytes a text array of `texts` binds as, as the extended-query protocol encodes it: the
    /// array header, then a length word and the text for each element.
    fn array_bytes(texts: &[String]) -> u64 {
        let mut bytes = ARRAY_HEADER_BYTES;
        for text in texts {
            bytes = bytes
                .checked_add(Self::element_bytes(Some(text)))
                .assured("the texts one array binds are held in memory");
        }
        bytes
    }

    /// The bytes one element adds to a text array as the extended-query protocol encodes it: a
    /// length word, then the text, or the length word alone for a NULL.
    fn element_bytes(text: Option<&str>) -> u64 {
        let text_bytes = match text {
            Some(text) => u64::try_from(text.len())
                .assured("Nervix builds for 64-bit targets only, where u64 holds usize"),
            None => 0,
        };
        ELEMENT_LENGTH_BYTES
            .checked_add(text_bytes)
            .assured("one text this node holds in memory")
    }

    /// The exact size an insert of `members` is measured at: its statement text, the parameters
    /// its check binds and every array it binds, each as the extended-query protocol encodes it.
    /// The protocol messages around them, such as each parameter's own length word, are framing
    /// outside the measure.
    fn measure(&self, members: Range<usize>) -> u64 {
        let start = match members.start.checked_sub(1) {
            Some(previous) => *self
                .element_ends
                .get(previous)
                .assured("an insert starts at a row the write bound"),
            None => 0,
        };
        let last = members
            .end
            .checked_sub(1)
            .assured("an insert carries at least one row");
        let end = *self
            .element_ends
            .get(last)
            .assured("an insert ends at a row the write bound");
        let elements = end
            .checked_sub(start)
            .assured("the running size of later rows is at least that of earlier ones");
        let arrays = u64::try_from(self.columns.len())
            .assured("Nervix builds for 64-bit targets only, where u64 holds usize")
            .checked_mul(ARRAY_HEADER_BYTES)
            .assured("an insert binds one array per mapped column");
        let statement = u64::try_from(self.statement.sql.len())
            .assured("Nervix builds for 64-bit targets only, where u64 holds usize");
        let checked = statement
            .checked_add(self.statement.guard_bytes)
            .assured("the statement and the parameters of its check are held in memory");
        let framed = checked.checked_add(arrays).assured(
            "the statement, parameters and array headers of one insert are held in memory",
        );
        framed
            .checked_add(elements)
            .assured("every term measures bytes this node holds in memory")
    }
}

/// A mapped column this emitter cannot bind, named with the exact type it carries.
#[derive(Debug, thiserror::Error)]
#[error("Postgres VALUES column '{column}' has unsupported exact type {data_type}")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "unsupported mapped columns produce definitive semantic record rejections"
    )
)]
struct UnsupportedMappedColumn {
    column: String,
    data_type: arrow_schema::DataType,
}

/// The mapped columns of one batch, downcast once so every row binds from the column that holds it.
struct MappedTextColumns<'a> {
    values: Vec<MappedTextColumn<'a>>,
}

impl<'a> MappedTextColumns<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and PostgreSQL driver preparation own their effects"
        )
    )]
    fn new(
        batch: &'a RecordBatch,
        target_columns: &[String],
    ) -> Result<Self, UnsupportedMappedColumn> {
        let mut values = Vec::with_capacity(target_columns.len());
        for (index, column) in target_columns.iter().enumerate() {
            let array = batch.column(index);
            let mapped = MappedTextColumn::new(array).ok_or_else(|| UnsupportedMappedColumn {
                column: column.clone(),
                data_type: array.data_type().clone(),
            })?;
            values.push(mapped);
        }
        Ok(Self { values })
    }
}

/// One mapped column, held as the typed Arrow array it arrived in.
enum MappedTextColumn<'a> {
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
    /// Octets, bound in the hex format a `bytea` column reads back as those octets.
    Bytes(&'a BinaryArray),
    Datetime(&'a TimestampNanosecondArray),
    List {
        offsets: &'a ListArray,
        elements: Box<MappedTextColumn<'a>>,
    },
    /// A fixed-size array, such as an array literal, whose rows all hold the same element count.
    FixedList {
        list: &'a FixedSizeListArray,
        elements: Box<MappedTextColumn<'a>>,
    },
}

impl<'a> MappedTextColumn<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "external Arrow access and PostgreSQL driver preparation own their effects"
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

    /// The text this row binds as, which the insert casts to the column's declared type.
    fn text(&self, row: usize) -> Option<String> {
        if self.is_null(row) {
            return None;
        }
        let text = match self {
            Self::Bool(values) => values.value(row).to_string(),
            Self::U8(values) => values.value(row).to_string(),
            Self::I8(values) => values.value(row).to_string(),
            Self::U16(values) => values.value(row).to_string(),
            Self::I16(values) => values.value(row).to_string(),
            Self::U32(values) => values.value(row).to_string(),
            Self::I32(values) => values.value(row).to_string(),
            Self::U64(values) => values.value(row).to_string(),
            Self::I64(values) => values.value(row).to_string(),
            // A float binds in the shortest form that reads back as the same value, and a
            // non-finite one as the word a Postgres float column reads it from.
            Self::F32(values) => float_text(f64::from(values.value(row))),
            Self::F64(values) => float_text(values.value(row)),
            Self::String(values) => values.value(row).to_string(),
            Self::Bytes(values) => format!("\\x{}", faster_hex::hex_string(values.value(row))),
            Self::Datetime(values) => DateTime::from_timestamp_nanos(values.value(row))
                .fixed_offset()
                .to_rfc3339(),
            // A list binds as the JSON text of its elements, which is what a JSON column reads.
            Self::List { .. } | Self::FixedList { .. } => self.json_value(row).to_string(),
        };
        Some(text)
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

/// The text a Postgres float column reads `value` from: the shortest decimal text that reads back
/// as the same value, or `NaN`, `Infinity` or `-Infinity`, the words Postgres spells a non-finite
/// float with.
fn float_text(value: f64) -> String {
    let Some(number) = serde_json::Number::from_f64(value) else {
        if value.is_nan() {
            return "NaN".to_owned();
        }
        if value.is_sign_negative() {
            return "-Infinity".to_owned();
        }
        return "Infinity".to_owned();
    };
    number.to_string()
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
