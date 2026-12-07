//! ClickHouse table emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The plan a ClickHouse table emitter opens from, and reading its client's entries
//!   once, as it opens, into the one ClickHouse client it inserts through: the address, user,
//!   password and database, the request timeout of every insert, the TCP keep-alive and pool idle
//!   intervals, and the HTTP connector every connection of the client is made through, with TLS
//!   where the client names TLS files. The `JSONEachRow` line of each mapped row, encoded once; the
//!   exact body each insert carries, measured for the contract's division of a write under the
//!   emitter's `BATCH` limits; the insert statement, which names every mapped column so that
//!   ClickHouse refuses a column its table lacks rather than dropping the value; re-executing a
//!   refused insert one row at a time; verifying with `EXISTS TABLE` that the table exists before
//!   the emitter first writes, and again after an answer that says it is gone; and reading what
//!   ClickHouse's answer means from the exception it names, by the outcomes the entity declares,
//!   keeping none of the answer's text, which can quote a row. If an insert loses its result after
//!   its upload starts, it reports that insert's rows to the host.
//! - **Depends on.** The connector contract's row emitter, host handle, division of a write into
//!   requests, deadlines, reading of client entries and shared Rustls client configuration; the
//!   node's DNS resolver and outward TLS policy and the recorders of prepared payloads, which the
//!   host handle hands over; vocabulary values; the shared columnar JSON writer, which reads the
//!   mapped rows' Arrow columns for it; the primitives boundary's cooperative budget and instants;
//!   and `async-trait`, `bytes`, `error-stack`, `thiserror`, `tracing`, the `clickhouse` driver,
//!   `hyper-util`'s legacy client and HTTP connector with their Tokio executor and timer, and
//!   `hyper-rustls`.
//! - **Must not know.** How a name is looked up or which algorithms a handshake may use, the
//!   cadence the host publishes on or what it makes of a failed write, runtime batches, relays,
//!   branches, schedules, registry state, or another connector implementation.
//!
//! Current boundary violations:
//!
//! - Opening an emitter whose client names TLS files reads them, and the host's trust store, with
//!   blocking file I/O on the host's asynchronous task. The connector contract gives such work to
//!   the node's bounded executor.
//!
//! # Connections
//!
//! The client makes every connection through Hyper's `HttpConnector` with the node resolver as its
//! DNS service, so each new connection resolves the host of `addr` again, tries the answers in
//! order, and dials a literal address as written. The request keeps `addr` as its URL and
//! authority, and a TLS client verifies the server certificate against that host whichever address
//! accepted the connection. The insert's request timeout covers the connection, lookup included,
//! because the driver makes it while the insert waits for its result.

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
        dns,
        metrics,
        pool,
        tls_policy,
        reason = "the ClickHouse table emitter dials through its node's resolver under the node's \
                  outward TLS policy and records the insert bodies it prepares"
    )
)]

use std::{ops::Range, time::Duration};

use ::clickhouse::{
    Client as ClickHouseClient, error::Error as ClickHouseError, insert_formatted::UploadStatus,
    sql::Identifier,
};
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use hyper_util::{
    client::legacy::{Client as HyperClient, connect::HttpConnector},
    rt::{TokioExecutor as HyperTokioExecutor, TokioTimer as HyperTokioTimer},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_columnar_json::{
    BytesEncoding, FieldNulls, Float32Encoding, JsonColumnSpec, JsonColumns, JsonWriteError,
    NestedNulls,
};
use nervix_connector::{
    ClientPlaces, ConfiguredDeadline, EmitterFinish, EmitterFinishResult, EmitterHost,
    EmitterLifecycle, EmitterOpenError, EmitterRecordPosition, EmitterStartResult,
    EmitterWriteError, EntityVerification, EntityVerificationError, MappedEmitterMember,
    MappedEmitterRows, MeasuredRequest, MissingExternalEntity, PerRecordOutcome, PooledClientLease,
    RejectedEmitterMember, RowEmitter, RowRequest, RowRequestLimits, RustlsClientConfigProvider,
    client_config_value, optional_client_config_value,
};
use nervix_dns::{DnsLookupError, DnsResolver};
use nervix_models::{
    CLICKHOUSE_EXCEPTION_NAMES, CLICKHOUSE_PAYLOAD_TOO_LARGE, CLICKHOUSE_REQUEST_ENTITY_TOO_LARGE,
    ClickHouseTableName, ClientConfigEntry, ClientDeadline, ConnectorKind, ConnectorOutcome,
    EmitterBatchPolicy, ExternalErrorCode, ExternalResponseCode, Timestamp,
};
use nervix_primitives::time::Instant;
use tracing::{debug, trace};

const CLICKHOUSE: &str = "clickhouse";
/// What `MAX SIZE` measures on a ClickHouse write, which an oversized row's rejection names.
const MEASURED_REQUEST: &str = "ClickHouse JSONEachRow body";

/// What one ClickHouse emitter inserts through, from its typed emitter plan.
///
/// The node resolver every connection of the client resolves the host of `addr` through, and the
/// outward TLS policy its handshakes take, reach the emitter through its host handle.
pub struct ClickHouseTableEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub table: ClickHouseTableName,
    /// The emitter's `BATCH` limits, which bound the rows and the body bytes of every insert.
    pub batch: EmitterBatchPolicy,
}

/// The ClickHouse emitter, which encodes each mapped row as one `JSONEachRow` line.
pub struct ClickHouseTableEmitter {
    host: EmitterHost,
    places: Option<PooledClientLease<ClientPlaces>>,
    client: ClickHouseClient,
    request_timeout: Duration,
    table: ClickHouseTableName,
    /// The database the client names for an unqualified table, which a lookup reports missing when
    /// ClickHouse says it does not exist.
    database: Option<String>,
    limits: RowRequestLimits,
    /// Whether the emitter confirmed that its table exists since it opened, or since an answer said
    /// the table is gone.
    verified: bool,
}

/// Why the lookup of the emitter's table answered nothing it can keep.
#[derive(Debug, thiserror::Error)]
enum ClickHouseLookupError {
    /// ClickHouse answered with an exception the entity declares, by its name; the answer's text
    /// is not kept.
    #[error("ClickHouse answered {exception}")]
    Answered { exception: &'static str },
    /// ClickHouse answered with an exception the entity declares nothing for.
    #[error("ClickHouse answered with an exception the emitter declares no outcome for")]
    Undeclared,
    /// The request failed without an answer; the driver's cause is beneath.
    #[error("the lookup of the ClickHouse table failed")]
    Request,
    /// ClickHouse did not answer within the client's `timeout_ms`.
    #[error("the lookup of the ClickHouse table got no answer within timeout_ms ({timeout:?})")]
    DeadlineElapsed { timeout: Duration },
}

/// The kind a missing table is reported as, beside the name its emitter declares for it.
const TABLE: &str = "table";

/// The kind a missing database is reported as, beside the name its client declares for it.
const DATABASE: &str = "database";

#[derive(Debug, thiserror::Error)]
enum ClickHouseWriteError {
    #[error("ClickHouse rejected an insert")]
    Response { answer: Option<DeclaredAnswer> },
    #[error("ClickHouse insert failed")]
    Driver(#[source] ClickHouseError),
}

/// The HTTP client took the insert's body for upload before the connection or result was lost.
#[derive(Debug, thiserror::Error)]
#[error("ClickHouse did not confirm the insert after its upload started")]
struct UnconfirmedInsert;

/// One answer the entity declares in [`CLICKHOUSE_EXCEPTION_NAMES`], as ClickHouse's answer to a
/// request named it, and what it means for the request's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DeclaredAnswer {
    /// The declared text the answer carries: an exception's name in parentheses, or the HTTP
    /// interface's refusal of a body larger than it accepts.
    text: &'static str,
    outcome: ConnectorOutcome,
}

impl DeclaredAnswer {
    /// The declared answer `response` names: of the declared texts it carries, the one it carries
    /// last. ClickHouse names its exception after its message, and the message can quote the
    /// refused row, whose values can spell another exception's name.
    fn of(response: &str) -> Option<Self> {
        let mut named: Option<(usize, Self)> = None;
        for declared in CLICKHOUSE_EXCEPTION_NAMES.outcomes {
            let ExternalResponseCode::Text(text) = declared.answer else {
                continue;
            };
            let Some(position) = response.rfind(text) else {
                continue;
            };
            let later = match named {
                Some((earlier, _)) => position > earlier,
                None => true,
            };
            if later {
                named = Some((
                    position,
                    Self {
                        text,
                        outcome: declared.outcome,
                    },
                ));
            }
        }
        named.map(|(_, answer)| answer)
    }

    /// Whether this is the HTTP interface's refusal of a body larger than it accepts, which names
    /// no ClickHouse exception.
    fn is_payload_too_large(self) -> bool {
        self.text == CLICKHOUSE_PAYLOAD_TOO_LARGE
            || self.text == CLICKHOUSE_REQUEST_ENTITY_TOO_LARGE
    }

    /// The exception ClickHouse answered with, by the name it documents it under, and none for the
    /// HTTP interface's own refusal.
    fn exception(self) -> Option<&'static str> {
        let inner = self.text.strip_prefix('(')?;
        inner.strip_suffix(')')
    }

    /// The name a rejection or a failure reports the answer by.
    fn name(self) -> &'static str {
        match self.exception() {
            Some(exception) => exception,
            None => "PAYLOAD_TOO_LARGE",
        }
    }

    /// The exception as `error.external_code` holds it.
    fn external_code(self) -> Option<ExternalErrorCode> {
        ExternalErrorCode::new(self.exception()?)
    }

    /// Whether the answer says the table the emitter writes to is gone: its table, or the database
    /// that holds it, does not exist.
    fn names_missing_table(self) -> bool {
        matches!(self.exception(), Some("UNKNOWN_TABLE" | "UNKNOWN_DATABASE"))
    }
}

impl ClickHouseWriteError {
    fn report(error: ClickHouseError) -> Report<Self> {
        // ClickHouse may quote a rejected row in BadResponse. Keep only its safe classification.
        let failure = match error {
            ClickHouseError::BadResponse(response) => Self::Response {
                answer: DeclaredAnswer::of(&response),
            },
            error => Self::Driver(error),
        };
        if let Some(lookup) = failure.lookup_failure().cloned() {
            Report::new(lookup).change_context(failure)
        } else {
            Report::new(failure)
        }
    }

    /// The declared answer ClickHouse gave, where it answered with one.
    fn answer(&self) -> Option<DeclaredAnswer> {
        match self {
            Self::Response { answer } => *answer,
            Self::Driver(_) => None,
        }
    }

    /// What the failure means for the insert's rows, as the entity declares it; transient where
    /// ClickHouse's answer names nothing it declares, or ClickHouse did not answer.
    fn outcome(&self) -> ConnectorOutcome {
        match self.answer() {
            Some(answer) => answer.outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    fn record_refusal(&self) -> Option<DeclaredAnswer> {
        let answer = self.answer()?;
        match answer.outcome {
            ConnectorOutcome::RecordRejection => Some(answer),
            ConnectorOutcome::Transient | ConnectorOutcome::Misconfiguration => None,
        }
    }

    fn is_record_error(&self) -> bool {
        self.record_refusal().is_some()
    }

    /// Whether the failure says the emitter's table is gone, so the emitter verifies it again
    /// before it writes more.
    fn names_missing_table(&self) -> bool {
        match self.answer() {
            Some(answer) => answer.names_missing_table(),
            None => false,
        }
    }

    fn record_reason(&self) -> String {
        match self.record_refusal() {
            Some(refusal) => format!("ClickHouse rejected record with {}", refusal.name()),
            None => "ClickHouse rejected record".to_string(),
        }
    }

    /// The rejection of the row this record error refused, carrying the exception ClickHouse
    /// refused it with as `error.external_code`. A request larger than the HTTP interface accepts
    /// is over the destination's limit.
    fn record_rejection(
        &self,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        let refusal = self.record_refusal();
        let mut external_code = None;
        let mut payload_too_large = false;
        if let Some(refusal) = refusal {
            external_code = refusal.external_code();
            payload_too_large = refusal.is_payload_too_large();
        }
        if payload_too_large {
            return RejectedEmitterMember::over_destination_limit(
                position,
                occurred_at,
                self.record_reason(),
                external_code,
            );
        }
        RejectedEmitterMember::external(position, occurred_at, self.record_reason(), external_code)
    }

    /// The failed lookup of the ClickHouse host, when resolving it is what failed the request.
    fn lookup_failure(&self) -> Option<&DnsLookupError> {
        let Self::Driver(ClickHouseError::Network(error)) = self else {
            return None;
        };
        DnsLookupError::find_in(error.as_ref())
    }

    /// The request's transport failure, described by the error and every cause under it.
    ///
    /// Those causes describe the connection, never a row, and carry no credentials. A response from
    /// ClickHouse is not described this way, because its text can repeat values of the rows.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "formats the typed external ClickHouse transport cause")
    )]
    fn transport_failure(&self) -> Option<String> {
        let Self::Driver(ClickHouseError::Network(error)) = self else {
            return None;
        };
        let mut description = error.to_string();
        let mut cause = error.source();
        while let Some(current) = cause {
            description.push_str(": ");
            description.push_str(&current.to_string());
            cause = current.source();
        }
        Some(description)
    }

    /// The emitter's failure for `report`, a write to `table`, which keeps the exception
    /// ClickHouse answered with where it declares one, so a write the emitter gives up on names it
    /// as `error.external_code`.
    ///
    /// An answer the entity declares a misconfiguration fails the write as one, which its host
    /// shows and retries at the retry policy's maximum delay; every other failure is transient. An
    /// answer that the table is gone keeps the table beneath, by its declared name.
    fn into_report(report: Report<Self>, table: &ClickHouseTableName) -> Report<EmitterWriteError> {
        let error = report.current_context();
        let failed = match error.outcome() {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: CLICKHOUSE,
            },
            // A row's refusal ends no write: the insert isolates its rows instead.
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish {
                    connector: CLICKHOUSE,
                }
            }
        };
        if let Some(lookup) = error.lookup_failure() {
            let reason = format!("ClickHouse insert request failed: {lookup}");
            return report.change_context(failed).attach_printable(reason);
        }
        let answer = error.answer();
        let reason = if let Some(answer) = answer {
            format!("ClickHouse insert request failed with {}", answer.name())
        } else if let Some(transport) = error.transport_failure() {
            format!("ClickHouse insert request failed: {transport}")
        } else {
            "ClickHouse insert request failed".to_string()
        };
        let mut code = None;
        if let Some(answer) = answer {
            code = answer.external_code();
        }
        let mut failure = if error.names_missing_table() {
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
            failure = failure.attach(code);
        }
        failure.attach_printable(reason)
    }
}

/// The `JSONEachRow` lines of one write's rows, each followed by its newline, in the order the
/// write carries its rows.
///
/// Every line is encoded once. An insert's body is the lines of its rows exactly as they sit here,
/// so the size a candidate is measured at is the size of the body that is sent.
struct EncodedLines {
    body: Bytes,
    /// Where each row's line ends in `body`, its newline included.
    ends: Vec<usize>,
}

impl EncodedLines {
    fn encode(
        carriers: &[JsonColumns<'_>],
        members: &[MappedEmitterMember],
    ) -> error_stack::Result<Self, JsonWriteError> {
        let mut body = Vec::new();
        let mut ends = Vec::with_capacity(members.len());
        for member in members {
            let columns = carriers
                .get(member.carrier)
                .assured("every carrier of the write was mapped before its rows were encoded");
            columns.write_row(member.row, &mut body)?;
            body.push(b'\n');
            ends.push(body.len());
        }
        Ok(Self {
            body: Bytes::from(body),
            ends,
        })
    }

    /// Where the lines of `members` sit in the body.
    fn span(&self, members: Range<usize>) -> Range<usize> {
        let start = match members.start.checked_sub(1) {
            Some(previous) => *self
                .ends
                .get(previous)
                .assured("a request starts at a row the write encoded"),
            None => 0,
        };
        let last = members
            .end
            .checked_sub(1)
            .assured("a request carries at least one row");
        let end = *self
            .ends
            .get(last)
            .assured("a request ends at a row the write encoded");
        start..end
    }

    /// The exact size of the body an insert of `members` sends.
    fn measure(&self, members: Range<usize>) -> u64 {
        let span = self.span(members);
        let length = span
            .end
            .checked_sub(span.start)
            .assured("a later line ends after an earlier one");
        u64::try_from(length)
            .assured("Nervix builds for 64-bit targets only, where u64 holds usize")
    }

    /// The body an insert of `members` sends, which shares this write's encoded bytes.
    fn body(&self, members: Range<usize>) -> Bytes {
        self.body.slice(self.span(members))
    }
}

impl ClickHouseTableEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::ClickHouse(nervix_models::ClickHouseEmitterEntity::Table);

    fn prepare(
        config: ClickHouseTableEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        let ClickHouseTableEmitterConfig {
            config,
            table,
            batch,
        } = config;
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its configuration says.
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: CLICKHOUSE,
        })?;
        let tls_policy = host.tls_policy();
        let (client, request_timeout) = Self::client_from_config(&config, dns, &tls_policy)?;
        let database = optional_client_config_value(&config, "database").map(str::to_string);
        // ClickHouse streams an insert body without a limit of its own, so the emitter's limits
        // are the only ones an insert keeps to.
        Ok(Self {
            client,
            request_timeout,
            table,
            database,
            limits: RowRequestLimits::from(batch),
            verified: false,
            places: host.client_places(),
            host,
        })
    }

    /// The client `config` describes, whose every connection resolves through `dns`, and the
    /// request timeout of its inserts.
    ///
    /// Without TLS entries the client speaks plain HTTP. The validated plan requires the request
    /// timeout and pairs an HTTPS address with mounted trust material.
    pub fn client_from_config(
        config: &[ClientConfigEntry],
        dns: DnsResolver,
        tls_policy: &nervix_connector::OutwardTlsPolicy,
    ) -> EmitterStartResult<(ClickHouseClient, Duration)> {
        let schema = ConnectorKind::ClickHouse
            .client()
            .assured("the ClickHouse connector declares a configured client")
            .config;
        let effective = schema.effective_entries(config);
        let config = effective.as_slice();
        let invalid = || {
            Report::new(EmitterOpenError::InvalidConfiguration {
                connector: CLICKHOUSE,
            })
        };
        let addr = client_config_value(config, "addr", ConnectorKind::ClickHouse)
            .map_err(|error| invalid().attach_printable(error.to_string()))?;
        let request_timeout = ConfiguredDeadline::timeout(config)
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: CLICKHOUSE,
            })?
            .ok_or_else(|| invalid().attach_printable("missing ClickHouse timeout_ms"))?
            .bound();
        let tls_config = RustlsClientConfigProvider::new(config, tls_policy)
            .build()
            .map_err(|error| invalid().attach_printable(error.to_string()))?;
        let tcp_keepalive = Self::connection_interval(config, "tcp_keepalive_ms")?;
        let pool_idle_timeout = Self::connection_interval(config, "pool_idle_timeout_ms")?;
        let mut connector = HttpConnector::new_with_resolver(dns);
        connector.set_keepalive(Some(tcp_keepalive));
        let mut pool = HyperClient::builder(HyperTokioExecutor::new());
        pool.pool_timer(HyperTokioTimer::new());
        pool.pool_idle_timeout(pool_idle_timeout);
        let client = match tls_config {
            Some(tls_config) => {
                connector.enforce_http(false);
                let connector = hyper_rustls::HttpsConnectorBuilder::new()
                    .with_tls_config((*tls_config).clone())
                    .https_or_http()
                    .enable_http1()
                    .wrap_connector(connector);
                ClickHouseClient::with_http_client(pool.build(connector))
            }
            None => ClickHouseClient::with_http_client(pool.build(connector)),
        };
        let mut client = client.with_url(addr);
        if let Some(user) = optional_client_config_value(config, "user") {
            client = client.with_user(user);
        }
        if let Some(password) = optional_client_config_value(config, "password") {
            client = client.with_password(password);
        }
        if let Some(database) = optional_client_config_value(config, "database") {
            client = client.with_database(database);
        }
        Ok((client, request_timeout))
    }

    fn connection_interval(
        config: &[ClientConfigEntry],
        name: &'static str,
    ) -> EmitterStartResult<Duration> {
        let schema = ConnectorKind::ClickHouse
            .client()
            .assured("the ClickHouse connector declares a configured client")
            .config;
        let key = schema
            .key(name)
            .assured("the builder reads a declared ClickHouse connection interval");
        let value = optional_client_config_value(config, name)
            .assured("the effective configuration supplies both defaulted intervals");
        key.validate(value)
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: CLICKHOUSE,
            })?;
        Ok(ClientDeadline::parse(value)
            .assured("the declared interval validator checked positive schedulable milliseconds")
            .duration())
    }

    /// How each mapped column is written into a `JSONEachRow` line: a null as `null`, an `F32`
    /// widened to the `F64` ClickHouse formats, and `BYTES` as the octets a `String` column stores.
    fn column_specs(target_columns: &[String]) -> Vec<JsonColumnSpec> {
        target_columns
            .iter()
            .map(|name| {
                JsonColumnSpec::new(name, FieldNulls::Write)
                    .with_float32_encoding(Float32Encoding::WidenedF64)
                    .with_bytes_encoding(BytesEncoding::Octets)
            })
            .collect()
    }

    /// Record the failure and the rows whose insert began uploading without a final answer. An
    /// answer that says the table is gone makes the emitter verify it before it writes more.
    fn fail_insert(
        &mut self,
        error: Report<ClickHouseWriteError>,
        outcome: &mut PerRecordOutcome<EmitterRecordPosition>,
        positions: impl IntoIterator<Item = EmitterRecordPosition>,
    ) {
        if error.current_context().names_missing_table() {
            self.verified = false;
        }
        let unconfirmed = error.contains::<UnconfirmedInsert>();
        let error = ClickHouseWriteError::into_report(error, &self.table);
        if unconfirmed {
            outcome.fail_in_flight(error, positions);
        } else {
            outcome.fail(error);
        }
    }

    /// Holds one place under the client's `MAX REQUESTS` while `request` runs, for each actual
    /// request: an insert, an insert that isolates one refused row, and the table's lookup.
    async fn in_client_place<T>(&self, request: impl Future<Output = T>) -> T {
        let _place = match &self.places {
            Some(lease) => Some(lease.checkout(lease.client().acquire()).await),
            None => None,
        };
        request.await
    }

    /// The statement every insert of `columns`, the mapped columns in the order their rows'
    /// lines write them, sends: `INSERT INTO <table> (<columns>) FORMAT JSONEachRow`, each part of
    /// the table and each column quoted by the driver's identifier escaping.
    ///
    /// The statement names every mapped column, so ClickHouse refuses a column its table lacks
    /// with `NO_SUCH_COLUMN_IN_TABLE` rather than skipping the value, as it skips a field of a
    /// `JSONEachRow` line that no column of the insert takes.
    fn insert_statement(
        client: &ClickHouseClient,
        table: &ClickHouseTableName,
        columns: &[String],
    ) -> String {
        let parts = Self::table_parts(table);
        let mut template = String::from("INSERT INTO ");
        template.push_str(Self::table_placeholders(&parts));
        template.push_str(" (");
        for index in 0..columns.len() {
            if index > 0 {
                template.push_str(", ");
            }
            template.push('?');
        }
        template.push_str(") FORMAT JSONEachRow");
        let mut statement = client.query(&template);
        for part in parts {
            statement = statement.bind(Identifier(part));
        }
        for column in columns {
            statement = statement.bind(Identifier(column));
        }
        statement.sql_display().to_string()
    }

    /// The parts of `table` its locator writes: the table, or its database and the table.
    fn table_parts(table: &ClickHouseTableName) -> Vec<&str> {
        match table.as_str().split_once('.') {
            Some((database, table)) => vec![database, table],
            None => vec![table.as_str()],
        }
    }

    /// One placeholder for each part of a table, as a statement names it.
    fn table_placeholders(parts: &[&str]) -> &'static str {
        match parts.len() {
            1 => "?",
            _ => "?.?",
        }
    }

    /// One insert sending `statement` with the `JSONEachRow` body `body`, newline-terminated lines
    /// of the rows it carries.
    async fn insert(
        client: &ClickHouseClient,
        statement: &str,
        body: Bytes,
        request_timeout: Duration,
    ) -> error_stack::Result<(), ClickHouseWriteError> {
        let (mut insert, upload) = client
            .insert_formatted_with(statement)
            .with_timeouts(Some(request_timeout), Some(request_timeout))
            .with_upload_tracking();
        let result = match insert.send(body).await {
            Ok(()) => insert.end().await,
            Err(error) => Err(error),
        };
        let Err(error) = result else {
            return Ok(());
        };
        let possibly_written = upload.finish() == UploadStatus::Started;
        let missing_answer = matches!(
            error,
            ClickHouseError::Network(_) | ClickHouseError::TimedOut
        );
        let report = ClickHouseWriteError::report(error);
        if possibly_written && missing_answer {
            return Err(report.attach(UnconfirmedInsert));
        }
        Err(report)
    }

    /// Asks ClickHouse whether the emitter's table exists, with `EXISTS TABLE` and within the
    /// client's `timeout_ms`: the lookup the emitter's verification runs before it first writes,
    /// and again after an answer that says the table is gone. It reads and creates nothing.
    async fn look_up_table(&self) -> Result<(), Report<EntityVerificationError>> {
        let parts = Self::table_parts(&self.table);
        let template = format!("EXISTS TABLE {}", Self::table_placeholders(&parts));
        let mut lookup = self.client.query(&template);
        for part in parts {
            lookup = lookup.bind(Identifier(part));
        }
        // The wait for a place under MAX REQUESTS is no part of the lookup's timeout_ms.
        let answered = self
            .in_client_place(nervix_primitives::time::timeout(
                self.request_timeout,
                lookup.fetch_one::<u8>(),
            ))
            .await;
        let exists = match answered {
            Ok(Ok(exists)) => exists,
            Ok(Err(error)) => return Err(self.undecided_lookup(error)),
            Err(_elapsed) => {
                let failure = Report::new(ClickHouseLookupError::DeadlineElapsed {
                    timeout: self.request_timeout,
                });
                return Err(
                    failure.change_context(EntityVerificationError::Unavailable {
                        kind: TABLE,
                        name: self.table.as_str().to_string(),
                    }),
                );
            }
        };
        if exists == 0 {
            return Err(Report::new(EntityVerificationError::Missing(
                MissingExternalEntity {
                    kind: TABLE,
                    name: self.table.as_str().to_string(),
                },
            )));
        }
        Ok(())
    }

    /// What a lookup that failed with `error` means for the table's verification, read from the
    /// exception ClickHouse answered with by the outcomes the entity declares: a refused access
    /// where the answer is a misconfiguration, the client's database where ClickHouse says it does
    /// not exist, and an undecided lookup otherwise. No report keeps ClickHouse's text.
    fn undecided_lookup(&self, error: ClickHouseError) -> Report<EntityVerificationError> {
        let name = self.table.as_str().to_string();
        let failure = match error {
            ClickHouseError::BadResponse(response) => match DeclaredAnswer::of(&response) {
                Some(answer) => {
                    let report = Report::new(ClickHouseLookupError::Answered {
                        exception: answer.name(),
                    });
                    match answer.outcome {
                        ConnectorOutcome::Misconfiguration => {
                            if answer.exception() == Some("UNKNOWN_DATABASE")
                                && let Some(database) = &self.database
                            {
                                return report.change_context(EntityVerificationError::Missing(
                                    MissingExternalEntity {
                                        kind: DATABASE,
                                        name: database.clone(),
                                    },
                                ));
                            }
                            return report.change_context(EntityVerificationError::Refused {
                                kind: TABLE,
                                name,
                            });
                        }
                        ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => report,
                    }
                }
                None => Report::new(ClickHouseLookupError::Undeclared),
            },
            error => Report::new(error).change_context(ClickHouseLookupError::Request),
        };
        failure.change_context(EntityVerificationError::Unavailable { kind: TABLE, name })
    }
}

#[async_trait::async_trait]
impl EmitterLifecycle for ClickHouseTableEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// An emitter that has not confirmed its table since it opened, or since an answer said the
    /// table is gone, is verified again before it writes more.
    fn needs_resume(&mut self) -> bool {
        !self.verified
    }

    /// Asks ClickHouse whether the table exists while the emitter has not confirmed it: when it
    /// opens, and after an answer that said the table, or its database, does not exist. A missing
    /// table is reported by its name, a lookup ClickHouse refuses as the client is configured is a
    /// refused access, and any other failure leaves the table undecided. A confirmed table stays
    /// confirmed until an answer says it is gone, so a resume after an outage asks nothing.
    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        if self.verified {
            return None;
        }
        Some(Box::pin(async move {
            self.look_up_table().await?;
            self.verified = true;
            Ok(())
        }))
    }

    /// Each insert is answered before the publish returns, so the client holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait::async_trait]
impl RowEmitter for ClickHouseTableEmitter {
    /// Writes the rows of every carrier in inserts of at most `MAX MESSAGES` rows whose body is at
    /// most `MAX SIZE` bytes.
    async fn publish(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> PerRecordOutcome<EmitterRecordPosition> {
        let members = rows.members();
        let mut outcome = PerRecordOutcome::with_capacity(members.len());
        let specs = Self::column_specs(rows.target_columns);
        let mut carriers = Vec::with_capacity(rows.carriers.len());
        for carrier in &rows.carriers {
            match JsonColumns::new(carrier.batch, &specs, NestedNulls::Write) {
                Ok(columns) => carriers.push(columns),
                Err(error) => {
                    outcome.fail(error.change_context(EmitterWriteError::Publish {
                        connector: CLICKHOUSE,
                    }));
                    return outcome;
                }
            }
        }
        let lines = match EncodedLines::encode(&carriers, &members) {
            Ok(lines) => lines,
            Err(error) => {
                outcome.fail(error.change_context(EmitterWriteError::Publish {
                    connector: CLICKHOUSE,
                }));
                return outcome;
            }
        };
        let statement = Self::insert_statement(&self.client, &self.table, rows.target_columns);
        let requests = self
            .limits
            .divide(members.len(), |candidate| MeasuredRequest {
                size: lines.measure(candidate),
                request: (),
            });
        if requests.subdivisions > 0 {
            self.host.record_payload_subdivisions(requests.subdivisions);
            debug!(
                table = self.table.as_str(),
                subdivisions = requests.subdivisions,
                "halved ClickHouse inserts whose body exceeded MAX SIZE"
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
            let inserted = self
                .in_client_place(Self::insert(
                    &self.client,
                    &statement,
                    lines.body(written.clone()),
                    self.request_timeout,
                ))
                .await;
            match inserted {
                Ok(()) => {
                    for index in written {
                        outcome.deliver(rows.position(members[index]));
                    }
                }
                // A record-specific failure of a multi-row insert is isolated by inserting each of
                // its rows alone, so healthy rows land and only the rejected ones follow the error
                // policy.
                Err(error) if error.current_context().is_record_error() && written.len() > 1 => {
                    for index in written {
                        nervix_primitives::task::consume_budget().await;
                        let member = members[index];
                        let alone = index
                            .checked_add(1)
                            .assured("a row of the write is followed by at most its end");
                        let inserted = self
                            .in_client_place(Self::insert(
                                &self.client,
                                &statement,
                                lines.body(index..alone),
                                self.request_timeout,
                            ))
                            .await;
                        match inserted {
                            Ok(()) => outcome.deliver(rows.position(member)),
                            Err(error) if error.current_context().is_record_error() => {
                                outcome.reject(error.current_context().record_rejection(
                                    rows.position(member),
                                    rows.occurred_at(member),
                                ));
                            }
                            Err(error) => {
                                self.fail_insert(
                                    error,
                                    &mut outcome,
                                    std::iter::once(rows.position(member)),
                                );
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
                    let positions = written.map(|index| rows.position(members[index]));
                    self.fail_insert(error, &mut outcome, positions);
                    return outcome;
                }
            }
        }
        trace!(
            table = self.table.as_str(),
            rows = members.len(),
            "emitter published clickhouse rows"
        );
        outcome
    }
}

impl nervix_connector::EmitterConnector for ClickHouseTableEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = ClickHouseTableEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod connection_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod publish_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use arrow_array::{
        Array as _, ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float32Array,
        Float64Array, Int64Array, ListArray, RecordBatch, StringArray, TimestampNanosecondArray,
        UInt64Array,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use nervix_primitives::sync::StdArc;

    use super::*;
    use crate::table::connection_tests::Fixture;

    fn client_config(addr: impl Into<String>, timeout_ms: &str) -> Vec<ClientConfigEntry> {
        vec![
            ClientConfigEntry {
                key: "addr".to_string(),
                value: addr.into(),
            },
            ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: timeout_ms.to_string(),
            },
        ]
    }

    fn batch_limits() -> EmitterBatchPolicy {
        EmitterBatchPolicy {
            max_messages: nervix_models::BatchMessageLimit::try_from(3_u32)
                .expect("three is a valid message limit"),
            max_size: "1KiB".parse().expect("1KiB is a valid size"),
        }
    }

    #[nervix_primitives::test]
    async fn an_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let opened = <ClickHouseTableEmitter as nervix_connector::EmitterConnector>::open(
            ClickHouseTableEmitterConfig {
                config: client_config("http://127.0.0.1:8123", "5000"),
                table: ClickHouseTableName::parse("events").expect("valid table name"),
                batch: batch_limits(),
            },
            nervix_connector_fake::FakeEmitterHost::default().host(),
        )
        .await;
        let error = match opened {
            Ok(_) => panic!("an emitter that dials by name needs its node's resolver"),
            Err(error) => error,
        };

        // The failure is the node's, not the configuration's, so the host opens the emitter again.
        assert_eq!(
            *error.current_context(),
            EmitterOpenError::Initialize {
                connector: CLICKHOUSE
            }
        );
        assert_eq!(
            error
                .frames()
                .find_map(|frame| frame.downcast_ref::<nervix_connector::HostServiceError>()),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
    }

    #[nervix_primitives::test]
    async fn an_emitter_takes_its_resolver_and_tls_policy_from_the_handle_it_is_opened_with() {
        let fixture = Fixture::start().await;
        let opened = <ClickHouseTableEmitter as nervix_connector::EmitterConnector>::open(
            ClickHouseTableEmitterConfig {
                config: client_config("http://127.0.0.1:8123", "275"),
                table: ClickHouseTableName::parse("events").expect("valid table name"),
                batch: batch_limits(),
            },
            nervix_connector_fake::FakeEmitterHost::default()
                .with_dns(fixture.dns())
                .host(),
        )
        .await
        .expect("the node provides the resolver the client dials through");

        assert_eq!(opened.request_timeout, Duration::from_millis(275));
    }

    #[test]
    fn classifies_only_definitive_clickhouse_record_errors() {
        for name in [
            "CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN",
            "CANNOT_PARSE_NUMBER",
            "TOO_LARGE_STRING_SIZE",
            "VIOLATED_CONSTRAINT",
        ] {
            let report = ClickHouseWriteError::report(ClickHouseError::BadResponse(format!(
                "Code: 1. DB::Exception: rejected ({name})"
            )));
            assert!(
                report.current_context().is_record_error(),
                "{name} should be a definitive record error"
            );
            let rejection = report.current_context().record_rejection(
                EmitterRecordPosition {
                    batch_index: 0,
                    row_index: 0,
                },
                Timestamp::from_unix_nanos(1),
            );
            assert_eq!(
                rejection.error.external_code,
                ExternalErrorCode::new(name),
                "the rejected row carries the exception {name} as its code"
            );
        }
        let oversized = ClickHouseWriteError::report(ClickHouseError::BadResponse(
            "413 Payload Too Large".to_string(),
        ));
        assert!(oversized.current_context().is_record_error());
        let rejection = oversized.current_context().record_rejection(
            EmitterRecordPosition {
                batch_index: 0,
                row_index: 0,
            },
            Timestamp::from_unix_nanos(1),
        );
        assert_eq!(
            rejection.error.message,
            "ClickHouse rejected record with PAYLOAD_TOO_LARGE"
        );
        assert_eq!(
            rejection.error.class,
            nervix_models::RejectedErrorClass::DestinationLimit
        );
        assert_eq!(
            rejection.error.external_code, None,
            "an answer of the HTTP interface names no ClickHouse exception"
        );
        for name in [
            "NETWORK_ERROR",
            "TABLE_IS_DROPPED",
            "TIMEOUT_EXCEEDED",
            "TOO_MANY_REQUESTS",
        ] {
            let report = ClickHouseWriteError::report(ClickHouseError::BadResponse(format!(
                "Code: 1. DB::Exception: rejected ({name})"
            )));
            assert!(
                !report.current_context().is_record_error(),
                "{name} requires infrastructure retry"
            );
        }
    }

    #[test]
    fn encodes_each_mapped_column_from_the_row_it_holds() {
        let schema = StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("at", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            Field::new("ratio", DataType::Float32, true),
            Field::new(
                "tags",
                DataType::List(StdArc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
        ]));
        let tags = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            Some(vec![]),
        ]);
        let batch = RecordBatch::try_new(
            schema,
            vec![
                StdArc::new(Int64Array::from(vec![Some(7), None])),
                StdArc::new(StringArray::from(vec![Some("first"), Some("second")])),
                StdArc::new(TimestampNanosecondArray::from(vec![
                    Some(1_700_000_000_123_456_789),
                    None,
                ])),
                StdArc::new(Float32Array::from(vec![Some(1.2), None])),
                StdArc::new(tags),
            ],
        )
        .expect("the mapped batch should build");
        let columns = [
            "id".to_string(),
            "name".to_string(),
            "at".to_string(),
            "ratio".to_string(),
            "tags".to_string(),
        ];

        let specs = ClickHouseTableEmitter::column_specs(&columns);
        let mapped = JsonColumns::new(&batch, &specs, NestedNulls::Write)
            .assured("the test columns have supported Arrow types");

        let mut first = Vec::new();
        mapped
            .write_row(0, &mut first)
            .assured("the first test row is valid JSON");
        let mut second = Vec::new();
        mapped
            .write_row(1, &mut second)
            .assured("the second test row is valid JSON");

        assert_eq!(
            first,
            br#"{"id":7,"name":"first","at":"2023-11-14T22:13:20.123456789+00:00","ratio":1.2000000476837158,"tags":[1,2]}"#
        );
        assert_eq!(
            second,
            br#"{"id":null,"name":"second","at":null,"ratio":null,"tags":[]}"#
        );
    }

    #[test]
    fn writes_bytes_as_their_own_octets_and_fixed_size_arrays_as_json_arrays() {
        let pairs = FixedSizeListArray::try_new(
            StdArc::new(Field::new("item", DataType::Int64, false)),
            2,
            StdArc::new(Int64Array::from(vec![1, 10, 2, 20])),
            None,
        )
        .expect("two rows of two elements build");
        let raw = BinaryArray::from(vec![Some(b"\xff\x00\"\\\n~".as_slice()), None]);
        let schema = StdArc::new(Schema::new(vec![
            Field::new("pair", pairs.data_type().clone(), true),
            Field::new("raw", DataType::Binary, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![StdArc::new(pairs), StdArc::new(raw)])
            .expect("the mapped batch should build");
        let specs = ClickHouseTableEmitter::column_specs(&["pair".to_string(), "raw".to_string()]);
        let mapped = JsonColumns::new(&batch, &specs, NestedNulls::Write)
            .expect("fixed-size arrays and bytes are supported");

        let mut first = Vec::new();
        mapped
            .write_row(0, &mut first)
            .expect("the first test row should encode");
        let mut second = Vec::new();
        mapped
            .write_row(1, &mut second)
            .expect("the second test row should encode");

        assert_eq!(
            first,
            b"{\"pair\":[1,10],\"raw\":\"\xff\\u0000\\\"\\\\\\u000a~\"}".to_vec()
        );
        assert_eq!(second, br#"{"pair":[2,20],"raw":null}"#.to_vec());
    }

    #[test]
    fn encodes_full_width_numbers_nonfinite_floats_and_nested_octets() {
        let mut nested =
            arrow_array::builder::ListBuilder::new(arrow_array::builder::BinaryBuilder::new());
        nested.values().append_value(b"\x80");
        nested.values().append_null();
        nested.append(true);
        let data: Vec<(&str, ArrayRef)> = vec![
            ("flag", StdArc::new(BooleanArray::from(vec![true]))),
            ("largest", StdArc::new(UInt64Array::from(vec![u64::MAX]))),
            (
                "small_float",
                StdArc::new(Float32Array::from(vec![f32::NAN])),
            ),
            (
                "large_float",
                StdArc::new(Float64Array::from(vec![f64::INFINITY])),
            ),
            ("text", StdArc::new(StringArray::from(vec!["a\"\\\n"]))),
            ("at", StdArc::new(TimestampNanosecondArray::from(vec![0]))),
            ("octets", StdArc::new(nested.finish())),
        ];
        let names = data
            .iter()
            .map(|(name, _)| (*name).to_string())
            .collect::<Vec<_>>();
        let fields = data
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            StdArc::new(Schema::new(fields)),
            data.into_iter().map(|(_, array)| array).collect(),
        )
        .expect("the mapped batch should build");
        let specs = ClickHouseTableEmitter::column_specs(&names);
        let columns = JsonColumns::new(&batch, &specs, NestedNulls::Write)
            .expect("each declared ClickHouse type has a JSONEachRow encoding");
        let mut line = Vec::new();
        columns.write_row(0, &mut line).expect("the row encodes");
        assert_eq!(
            line,
            b"{\"flag\":true,\"largest\":18446744073709551615,\"small_float\":null,\"large_float\":null,\"text\":\"a\\\"\\\\\\n\",\"at\":\"1970-01-01T00:00:00+00:00\",\"octets\":[\"\x80\",null]}".to_vec()
        );
    }

    #[test]
    fn an_insert_body_is_exactly_the_lines_of_its_rows_and_measures_its_length() {
        let schema = StdArc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![StdArc::new(Int64Array::from(vec![Some(1), Some(22), None]))],
        )
        .expect("the mapped batch should build");
        let specs = ClickHouseTableEmitter::column_specs(&["id".to_string()]);
        let mapped = [JsonColumns::new(&batch, &specs, NestedNulls::Write)
            .expect("the test column has a supported Arrow type")];
        let members = [
            MappedEmitterMember { carrier: 0, row: 2 },
            MappedEmitterMember { carrier: 0, row: 0 },
            MappedEmitterMember { carrier: 0, row: 1 },
        ];

        let lines = EncodedLines::encode(&mapped, &members).expect("the test rows should encode");

        assert_eq!(
            lines.body(0..3).as_ref(),
            b"{\"id\":null}\n{\"id\":1}\n{\"id\":22}\n".as_slice()
        );
        assert_eq!(
            lines.body(1..3).as_ref(),
            b"{\"id\":1}\n{\"id\":22}\n".as_slice()
        );
        for range in [0..1, 0..3, 1..2, 1..3, 2..3] {
            assert_eq!(
                lines.measure(range.clone()),
                u64::try_from(lines.body(range).len()).expect("a test body fits u64")
            );
        }
    }

    #[nervix_primitives::test]
    async fn client_rejects_an_invalid_request_timeout() {
        let fixture = Fixture::start().await;
        for value in ["later", "0"] {
            let error = match ClickHouseTableEmitter::client_from_config(
                &client_config("http://127.0.0.1:8123", value),
                fixture.dns(),
                &Default::default(),
            ) {
                Ok(_) => panic!("invalid ClickHouse timeout should fail client initialization"),
                Err(error) => error,
            };

            assert!(
                error.frames().any(|frame| matches!(
                    frame.downcast_ref::<nervix_connector::ClientConfigError>(),
                    Some(nervix_connector::ClientConfigError::InvalidDeadline {
                        key: "timeout_ms"
                    })
                )),
                "{value}: unexpected error: {error:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn client_parses_the_request_timeout() {
        let fixture = Fixture::start().await;
        let (_, request_timeout) = ClickHouseTableEmitter::client_from_config(
            &client_config("http://127.0.0.1:8123", "275"),
            fixture.dns(),
            &Default::default(),
        )
        .expect("ClickHouse client config should be valid");

        assert_eq!(request_timeout, Duration::from_millis(275));
    }

    #[nervix_primitives::test]
    async fn configured_timeout_bounds_clickhouse_insert_completion() {
        let fixture = Fixture::start().await;
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let addr = format!(
            "http://{}",
            listener
                .local_addr()
                .expect("test listener should have an address")
        );
        let (client, request_timeout) = ClickHouseTableEmitter::client_from_config(
            &client_config(addr, "30"),
            fixture.dns(),
            &Default::default(),
        )
        .expect("ClickHouse client config should be valid");

        let result = nervix_primitives::time::timeout(
            Duration::from_millis(250),
            ClickHouseTableEmitter::insert(
                &client,
                &ClickHouseTableEmitter::insert_statement(
                    &client,
                    &ClickHouseTableName::parse("events").expect("valid table name"),
                    &["id".to_string()],
                ),
                Bytes::from_static(b"{\"id\":1}\n"),
                request_timeout,
            ),
        )
        .await
        .expect("configured ClickHouse timeout should bound the insert")
        .expect_err("the non-responsive endpoint should time out");

        assert!(
            matches!(
                result.current_context(),
                ClickHouseWriteError::Driver(ClickHouseError::TimedOut)
            ),
            "unexpected ClickHouse insert error: {result:?}"
        );
        assert_eq!(
            format!("{result:#}"),
            format!("ClickHouse insert failed: {}", ClickHouseError::TimedOut)
        );
    }

    #[nervix_primitives::test]
    async fn clickhouse_client_config_validates_tls_ca_file() {
        let fixture = Fixture::start().await;
        let error = match ClickHouseTableEmitter::client_from_config(
            &[
                ClientConfigEntry {
                    key: "addr".to_string(),
                    value: "https://127.0.0.1:8124".to_string(),
                },
                ClientConfigEntry {
                    key: "timeout_ms".to_string(),
                    value: "5000".to_string(),
                },
                ClientConfigEntry {
                    key: "tls_ca_file".to_string(),
                    value: "/tmp/nervix-missing-clickhouse-ca.pem".to_string(),
                },
            ],
            fixture.dns(),
            &Default::default(),
        ) {
            Ok(_) => panic!("missing ClickHouse TLS CA should fail"),
            Err(error) => error,
        };
        let error = format!("{error:?}");

        assert!(error.contains("TLS CA certificate"));
    }

    #[nervix_primitives::test]
    async fn an_insert_names_every_mapped_column_and_quotes_each_identifier() {
        let fixture = Fixture::start().await;
        let (client, _) = ClickHouseTableEmitter::client_from_config(
            &client_config("http://127.0.0.1:8123", "275"),
            fixture.dns(),
            &Default::default(),
        )
        .expect("ClickHouse client config should be valid");
        for (name, columns, statement) in [
            (
                "Orders",
                vec!["id".to_string()],
                "INSERT INTO `Orders` (`id`) FORMAT JSONEachRow",
            ),
            (
                "Sales.Order-Items",
                vec!["id".to_string(), "back`tick\\".to_string(), "?".to_string()],
                "INSERT INTO `Sales`.`Order-Items` (`id`, `back\\`tick\\\\`, `?`) FORMAT \
                 JSONEachRow",
            ),
        ] {
            let table = ClickHouseTableName::parse(name).expect("valid ClickHouse table name");
            assert_eq!(
                ClickHouseTableEmitter::insert_statement(&client, &table, &columns),
                statement
            );
        }
    }

    async fn opened(fixture: &Fixture, config: Vec<ClientConfigEntry>) -> ClickHouseTableEmitter {
        <ClickHouseTableEmitter as nervix_connector::EmitterConnector>::open(
            ClickHouseTableEmitterConfig {
                config,
                table: ClickHouseTableName::parse("events").expect("valid table name"),
                batch: batch_limits(),
            },
            nervix_connector_fake::FakeEmitterHost::default()
                .with_dns(fixture.dns())
                .host(),
        )
        .await
        .expect("opening prepares the client without reaching the server")
    }

    #[nervix_primitives::test]
    async fn a_failed_lookup_is_read_by_the_exception_clickhouse_answered_with() {
        let fixture = Fixture::start().await;
        let mut config = client_config("http://127.0.0.1:8123", "5000");
        config.push(ClientConfigEntry {
            key: "database".to_string(),
            value: "analytics".to_string(),
        });
        let emitter = opened(&fixture, config).await;
        let answered = |exception: &str| {
            ClickHouseError::BadResponse(format!(
                "Code: 1. DB::Exception: user: refused, secret. ({exception}) (version 25.3)"
            ))
        };

        let refused = emitter.undecided_lookup(answered("REQUIRED_PASSWORD"));
        assert_eq!(
            refused.current_context().outcome(),
            ConnectorOutcome::Misconfiguration
        );
        assert_eq!(
            EntityVerificationError::description(&refused).as_deref(),
            Some("access to table 'events' was refused: ClickHouse answered REQUIRED_PASSWORD")
        );
        assert!(!format!("{refused:?}").contains("secret"));

        let database = emitter.undecided_lookup(answered("UNKNOWN_DATABASE"));
        assert_eq!(
            EntityVerificationError::description(&database).as_deref(),
            Some("database 'analytics' does not exist")
        );

        for undecided in [
            answered("MEMORY_LIMIT_EXCEEDED"),
            answered("CANNOT_PARSE_TEXT"),
            ClickHouseError::TimedOut,
        ] {
            let report = emitter.undecided_lookup(undecided);
            assert_eq!(
                report.current_context().outcome(),
                ConnectorOutcome::Transient,
                "{report:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_lookup_that_gets_no_answer_within_timeout_ms_leaves_the_table_undecided() {
        let fixture = Fixture::start().await;
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let addr = format!(
            "http://{}",
            listener
                .local_addr()
                .expect("test listener should have an address")
        );
        let mut emitter = opened(&fixture, client_config(addr, "30")).await;
        assert!(
            emitter.needs_resume(),
            "an opened emitter verifies its table first"
        );

        let verification = emitter
            .verify_entity()
            .expect("an unverified emitter looks its table up");
        let failure = nervix_primitives::time::timeout(Duration::from_millis(250), verification)
            .await
            .expect("timeout_ms bounds the lookup")
            .expect_err("the silent server answers nothing");

        assert_eq!(
            failure.current_context().outcome(),
            ConnectorOutcome::Transient
        );
        assert!(failure.contains::<ClickHouseLookupError>());
        assert!(
            emitter.needs_resume(),
            "an undecided table is verified again"
        );
    }

    #[test]
    fn a_missing_table_answered_to_an_insert_makes_the_emitter_verify_it_again() {
        let error = failed_insert(
            "Code: 60. DB::Exception: Table default.events does not exist. (UNKNOWN_TABLE)",
        );
        assert!(error.current_context().names_missing_table());
        let parse = failed_insert("Code: 6. DB::Exception: bad. (CANNOT_PARSE_TEXT)");
        assert!(!parse.current_context().names_missing_table());
    }

    /// Every answer the exception table declares, written the way ClickHouse writes it, after a
    /// message that may quote any other declared answer, reaches exactly that answer's outcome and
    /// code through the emitter's handling of a failed insert; any other exception name is
    /// transient and keeps no code.
    #[test]
    fn bolero_every_declared_answer_reaches_its_outcome_through_a_failed_insert() {
        let declared = CLICKHOUSE_EXCEPTION_NAMES.outcomes;
        let table = ClickHouseTableName::parse("events").expect("valid table name");
        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .with_type::<(u8, u16, Vec<u8>, Vec<u8>, bool)>()
            .for_each(|(choice, code, quoted, undeclared, declare)| {
                // The message quotes row bytes, among them other declared answers.
                let mut message = String::new();
                for byte in quoted {
                    match byte % 4 {
                        0 => {
                            let other = &declared[usize::from(*byte) % declared.len()];
                            let ExternalResponseCode::Text(text) = other.answer else {
                                panic!("every ClickHouse answer is declared as text");
                            };
                            message.push_str(text);
                        }
                        _ => message.push(char::from(b'a' + byte % 26)),
                    }
                }
                let (response, expected): (
                    String,
                    Option<&nervix_models::ExternalOutcomeDeclaration>,
                ) = if *declare {
                    let rule = &declared[usize::from(*choice) % declared.len()];
                    let ExternalResponseCode::Text(text) = rule.answer else {
                        panic!("every ClickHouse answer is declared as text");
                    };
                    let response = match text.strip_prefix('(') {
                        Some(_) => format!(
                            "Code: {code}. DB::Exception: {message}. {text} (version 25.3.14.14 \
                             (official build))"
                        ),
                        // The HTTP interface's own refusal, as a proxy's page carries it.
                        None => format!("<html>{message}<title>{text}</title></html>"),
                    };
                    (response, Some(rule))
                } else {
                    let mut name = String::from("NERVIX_");
                    for byte in undeclared {
                        name.push(char::from(b'A' + byte % 26));
                    }
                    let plain: String =
                        message.chars().filter(|c| c.is_ascii_lowercase()).collect();
                    (
                        format!("Code: {code}. DB::Exception: {plain}. ({name}) (version 25.3)"),
                        None,
                    )
                };

                let error = failed_insert(&response);
                let failure = ClickHouseWriteError::into_report(error, &table);
                let rejection_code;
                match expected {
                    Some(rule) => {
                        let ExternalResponseCode::Text(text) = rule.answer else {
                            panic!("every ClickHouse answer is declared as text");
                        };
                        let name = text
                            .strip_prefix('(')
                            .and_then(|inner| inner.strip_suffix(')'));
                        let error = failed_insert(&response);
                        assert_eq!(
                            error.current_context().outcome(),
                            rule.outcome,
                            "{response}"
                        );
                        let expected_context = match rule.outcome {
                            ConnectorOutcome::Misconfiguration => {
                                EmitterWriteError::Misconfigured {
                                    connector: CLICKHOUSE,
                                }
                            }
                            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                                EmitterWriteError::Publish {
                                    connector: CLICKHOUSE,
                                }
                            }
                        };
                        assert_eq!(failure.current_context(), &expected_context, "{response}");
                        let code = match name {
                            Some(name) => ExternalErrorCode::new(name),
                            None => None,
                        };
                        assert_eq!(failure.downcast_ref::<ExternalErrorCode>(), code.as_ref());
                        rejection_code = match rule.outcome {
                            ConnectorOutcome::RecordRejection => Some(code),
                            ConnectorOutcome::Transient | ConnectorOutcome::Misconfiguration => {
                                None
                            }
                        };
                        assert_eq!(
                            error.current_context().is_record_error(),
                            rejection_code.is_some()
                        );
                        if let Some(code) = rejection_code {
                            let rejection = error.current_context().record_rejection(
                                EmitterRecordPosition {
                                    batch_index: 0,
                                    row_index: 0,
                                },
                                Timestamp::from_unix_nanos(1),
                            );
                            assert_eq!(rejection.error.external_code, code, "{response}");
                        }
                    }
                    None => {
                        assert_eq!(
                            failure.current_context(),
                            &EmitterWriteError::Publish {
                                connector: CLICKHOUSE
                            },
                            "{response}"
                        );
                        assert!(failure.downcast_ref::<ExternalErrorCode>().is_none());
                    }
                }
            });
    }

    fn failed_insert(response: &str) -> Report<ClickHouseWriteError> {
        ClickHouseWriteError::report(ClickHouseError::BadResponse(response.to_string()))
    }

    #[test]
    fn a_refused_setup_fails_the_write_as_a_misconfiguration_with_its_exception() {
        let table = ClickHouseTableName::parse("events").expect("valid table name");
        for name in [
            "AUTHENTICATION_FAILED",
            "REQUIRED_PASSWORD",
            "ACCESS_DENIED",
            "READONLY",
            "UNKNOWN_DATABASE",
            "UNKNOWN_TABLE",
            "NO_SUCH_COLUMN_IN_TABLE",
        ] {
            let error = failed_insert(&format!(
                "Code: 1. DB::Exception: refused. ({name}) (version 25.3.14.14 (official build))"
            ));
            assert!(!error.current_context().is_record_error(), "{name}");
            let missing_table = matches!(name, "UNKNOWN_TABLE" | "UNKNOWN_DATABASE");
            assert_eq!(error.current_context().names_missing_table(), missing_table);
            let report = ClickHouseWriteError::into_report(error, &table);
            assert_eq!(
                report.current_context(),
                &EmitterWriteError::Misconfigured {
                    connector: CLICKHOUSE
                },
                "{name}"
            );
            assert_eq!(
                report.downcast_ref::<ExternalErrorCode>(),
                ExternalErrorCode::new(name).as_ref(),
                "the failure keeps {name} as its external code"
            );
            assert_eq!(
                report.downcast_ref::<MissingExternalEntity>().is_some(),
                missing_table,
                "{name}"
            );
        }
    }

    #[test]
    fn the_exception_named_last_decides_although_the_message_quotes_another() {
        let error = failed_insert(
            "Code: 27. DB::Exception: Cannot parse input: expected '\"' before: \
             'x(ACCESS_DENIED)': (at row 2). (CANNOT_PARSE_INPUT_ASSERTION_FAILED) (version 25.3)",
        );
        assert!(error.current_context().is_record_error());
        let rejection = error.current_context().record_rejection(
            EmitterRecordPosition {
                batch_index: 0,
                row_index: 1,
            },
            Timestamp::from_unix_nanos(1),
        );
        assert_eq!(
            rejection.error.external_code,
            ExternalErrorCode::new("CANNOT_PARSE_INPUT_ASSERTION_FAILED")
        );
    }

    #[test]
    fn an_undeclared_answer_is_transient_and_keeps_no_code() {
        let error = failed_insert("Code: 241. DB::Exception: limit. (MEMORY_LIMIT_EXCEEDED)");
        let report = ClickHouseWriteError::into_report(
            error,
            &ClickHouseTableName::parse("events").expect("valid table name"),
        );
        assert_eq!(
            report.current_context(),
            &EmitterWriteError::Publish {
                connector: CLICKHOUSE
            }
        );
        assert!(report.downcast_ref::<ExternalErrorCode>().is_none());
    }
}
