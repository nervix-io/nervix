//! Outside the layer order: public Snowflake SQL API v2 HTTPS test client and typed response
//! validators.
//!
//! - **Owns.** Local-only verified HTTPS requests to `/api/v2/statements`, async status polling,
//!   gzip continuation fetching, cancellation, discarded-body submission and strict structured
//!   `ARRAY` / exact decimal JSON assertions.
//! - **Depends on.** `reqwest` over verified test CA roots, `flate2` gzip decompression, `url`
//!   origin validation, `serde_json` (including `RawValue`) and `error-stack`.
//! - **Must not know.** Nervix Snowflake connector plans, graph models or live Snowflake accounts.

use std::{collections::BTreeMap, fmt, io::Read as _, time::Duration};

use error_stack::{Report, Result, ResultExt as _};
use flate2::read::GzDecoder;
use meticulous::OptionExt as _;
use reqwest::{
    Certificate, Client, StatusCode,
    header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, RETRY_AFTER},
    redirect::Policy,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use thiserror::Error;
use url::Url;

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Why a Snowflake SQL API v2 test client request or validation failed.
///
/// Error messages intentionally omit bearer tokens and row values so diagnostics never leak
/// credentials or payload data.
#[derive(Debug, Error)]
pub enum SnowflakeClientError {
    #[error("Snowflake test origin must be an explicit local HTTPS URL")]
    NonLocalOrigin,
    #[error("Snowflake test client could not configure verified TLS")]
    TlsConfiguration,
    #[error("Snowflake HTTPS request failed")]
    Transport,
    #[error("Snowflake response body could not be read completely")]
    IncompleteBody,
    #[error("Snowflake gzip response could not be decompressed")]
    GzipDecode,
    #[error("Snowflake response JSON or metadata is malformed: {reason}")]
    MalformedResponse { reason: &'static str },
    #[error(
        "Snowflake statement did not complete synchronously (HTTP {status}, code={code:?}, \
         sqlState={sql_state:?})"
    )]
    UnexpectedOutcome {
        status: u16,
        code: Option<String>,
        sql_state: Option<String>,
    },
    #[error("Snowflake structured array validation failed: {reason}")]
    StructuredArrayMismatch { reason: String },
}

/// Validate that `origin` is an explicit local HTTPS origin (`https://localhost:<port>`,
/// `https://127.0.0.1:<port>`, or `https://<name>.nervix.test:<port>`) so the test client can
/// never contact a real Snowflake account or external host.
pub fn validate_local_https_origin(origin: &str) -> Result<Url, SnowflakeClientError> {
    let url = Url::parse(origin).change_context(SnowflakeClientError::NonLocalOrigin)?;
    if url.scheme() != "https" || url.port().is_none() {
        return Err(Report::new(SnowflakeClientError::NonLocalOrigin));
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.path() != "/" && !url.path().is_empty())
    {
        return Err(Report::new(SnowflakeClientError::NonLocalOrigin));
    }
    let Some(host) = url.host_str() else {
        return Err(Report::new(SnowflakeClientError::NonLocalOrigin));
    };
    let is_local = host == "localhost"
        || host == "127.0.0.1"
        || (host.ends_with(".nervix.test") && host.len() > ".nervix.test".len());
    if !is_local {
        return Err(Report::new(SnowflakeClientError::NonLocalOrigin));
    }
    Ok(url)
}

/// A typed SQL API v2 bind variable entry.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BindingValue {
    #[serde(rename = "type")]
    pub binding_type: String,
    pub value: Option<String>,
}

impl fmt::Debug for BindingValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BindingValue")
            .field("binding_type", &self.binding_type)
            .field("has_value", &self.value.is_some())
            .finish()
    }
}

impl BindingValue {
    /// Bind a `FIXED` integer or decimal literal.
    #[must_use]
    pub fn fixed(value: impl Into<String>) -> Self {
        Self {
            binding_type: "FIXED".to_string(),
            value: Some(value.into()),
        }
    }

    /// Bind a SQL `NULL` of type `FIXED`.
    #[must_use]
    pub fn fixed_null() -> Self {
        Self {
            binding_type: "FIXED".to_string(),
            value: None,
        }
    }

    /// Bind a `REAL` floating-point literal.
    #[must_use]
    pub fn real(value: impl Into<String>) -> Self {
        Self {
            binding_type: "REAL".to_string(),
            value: Some(value.into()),
        }
    }

    /// Bind a SQL `NULL` of type `REAL`.
    #[must_use]
    pub fn real_null() -> Self {
        Self {
            binding_type: "REAL".to_string(),
            value: None,
        }
    }

    /// Bind a `TEXT` string value.
    #[must_use]
    pub fn text(value: impl Into<String>) -> Self {
        Self {
            binding_type: "TEXT".to_string(),
            value: Some(value.into()),
        }
    }

    /// Bind a SQL `NULL` of type `TEXT`.
    #[must_use]
    pub fn text_null() -> Self {
        Self {
            binding_type: "TEXT".to_string(),
            value: None,
        }
    }
}

/// Request payload sent to `POST /api/v2/statements`.
#[derive(Clone, Serialize)]
pub struct StatementRequest {
    pub statement: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bindings: Option<BTreeMap<String, BindingValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<BTreeMap<String, String>>,
}

impl fmt::Debug for StatementRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let binding_count = match &self.bindings {
            Some(map) => map.len(),
            None => 0,
        };
        let parameter_count = match &self.parameters {
            Some(map) => map.len(),
            None => 0,
        };
        formatter
            .debug_struct("StatementRequest")
            .field("database", &self.database)
            .field("schema", &self.schema)
            .field("binding_count", &binding_count)
            .field("parameter_count", &parameter_count)
            .finish()
    }
}

impl StatementRequest {
    /// Construct a single SQL statement request without bindings or parameters.
    #[must_use]
    pub fn new(statement: impl Into<String>) -> Self {
        Self {
            statement: statement.into(),
            database: None,
            schema: None,
            bindings: None,
            parameters: None,
        }
    }

    /// Scope the request to `database` and `schema`.
    #[must_use]
    pub fn with_scope(mut self, database: impl Into<String>, schema: impl Into<String>) -> Self {
        self.database = Some(database.into());
        self.schema = Some(schema.into());
        self
    }

    /// Attach positional SQL API v2 bindings (`"1"`, `"2"`, ...).
    #[must_use]
    pub fn with_bindings(mut self, bindings: Vec<BindingValue>) -> Self {
        let mut map = BTreeMap::new();
        for (index, binding) in bindings.into_iter().enumerate() {
            let position = index
                .checked_add(1)
                .assured("a Vec cannot hold usize::MAX bindings");
            map.insert(position.to_string(), binding);
        }
        self.bindings = Some(map);
        self
    }

    /// Attach explicit SQL API v2 `parameters` (used to verify Fakesnow's refusal and scripted
    /// server handling without proxy stripping).
    #[must_use]
    pub fn with_parameters(mut self, parameters: BTreeMap<String, String>) -> Self {
        self.parameters = Some(parameters);
        self
    }
}

/// Query-string and transport options for `POST /api/v2/statements`.
#[derive(Debug, Clone, Default)]
pub struct ExecutionOptions {
    pub request_id: Option<String>,
    pub retry: bool,
    pub async_exec: bool,
    pub nullable: bool,
    pub accept_gzip: bool,
}

/// Element field metadata inside a structured Snowflake `ARRAY` column descriptor.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct StructuredFieldMetaData {
    #[serde(rename = "type")]
    pub field_type: String,
    pub nullable: Option<bool>,
    pub precision: Option<u32>,
    pub scale: Option<u32>,
}

/// Column metadata inside `resultSetMetaData.rowType`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ColumnMetaData {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
    pub nullable: Option<bool>,
    pub precision: Option<u32>,
    pub scale: Option<u32>,
    #[serde(default)]
    pub fields: Vec<StructuredFieldMetaData>,
}

/// Partition descriptor inside `resultSetMetaData.partitionInfo`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionInfo {
    pub row_count: usize,
    pub uncompressed_size: Option<usize>,
}

/// Result-set metadata returned by a completed SQL API v2 statement.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultSetMetaData {
    pub format: Option<String>,
    pub num_rows: usize,
    pub row_type: Vec<ColumnMetaData>,
    #[serde(default)]
    pub partition_info: Vec<PartitionInfo>,
}

/// A completed synchronous or polled SQL API v2 statement result (HTTP 200).
#[derive(Clone, PartialEq, Eq)]
pub struct CompletedStatement {
    pub code: String,
    pub sql_state: Option<String>,
    pub message: Option<String>,
    pub statement_handle: Option<String>,
    pub request_id: Option<String>,
    pub metadata: ResultSetMetaData,
    pub data: Vec<Vec<Option<String>>>,
    pub content_encoding: Option<String>,
}

impl fmt::Debug for CompletedStatement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CompletedStatement")
            .field("code", &self.code)
            .field("sql_state", &self.sql_state)
            .field("statement_handle", &self.statement_handle)
            .field("num_rows", &self.metadata.num_rows)
            .field("page_rows", &self.data.len())
            .field("partitions", &self.metadata.partition_info.len())
            .field("content_encoding", &self.content_encoding)
            .finish()
    }
}

/// An asynchronous SQL API v2 statement still executing or canceled (HTTP 202).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningStatement {
    pub code: String,
    pub sql_state: Option<String>,
    pub message: Option<String>,
    pub statement_handle: String,
    pub statement_status_url: Option<String>,
}

/// A non-2xx SQL API v2 refusal or error payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlApiFailure {
    pub status: StatusCode,
    pub retry_after: Option<String>,
    pub code: Option<String>,
    pub sql_state: Option<String>,
    pub message: Option<String>,
    pub statement_handle: Option<String>,
}

/// Outcome of a `POST /api/v2/statements` or `GET /api/v2/statements/{handle}` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatementOutcome {
    Completed(CompletedStatement),
    Running(RunningStatement),
    Rejected(SqlApiFailure),
}

impl StatementOutcome {
    /// Expect a completed HTTP 200 result.
    pub fn into_completed(self) -> Result<CompletedStatement, SnowflakeClientError> {
        match self {
            Self::Completed(completed) => Ok(completed),
            Self::Running(running) => Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                status: StatusCode::ACCEPTED.as_u16(),
                code: Some(running.code),
                sql_state: running.sql_state,
            })),
            Self::Rejected(failure) => Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                status: failure.status.as_u16(),
                code: failure.code,
                sql_state: failure.sql_state,
            })),
        }
    }

    /// Expect a running HTTP 202 result.
    pub fn into_running(self) -> Result<RunningStatement, SnowflakeClientError> {
        match self {
            Self::Running(running) => Ok(running),
            Self::Completed(completed) => {
                Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                    status: StatusCode::OK.as_u16(),
                    code: Some(completed.code),
                    sql_state: completed.sql_state,
                }))
            }
            Self::Rejected(failure) => Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                status: failure.status.as_u16(),
                code: failure.code,
                sql_state: failure.sql_state,
            })),
        }
    }

    /// Expect a non-2xx refusal.
    pub fn into_rejected(self) -> Result<SqlApiFailure, SnowflakeClientError> {
        match self {
            Self::Rejected(failure) => Ok(failure),
            Self::Completed(completed) => {
                Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                    status: StatusCode::OK.as_u16(),
                    code: Some(completed.code),
                    sql_state: completed.sql_state,
                }))
            }
            Self::Running(running) => Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                status: StatusCode::ACCEPTED.as_u16(),
                code: Some(running.code),
                sql_state: running.sql_state,
            })),
        }
    }
}

/// Response to `POST /api/v2/statements/{handle}/cancel`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelResponse {
    pub code: String,
    pub sql_state: Option<String>,
    pub message: Option<String>,
    pub statement_handle: Option<String>,
}

/// A single continuation partition page returned by `GET /api/v2/statements/{handle}?partition=N`.
#[derive(Clone, PartialEq, Eq)]
pub struct PartitionPage {
    pub data: Vec<Vec<Option<String>>>,
    pub content_encoding: Option<String>,
}

impl fmt::Debug for PartitionPage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PartitionPage")
            .field("rows", &self.data.len())
            .field("content_encoding", &self.content_encoding)
            .finish()
    }
}

/// Complete row set assembled across partition 0 and every continuation partition.
#[derive(Clone, PartialEq, Eq)]
pub struct CompleteRowSet {
    pub rows: Vec<Vec<Option<String>>>,
    pub gzip_partitions: Vec<usize>,
}

impl fmt::Debug for CompleteRowSet {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CompleteRowSet")
            .field("total_rows", &self.rows.len())
            .field("gzip_partitions", &self.gzip_partitions)
            .finish()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCompletedPayload {
    code: Option<String>,
    sql_state: Option<String>,
    message: Option<String>,
    statement_handle: Option<String>,
    request_id: Option<String>,
    result_set_meta_data: Option<ResultSetMetaData>,
    data: Option<Vec<Vec<Option<String>>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawRunningPayload {
    code: Option<String>,
    sql_state: Option<String>,
    message: Option<String>,
    statement_handle: Option<String>,
    statement_status_url: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawErrorPayload {
    code: Option<String>,
    sql_state: Option<String>,
    message: Option<String>,
    statement_handle: Option<String>,
}

#[derive(Deserialize)]
struct RawPartitionPayload {
    data: Option<Vec<Vec<Option<String>>>>,
}

/// Public Snowflake SQL API v2 test client speaking verified HTTPS only to an explicit local origin.
#[derive(Clone)]
pub struct SnowflakeClient {
    origin: Url,
    bearer_token: String,
    http: Client,
}

impl fmt::Debug for SnowflakeClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SnowflakeClient")
            .field("origin", &self.origin.as_str())
            .field("bearer_token", &"<redacted>")
            .finish()
    }
}

impl SnowflakeClient {
    /// Construct a verified HTTPS test client trusting only `ca_pem`.
    pub fn new(
        origin: &str,
        ca_pem: &[u8],
        bearer_token: impl Into<String>,
    ) -> Result<Self, SnowflakeClientError> {
        Self::with_timeout(origin, ca_pem, bearer_token, DEFAULT_REQUEST_TIMEOUT)
    }

    /// Construct a verified HTTPS test client with an explicit per-request timeout.
    pub fn with_timeout(
        origin: &str,
        ca_pem: &[u8],
        bearer_token: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self, SnowflakeClientError> {
        let parsed_origin = validate_local_https_origin(origin)?;
        let certificate =
            Certificate::from_pem(ca_pem).change_context(SnowflakeClientError::TlsConfiguration)?;
        let http = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .tls_certs_only([certificate])
            .timeout(timeout)
            .build()
            .change_context(SnowflakeClientError::TlsConfiguration)?;
        Ok(Self {
            origin: parsed_origin,
            bearer_token: bearer_token.into(),
            http,
        })
    }

    /// The verified local HTTPS origin this client targets.
    #[must_use]
    pub fn origin(&self) -> &str {
        self.origin.as_str().trim_end_matches('/')
    }

    /// Execute a statement against `POST /api/v2/statements`.
    pub async fn execute(
        &self,
        request: &StatementRequest,
        options: &ExecutionOptions,
    ) -> Result<StatementOutcome, SnowflakeClientError> {
        let url = self.statements_url(options)?;
        let mut builder = self
            .http
            .post(url)
            .bearer_auth(&self.bearer_token)
            .header(ACCEPT, "application/json")
            .json(request);
        if options.accept_gzip {
            builder = builder.header(ACCEPT_ENCODING, "gzip");
        }
        let response = builder
            .send()
            .await
            .change_context(SnowflakeClientError::Transport)?;
        decode_statement_response(response).await
    }

    /// Submit a statement and discard the HTTP response body without reading it, simulating a
    /// client that lost the reply after the server accepted the request.
    pub async fn submit_and_discard_body(
        &self,
        request: &StatementRequest,
        options: &ExecutionOptions,
    ) -> Result<StatusCode, SnowflakeClientError> {
        let url = self.statements_url(options)?;
        let response = self
            .http
            .post(url)
            .bearer_auth(&self.bearer_token)
            .header(ACCEPT, "application/json")
            .json(request)
            .send()
            .await
            .change_context(SnowflakeClientError::Transport)?;
        let status = response.status();
        drop(response);
        Ok(status)
    }

    /// Poll `GET /api/v2/statements/{statement_handle}`.
    pub async fn statement_status(
        &self,
        statement_handle: &str,
    ) -> Result<StatementOutcome, SnowflakeClientError> {
        let mut url = self.origin.clone();
        url.path_segments_mut()
            .map_err(|()| Report::new(SnowflakeClientError::NonLocalOrigin))?
            .clear()
            .extend(["api", "v2", "statements", statement_handle]);
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.bearer_token)
            .header(ACCEPT, "application/json")
            .header(ACCEPT_ENCODING, "gzip")
            .send()
            .await
            .change_context(SnowflakeClientError::Transport)?;
        decode_statement_response(response).await
    }

    /// Fetch a single continuation partition `GET /api/v2/statements/{handle}?partition=N`.
    pub async fn fetch_partition(
        &self,
        statement_handle: &str,
        partition: usize,
    ) -> Result<PartitionPage, SnowflakeClientError> {
        let mut url = self.origin.clone();
        url.path_segments_mut()
            .map_err(|()| Report::new(SnowflakeClientError::NonLocalOrigin))?
            .clear()
            .extend(["api", "v2", "statements", statement_handle]);
        url.query_pairs_mut()
            .append_pair("partition", &partition.to_string());
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.bearer_token)
            .header(ACCEPT, "application/json")
            .header(ACCEPT_ENCODING, "gzip")
            .send()
            .await
            .change_context(SnowflakeClientError::Transport)?;
        let status = response.status();
        let (content_encoding, body) = read_decoded_body(response).await?;
        if status != StatusCode::OK {
            return Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                status: status.as_u16(),
                code: None,
                sql_state: None,
            }));
        }
        let parsed: RawPartitionPayload = serde_json::from_slice(&body).change_context(
            SnowflakeClientError::MalformedResponse {
                reason: "partition payload is not valid JSON",
            },
        )?;
        let data = parsed.data.ok_or_else(|| {
            Report::new(SnowflakeClientError::MalformedResponse {
                reason: "partition payload omitted data array",
            })
        })?;
        Ok(PartitionPage {
            data,
            content_encoding,
        })
    }

    /// Collect partition 0 and every continuation partition declared in `partitionInfo`, checking
    /// exact row counts and recording which partitions arrived gzip-compressed.
    pub async fn fetch_all_rows(
        &self,
        first_page: &CompletedStatement,
    ) -> Result<CompleteRowSet, SnowflakeClientError> {
        let mut rows = first_page.data.clone();
        let mut gzip_partitions = Vec::new();
        if first_page
            .content_encoding
            .as_deref()
            .is_some_and(|encoding| encoding.eq_ignore_ascii_case("gzip"))
        {
            gzip_partitions.push(0);
        }
        if first_page.metadata.partition_info.len() > 1 {
            let handle = first_page.statement_handle.as_deref().ok_or_else(|| {
                Report::new(SnowflakeClientError::MalformedResponse {
                    reason: "multi-partition response omitted statementHandle",
                })
            })?;
            for (index, partition_info) in first_page
                .metadata
                .partition_info
                .iter()
                .enumerate()
                .skip(1)
            {
                nervix_primitives::task::consume_budget().await;
                let page = self.fetch_partition(handle, index).await?;
                if page.data.len() != partition_info.row_count {
                    return Err(Report::new(SnowflakeClientError::MalformedResponse {
                        reason: "partition row count disagrees with partitionInfo",
                    }));
                }
                if page
                    .content_encoding
                    .as_deref()
                    .is_some_and(|encoding| encoding.eq_ignore_ascii_case("gzip"))
                {
                    gzip_partitions.push(index);
                }
                rows.extend(page.data);
            }
        }
        if rows.len() != first_page.metadata.num_rows {
            return Err(Report::new(SnowflakeClientError::MalformedResponse {
                reason: "assembled row count disagrees with resultSetMetaData.numRows",
            }));
        }
        Ok(CompleteRowSet {
            rows,
            gzip_partitions,
        })
    }

    /// Cancel an executing statement via `POST /api/v2/statements/{statement_handle}/cancel`.
    pub async fn cancel_statement(
        &self,
        statement_handle: &str,
    ) -> Result<CancelResponse, SnowflakeClientError> {
        let mut url = self.origin.clone();
        url.path_segments_mut()
            .map_err(|()| Report::new(SnowflakeClientError::NonLocalOrigin))?
            .clear()
            .extend(["api", "v2", "statements", statement_handle, "cancel"]);
        let response = self
            .http
            .post(url)
            .bearer_auth(&self.bearer_token)
            .header(ACCEPT, "application/json")
            .send()
            .await
            .change_context(SnowflakeClientError::Transport)?;
        let status = response.status();
        let (_, body) = read_decoded_body(response).await?;
        if status != StatusCode::OK {
            return Err(Report::new(SnowflakeClientError::UnexpectedOutcome {
                status: status.as_u16(),
                code: None,
                sql_state: None,
            }));
        }
        serde_json::from_slice(&body).change_context(SnowflakeClientError::MalformedResponse {
            reason: "cancel response is not valid JSON",
        })
    }

    fn statements_url(&self, options: &ExecutionOptions) -> Result<Url, SnowflakeClientError> {
        let mut url = self.origin.clone();
        url.path_segments_mut()
            .map_err(|()| Report::new(SnowflakeClientError::NonLocalOrigin))?
            .clear()
            .extend(["api", "v2", "statements"]);
        {
            let mut query = url.query_pairs_mut();
            if let Some(request_id) = &options.request_id {
                query.append_pair("requestId", request_id);
            }
            if options.retry {
                query.append_pair("retry", "true");
            }
            if options.async_exec {
                query.append_pair("async", "true");
            }
            if options.nullable {
                query.append_pair("nullable", "true");
            }
        }
        Ok(url)
    }
}

async fn decode_statement_response(
    response: reqwest::Response,
) -> Result<StatementOutcome, SnowflakeClientError> {
    let status = response.status();
    let retry_after = header_string(response.headers(), RETRY_AFTER);
    let (content_encoding, body) = read_decoded_body(response).await?;

    if status == StatusCode::OK {
        return decode_completed_payload(&body, content_encoding).map(StatementOutcome::Completed);
    }
    if status == StatusCode::ACCEPTED {
        return decode_running_payload(&body).map(StatementOutcome::Running);
    }

    let parsed: Option<RawErrorPayload> = serde_json::from_slice(&body).ok();
    let (code, sql_state, message, statement_handle) = match parsed {
        Some(payload) => (
            payload.code,
            payload.sql_state,
            payload.message,
            payload.statement_handle,
        ),
        None => (None, None, None, None),
    };
    Ok(StatementOutcome::Rejected(SqlApiFailure {
        status,
        retry_after,
        code,
        sql_state,
        message,
        statement_handle,
    }))
}

fn decode_completed_payload(
    body: &[u8],
    content_encoding: Option<String>,
) -> Result<CompletedStatement, SnowflakeClientError> {
    let parsed: RawCompletedPayload =
        serde_json::from_slice(body).change_context(SnowflakeClientError::MalformedResponse {
            reason: "completed statement payload is not valid JSON",
        })?;
    let metadata = parsed.result_set_meta_data.ok_or_else(|| {
        Report::new(SnowflakeClientError::MalformedResponse {
            reason: "completed statement payload omitted resultSetMetaData",
        })
    })?;
    if metadata.row_type.is_empty() {
        return Err(Report::new(SnowflakeClientError::MalformedResponse {
            reason: "resultSetMetaData.rowType is empty",
        }));
    }
    let data = parsed.data.ok_or_else(|| {
        Report::new(SnowflakeClientError::MalformedResponse {
            reason: "completed statement payload omitted data array",
        })
    })?;
    let expected_columns = metadata.row_type.len();
    for row in &data {
        if row.len() != expected_columns {
            return Err(Report::new(SnowflakeClientError::MalformedResponse {
                reason: "row column count disagrees with resultSetMetaData.rowType",
            }));
        }
    }
    let code = parsed.code.ok_or_else(|| {
        Report::new(SnowflakeClientError::MalformedResponse {
            reason: "completed statement payload omitted code",
        })
    })?;
    Ok(CompletedStatement {
        code,
        sql_state: parsed.sql_state,
        message: parsed.message,
        statement_handle: parsed.statement_handle,
        request_id: parsed.request_id,
        metadata,
        data,
        content_encoding,
    })
}

fn decode_running_payload(body: &[u8]) -> Result<RunningStatement, SnowflakeClientError> {
    let parsed: RawRunningPayload =
        serde_json::from_slice(body).change_context(SnowflakeClientError::MalformedResponse {
            reason: "async statement payload is not valid JSON",
        })?;
    let code = parsed.code.ok_or_else(|| {
        Report::new(SnowflakeClientError::MalformedResponse {
            reason: "async statement payload omitted code",
        })
    })?;
    let statement_handle = parsed.statement_handle.ok_or_else(|| {
        Report::new(SnowflakeClientError::MalformedResponse {
            reason: "async statement payload omitted statementHandle",
        })
    })?;
    Ok(RunningStatement {
        code,
        sql_state: parsed.sql_state,
        message: parsed.message,
        statement_handle,
        statement_status_url: parsed.statement_status_url,
    })
}

async fn read_decoded_body(
    response: reqwest::Response,
) -> Result<(Option<String>, Vec<u8>), SnowflakeClientError> {
    let content_encoding = header_string(response.headers(), CONTENT_ENCODING);
    let raw = response
        .bytes()
        .await
        .change_context(SnowflakeClientError::IncompleteBody)?;
    if content_encoding
        .as_deref()
        .is_some_and(|encoding| encoding.eq_ignore_ascii_case("gzip"))
    {
        let mut decoder = GzDecoder::new(raw.as_ref());
        let mut decoded = Vec::new();
        decoder
            .read_to_end(&mut decoded)
            .change_context(SnowflakeClientError::GzipDecode)?;
        Ok((content_encoding, decoded))
    } else {
        Ok((content_encoding, raw.to_vec()))
    }
}

/// Expected structured Snowflake `ARRAY` column metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StructuredArrayExpectation {
    pub element_type: String,
    pub element_nullable: bool,
    pub precision: Option<u32>,
    pub scale: Option<u32>,
}

/// Verify that a `ColumnMetaData` reports a genuine structured Snowflake `ARRAY` with exact
/// element type, nullability, precision and scale (refusing `variant` or mismatched metadata).
pub fn validate_structured_array_metadata(
    column: &ColumnMetaData,
    expected: &StructuredArrayExpectation,
) -> Result<(), SnowflakeClientError> {
    if !column.col_type.eq_ignore_ascii_case("array") {
        return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
            reason: format!(
                "column {} reported type {} instead of structured array",
                column.name, column.col_type
            ),
        }));
    }
    let Some(element) = column.fields.first() else {
        return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
            reason: format!(
                "column {} reported array without structured element fields",
                column.name
            ),
        }));
    };
    if !element
        .field_type
        .eq_ignore_ascii_case(&expected.element_type)
    {
        return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
            reason: format!(
                "column {} element type {} disagrees with expected {}",
                column.name, element.field_type, expected.element_type
            ),
        }));
    }
    if element.nullable != Some(expected.element_nullable) {
        return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
            reason: format!(
                "column {} element nullability {:?} disagrees with expected {}",
                column.name, element.nullable, expected.element_nullable
            ),
        }));
    }
    if element.precision != expected.precision || element.scale != expected.scale {
        return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
            reason: format!(
                "column {} element precision/scale ({:?}, {:?}) disagrees with ({:?}, {:?})",
                column.name, element.precision, element.scale, expected.precision, expected.scale
            ),
        }));
    }
    Ok(())
}

/// Parse a JSON array cell and verify every element carries the exact expected decimal token
/// without scientific notation or float rounding.
pub fn validate_exact_decimal_json_array(
    cell_json: &str,
    expected_tokens: &[&str],
) -> Result<(), SnowflakeClientError> {
    let elements: Vec<Box<RawValue>> = serde_json::from_str(cell_json).change_context(
        SnowflakeClientError::StructuredArrayMismatch {
            reason: "cell value is not a valid JSON array".to_string(),
        },
    )?;
    if elements.len() != expected_tokens.len() {
        return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
            reason: format!(
                "JSON array length {} disagrees with expected {}",
                elements.len(),
                expected_tokens.len()
            ),
        }));
    }
    for (index, (raw, expected)) in elements.iter().zip(expected_tokens.iter()).enumerate() {
        let token = raw.get().trim();
        let unquoted = strip_surrounding_quotes(token);
        if unquoted.contains(['e', 'E']) {
            return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
                reason: format!(
                    "element {index} used scientific notation, indicating float rounding"
                ),
            }));
        }
        if unquoted != *expected {
            return Err(Report::new(SnowflakeClientError::StructuredArrayMismatch {
                reason: format!("element {index} did not match exact decimal representation"),
            }));
        }
    }
    Ok(())
}

fn header_string(
    headers: &reqwest::header::HeaderMap,
    name: reqwest::header::HeaderName,
) -> Option<String> {
    let value = headers.get(name)?;
    let Ok(text) = value.to_str() else {
        return None;
    };
    Some(text.to_owned())
}

fn strip_surrounding_quotes(token: &str) -> &str {
    let Some(without_prefix) = token.strip_prefix('"') else {
        return token;
    };
    let Some(without_both) = without_prefix.strip_suffix('"') else {
        return token;
    };
    without_both
}

#[cfg(test)]
mod tests {
    use super::{
        ColumnMetaData, StructuredArrayExpectation, StructuredFieldMetaData,
        validate_exact_decimal_json_array, validate_local_https_origin,
        validate_structured_array_metadata,
    };

    #[test]
    fn origin_validation_allows_only_explicit_local_https_targets() {
        assert!(validate_local_https_origin("https://localhost:8443").is_ok());
        assert!(validate_local_https_origin("https://127.0.0.1:18443").is_ok());
        assert!(validate_local_https_origin("https://snowflake.nervix.test:8443").is_ok());

        for disallowed in [
            "http://localhost:8443",
            "https://localhost",
            "https://account.snowflakecomputing.com:443",
            "https://example.com:8443",
            "https://user:pass@localhost:8443",
            "https://localhost:8443/api/v2/statements",
            "https://nervix.test:8443",
        ] {
            assert!(
                validate_local_https_origin(disallowed).is_err(),
                "origin {disallowed} must be rejected"
            );
        }
    }

    #[test]
    fn structured_array_and_exact_decimal_validators_reject_variant_and_rounded_values() {
        let expected = StructuredArrayExpectation {
            element_type: "fixed".to_string(),
            element_nullable: false,
            precision: Some(30),
            scale: Some(9),
        };
        let valid_column = ColumnMetaData {
            name: "AMOUNTS".to_string(),
            col_type: "array".to_string(),
            nullable: Some(false),
            precision: None,
            scale: None,
            fields: vec![StructuredFieldMetaData {
                field_type: "fixed".to_string(),
                nullable: Some(false),
                precision: Some(30),
                scale: Some(9),
            }],
        };
        assert!(validate_structured_array_metadata(&valid_column, &expected).is_ok());

        let variant_column = ColumnMetaData {
            col_type: "variant".to_string(),
            fields: Vec::new(),
            ..valid_column.clone()
        };
        assert!(validate_structured_array_metadata(&variant_column, &expected).is_err());

        assert!(
            validate_exact_decimal_json_array(
                "[123456789012345678901.123456789]",
                &["123456789012345678901.123456789"]
            )
            .is_ok()
        );
        assert!(
            validate_exact_decimal_json_array(
                "[1.2345678901234568e+20]",
                &["123456789012345678901.123456789"]
            )
            .is_err()
        );
    }
}
