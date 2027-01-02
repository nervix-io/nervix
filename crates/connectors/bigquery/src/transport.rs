//! BigQuery HTTPS REST (`tables.get`) and HTTP/2 gRPC (`AppendRows`) transports.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Building the REST HTTP client and gRPC channel through the node's DNS resolver and
//!   outward TLS policy with explicit connect and attempt deadlines, routing headers
//!   (`x-goog-request-params`), sensitive bearer authorization, reusable bidirectional
//!   `AppendRows` stream lifecycle with the token each stream was opened with, and distinguishing
//!   pre-send connection failures from uncertain lost replies after send.
//! - **Depends on.** `reqwest`, `tonic`, `hyper-util`, `hyper-rustls`, `googleapis-tonic-google-cloud-bigquery-storage-v1`,
//!   `nervix-connector`, `nervix-dns`, and [`crate::authorization`], [`crate::config`],
//!   [`crate::errors`], [`crate::schema`].
//! - **Must not know.** Arrow batches, emitter batch packing, client places, how a token is
//!   obtained or graph state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns BigQuery REST and Storage Write gRPC transports"
    )
)]

use std::time::Duration;

use error_stack::{Report, ResultExt as _};
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, AppendRowsResponse, ProtoRows,
    append_rows_request::{ProtoData, Rows},
    append_rows_response::Response as AppendResponseKind,
    big_query_write_client::BigQueryWriteClient,
};
use hyper_util::client::legacy::connect::HttpConnector;
use meticulous::ResultExt as _;
use nervix_connector::{
    AnchoredClientConfig, ClientConfigReader, EmitterHost, EmitterStartResult,
    EntityVerificationError, Http2Windows, OutwardTlsPolicy, RustlsClientConfigProvider,
    physical_time::actual_utc_now,
};
use nervix_connector_bigquery_declarations::BigQueryDeclarations;
use nervix_dns::DnsResolver;
use nervix_models::{
    BIGQUERY_APPEND_STREAM_REQUESTS, BIGQUERY_HTTP2_CONNECTION_WINDOW_BYTES,
    BIGQUERY_HTTP2_STREAM_WINDOW_BYTES, ClientConfigEntry, ConnectorKind,
};
use nervix_primitives::{sync::mpsc, time::timeout};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use prost_types::DescriptorProto;
use reqwest::{
    Client as HttpClient,
    header::{AUTHORIZATION, HeaderValue},
    redirect,
};
use thiserror::Error;
use tonic::{
    Request as GrpcRequest, Status as GrpcStatus, Streaming,
    metadata::MetadataValue,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

use crate::{
    authorization::{Authorization, RequestToken},
    config::{AccessToken, BigQuerySettings, invalid_configuration},
    encode::FirstRequestSizer,
    errors::{GrpcFailureClassification, RequestFailure, classify_rest_error},
    schema::TableMetadata,
    sign_in::TokenMark,
};

const BIGQUERY: ConnectorKind = ConnectorKind::BigQuery;

/// Routing header required by Google Cloud Storage Write API for regional routing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "Google's Storage Write API regional routing header")
)]
const ROUTING_HEADER: &str = "x-goog-request-params";

/// Maximum REST `tables.get` response body size accepted by the emitter.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "4 MiB comfortably holds any BigQuery table schema metadata response while \
                  bounding memory against a misbehaving peer"
    )
)]
const MAX_TABLES_GET_BODY_BYTES: usize = 4 * 1024 * 1024;
const _: () = assert!(
    nervix_models::BIGQUERY_TABLE_METADATA_BYTES == 4 * 1024 * 1024,
    "REST tables.get body limit must match DeclaredBounds"
);

/// Maximum gRPC `AppendRowsResponse` decoding size.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "4 MiB holds AppendRowsResponse including updated_schema and row_errors while \
                  preventing unbounded allocation"
    )
)]
const MAX_GRPC_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const _: () = assert!(
    nervix_models::BIGQUERY_GRPC_RESPONSE_BYTES == 4 * 1024 * 1024,
    "gRPC response decoding limit must match DeclaredBounds"
);

/// The HTTP/2 receive windows of every connection a BigQuery client opens.
pub(crate) fn http2_windows() -> Http2Windows {
    Http2Windows {
        stream: u32::try_from(BIGQUERY_HTTP2_STREAM_WINDOW_BYTES)
            .assured("the BigQuery HTTP/2 stream window fits u32"),
        connection: u32::try_from(BIGQUERY_HTTP2_CONNECTION_WINDOW_BYTES)
            .assured("the BigQuery HTTP/2 connection window fits u32"),
    }
}

/// Why a REST `tables.get` call failed before receiving a valid JSON table schema.
#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "REST transport errors describe transport or parse failure without quoting tokens"
    )
)]
pub(crate) enum RestTransportError {
    #[error("{BIGQUERY} REST tables.get did not connect within connect_timeout_ms {timeout:?}")]
    ConnectTimedOut { timeout: Duration },
    #[error("{BIGQUERY} REST tables.get did not finish within timeout_ms {timeout:?}")]
    TimedOut { timeout: Duration },
    #[error("{BIGQUERY} REST tables.get failed to reach endpoint")]
    Request,
    #[error("{BIGQUERY} REST tables.get response exceeded {limit} bytes")]
    ResponseTooLarge { limit: usize },
    /// Where the answer stops being table metadata. What stands there is BigQuery's text and is not
    /// repeated.
    #[error(
        "{BIGQUERY} REST tables.get response could not be parsed as table metadata at line {line} \
         column {column}"
    )]
    InvalidJson { line: usize, column: usize },
}

/// Why per-RPC gRPC metadata could not be formatted for an `AppendRows` call.
#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "gRPC metadata errors never quote token or credential bytes"
    )
)]
enum GrpcMetadataError {
    #[error("{BIGQUERY} access token cannot be formatted as gRPC metadata")]
    InvalidAccessToken,
    #[error("{BIGQUERY} write stream cannot be formatted as routing metadata")]
    InvalidRoutingHeader,
}

/// Outcome of one `AppendRows` attempt on the Storage Write API `_default` stream.
pub(crate) enum AppendOutcome {
    /// BigQuery confirmed the append via `AppendResult`.
    Confirmed { updated_schema: bool },
    /// BigQuery returned a definitive response without `AppendResult`, proving zero rows were
    /// accepted (either `row_errors` or `Response::Error`).
    RejectedResponse(AppendRowsResponse),
    /// Failure occurred before the append frame was handed to an active bidirectional stream
    /// (e.g., opening the stream failed, DNS/connect/TLS error, or server immediately refused the
    /// stream handshake with a gRPC status before receiving rows).
    FailedBeforeSend {
        classification: GrpcFailureClassification,
        message: String,
    },
    /// The append request was sent into the stream and BigQuery returned an explicit gRPC error
    /// status on the stream (e.g., `UNAUTHENTICATED`, `PERMISSION_DENIED`, `INVALID_ARGUMENT`,
    /// `RESOURCE_EXHAUSTED`).
    StreamStatusAfterSend {
        classification: GrpcFailureClassification,
        uncertain: bool,
        message: String,
    },
    /// Reply was lost after the request was handed to a stream (stream EOF without reply, timeout
    /// waiting for the stream to open or for the reply, or transport reset). Whether BigQuery
    /// stored the batch is unknown.
    UncertainLostReply { message: String },
}

impl AppendOutcome {
    /// Whether BigQuery no longer accepts the token the append was authorized by.
    pub(crate) fn refuses_token(&self) -> bool {
        match self {
            Self::FailedBeforeSend { classification, .. }
            | Self::StreamStatusAfterSend { classification, .. } => classification.refuses_token,
            Self::RejectedResponse(AppendRowsResponse {
                response: Some(AppendResponseKind::Error(status)),
                ..
            }) => GrpcFailureClassification::from_rpc_status(status.code).refuses_token,
            Self::RejectedResponse(_)
            | Self::Confirmed { .. }
            | Self::UncertainLostReply { .. } => false,
        }
    }
}

/// An open `AppendRows` stream on which BigQuery has answered every append it was given.
pub(crate) struct ActiveStream {
    sender: mpsc::Sender<AppendRowsRequest>,
    responses: Streaming<AppendRowsResponse>,
    /// The service account's token the stream was opened with.
    opened_with: Option<TokenMark>,
}

impl ActiveStream {
    /// Why BigQuery ended the stream after its last answer. The append that found out was never
    /// sent, and a refused token is known by this status alone.
    async fn ended_before_append(mut self) -> AppendOutcome {
        match self.responses.message().await {
            Err(status) => {
                let classification = GrpcFailureClassification::from_tonic_status(&status);
                let message = format!(
                    "{BIGQUERY} AppendRows stream ended with {} before the append was sent",
                    classification.code_name
                );
                AppendOutcome::FailedBeforeSend {
                    classification,
                    message,
                }
            }
            // BigQuery ended the stream without saying why.
            Ok(_) => AppendOutcome::FailedBeforeSend {
                classification: GrpcFailureClassification::from_tonic_status(
                    &GrpcStatus::unavailable("AppendRows stream closed before send"),
                ),
                message: format!("{BIGQUERY} AppendRows stream closed before send"),
            },
        }
    }
}

/// What the next append travels on.
///
/// It owns the open stream while the append runs. An append that is cut off or runs out of time
/// takes the stream with it, so no later append can read the answer it left behind.
pub(crate) enum AppendPath {
    /// The open stream, which the token it was opened with still authorizes.
    Open(ActiveStream),
    /// A new stream, which this token opens.
    New(RequestToken),
}

impl AppendPath {
    /// The service account's token that authorizes the append.
    pub(crate) fn mark(&self) -> Option<TokenMark> {
        match self {
            Self::Open(stream) => stream.opened_with,
            Self::New(token) => token.mark(),
        }
    }
}

/// How one append ended, and the stream it leaves open for the next one.
struct AppendExchange {
    outcome: AppendOutcome,
    stream: Option<ActiveStream>,
}

impl AppendExchange {
    /// An append whose stream ended with it.
    fn ended(outcome: AppendOutcome) -> Self {
        Self {
            outcome,
            stream: None,
        }
    }
}

/// Owns the REST HTTP client, lazy gRPC channel, and reusable bidirectional `AppendRows` stream.
pub(crate) struct BigQueryTransport {
    settings: BigQuerySettings,
    rest_client: HttpClient,
    grpc_channel: Channel,
    stream: Option<ActiveStream>,
}

impl BigQueryTransport {
    /// Builds the REST client and lazy gRPC channel without performing any network I/O.
    pub(crate) fn new(
        settings: BigQuerySettings,
        config: &[ClientConfigEntry],
        dns: DnsResolver,
        tls_policy: &OutwardTlsPolicy,
    ) -> EmitterStartResult<Self> {
        let reader = ClientConfigReader::for_connector::<BigQueryDeclarations>(config);
        let AnchoredClientConfig {
            config: base_tls,
            anchors,
        } = RustlsClientConfigProvider::new(reader, tls_policy)
            .build_with_anchors()
            .map_err(invalid_configuration)?;
        let windows = http2_windows();
        let connect_timeout = settings.connect_timeout.bound();

        // REST HTTP client: explicit HTTPS, no proxy, no redirects, no driver retry, node DNS,
        // connect_timeout_ms + timeout_ms.
        let rest_tls = (*base_tls).clone();
        let rest_client = HttpClient::builder()
            .dns_resolver(dns.clone())
            .connect_timeout(connect_timeout)
            .timeout(settings.request_timeout.bound())
            .no_proxy()
            .redirect(redirect::Policy::none())
            .retry(reqwest::retry::never())
            .http2_initial_stream_window_size(windows.stream)
            .http2_initial_connection_window_size(windows.connection)
            .tls_backend_preconfigured(rest_tls)
            .build()
            .map_err(|err| invalid_configuration(Report::new(err.without_url())))?;

        // Storage Write gRPC channel: explicit HTTPS/HTTP2 over node DNS + OutwardTlsPolicy. It
        // trusts exactly the servers the REST client trusts.
        let grpc_tls = ClientTlsConfig::new()
            .crypto_provider(tls_policy.provider())
            .trust_anchors(anchors.roots.iter().cloned())
            .assume_http2(true);

        let endpoint = Endpoint::from_shared(settings.write_endpoint.as_str().to_owned())
            .map_err(|err| invalid_configuration(Report::new(err)))?
            .tls_config(grpc_tls)
            .map_err(|err| invalid_configuration(Report::new(err)))?
            .connect_timeout(connect_timeout)
            .tcp_nodelay(true)
            .initial_stream_window_size(windows.stream)
            .initial_connection_window_size(windows.connection);
        let mut http_connector = HttpConnector::new_with_resolver(dns);
        http_connector.enforce_http(false);
        http_connector.set_nodelay(true);
        http_connector.set_connect_timeout(Some(connect_timeout));
        let grpc_channel = endpoint.connect_with_connector_lazy(http_connector);

        Ok(Self {
            settings,
            rest_client,
            grpc_channel,
            stream: None,
        })
    }

    /// Formats the canonical Storage Write API `_default` stream resource name.
    pub(crate) fn default_stream_name(&self, table: &str) -> String {
        format!(
            "projects/{}/datasets/{}/tables/{}/streams/_default",
            self.settings.project, self.settings.dataset, table
        )
    }

    /// Drops any open bidirectional `AppendRows` stream so the next append reconnects and sends
    /// `write_stream` + `writer_schema` cleanly.
    pub(crate) fn close_stream(&mut self) {
        self.stream = None;
    }

    /// Waits until BigQuery has ended the stream that is open between two appends.
    #[cfg(test)]
    pub(crate) async fn until_stream_ends(&self) {
        let stream = self
            .stream
            .as_ref()
            .expect("the last append left a stream open");
        stream.sender.closed().await;
    }

    /// Performs a read-only REST `tables.get` verification request for `table`, authorized by
    /// `token`.
    pub(crate) async fn get_table_metadata(
        &self,
        token: &AccessToken,
        table: &str,
    ) -> Result<TableMetadata, Report<EntityVerificationError>> {
        let request_timeout = self.settings.request_timeout.bound();
        let mut url = self.settings.endpoint.clone();
        url.path_segments_mut()
            .map_err(|()| {
                Report::new(RestTransportError::Request).change_context(
                    EntityVerificationError::Unavailable {
                        kind: "table",
                        name: table.to_owned(),
                    },
                )
            })?
            .clear()
            .extend([
                "bigquery",
                "v2",
                "projects",
                self.settings.project.as_str(),
                "datasets",
                self.settings.dataset.as_str(),
                "tables",
                table,
            ]);

        let mut bearer = HeaderValue::from_str(&token.bearer_header()).map_err(|_| {
            Report::new(RestTransportError::Request).change_context(
                EntityVerificationError::Refused {
                    kind: "table",
                    name: table.to_owned(),
                },
            )
        })?;
        bearer.set_sensitive(true);

        #[cfg_attr(
            nervix_lint,
            nervix::timer(
                deadline,
                reason = "enforces the BigQuery client's configured timeout_ms deadline on REST \
                          tables.get"
            )
        )]
        let timed = timeout(
            request_timeout,
            self.rest_client
                .get(url)
                .header(AUTHORIZATION, bearer)
                .send(),
        )
        .await;
        let send_result = match timed {
            Ok(result) => result,
            Err(_) => {
                return Err(Report::new(RestTransportError::TimedOut {
                    timeout: request_timeout,
                })
                .change_context(EntityVerificationError::Unavailable {
                    kind: "table",
                    name: table.to_owned(),
                }));
            }
        };
        let response = match send_result {
            Ok(response) => response,
            Err(err) => {
                // Drop URL/credentials from reqwest error.
                let sanitized = err.without_url();
                let detail = sanitized.to_string();
                let has_timeout = sanitized.is_timeout()
                    || detail.contains("timed out")
                    || detail.contains("deadline has elapsed");
                let is_connect_timeout = sanitized.is_connect() && has_timeout;
                let context = if is_connect_timeout {
                    RestTransportError::ConnectTimedOut {
                        timeout: self.settings.connect_timeout.bound(),
                    }
                } else if has_timeout {
                    RestTransportError::TimedOut {
                        timeout: request_timeout,
                    }
                } else {
                    RestTransportError::Request
                };
                return Err(Report::new(RequestFailure::from(sanitized))
                    .change_context(context)
                    .change_context(EntityVerificationError::Unavailable {
                        kind: "table",
                        name: table.to_owned(),
                    })
                    .attach_printable(detail));
            }
        };

        let status = response.status();
        let headers = response.headers().clone();
        let received_at = actual_utc_now();

        let body = read_bounded_http_body(response, MAX_TABLES_GET_BODY_BYTES, table).await?;
        if !status.is_success() {
            let (report, _hint, _code) =
                classify_rest_error(table, status, &headers, &body, received_at);
            return Err(report);
        }

        serde_json::from_slice::<TableMetadata>(&body).map_err(|error| {
            Report::new(RestTransportError::InvalidJson {
                line: error.line(),
                column: error.column(),
            })
            .change_context(EntityVerificationError::Unavailable {
                kind: "table",
                name: table.to_owned(),
            })
        })
    }

    /// What the next append travels on: the open stream while `authorization` still admits it, and
    /// otherwise a new one, whose token can take a sign-in first. BigQuery has answered every
    /// append of the open stream by now, so nothing is lost when it ends here.
    pub(crate) async fn append_path(
        &mut self,
        authorization: &Authorization,
        host: &EmitterHost,
    ) -> Result<AppendPath, Report<EntityVerificationError>> {
        if let Some(stream) = self.stream.take()
            && authorization.admits(stream.opened_with, actual_utc_now())
        {
            return Ok(AppendPath::Open(stream));
        }
        let token = authorization.token(host).await?;
        Ok(AppendPath::New(token))
    }

    /// Sends one `AppendRows` batch on `path` and waits for its answer, both within the client's
    /// `timeout_ms`. A new stream starts with `write_stream` and `writer_schema`.
    pub(crate) async fn append_rows(
        &mut self,
        path: AppendPath,
        write_stream: &str,
        descriptor: &DescriptorProto,
        serialized_rows: Vec<Vec<u8>>,
        measured_first_request_bytes: u64,
    ) -> AppendOutcome {
        let timeout_budget = self.settings.request_timeout.bound();
        #[cfg_attr(
            nervix_lint,
            nervix::timer(
                deadline,
                reason = "enforces the BigQuery client's configured timeout_ms deadline on \
                          Storage Write API AppendRows"
            )
        )]
        let result = timeout(
            timeout_budget,
            self.exchange(
                path,
                write_stream,
                descriptor,
                serialized_rows,
                measured_first_request_bytes,
            ),
        )
        .await;

        match result {
            Ok(AppendExchange { outcome, stream }) => {
                self.stream = stream;
                outcome
            }
            // The stream had the append before the deadline passed, a new one from the moment it
            // began to open, so BigQuery may have stored the rows.
            Err(_) => AppendOutcome::UncertainLostReply {
                message: format!(
                    "{BIGQUERY} AppendRows did not finish within timeout_ms {timeout_budget:?}"
                ),
            },
        }
    }

    async fn exchange(
        &self,
        path: AppendPath,
        write_stream: &str,
        descriptor: &DescriptorProto,
        serialized_rows: Vec<Vec<u8>>,
        measured_first_request_bytes: u64,
    ) -> AppendExchange {
        let mut stream = match path {
            AppendPath::Open(stream) => {
                // Subsequent requests on the same healthy stream omit writer_schema while
                // preserving write_stream compatibility with both real BigQuery and the pinned
                // local emulator.
                let request = AppendRowsRequest {
                    write_stream: write_stream.to_owned(),
                    rows: Some(Rows::ProtoRows(ProtoData {
                        writer_schema: None,
                        rows: Some(ProtoRows { serialized_rows }),
                    })),
                    ..AppendRowsRequest::default()
                };
                if stream.sender.send(request).await.is_err() {
                    return AppendExchange::ended(stream.ended_before_append().await);
                }
                stream
            }
            AppendPath::New(token) => {
                let request = FirstRequestSizer::build_verified_first_request(
                    write_stream.to_owned(),
                    descriptor.clone(),
                    serialized_rows,
                    measured_first_request_bytes,
                );
                let queue_capacity = usize::try_from(BIGQUERY_APPEND_STREAM_REQUESTS)
                    .assured("the two-request AppendRows queue fits usize");
                let (sender, rx) = mpsc::channel::<AppendRowsRequest>(queue_capacity);
                // Queue the first request before initiating the bidi RPC so tonic writes headers +
                // first message promptly and a connection failure is clearly observed.
                sender
                    .send(request)
                    .await
                    .assured("fresh channel receiver is alive");
                let outbound = tokio_stream_from_mpsc(rx);
                let mut grpc_req = GrpcRequest::new(outbound);
                if let Err(err) = attach_grpc_metadata(&mut grpc_req, token.value(), write_stream) {
                    return AppendExchange::ended(AppendOutcome::FailedBeforeSend {
                        classification: GrpcFailureClassification::from_tonic_status(
                            &GrpcStatus::invalid_argument("invalid metadata"),
                        ),
                        message: err.to_string(),
                    });
                }
                let mut client = BigQueryWriteClient::new(self.grpc_channel.clone())
                    .max_decoding_message_size(MAX_GRPC_RESPONSE_BYTES);
                let responses = match client.append_rows(grpc_req).await {
                    Ok(resp) => resp.into_inner(),
                    Err(status) => {
                        let classification = GrpcFailureClassification::from_tonic_status(&status);
                        let message = format!(
                            "{BIGQUERY} AppendRows failed with {}",
                            classification.code_name
                        );
                        // On a brand-new stream whose response headers never arrived:
                        // if tonic returned a transport/connection error (source is Some) or an
                        // auth / permission / not-found refusal, treat transport drop after headers
                        // or unclear network reset carefully.
                        let uncertain = is_uncertain_grpc_status(&status, false);
                        if uncertain {
                            return AppendExchange::ended(AppendOutcome::UncertainLostReply {
                                message,
                            });
                        }
                        return AppendExchange::ended(AppendOutcome::FailedBeforeSend {
                            classification,
                            message,
                        });
                    }
                };
                ActiveStream {
                    sender,
                    responses,
                    opened_with: token.mark(),
                }
            }
        };

        // Wait for the single corresponding AppendRowsResponse in exact FIFO order on this stream.
        match stream.responses.message().await {
            Ok(Some(response)) => AppendExchange {
                outcome: classify_append_response(response),
                stream: Some(stream),
            },
            Ok(None) => AppendExchange::ended(AppendOutcome::UncertainLostReply {
                message: format!("{BIGQUERY} AppendRows stream ended without a reply"),
            }),
            Err(status) => {
                let classification = GrpcFailureClassification::from_tonic_status(&status);
                let uncertain = is_uncertain_grpc_status(&status, true);
                let message = format!(
                    "{BIGQUERY} AppendRows failed with {}",
                    classification.code_name
                );
                AppendExchange::ended(AppendOutcome::StreamStatusAfterSend {
                    classification,
                    uncertain,
                    message,
                })
            }
        }
    }
}

fn classify_append_response(response: AppendRowsResponse) -> AppendOutcome {
    match response.response {
        Some(AppendResponseKind::AppendResult(_)) => AppendOutcome::Confirmed {
            updated_schema: response.updated_schema.is_some(),
        },
        Some(AppendResponseKind::Error(_)) | None => AppendOutcome::RejectedResponse(response),
    }
}

fn is_uncertain_grpc_status(status: &GrpcStatus, after_stream_established: bool) -> bool {
    // Explicit server application refusals that prove BigQuery did not commit the append:
    if matches!(
        status.code(),
        tonic::Code::Unauthenticated
            | tonic::Code::PermissionDenied
            | tonic::Code::InvalidArgument
            | tonic::Code::NotFound
            | tonic::Code::FailedPrecondition
            | tonic::Code::Unimplemented
            | tonic::Code::OutOfRange
    ) && std::error::Error::source(status).is_none()
    {
        return false;
    }
    // Any transport reset, deadline, unknown/unavailable/internal/aborted error AFTER the append
    // request was transmitted into the stream leaves the append outcome uncertain!
    after_stream_established
        || matches!(
            status.code(),
            tonic::Code::Unknown
                | tonic::Code::DeadlineExceeded
                | tonic::Code::Unavailable
                | tonic::Code::Internal
                | tonic::Code::Aborted
                | tonic::Code::Cancelled
        )
}

/// RFC 3986 unreserved characters are left unencoded in Google's `x-goog-request-params` value.
const ROUTING_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

fn attach_grpc_metadata<T>(
    request: &mut GrpcRequest<T>,
    token: &AccessToken,
    write_stream: &str,
) -> Result<(), Report<GrpcMetadataError>> {
    let mut auth = MetadataValue::try_from(token.bearer_header())
        .change_context(GrpcMetadataError::InvalidAccessToken)?;
    auth.set_sensitive(true);
    request.metadata_mut().insert("authorization", auth);

    let encoded_stream = utf8_percent_encode(write_stream, ROUTING_ENCODE_SET).to_string();
    let routing_value = format!("write_stream={encoded_stream}");
    let routing = MetadataValue::try_from(routing_value)
        .change_context(GrpcMetadataError::InvalidRoutingHeader)?;
    request.metadata_mut().insert(ROUTING_HEADER, routing);
    Ok(())
}

fn tokio_stream_from_mpsc(
    rx: mpsc::Receiver<AppendRowsRequest>,
) -> impl futures_util::Stream<Item = AppendRowsRequest> + Send + 'static {
    futures_util::stream::unfold(rx, |mut rx| async move {
        let item = rx.recv().await?;
        Some((item, rx))
    })
}

async fn read_bounded_http_body(
    mut response: reqwest::Response,
    limit: usize,
    table: &str,
) -> Result<Vec<u8>, Report<EntityVerificationError>> {
    let mut body = Vec::new();
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(err) => {
                return Err(Report::new(RequestFailure::from(err))
                    .change_context(RestTransportError::Request)
                    .change_context(EntityVerificationError::Unavailable {
                        kind: "table",
                        name: table.to_owned(),
                    }));
            }
        };
        let Some(next_len) = body.len().checked_add(chunk.len()) else {
            return Err(Report::new(RestTransportError::ResponseTooLarge { limit })
                .change_context(EntityVerificationError::Unavailable {
                    kind: "table",
                    name: table.to_owned(),
                }));
        };
        if next_len > limit {
            return Err(Report::new(RestTransportError::ResponseTooLarge { limit })
                .change_context(EntityVerificationError::Unavailable {
                    kind: "table",
                    name: table.to_owned(),
                }));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests BigQuery gRPC metadata and routing header formatting"
    )
)]
mod tests {
    use super::*;

    #[test]
    fn routing_metadata_percent_encodes_write_stream_and_marks_auth_sensitive() {
        let token = AccessToken::from_bytes(b"ya29.test-secret".to_vec()).expect("valid token");
        let stream = "projects/nervix-test/datasets/lab/tables/Readings/streams/_default";
        let mut req = GrpcRequest::new(());
        attach_grpc_metadata(&mut req, &token, stream).expect("metadata attaches");

        let auth = req
            .metadata()
            .get("authorization")
            .expect("authorization present");
        assert!(auth.is_sensitive());

        let routing = req
            .metadata()
            .get(ROUTING_HEADER)
            .expect("x-goog-request-params present")
            .to_str()
            .expect("ASCII");
        assert!(routing.starts_with("write_stream=projects%2Fnervix"));
        assert!(routing.ends_with("%2F_default"));
    }
}
