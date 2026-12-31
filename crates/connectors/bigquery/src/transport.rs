//! BigQuery HTTPS REST (`tables.get`) and HTTP/2 gRPC (`AppendRows`) transports.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Building the REST HTTP client and gRPC channel through the node's DNS resolver and
//!   outward TLS policy with explicit connect and attempt deadlines, routing headers
//!   (`x-goog-request-params`), sensitive bearer authorization, reusable bidirectional
//!   `AppendRows` stream lifecycle, and distinguishing pre-send connection failures from uncertain
//!   lost replies after send.
//! - **Depends on.** `reqwest`, `tonic`, `hyper-util`, `hyper-rustls`, `googleapis-tonic-google-cloud-bigquery-storage-v1`,
//!   `nervix-connector`, `nervix-dns`, and [`crate::config`], [`crate::errors`], [`crate::schema`].
//! - **Must not know.** Arrow batches, emitter batch packing, client places or graph state.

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
    ClientConfigReader, EmitterStartResult, EntityVerificationError, OutwardTlsPolicy,
    RustlsClientConfigProvider,
};
use nervix_connector_bigquery_declarations::BigQueryDeclarations;
use nervix_dns::DnsResolver;
use nervix_models::{ClientConfigEntry, ConnectorKind};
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
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

use crate::{
    config::{AccessToken, BigQuerySettings, invalid_configuration},
    encode::FirstRequestSizer,
    errors::{GrpcFailureClassification, classify_rest_error},
    schema::TableMetadata,
};

const BIGQUERY: ConnectorKind = ConnectorKind::BigQuery;

/// Routing header required by Google Cloud Storage Write API for regional routing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "Google's Storage Write API regional routing header")
)]
const ROUTING_HEADER: &str = "x-goog-request-params";

/// Bounded HTTP/2 initial stream flow-control window for BigQuery gRPC and REST transports.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "256 KiB HTTP/2 stream receive window bounds memory while handling table \
                  metadata and AppendRowsResponse messages cleanly"
    )
)]
const HTTP2_STREAM_WINDOW_BYTES: u32 = 256 * 1024;

/// Bounded HTTP/2 initial connection flow-control window.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "512 KiB HTTP/2 connection receive window bounds receive memory per connection"
    )
)]
const HTTP2_CONNECTION_WINDOW_BYTES: u32 = 512 * 1024;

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

/// Maximum bounded queue depth for a strictly sequential bidirectional `AppendRows` stream.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "holds the initial queued request plus one sequential in-flight AppendRows frame"
    )
)]
const APPEND_STREAM_QUEUE_CAPACITY: usize = 2;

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
    #[error("{BIGQUERY} REST tables.get response could not be parsed as table metadata")]
    InvalidJson,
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
    /// Reply was lost after the request was sent (stream EOF without reply, timeout waiting for
    /// reply, or transport reset). Whether BigQuery stored the batch is unknown.
    UncertainLostReply { message: String },
}

struct ActiveStream {
    sender: mpsc::Sender<AppendRowsRequest>,
    responses: Streaming<AppendRowsResponse>,
}

/// Owns the REST HTTP client, lazy gRPC channel, and reusable bidirectional `AppendRows` stream.
pub(crate) struct BigQueryTransport {
    settings: BigQuerySettings,
    rest_client: HttpClient,
    grpc_channel: Channel,
    token: AccessToken,
    stream: Option<ActiveStream>,
}

impl BigQueryTransport {
    /// Builds the REST client and lazy gRPC channel without performing any network I/O.
    pub(crate) fn new(
        settings: BigQuerySettings,
        config: &[ClientConfigEntry],
        dns: DnsResolver,
        tls_policy: &OutwardTlsPolicy,
        token: AccessToken,
        ca_pem: Option<Vec<u8>>,
    ) -> EmitterStartResult<Self> {
        let reader = ClientConfigReader::for_connector::<BigQueryDeclarations>(config);
        let base_tls = RustlsClientConfigProvider::new(reader, tls_policy)
            .build_with_default_roots()
            .map_err(invalid_configuration)?;

        // REST HTTP client: explicit HTTPS, no proxy, no redirects, no driver retry, node DNS,
        // connect_timeout_ms + timeout_ms.
        let rest_tls = (*base_tls).clone();
        let rest_client = HttpClient::builder()
            .dns_resolver(dns.clone())
            .connect_timeout(settings.connect_timeout)
            .timeout(settings.request_timeout)
            .no_proxy()
            .redirect(redirect::Policy::none())
            .retry(reqwest::retry::never())
            .http2_initial_stream_window_size(HTTP2_STREAM_WINDOW_BYTES)
            .http2_initial_connection_window_size(HTTP2_CONNECTION_WINDOW_BYTES)
            .tls_backend_preconfigured(rest_tls)
            .build()
            .map_err(|err| invalid_configuration(Report::new(err.without_url())))?;

        // Storage Write gRPC channel: explicit HTTPS/HTTP2 over node DNS + OutwardTlsPolicy.
        let mut grpc_tls = ClientTlsConfig::new()
            .crypto_provider(tls_policy.provider())
            .with_webpki_roots()
            .assume_http2(true);
        if let Some(ca_pem) = ca_pem {
            grpc_tls = grpc_tls.ca_certificate(Certificate::from_pem(ca_pem));
        }

        let endpoint = Endpoint::from_shared(settings.write_endpoint.as_str().to_owned())
            .map_err(|err| invalid_configuration(Report::new(err)))?
            .tls_config(grpc_tls)
            .map_err(|err| invalid_configuration(Report::new(err)))?
            .connect_timeout(settings.connect_timeout)
            .tcp_nodelay(true)
            .initial_stream_window_size(HTTP2_STREAM_WINDOW_BYTES)
            .initial_connection_window_size(HTTP2_CONNECTION_WINDOW_BYTES);
        let mut http_connector = HttpConnector::new_with_resolver(dns);
        http_connector.enforce_http(false);
        http_connector.set_nodelay(true);
        http_connector.set_connect_timeout(Some(settings.connect_timeout));
        let grpc_channel = endpoint.connect_with_connector_lazy(http_connector);

        Ok(Self {
            settings,
            rest_client,
            grpc_channel,
            token,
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

    /// Performs a read-only REST `tables.get` verification request for `table`.
    pub(crate) async fn get_table_metadata(
        &self,
        table: &str,
    ) -> Result<TableMetadata, Report<EntityVerificationError>> {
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

        let mut bearer = HeaderValue::from_str(&self.token.bearer_header()).map_err(|_| {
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
            self.settings.request_timeout,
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
                    timeout: self.settings.request_timeout,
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
                        timeout: self.settings.connect_timeout,
                    }
                } else if has_timeout {
                    RestTransportError::TimedOut {
                        timeout: self.settings.request_timeout,
                    }
                } else {
                    RestTransportError::Request
                };
                return Err(Report::new(sanitized)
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
        let received_at = nervix_connector::physical_time::actual_utc_now();

        let body = read_bounded_http_body(response, MAX_TABLES_GET_BODY_BYTES, table).await?;
        if !status.is_success() {
            let (report, _hint, _code) =
                classify_rest_error(table, status, &headers, &body, received_at);
            return Err(report);
        }

        serde_json::from_slice::<TableMetadata>(&body)
            .change_context(RestTransportError::InvalidJson)
            .change_context(EntityVerificationError::Unavailable {
                kind: "table",
                name: table.to_owned(),
            })
    }

    /// Sends one `AppendRows` batch over the reusable `_default` stream, opening a fresh stream
    /// with `write_stream` + `writer_schema` whenever none is currently open.
    pub(crate) async fn append_rows(
        &mut self,
        write_stream: &str,
        descriptor: &DescriptorProto,
        serialized_rows: Vec<Vec<u8>>,
        measured_first_request_bytes: u64,
    ) -> AppendOutcome {
        let timeout_budget = self.settings.request_timeout;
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
            self.append_rows_inner(
                write_stream,
                descriptor,
                serialized_rows,
                measured_first_request_bytes,
            ),
        )
        .await;

        match result {
            Ok(outcome) => outcome,
            Err(_) => {
                // Deadline elapsed: drop the stream because any in-flight append cannot be
                // distinguished from a lost reply.
                let was_open = self.stream.is_some();
                self.close_stream();
                if was_open {
                    AppendOutcome::UncertainLostReply {
                        message: format!(
                            "{BIGQUERY} AppendRows did not finish within timeout_ms \
                             {timeout_budget:?}"
                        ),
                    }
                } else {
                    AppendOutcome::FailedBeforeSend {
                        classification: GrpcFailureClassification::from_tonic_status(
                            &GrpcStatus::deadline_exceeded("AppendRows stream open timed out"),
                        ),
                        message: format!(
                            "{BIGQUERY} AppendRows stream open did not finish within timeout_ms \
                             {timeout_budget:?}"
                        ),
                    }
                }
            }
        }
    }

    async fn append_rows_inner(
        &mut self,
        write_stream: &str,
        descriptor: &DescriptorProto,
        serialized_rows: Vec<Vec<u8>>,
        measured_first_request_bytes: u64,
    ) -> AppendOutcome {
        let opening_fresh = self.stream.is_none();
        let request = if opening_fresh {
            FirstRequestSizer::build_verified_first_request(
                write_stream.to_owned(),
                descriptor.clone(),
                serialized_rows,
                measured_first_request_bytes,
            )
        } else {
            // Subsequent requests on the same healthy stream omit writer_schema while preserving
            // write_stream compatibility with both real BigQuery and the pinned local emulator.
            AppendRowsRequest {
                write_stream: write_stream.to_owned(),
                rows: Some(Rows::ProtoRows(ProtoData {
                    writer_schema: None,
                    rows: Some(ProtoRows { serialized_rows }),
                })),
                ..AppendRowsRequest::default()
            }
        };

        if opening_fresh {
            let (tx, rx) = mpsc::channel::<AppendRowsRequest>(APPEND_STREAM_QUEUE_CAPACITY);
            // Queue the first request before initiating the bidi RPC so tonic writes headers +
            // first message promptly and a connection failure is clearly observed.
            tx.send(request)
                .await
                .assured("fresh channel receiver is alive");
            let outbound = tokio_stream_from_mpsc(rx);
            let mut grpc_req = GrpcRequest::new(outbound);
            if let Err(err) = attach_grpc_metadata(&mut grpc_req, &self.token, write_stream) {
                return AppendOutcome::FailedBeforeSend {
                    classification: GrpcFailureClassification::from_tonic_status(
                        &GrpcStatus::invalid_argument("invalid metadata"),
                    ),
                    message: err.to_string(),
                };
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
                    // if tonic returned a transport/connection error (source is Some) or an auth /
                    // permission / not-found refusal, treat transport drop after headers or
                    // unclear network reset carefully.
                    let uncertain = is_uncertain_grpc_status(&status, false);
                    if uncertain {
                        return AppendOutcome::UncertainLostReply { message };
                    }
                    return AppendOutcome::FailedBeforeSend {
                        classification,
                        message,
                    };
                }
            };
            self.stream = Some(ActiveStream {
                sender: tx,
                responses,
            });
        } else if let Some(active) = self.stream.as_mut()
            && active.sender.send(request).await.is_err()
        {
            self.close_stream();
            return AppendOutcome::FailedBeforeSend {
                classification: GrpcFailureClassification::from_tonic_status(
                    &GrpcStatus::unavailable("AppendRows stream closed before send"),
                ),
                message: format!("{BIGQUERY} AppendRows stream closed before send"),
            };
        }

        // Wait for the single corresponding AppendRowsResponse in exact FIFO order on this stream.
        let Some(active) = self.stream.as_mut() else {
            return AppendOutcome::FailedBeforeSend {
                classification: GrpcFailureClassification::from_tonic_status(
                    &GrpcStatus::unavailable("AppendRows stream closed before receive"),
                ),
                message: format!("{BIGQUERY} AppendRows stream closed before receive"),
            };
        };
        match active.responses.message().await {
            Ok(Some(response)) => classify_append_response(response),
            Ok(None) => {
                self.close_stream();
                AppendOutcome::UncertainLostReply {
                    message: format!("{BIGQUERY} AppendRows stream ended without a reply"),
                }
            }
            Err(status) => {
                self.close_stream();
                let classification = GrpcFailureClassification::from_tonic_status(&status);
                let uncertain = is_uncertain_grpc_status(&status, true);
                let message = format!(
                    "{BIGQUERY} AppendRows failed with {}",
                    classification.code_name
                );
                AppendOutcome::StreamStatusAfterSend {
                    classification,
                    uncertain,
                    message,
                }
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
                let sanitized = err.without_url();
                return Err(Report::new(sanitized)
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
