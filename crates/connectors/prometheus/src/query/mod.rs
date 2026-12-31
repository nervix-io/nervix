//! Prometheus query ingestor.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The plan a query ingestor opens from and its conversion from a client's resolved
//!   entries, which checks the API root once. The one HTTP client an instance sends through. Each
//!   poll's instant query: its URL and evaluation instant, the bounded read of its response, the
//!   back-off hint read as that response arrives, the metadata its messages share and the instant
//!   they are observed at. Why a query or one of its samples failed, and whether only an operator
//!   repairs it, as the entity declares the answer that refused it. Reading an answer into samples
//!   belongs to the `answer` module, and what a refusal says to the `rejection` module.
//! - **Depends on.** The connector contract's paced ingestor, host handle, shared HTTP client
//!   configuration, outward TLS policy, back-off hint and physical time, the vocabulary's connector
//!   name, client entries, API root, response bound, unsupported results, declared outcomes, string
//!   literals and timestamps, the node's DNS resolver, the primitives boundary's cooperative budget,
//!   `async-trait`, `error-stack`, `meticulous`, `thiserror`, `reqwest` and `url`.
//! - **Must not know.** How a name is looked up, a connection secured or a `Retry-After` read, the
//!   domain clock, when the host polls or what it makes of a failed poll, runtime collectors,
//!   relays, branches, schedules, registry state, placement computation, or another connector
//!   implementation.
//!
//! Current boundary violation: opening an instance reads its client's TLS files and the host's
//! trust store, and a poll decodes its whole answer, on the host's asynchronous task. The connector
//! contract gives such work to the node's bounded executor.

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
        executor,
        tls_policy,
        reason = "the Prometheus query ingestor dials through its node's resolver under the \
                  node's outward TLS policy and reports the body allocations it owns"
    )
)]

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    BackoffHint, BodyChunk, BoundedBody, ClientConfigReader, ConnectorDeclarations,
    ConnectorDefinedNames, HeldLine, HttpClientConfig, HttpClientConfigError, IngestorConnector,
    IngestorError, IngestorHost, IngestorPoll, IngestorPollAnswer, IngestorPollMessage,
    IngestorResult, PacedIngestorConnector, ReadBody, RetainedIngestHeaders,
    RetainedIngestMetadata, RetainedIngestMetadataValue, physical_time::actual_utc_now,
};
use nervix_connector_prometheus_declarations as prometheus_decl;
use nervix_dns::DnsResolver;
use nervix_models::{
    ClientConfigEntry, ConnectorOutcome, ExternalOutcomeDeclaration, ExternalResponseCode,
    PROMETHEUS_QUERY_RESPONSE, PayloadSizeLimit, PrometheusApiRoot, PrometheusUnsupportedResult,
    Timestamp, string_literal,
};
use reqwest::{Client as HttpClient, StatusCode};
use thiserror::Error;
use url::Url;

mod answer;
mod rejection;
use answer::PrometheusQueryResponse;
pub use rejection::{PrometheusRejection, RejectionErrorType};

/// What one Prometheus query ingestor polls, from its typed plan.
///
/// The node resolver its client dials through and the outward TLS policy its handshakes take
/// reach the ingestor through its host handle.
pub struct PrometheusQueryIngestorPlan {
    client_config: Vec<ClientConfigEntry>,
    query: PrometheusQuery,
}

impl PrometheusQueryIngestorPlan {
    /// Converts the host's resolved client options and the query into a plan with a checked API
    /// root. Client construction takes the remaining options when the plan opens.
    pub fn from_rendered_config(
        mut config: Vec<ClientConfigEntry>,
        expression: String,
        max_body_size: PayloadSizeLimit,
    ) -> IngestorResult<Self> {
        let api_root =
            PrometheusApiRoot::of_client_config(&config).change_context(IngestorError::Open {
                connector: PrometheusQueryIngestor::connector_name(),
            })?;
        ClientConfigReader::strip_key(
            prometheus_decl::CLIENT_CONFIG,
            &mut config,
            &prometheus_decl::ADDR,
        );
        Ok(Self {
            client_config: config,
            query: PrometheusQuery {
                api_root,
                expression,
                max_body_size,
            },
        })
    }
}

struct PrometheusQuery {
    api_root: PrometheusApiRoot,
    expression: String,
    /// The most bytes of one query response a poll reads.
    max_body_size: PayloadSizeLimit,
}

pub struct PrometheusQueryIngestor {
    client: HttpClient,
    buffer_memory: Option<HeldLine>,
    query: PrometheusQuery,
}

#[derive(Debug, PartialEq, Eq, Error)]
pub enum PrometheusQueryIngestorError {
    #[error("failed to send Prometheus query")]
    QueryRequest,
    /// An answer that is not the API's own, such as a proxy's page, has only its status.
    #[error("Prometheus query failed with HTTP status {status}")]
    QueryStatus { status: StatusCode },
    /// The API refused the query, and a later poll can get another answer.
    #[error("Prometheus rejected the query with {rejection}")]
    QueryRejected { rejection: PrometheusRejection },
    /// The API refused this query, and answers every poll of it the same way until an operator
    /// changes the statement or the server.
    #[error("Prometheus rejected query {} with {rejection}", string_literal(query))]
    QueryMisconfigured {
        query: String,
        rejection: PrometheusRejection,
    },
    /// The response announced or carried more than the ingestor's `MAX BODY SIZE`. It names the
    /// bound and never the body.
    #[error("Prometheus query response exceeds MAX BODY SIZE {limit}")]
    ResponseTooLarge { limit: PayloadSizeLimit },
    #[error("failed to read Prometheus query response")]
    ReadResponse,
    #[error("failed to decode Prometheus query response")]
    DecodeResponse,
    #[error("Prometheus query returned unsupported result type '{result_type}'")]
    UnsupportedResultType {
        result_type: PrometheusUnsupportedResult,
    },
    #[error("invalid Prometheus sample value")]
    InvalidSampleValue,
    #[error("failed to encode Prometheus sample")]
    EncodeSample,
    #[error("invalid Prometheus timestamp")]
    InvalidTimestamp,
}

impl PrometheusQueryIngestorError {
    /// What this failure means for the poll it ends. A failure no refusal explains is transient.
    fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::QueryStatus { status } => PrometheusQueryIngestor::refusal_outcome(*status, None),
            Self::QueryMisconfigured { .. } => ConnectorOutcome::Misconfiguration,
            Self::QueryRejected { .. }
            | Self::QueryRequest
            | Self::ResponseTooLarge { .. }
            | Self::ReadResponse
            | Self::DecodeResponse
            | Self::UnsupportedResultType { .. }
            | Self::InvalidSampleValue
            | Self::EncodeSample
            | Self::InvalidTimestamp => ConnectorOutcome::Transient,
        }
    }

    /// `failure` with the wait its answer stated. Only a transient failure keeps one: an operator's
    /// repair ends a misconfiguration, not the time a server names.
    fn hinted(failure: Report<Self>, hint: Option<BackoffHint>) -> Report<Self> {
        let Some(hint) = hint else {
            return failure;
        };
        match failure.current_context().outcome() {
            ConnectorOutcome::Transient => failure.attach(hint),
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Misconfiguration => failure,
        }
    }
}

impl ConnectorDeclarations for PrometheusQueryIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames =
        prometheus_decl::PrometheusDeclarations::DEFINED_NAMES;
}

impl IngestorConnector for PrometheusQueryIngestor {
    const KIND: nervix_models::IngestorEntityKind = nervix_models::IngestorEntityKind::Prometheus(
        nervix_models::PrometheusIngestorEntity::Query,
    );

    type Plan = PrometheusQueryIngestorPlan;

    async fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        _instance_index: u64,
    ) -> IngestorResult<Self> {
        let client = Self::open_client(&plan.client_config, host)?;
        Ok(Self {
            client,
            buffer_memory: host.held_buffer_line(PROMETHEUS_QUERY_RESPONSE),
            query: plan.query,
        })
    }
}

#[async_trait]
impl PacedIngestorConnector for PrometheusQueryIngestor {
    async fn poll(
        &mut self,
        _host: &IngestorHost,
        scheduled_at: Timestamp,
    ) -> IngestorResult<IngestorPoll> {
        let response = self
            .query_at(scheduled_at)
            .await
            .map_err(Self::failed_poll)?;
        let samples = response
            .samples(&self.query.expression)
            .map_err(Self::failed_poll)?;
        let metadata =
            Self::poll_metadata(&self.query.expression, scheduled_at, response.body.len());
        let mut messages = Vec::with_capacity(samples.len());
        let mut undecodable = Vec::new();
        for sample in samples {
            nervix_primitives::task::consume_budget().await;
            match sample.payload() {
                Ok(payload) => messages.push(IngestorPollMessage {
                    payload,
                    headers: RetainedIngestHeaders::none(),
                    metadata: metadata.clone(),
                }),
                // The server answers the same sample the same way on every poll, so it is a
                // decode rejection of this one message and the rest of the answer goes on.
                Err(error) => undecodable.push(error.change_context(IngestorError::Decode {
                    connector: Self::connector_name(),
                })),
            }
        }
        Ok(IngestorPoll {
            answer: IngestorPollAnswer::Messages(messages),
            undecodable,
            dropped_header_values: 0,
            observed_at: actual_utc_now(),
        })
    }
}

impl PrometheusQueryIngestor {
    /// The one name every failure and configuration label of this connector carries, as the
    /// vocabulary displays the connector of the entity.
    fn connector_name() -> &'static str {
        Self::KIND.connector().keyword()
    }

    fn open_client(
        config: &[ClientConfigEntry],
        host: &IngestorHost,
    ) -> IngestorResult<HttpClient> {
        let open = || IngestorError::Open {
            connector: Self::connector_name(),
        };
        let dns = host.dns().change_context_lazy(open)?;
        Self::client_from_config(config, &dns, &host.tls_policy()).change_context_lazy(open)
    }

    fn client_from_config(
        config: &[ClientConfigEntry],
        dns: &DnsResolver,
        tls_policy: &nervix_connector::OutwardTlsPolicy,
    ) -> Result<HttpClient, Report<HttpClientConfigError>> {
        let reader =
            ClientConfigReader::for_connector::<prometheus_decl::PrometheusDeclarations>(config);
        HttpClientConfig::new(reader, Self::connector_name(), dns, tls_policy).build()
    }

    /// What an answer of `status` that refuses its query means, as the query entity declares it: by
    /// the status, or else by the `errorType` where the answer is in the API's own words. An answer
    /// the entity declares neither way is transient.
    fn refusal_outcome(
        status: StatusCode,
        error_type: Option<&RejectionErrorType>,
    ) -> ConnectorOutcome {
        let declared = nervix_models::IngestorEntityCapabilities::external_outcomes_of(Self::KIND);
        let status = ExternalResponseCode::Number(status.as_u16().into());
        if let Some(outcome) = ExternalOutcomeDeclaration::outcome_of(declared, status) {
            return outcome;
        }
        let Some(error_type) = error_type else {
            return ConnectorOutcome::Transient;
        };
        let error_type = ExternalResponseCode::Code(error_type.as_str());
        match ExternalOutcomeDeclaration::outcome_of(declared, error_type) {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// `failure` as the failure of the poll it ended: the external setup's, where only an operator
    /// repairs it, or a read a later poll tries again.
    fn failed_poll(failure: Report<PrometheusQueryIngestorError>) -> Report<IngestorError> {
        let connector = Self::connector_name();
        let context = match failure.current_context().outcome() {
            ConnectorOutcome::Misconfiguration => IngestorError::Misconfigured { connector },
            // A query sends no record the server could refuse.
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                IngestorError::Read { connector }
            }
        };
        failure.change_context(context)
    }

    /// The values of the fields a query ingestor declares, in their declared order, for one poll:
    /// the same for every sample of it, so its messages share one copy however many there are.
    fn poll_metadata(
        query: &str,
        evaluated_at: Timestamp,
        payload_bytes: usize,
    ) -> RetainedIngestMetadata {
        RetainedIngestMetadata::from_values(
            payload_bytes,
            vec![
                RetainedIngestMetadataValue::String(query.to_string()),
                RetainedIngestMetadataValue::Datetime(evaluated_at),
            ],
        )
    }

    /// The response to this ingestor's query evaluated at `evaluated_at`, its body read within
    /// `MAX BODY SIZE`.
    ///
    /// The URL carries the PromQL and the instant, and its root can carry credentials, so a request
    /// that fails keeps the transport's typed cause without it.
    async fn query_at(
        &self,
        evaluated_at: Timestamp,
    ) -> Result<PrometheusQueryResponse, Report<PrometheusQueryIngestorError>> {
        let params = vec![
            ("query".to_string(), self.query.expression.clone()),
            ("time".to_string(), Self::query_time_seconds(evaluated_at)),
        ];
        let url = Self::query_url(&self.query.api_root, params);
        let response = self.client.get(url).send().await.map_err(|source| {
            Report::new(source.without_url())
                .change_context(PrometheusQueryIngestorError::QueryRequest)
        })?;
        let status = response.status();
        // An API asking to slow down states how long in its Retry-After, read as the answer
        // arrives; the host decides when the next poll runs.
        let backoff_hint = BackoffHint::slow_down(status, response.headers(), actual_utc_now());
        match Self::bounded_body(
            response,
            self.query.max_body_size,
            self.buffer_memory.as_ref(),
        )
        .await
        {
            Ok(body) => {
                let ReadBody { bytes, held } = body.into_read();
                Ok(PrometheusQueryResponse {
                    status,
                    body: bytes,
                    backoff_hint,
                    _held_body: held,
                })
            }
            Err(unread) if status.is_success() => Err(unread),
            Err(unread) => {
                let refused = PrometheusQueryIngestorError::QueryStatus { status };
                let failure = match refused.outcome() {
                    // The status alone names what the operator repairs, so what stopped the read of
                    // a body that could not change it is no cause of this failure.
                    ConnectorOutcome::Misconfiguration => Report::new(refused),
                    ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                        unread.change_context(refused)
                    }
                };
                Err(PrometheusQueryIngestorError::hinted(failure, backoff_hint))
            }
        }
    }

    /// The body of `response`, read only while it stays within `limit`, its allocation counted on
    /// `line`.
    ///
    /// A response that announces a longer body fails before any of it is read, and one that
    /// carries more than it announced, or announces nothing, fails at the first chunk that takes it
    /// past the bound. The body's allocation never passes the bound either, so a poll never holds
    /// more than `limit` bytes of it. The client's `timeout_ms` still bounds the whole read.
    async fn bounded_body(
        mut response: reqwest::Response,
        limit: PayloadSizeLimit,
        line: Option<&HeldLine>,
    ) -> Result<BoundedBody, Report<PrometheusQueryIngestorError>> {
        let limit_bytes = limit.bytes().get();
        if let Some(announced) = response.content_length()
            && announced > limit_bytes
        {
            return Err(Report::new(
                PrometheusQueryIngestorError::ResponseTooLarge { limit },
            ));
        }
        let mut body = BoundedBody::empty(limit_bytes, line);
        loop {
            nervix_primitives::task::consume_budget().await;
            let chunk = match response.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => return Ok(body),
                Err(source) => {
                    return Err(Report::new(source.without_url())
                        .change_context(PrometheusQueryIngestorError::ReadResponse));
                }
            };
            match body.take(&chunk) {
                BodyChunk::Taken => {}
                BodyChunk::PastBound => {
                    return Err(Report::new(
                        PrometheusQueryIngestorError::ResponseTooLarge { limit },
                    ));
                }
            }
        }
    }

    /// Renders an evaluation instant as the decimal number of seconds Prometheus expects.
    ///
    /// Nanosecond Unix time passed the `f64` mantissa in 1970, so the digits are laid out from the
    /// integer. Routing them through a float would round the sub-microsecond ones away, and a
    /// paced domain clock queries at instants that differ by less than that.
    fn query_time_seconds(query_time: Timestamp) -> String {
        let unix_nanos = query_time.unix_nanos();
        let seconds = unix_nanos / 1_000_000_000;
        let fraction = (unix_nanos % 1_000_000_000).unsigned_abs();
        let sign = if unix_nanos < 0 && seconds == 0 {
            "-"
        } else {
            ""
        };
        format!("{sign}{seconds}.{fraction:09}")
    }

    /// The instant-query endpoint beneath `api_root`, carrying `params` as its query. The root
    /// has no query of its own, so the endpoint carries exactly these.
    fn query_url(api_root: &PrometheusApiRoot, params: Vec<(String, String)>) -> Url {
        let mut url = api_root.url().clone();
        let mut path = url.path().trim_end_matches('/').to_string();
        path.push_str("/api/v1/query");
        url.set_path(&path);
        url.query_pairs_mut().extend_pairs(params);
        url
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{collections::BTreeSet, num::NonZeroU64, time::Duration};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{ConnectorKind, IngestorEntityCapabilities};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    #[test]
    fn plan_conversion_refuses_an_address_with_a_query() {
        let result = PrometheusQueryIngestorPlan::from_rendered_config(
            vec![
                entry("addr", "http://prometheus:9090/?stale=true"),
                entry("timeout_ms", "5000"),
            ],
            "up".to_string(),
            nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
        );
        let Err(refused) = result else {
            panic!("an address with a query string must not make a query plan");
        };
        assert_eq!(
            refused.current_context(),
            &IngestorError::Open {
                connector: ConnectorKind::Prometheus.keyword(),
            }
        );
        assert_eq!(
            refused.downcast_ref::<nervix_models::PrometheusApiRootError>(),
            Some(&nervix_models::PrometheusApiRootError::Query)
        );
    }

    #[test]
    fn bolero_prometheus_query_plan_preserves_the_rendered_configuration() {
        bolero::check!()
            .with_type::<(bool, u16, [u8; 16], [u8; 24], u16, u16)>()
            .for_each(|(https, port, path, query, timeout, limit)| {
                let scheme = if *https { "https" } else { "http" };
                let port = (*port).max(1);
                let prefix: String = path
                    .iter()
                    .map(|byte| char::from(b'a' + byte % 26))
                    .collect();
                let address = format!("{scheme}://reader:secret@prometheus.test:{port}/{prefix}/");
                let expression = String::from_utf8_lossy(query).into_owned();
                let max_body_size = PayloadSizeLimit::new(
                    NonZeroU64::new(u64::from(*limit) + 1).expect("the bound is positive"),
                    nervix_models::ByteSizeUnit::B,
                )
                .expect("the bound is a byte count");
                let mut http_options =
                    vec![entry("timeout_ms", &(u32::from(*timeout) + 1).to_string())];
                if *https {
                    http_options.extend([
                        entry("tls_ca_file", "/resolved/ca.pem"),
                        entry("tls_cert_file", "/resolved/client.pem"),
                        entry("tls_key_file", "/resolved/client.key"),
                    ]);
                }
                let mut config = http_options.clone();
                config.insert(1, entry("addr", &address));

                let plan = PrometheusQueryIngestorPlan::from_rendered_config(
                    config,
                    expression.clone(),
                    max_body_size,
                )
                .expect("the generated rendered configuration is valid");
                let expected_root = Url::parse(&address).expect("an address with a generated path");
                assert_eq!(plan.query.api_root.url(), &expected_root);
                assert_eq!(plan.client_config, http_options);
                assert_eq!(plan.query.max_body_size, max_body_size);

                let requested = PrometheusQueryIngestor::query_url(
                    &plan.query.api_root,
                    vec![("query".to_string(), plan.query.expression)],
                );
                let parameters: Vec<_> = requested.query_pairs().into_owned().collect();
                assert_eq!(parameters, [("query".to_string(), expression)]);
                let root_path = requested
                    .path()
                    .strip_suffix("api/v1/query")
                    .expect("the request goes to the instant-query endpoint")
                    .to_string();
                let mut requested_root = requested;
                requested_root.set_query(None);
                requested_root.set_path(&root_path);
                assert_eq!(requested_root, expected_root);
            });
    }

    #[nervix_primitives::test]
    async fn prometheus_ingestor_opens_its_prepared_plan_through_the_node_resolver()
    -> Result<(), Report<nervix_dns::DnsConfigurationError>> {
        let dns = DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await?;
        let host = nervix_connector_fake::FakeIngestorHost::default()
            .with_dns(dns.clone())
            .host();
        let plan = || {
            PrometheusQueryIngestorPlan::from_rendered_config(
                vec![
                    entry("addr", "http://prometheus:9090/base"),
                    entry("timeout_ms", "5000"),
                ],
                "up".to_string(),
                nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
            )
            .expect("a declared configuration prepares a plan")
        };

        let ingestor = PrometheusQueryIngestor::open(plan(), &host, 0)
            .await
            .expect("the node resolver can open the prepared plan");
        assert_eq!(
            ingestor.query.api_root.url().as_str(),
            "http://prometheus:9090/base"
        );
        assert_eq!(ingestor.query.expression, "up");
        assert_eq!(
            ingestor.query.max_body_size,
            nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE
        );

        let timeout = vec![ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "oops".to_string(),
        }];
        let error =
            PrometheusQueryIngestor::client_from_config(&timeout, &dns, &Default::default())
                .expect_err("invalid Prometheus timeout");
        assert_eq!(error.to_string(), "invalid PROMETHEUS timeout_ms");

        let Err(unresolved) = PrometheusQueryIngestor::open(
            plan(),
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            0,
        )
        .await
        else {
            panic!("an ingestor that dials by name needs its node's resolver");
        };
        assert_eq!(
            unresolved.current_context(),
            &IngestorError::Open {
                connector: ConnectorKind::Prometheus.keyword(),
            }
        );
        assert_eq!(
            unresolved.downcast_ref::<nervix_connector::HostServiceError>(),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
        Ok(())
    }

    #[test]
    fn prometheus_query_time_keeps_every_nanosecond_digit() {
        let render = |unix_nanos: i64| {
            PrometheusQueryIngestor::query_time_seconds(Timestamp::from_unix_nanos(unix_nanos))
        };

        assert_eq!(render(1_788_765_595_123_456_789), "1788765595.123456789");
        assert_ne!(
            render(1_788_765_595_123_456_789),
            render(1_788_765_595_123_456_790)
        );
        assert_eq!(render(0), "0.000000000");
        assert_eq!(render(-500_000_000), "-0.500000000");
        assert_eq!(render(-1_500_000_000), "-1.500000000");
    }

    #[test]
    fn prometheus_query_url_extends_the_api_root_path() {
        let api_root = PrometheusApiRoot::parse("http://prometheus:9090/base/")
            .expect("the test address is an API root");
        let url = PrometheusQueryIngestor::query_url(
            &api_root,
            vec![("query".to_string(), "vector(1)".to_string())],
        );
        assert_eq!(
            url.as_str(),
            "http://prometheus:9090/base/api/v1/query?query=vector%281%29"
        );
    }

    /// How a test server's response carries its body.
    #[derive(Debug, Clone, Copy)]
    enum Framing {
        /// Behind a `Content-Length` header that announces its length.
        Announced,
        /// In chunks of a few bytes, with no announced length.
        Chunked,
        /// Behind a `Content-Length` header that announces the whole body, of which the server
        /// sends only the first half before it closes the connection.
        Truncated,
    }

    impl Framing {
        /// The whole response, its status line and headers, `headers` among them, included.
        fn response(self, status: &str, headers: &[(&str, &str)], body: &str) -> String {
            let mut head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\n"
            );
            for (name, value) in headers {
                head.push_str(&format!("{name}: {value}\r\n"));
            }
            match self {
                Self::Announced => {
                    format!("{head}Content-Length: {}\r\n\r\n{body}", body.len())
                }
                Self::Chunked => {
                    let mut response = format!("{head}Transfer-Encoding: chunked\r\n\r\n");
                    for piece in body.as_bytes().chunks(7) {
                        let piece = std::str::from_utf8(piece).expect("the test bodies are ASCII");
                        response.push_str(&format!("{:x}\r\n{piece}\r\n", piece.len()));
                    }
                    response.push_str("0\r\n\r\n");
                    response
                }
                Self::Truncated => {
                    let sent = &body[..body.len() / 2];
                    format!("{head}Content-Length: {}\r\n\r\n{sent}", body.len())
                }
            }
        }
    }

    async fn query_response(
        status: &str,
        body: &str,
    ) -> Result<PrometheusQueryResponse, Report<PrometheusQueryIngestorError>> {
        query_response_within(
            status,
            &[],
            body,
            Framing::Announced,
            nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
        )
        .await
    }

    /// An ingestor of `query`, bounded by `max_body_size`, that queries `address`.
    fn ingestor_of(
        address: std::net::SocketAddr,
        query: &str,
        max_body_size: PayloadSizeLimit,
    ) -> PrometheusQueryIngestor {
        PrometheusQueryIngestor {
            client: HttpClient::new(),
            buffer_memory: None,
            query: PrometheusQuery {
                api_root: PrometheusApiRoot::parse(&format!("http://{address}"))
                    .expect("the test listener's address is an API root"),
                expression: query.to_string(),
                max_body_size,
            },
        }
    }

    /// Answers one request on `listener` with `response`, and returns what the request said.
    fn answer_once(
        listener: nervix_primitives::net::TcpListener,
        response: String,
    ) -> nervix_primitives::task::JoinHandle<String> {
        nervix_primitives::task::spawn(async move {
            let (mut stream, _) = listener
                .accept()
                .await
                .expect("test Prometheus listener should accept");
            let mut request = [0_u8; 2048];
            let read = stream
                .read(&mut request)
                .await
                .expect("test Prometheus request should be readable");
            stream
                .write_all(response.as_bytes())
                .await
                .expect("test Prometheus response should be writable");
            String::from_utf8_lossy(&request[..read]).into_owned()
        })
    }

    /// What an ingestor bounded by `max_body_size` reads from a server that answers its one query
    /// with `status`, `headers` and `body`, framed as `framing` says.
    async fn query_response_within(
        status: &str,
        headers: &[(&str, &str)],
        body: &str,
        framing: Framing,
        max_body_size: PayloadSizeLimit,
    ) -> Result<PrometheusQueryResponse, Report<PrometheusQueryIngestorError>> {
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test Prometheus listener should bind");
        let address = listener
            .local_addr()
            .expect("test Prometheus listener should have an address");
        let server = answer_once(listener, framing.response(status, headers, body));
        let ingestor = ingestor_of(address, "up", max_body_size);
        let result = ingestor.query_at(Timestamp::from_unix_nanos(0)).await;
        server
            .await
            .expect("test Prometheus response task should finish");
        result
    }

    /// An ingestor of `up`, bounded by `max_body_size`, that queries `address`, opened on a host
    /// that counts what the ingestor holds, and that host.
    async fn opened_with_held_memory(
        address: std::net::SocketAddr,
        max_body_size: PayloadSizeLimit,
    ) -> (
        PrometheusQueryIngestor,
        nervix_connector_fake::FakeIngestorHost,
    ) {
        let dns = DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .assured("the test host has its resolver");
        let host = nervix_connector_fake::FakeIngestorHost::on(Default::default()).with_dns(dns);
        let plan = PrometheusQueryIngestorPlan::from_rendered_config(
            vec![
                entry("addr", &format!("http://{address}")),
                entry("timeout_ms", "5000"),
            ],
            "up".to_string(),
            max_body_size,
        )
        .assured("the local endpoint and number of milliseconds form a query plan");
        let ingestor = PrometheusQueryIngestor::open(plan, &host.host(), 0)
            .await
            .assured("the fixture provides the services the ingestor opens with");
        (ingestor, host)
    }

    /// The ingestor counts exactly the buffers its entity declares as measured, so a memory report
    /// shows each of them by itself.
    #[nervix_primitives::test]
    async fn the_ingestor_counts_the_buffers_its_entity_declares_as_measured() {
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], 9));
        let (_ingestor, host) =
            opened_with_held_memory(address, nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE).await;
        let counted: BTreeSet<_> = host.observations().counted_buffers.into_keys().collect();
        let entity = IngestorEntityCapabilities::of(PrometheusQueryIngestor::KIND);
        assert_eq!(counted, entity.bounds.measured_buffers());
    }

    #[nervix_primitives::test]
    async fn the_response_owns_its_body_charge_until_it_is_dropped() {
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .assured("the fixture can listen on a local ephemeral port");
        let address = listener
            .local_addr()
            .assured("the listener has its address");
        let body = r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#;
        let server = answer_once(listener, Framing::Announced.response("200 OK", &[], body));
        let (ingestor, host) =
            opened_with_held_memory(address, nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE).await;
        let executor = host.host().executor();
        let answer = ingestor
            .query_at(Timestamp::from_unix_nanos(0))
            .await
            .assured("the fixture sent the complete response");
        server.await.assured("the fixture answered the query");

        assert_eq!(answer.body, body.as_bytes());
        let retained = u64::try_from(answer.body.capacity())
            .assured("a response allocation fits u64 on supported targets");
        assert_eq!(executor.held_memory().report().total_bytes, retained);
        drop(answer);
        assert_eq!(executor.held_memory().report().total_bytes, 0);
    }

    /// A response exactly as long as `MAX BODY SIZE`, arriving in chunks of seven bytes with no
    /// announced length, is read whole, and neither its allocation nor what the ingest line counts
    /// for it passes the bound. The bound is 65 bytes, just above a power of two: a vector that
    /// doubled as these chunks arrived would hold 128 bytes, almost twice the bound.
    #[nervix_primitives::test]
    async fn a_response_holds_no_more_than_max_body_size_however_its_chunks_arrive() {
        let max_body_size = PayloadSizeLimit::new(
            NonZeroU64::new(65).assured("65 is not zero"),
            nervix_models::ByteSizeUnit::B,
        )
        .assured("65 bytes is a byte count");
        let body = format!(
            "{:<65}",
            r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#
        );
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .assured("the fixture can listen on a local ephemeral port");
        let address = listener
            .local_addr()
            .assured("the listener has its address");
        let server = answer_once(listener, Framing::Chunked.response("200 OK", &[], &body));
        let (ingestor, host) = opened_with_held_memory(address, max_body_size).await;
        let executor = host.host().executor();

        let answer = ingestor
            .query_at(Timestamp::from_unix_nanos(0))
            .await
            .assured("the response is exactly as long as its bound");
        server.await.assured("the fixture answered the query");

        assert_eq!(answer.body, body.as_bytes());
        let held = executor.held_memory().report().total_bytes;
        assert_eq!(
            held,
            u64::try_from(answer.body.capacity())
                .assured("a response allocation fits u64 on supported targets"),
            "the ingest line counts the body's allocation"
        );
        assert!(
            held <= max_body_size.bytes().get(),
            "the body's allocation of {held} bytes passes its 65-byte bound"
        );
    }

    /// A body of exactly its bound is read whole, however it is framed, and one byte more fails
    /// the poll with the typed error that names the bound and nothing of the body.
    #[nervix_primitives::test]
    async fn a_response_is_read_only_while_it_stays_within_max_body_size() {
        let body = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"source":"bounded"},"value":[1735782245.25,"12.5"]}]}}"#;
        let bytes = u64::try_from(body.len()).expect("the test body's length fits u64");
        let one_short = bytes
            .checked_sub(1)
            .expect("the test body is longer than one byte");
        let exact = PayloadSizeLimit::new(
            NonZeroU64::new(bytes).expect("the test body is not empty"),
            nervix_models::ByteSizeUnit::B,
        )
        .expect("the test body's length is a byte count");
        let short = PayloadSizeLimit::new(
            NonZeroU64::new(one_short).expect("the test body is longer than one byte"),
            nervix_models::ByteSizeUnit::B,
        )
        .expect("one byte less is a byte count");

        for framing in [Framing::Announced, Framing::Chunked] {
            let response = match query_response_within("200 OK", &[], body, framing, exact).await {
                Ok(response) => response,
                Err(error) => panic!("{framing:?}: a body of its bound reads: {error:?}"),
            };
            assert_eq!(response.body, body.as_bytes(), "{framing:?}");

            let refused = query_response_within("200 OK", &[], body, framing, short)
                .await
                .expect_err("a body one byte over its bound fails the poll");
            assert!(
                matches!(
                    refused.current_context(),
                    PrometheusQueryIngestorError::ResponseTooLarge { limit } if *limit == short
                ),
                "{framing:?}: {refused:?}"
            );
            assert_eq!(
                format!("{refused:#}"),
                format!("Prometheus query response exceeds MAX BODY SIZE {one_short}B"),
                "{framing:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn prometheus_query_failures_have_distinct_typed_contexts() {
        let unavailable = PrometheusQueryIngestor {
            client: HttpClient::new(),
            buffer_memory: None,
            query: PrometheusQuery {
                api_root: PrometheusApiRoot::parse("http://127.0.0.1:1")
                    .expect("the unused port's address is an API root"),
                expression: "up".to_string(),
                max_body_size: nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
            },
        }
        .query_at(Timestamp::from_unix_nanos(0))
        .await
        .expect_err("an unavailable endpoint must fail the request");
        assert!(matches!(
            unavailable.current_context(),
            PrometheusQueryIngestorError::QueryRequest
        ));
        assert!(
            unavailable.downcast_ref::<reqwest::Error>().is_some(),
            "the transport's failure stays beneath the request failure: {unavailable:?}"
        );

        let truncated = query_response_within(
            "200 OK",
            &[],
            r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#,
            Framing::Truncated,
            nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
        )
        .await
        .expect_err("a body that ends before its announced length must fail the read");
        assert!(
            matches!(
                truncated.current_context(),
                PrometheusQueryIngestorError::ReadResponse
            ),
            "{truncated:?}"
        );
        assert!(
            truncated.downcast_ref::<reqwest::Error>().is_some(),
            "the transport's failure stays beneath the read failure: {truncated:?}"
        );
    }

    /// A status whose body cannot be read still reports the status, with what stopped the read
    /// beneath it, and the body of a refused query is read within the same bound.
    #[nervix_primitives::test]
    async fn a_refusal_whose_body_cannot_be_read_reports_its_status() {
        let response = query_response("503 Service Unavailable", "{}")
            .await
            .expect("a status with a readable body is a response");
        assert_eq!(response.status, reqwest::StatusCode::SERVICE_UNAVAILABLE);

        let bound = PayloadSizeLimit::new(
            NonZeroU64::new(1).expect("one is not zero"),
            nervix_models::ByteSizeUnit::B,
        )
        .expect("one byte is a byte count");
        let unread = query_response_within(
            "503 Service Unavailable",
            &[],
            "<html>a page past the bound</html>",
            Framing::Announced,
            bound,
        )
        .await
        .expect_err("a body past the bound is not read");
        assert!(
            matches!(
                unread.current_context(),
                PrometheusQueryIngestorError::QueryStatus { status }
                    if *status == reqwest::StatusCode::SERVICE_UNAVAILABLE
            ),
            "{unread:?}"
        );
        assert!(
            unread
                .downcast_ref::<PrometheusQueryIngestorError>()
                .is_some(),
            "{unread:?}"
        );
        assert_eq!(
            format!("{unread:#}"),
            "Prometheus query failed with HTTP status 503 Service Unavailable: Prometheus query \
             response exceeds MAX BODY SIZE 1B"
        );
    }

    /// An API asking to slow down states its wait whether or not the body of its answer can be
    /// read; a server error that asks for no slowing down states none.
    #[nervix_primitives::test]
    async fn a_refusal_whose_body_cannot_be_read_keeps_the_wait_it_states() {
        let bound = PayloadSizeLimit::new(
            NonZeroU64::new(1).expect("one is not zero"),
            nervix_models::ByteSizeUnit::B,
        )
        .expect("one byte is a byte count");
        let hint = BackoffHint::new(
            Duration::from_secs(30),
            nervix_connector::BackoffHintSource::RetryAfter,
        );
        for (status, stated) in [
            ("429 Too Many Requests", hint),
            ("503 Service Unavailable", hint),
            ("500 Internal Server Error", None),
        ] {
            let unread = query_response_within(
                status,
                &[("Retry-After", "30")],
                "<html>a page past the bound</html>",
                Framing::Announced,
                bound,
            )
            .await
            .expect_err("a body past the bound is not read");
            assert!(
                matches!(
                    unread.current_context(),
                    PrometheusQueryIngestorError::QueryStatus { .. }
                ),
                "{status}: {unread:?}"
            );
            assert_eq!(
                unread.downcast_ref::<BackoffHint>(),
                stated.as_ref(),
                "{status}"
            );
        }
    }

    /// A status that refuses the client access says the same whatever its body holds, so what stopped
    /// the read of it is no part of the failure an operator repairs.
    #[nervix_primitives::test]
    async fn a_refused_access_is_its_status_alone_when_its_body_cannot_be_read() {
        let bound = PayloadSizeLimit::new(
            NonZeroU64::new(1).expect("one is not zero"),
            nervix_models::ByteSizeUnit::B,
        )
        .expect("one byte is a byte count");
        for (status, code) in [
            ("401 Unauthorized", StatusCode::UNAUTHORIZED),
            ("403 Forbidden", StatusCode::FORBIDDEN),
        ] {
            let refused = query_response_within(
                status,
                &[("Retry-After", "30")],
                "<html>a page past the bound</html>",
                Framing::Announced,
                bound,
            )
            .await
            .expect_err("a body past the bound is not read");
            assert_eq!(
                refused.current_context(),
                &PrometheusQueryIngestorError::QueryStatus { status: code }
            );
            assert!(refused.downcast_ref::<BackoffHint>().is_none(), "{status}");
            let failure = PrometheusQueryIngestor::failed_poll(refused);
            assert_eq!(
                failure.current_context(),
                &IngestorError::Misconfigured {
                    connector: ConnectorKind::Prometheus.keyword(),
                }
            );
            assert_eq!(
                format!("{failure:#}"),
                format!(
                    "the external setup for the PROMETHEUS ingestor prevents this operation: \
                     Prometheus query failed with HTTP status {status}"
                )
            );
        }
    }

    /// One poll against a loopback endpoint that refuses it: what only an operator repairs is a
    /// failure of the external setup, and everything else a read a later poll tries again.
    #[nervix_primitives::test]
    async fn a_refused_poll_is_the_setups_failure_only_where_an_operator_repairs_it() {
        let connector = ConnectorKind::Prometheus.keyword();
        let setup = IngestorError::Misconfigured { connector };
        let read = IngestorError::Read { connector };
        for (status, body, context, cause) in [
            (
                "401 Unauthorized",
                "Unauthorized\n",
                setup,
                "Prometheus query failed with HTTP status 401 Unauthorized",
            ),
            (
                "403 Forbidden",
                r#"{"status":"error","errorType":"unavailable","error":"not for this tenant"}"#,
                setup,
                "Prometheus rejected query 'sum(' with HTTP status 403 Forbidden: unavailable: \
                 not for this tenant",
            ),
            (
                "400 Bad Request",
                r#"{"status":"error","errorType":"bad_data","error":"parse error"}"#,
                setup,
                "Prometheus rejected query 'sum(' with HTTP status 400 Bad Request: bad_data: \
                 parse error",
            ),
            (
                "400 Bad Request",
                "<html>bad request</html>",
                read,
                "Prometheus query failed with HTTP status 400 Bad Request",
            ),
            (
                "422 Unprocessable Entity",
                r#"{"status":"error","errorType":"execution","error":"too many samples"}"#,
                read,
                "Prometheus rejected the query with HTTP status 422 Unprocessable Entity: \
                 execution: too many samples",
            ),
            (
                "503 Service Unavailable",
                "<html>upstream unavailable</html>",
                read,
                "Prometheus query failed with HTTP status 503 Service Unavailable",
            ),
            (
                "200 OK",
                r#"{"status":"success","data":{"resultType":"scalar","result":[0,"2"]}}"#,
                read,
                "Prometheus query returned unsupported result type 'scalar'",
            ),
        ] {
            let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("test Prometheus listener should bind");
            let address = listener
                .local_addr()
                .expect("test Prometheus listener should have an address");
            let server = answer_once(listener, Framing::Announced.response(status, &[], body));
            let mut ingestor = ingestor_of(
                address,
                "sum(",
                nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
            );
            let polled = ingestor
                .poll(
                    &nervix_connector_fake::FakeIngestorHost::default().host(),
                    Timestamp::from_unix_nanos(0),
                )
                .await;
            let Err(failure) = polled else {
                panic!("{status} {body} must fail its poll");
            };
            server
                .await
                .expect("test Prometheus response task should finish");
            assert_eq!(failure.current_context(), &context, "{status} {body}");
            assert_eq!(format!("{failure:#}"), format!("{context}: {cause}"));
        }
    }

    /// One poll that gets no answer it can read: nothing listens at its address, the answer is longer
    /// than the ingestor's bound, or its payload does not decode. Each is a read a later poll tries
    /// again, whose typed cause stays beneath the read.
    #[nervix_primitives::test]
    async fn a_poll_without_a_readable_answer_is_a_read_a_later_poll_tries_again() {
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let read = IngestorError::Read {
            connector: ConnectorKind::Prometheus.keyword(),
        };
        let bound = PayloadSizeLimit::new(
            NonZeroU64::new(8).expect("eight is not zero"),
            nervix_models::ByteSizeUnit::B,
        )
        .expect("eight bytes are a byte count");

        let unused = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
        let polled = ingestor_of(
            unused,
            "up",
            nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
        )
        .poll(&host, Timestamp::from_unix_nanos(0))
        .await;
        let Err(unanswered) = polled else {
            panic!("a poll nothing answers must fail");
        };
        assert_eq!(unanswered.current_context(), &read);
        assert_eq!(
            unanswered.downcast_ref::<PrometheusQueryIngestorError>(),
            Some(&PrometheusQueryIngestorError::QueryRequest)
        );
        assert!(
            unanswered.downcast_ref::<reqwest::Error>().is_some(),
            "the transport's failure stays beneath the poll's: {unanswered:?}"
        );

        for (body, limit, cause, rendered) in [
            (
                r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#,
                bound,
                PrometheusQueryIngestorError::ResponseTooLarge { limit: bound },
                "Prometheus query response exceeds MAX BODY SIZE 8B",
            ),
            (
                "not-json",
                nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
                PrometheusQueryIngestorError::DecodeResponse,
                "failed to decode Prometheus query response",
            ),
        ] {
            let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("test Prometheus listener should bind");
            let address = listener
                .local_addr()
                .expect("test Prometheus listener should have an address");
            let server = answer_once(listener, Framing::Announced.response("200 OK", &[], body));
            let polled = ingestor_of(address, "up", limit)
                .poll(&host, Timestamp::from_unix_nanos(0))
                .await;
            let Err(failure) = polled else {
                panic!("{body} must fail its poll");
            };
            server
                .await
                .expect("test Prometheus response task should finish");
            assert_eq!(failure.current_context(), &read, "{body}");
            assert_eq!(
                failure.downcast_ref::<PrometheusQueryIngestorError>(),
                Some(&cause)
            );
            assert_eq!(
                format!("{failure:#}"),
                format!("failed to read from PROMETHEUS ingestor: {rendered}")
            );
        }
    }

    /// The host reads a back-off hint from the failure of the poll it drove, so the hint an answer
    /// stated is still there under the poll's own failure, and only where a later poll can get
    /// another answer.
    #[nervix_primitives::test]
    async fn a_refused_poll_hands_the_host_the_wait_its_answer_stated() {
        let hint = BackoffHint::new(
            Duration::from_secs(30),
            nervix_connector::BackoffHintSource::RetryAfter,
        );
        for (status, body, stated) in [
            (
                "429 Too Many Requests",
                r#"{"status":"error","errorType":"too_many_requests","error":"slow down"}"#,
                hint,
            ),
            ("503 Service Unavailable", "<html>upstream</html>", hint),
            (
                "422 Unprocessable Entity",
                r#"{"status":"error","errorType":"execution","error":"too many samples"}"#,
                None,
            ),
            ("401 Unauthorized", "Unauthorized\n", None),
        ] {
            let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("test Prometheus listener should bind");
            let address = listener
                .local_addr()
                .expect("test Prometheus listener should have an address");
            let server = answer_once(
                listener,
                Framing::Announced.response(status, &[("Retry-After", "30")], body),
            );
            let polled = ingestor_of(
                address,
                "up",
                nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
            )
            .poll(
                &nervix_connector_fake::FakeIngestorHost::default().host(),
                Timestamp::from_unix_nanos(0),
            )
            .await;
            let Err(failure) = polled else {
                panic!("{status} must fail its poll");
            };
            server
                .await
                .expect("test Prometheus response task should finish");
            assert_eq!(
                failure.downcast_ref::<BackoffHint>(),
                stated.as_ref(),
                "{status}"
            );
        }
    }

    /// One poll against a loopback endpoint: the instant it was scheduled for is the instant it
    /// asks the API to evaluate, every sample is its declared object, and every message of the poll
    /// carries the entity's declared metadata, sharing one copy of it.
    #[nervix_primitives::test]
    async fn a_poll_delivers_every_sample_with_the_metadata_of_that_poll() {
        let body = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"value":"a label"},"value":[1775520000.123,"1.5"]},{"metric":{},"value":[1775520000.123,"+Inf"]},{"metric":{},"value":[1775520000.123,"not-a-number"]}]}}"#;
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test Prometheus listener should bind");
        let address = listener
            .local_addr()
            .expect("test Prometheus listener should have an address");
        let server = answer_once(listener, Framing::Announced.response("200 OK", &[], body));
        let mut ingestor = ingestor_of(
            address,
            "vector(1)",
            nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
        );
        let evaluated_at = Timestamp::from_unix_nanos(1_775_520_000_123_456_789);

        let poll = ingestor
            .poll(
                &nervix_connector_fake::FakeIngestorHost::default().host(),
                evaluated_at,
            )
            .await
            .expect("the answer is a vector");

        let request = server
            .await
            .expect("test Prometheus response task should finish");
        assert!(
            request.starts_with(
                "GET /api/v1/query?query=vector%281%29&time=1775520000.123456789 HTTP/1.1"
            ),
            "{request}"
        );

        let IngestorPollAnswer::Messages(messages) = &poll.answer else {
            panic!("a Prometheus poll answers with messages read whole");
        };
        let payloads: Vec<&str> = messages
            .iter()
            .map(|message| std::str::from_utf8(&message.payload).expect("a payload is JSON"))
            .collect();
        assert_eq!(
            payloads,
            [
                r#"{"metric":{"value":"a label"},"value":1.5,"timestamp":"2026-04-07T00:00:00.123Z"}"#,
                r#"{"metric":{},"value":"+Inf","timestamp":"2026-04-07T00:00:00.123Z"}"#,
            ]
        );
        let [first, second] = messages.as_slice() else {
            panic!("two of the three samples are valid");
        };
        assert_eq!(
            first.metadata.values(),
            [
                RetainedIngestMetadataValue::String("vector(1)".to_string()),
                RetainedIngestMetadataValue::Datetime(evaluated_at),
            ]
        );
        assert_eq!(
            first.metadata.values().as_ptr(),
            second.metadata.values().as_ptr(),
            "the messages of one poll share one copy of its metadata"
        );

        let [failure] = poll.undecodable.as_slice() else {
            panic!("one of the three samples is not a number");
        };
        assert_eq!(
            failure.current_context(),
            &IngestorError::Decode {
                connector: ConnectorKind::Prometheus.keyword(),
            }
        );
        assert!(matches!(
            failure.downcast_ref::<PrometheusQueryIngestorError>(),
            Some(PrometheusQueryIngestorError::InvalidSampleValue)
        ));
    }

    /// The URL carries the PromQL and the instant, and an API root can carry credentials, so a
    /// failed request's report holds none of them in any rendering of it.
    #[nervix_primitives::test]
    async fn a_failed_request_reports_nothing_of_its_url() {
        let unavailable = PrometheusQueryIngestor {
            client: HttpClient::new(),
            buffer_memory: None,
            query: PrometheusQuery {
                api_root: PrometheusApiRoot::parse(
                    "http://reader:hunter2@127.0.0.1:1/behind-a-proxy",
                )
                .expect("the unused port's address is an API root"),
                expression: "secret_metric".to_string(),
                max_body_size: nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
            },
        }
        .query_at(Timestamp::from_unix_nanos(1_775_520_000_000_000_000))
        .await
        .expect_err("an unavailable endpoint must fail the request");

        for rendered in [format!("{unavailable:#}"), format!("{unavailable:?}")] {
            assert!(
                rendered.contains("failed to send Prometheus query"),
                "{rendered}"
            );
            for leaked in [
                "api/v1/query",
                "secret_metric",
                "hunter2",
                "behind-a-proxy",
                "1775520000",
            ] {
                assert!(!rendered.contains(leaked), "{leaked} in {rendered}");
            }
        }
    }
}
