//! Private OTLP encoder and transport shared by the three OpenTelemetry entities.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** OTLP client and TLS configuration, prepared-schema assertions, the OTLP
//!   record every mapped row becomes, its resource and scope, the Export requests it prepares once
//!   from those records and the observed timestamp they carry, sending a prepared request's exact
//!   bytes over gRPC or HTTP with optional gzip, and OTLP status classification.
//! - **Depends on.** The connector contract, vocabulary values, Arrow arrays, `error-stack`, Tokio
//!   and the OpenTelemetry protocol crates.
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
        dns,
        executor,
        metrics,
        tls_policy,
        reason = "the OTLP engine of the OpenTelemetry logs, metrics and traces emitters dials \
                  through its node's resolver, builds its HTTP transport under the node's outward \
                  TLS policy and records the subdivisions and owned storage of its requests"
    )
)]

use std::{ops::Range, str::FromStr, time::Duration};

use ahash::{HashMap, HashMapExt as _};
use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeListArray, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use error_stack::{Report, ResultExt as _};
use hyper_util::client::legacy::connect::HttpConnector;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_connector::{
    BackoffHint, ClientConfigError, ConfiguredDeadline, EmitterFinish, EmitterFinishResult,
    EmitterHost, EmitterOpenError, EmitterRecordPosition, EmitterRowRequest, EmitterStartResult,
    EmitterWriteError, EmitterWriteResult, HeldLine, Http2Windows, HttpClientConfig,
    MappedEmitterCarrier, MappedEmitterRows, MeasuredRequest, PreparedRowRequest,
    RejectedEmitterMember, RowRequest, RowRequestLimits, RowRequestOutcome, RowRequestPreparation,
    UnavailableRowRequest, client_config_value, client_tls_paths, optional_client_config_value,
    read_tls_file,
};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, EmitterBatchPolicy, FieldPath, HeaderPair, OtelValueRule,
    PayloadSizeLimit, PercentEncodedHeaders, Timestamp,
};
use nervix_primitives::{sync::StdArc, time::Instant};
use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::{ExportLogsServiceRequest, ExportLogsServiceResponse},
        metrics::v1::{ExportMetricsServiceRequest, ExportMetricsServiceResponse},
        trace::v1::{ExportTraceServiceRequest, ExportTraceServiceResponse},
    },
    common::v1::{AnyValue, ArrayValue, InstrumentationScope, KeyValue, any_value},
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
    metrics::v1::{
        AggregationTemporality, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint,
        ResourceMetrics, ScopeMetrics, Sum, metric, number_data_point,
    },
    resource::v1::Resource,
    trace::v1::{ResourceSpans, ScopeSpans, Span, Status, span, status},
};
use otel_prost::{Message as OtelMessage, bytes::Buf};
use refusal::{OtlpAnswer, RefusedExport, SettledExport};
use reqwest::{
    Client as HttpClient,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use thiserror::Error;
use tonic::{
    metadata::{Ascii, MetadataKey, MetadataMap, MetadataValue},
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity},
};
use tracing::{debug, warn};

mod grpc_response;
mod request_memory;
mod transport;

use request_memory::RequestMemory;
use transport::TransportBody;

const MEASURED_REQUEST: &str = "OTEL export request";

/// The OpenTelemetry emitter, which exports each mapped row as one OTLP record.
pub(super) struct OtlpEncoder {
    host: EmitterHost,
    buffer_memory: Option<HeldLine>,
    client: OtelClient,
    signal: OtlpSignal,
    /// Where the signal's Export requests go, and the response each is answered with.
    service: OtelExportService,
    /// The limits of the emitter's required `BATCH`, which every export request keeps to.
    batch: RowRequestLimits,
    /// The emitter's `BATCH MAX SIZE`, which a receiver's answer that a request of several records
    /// is larger than it takes names.
    batch_max_size: PayloadSizeLimit,
    /// Where each signal key sits among the mapped columns, resolved once at start.
    value_columns: HashMap<String, usize>,
    /// The attribute keys, in the order their columns follow the signal's own.
    attributes: Vec<String>,
    /// The first mapped column an attribute occupies, which is the number of signal values.
    attribute_offset: usize,
    resource: Resource,
    scope: Option<InstrumentationScope>,
}

/// What one OTEL emitter exports with, from its typed emitter plan.
pub(super) struct OtlpEncoderConfig {
    pub config: Vec<ClientConfigEntry>,
    pub signal: OtlpSignal,
    /// The emitter's `BATCH` limits, which bound the records and the exact protobuf size of
    /// every export request.
    pub batch: EmitterBatchPolicy,
    /// The signal keys this emitter maps, in the order of its mapped columns.
    pub values: Vec<String>,
    /// The attribute keys this emitter maps, whose columns follow the signal's own.
    pub attributes: Vec<String>,
    pub resource: Vec<OtelResourceAttribute>,
    pub scope: Option<OtelScope>,
    /// The mapped columns the host projects, whose exact types registry admission guarantees.
    pub mapped_schema: StdArc<arrow_schema::Schema>,
}

/// The OTLP signal one emitter exports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum OtlpSignal {
    Logs,
    Traces,
    Metric(OtelMetric),
}

/// The metric one emitter exports, with the aggregation its data points carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtelMetric {
    pub name: String,
    pub unit: String,
    pub description: Option<String>,
    pub kind: OtelMetricKind,
}

/// The shape of a metric's data points.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OtelMetricKind {
    Gauge,
    Sum {
        monotonic: bool,
        temporality: OtelAggregationTemporality,
    },
    Histogram {
        temporality: OtelAggregationTemporality,
    },
}

/// Whether a metric's data points measure a delta or a cumulative total.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OtelAggregationTemporality {
    Delta,
    Cumulative,
}

/// The instrumentation scope every exported record carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtelScope {
    pub name: String,
    pub version: Option<String>,
}

/// One `RESOURCE` attribute, whose value is fixed for as long as this emitter runs.
#[derive(Debug, Clone, PartialEq)]
pub struct OtelResourceAttribute {
    pub key: String,
    pub value: OtelLiteral,
}

/// A value a `RESOURCE` attribute carries, which never depends on a record.
#[derive(Debug, Clone, PartialEq)]
pub enum OtelLiteral {
    I64(i64),
    F64(f64),
    Bool(bool),
    String(String),
    Array(Vec<OtelLiteral>),
    Null,
}

impl OtelLiteral {
    /// This literal as OTLP carries it, or nothing for a null the resource simply omits.
    fn any_value(&self) -> OtelValueResult<Option<AnyValue>> {
        let value = match self {
            Self::I64(value) => any_value::Value::IntValue(*value),
            Self::F64(value) => any_value::Value::DoubleValue(*value),
            Self::Bool(value) => any_value::Value::BoolValue(*value),
            Self::String(value) => any_value::Value::StringValue(value.clone()),
            Self::Null => return Ok(None),
            Self::Array(items) => {
                let mut values = Vec::with_capacity(items.len());
                for item in items {
                    let value = item
                        .any_value()?
                        .ok_or_else(|| Report::new(OtelValueError::NullResourceArrayElement))?;
                    values.push(value);
                }
                any_value::Value::ArrayValue(ArrayValue { values })
            }
        };
        Ok(Some(AnyValue { value: Some(value) }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OtelProtocol {
    Grpc,
    HttpProtobuf,
}

impl OtelProtocol {
    /// The transport as the emitter's messages name it: `OTEL gRPC export …`, `OTEL HTTP export …`.
    fn transport(self) -> &'static str {
        match self {
            Self::Grpc => "gRPC",
            Self::HttpProtobuf => "HTTP",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OtelCompression {
    None,
    Gzip,
}

#[derive(Debug)]
struct OtelClientSettings {
    endpoint: url::Url,
    protocol: OtelProtocol,
    headers: Vec<HeaderPair>,
    compression: OtelCompression,
    timeout: Duration,
}

enum OtelTransport {
    Grpc {
        channel: Channel,
        metadata: MetadataMap,
        compression: OtelCompression,
    },
    HttpProtobuf {
        client: HttpClient,
        endpoint: url::Url,
        headers: HeaderMap,
        compression: OtelCompression,
    },
}

struct OtelClient {
    transport: OtelTransport,
}

enum OtelExportRequest {
    Logs(ExportLogsServiceRequest),
    Traces(ExportTraceServiceRequest),
    Metrics(ExportMetricsServiceRequest),
}

impl OtelExportRequest {
    /// The uncompressed protobuf bytes the receiver decodes, before transport framing or gzip.
    fn encoded_len(&self) -> usize {
        match self {
            Self::Logs(request) => request.encoded_len(),
            Self::Traces(request) => request.encoded_len(),
            Self::Metrics(request) => request.encoded_len(),
        }
    }

    /// Exactly the protobuf bytes the receiver decodes, which every attempt to send this request
    /// writes before transport framing or gzip.
    fn encode_to_vec(&self) -> Vec<u8> {
        match self {
            Self::Logs(request) => request.encode_to_vec(),
            Self::Traces(request) => request.encode_to_vec(),
            Self::Metrics(request) => request.encode_to_vec(),
        }
    }

    /// One ordered range of successfully mapped members, with the same resource and scope.
    fn members(&self, range: Range<usize>) -> Self {
        match self {
            Self::Logs(request) => {
                let resource = request
                    .resource_logs
                    .first()
                    .assured("the OTEL logs request constructor always installs one resource");
                let scope = resource
                    .scope_logs
                    .first()
                    .assured("the OTEL logs request constructor always installs one scope");
                Self::Logs(ExportLogsServiceRequest {
                    resource_logs: vec![ResourceLogs {
                        resource: resource.resource.clone(),
                        scope_logs: vec![ScopeLogs {
                            scope: scope.scope.clone(),
                            log_records: scope.log_records[range].to_vec(),
                            schema_url: scope.schema_url.clone(),
                        }],
                        schema_url: resource.schema_url.clone(),
                    }],
                })
            }
            Self::Traces(request) => {
                let resource = request
                    .resource_spans
                    .first()
                    .assured("the OTEL trace request constructor always installs one resource");
                let scope = resource
                    .scope_spans
                    .first()
                    .assured("the OTEL trace request constructor always installs one scope");
                Self::Traces(ExportTraceServiceRequest {
                    resource_spans: vec![ResourceSpans {
                        resource: resource.resource.clone(),
                        scope_spans: vec![ScopeSpans {
                            scope: scope.scope.clone(),
                            spans: scope.spans[range].to_vec(),
                            schema_url: scope.schema_url.clone(),
                        }],
                        schema_url: resource.schema_url.clone(),
                    }],
                })
            }
            Self::Metrics(request) => {
                let resource = request
                    .resource_metrics
                    .first()
                    .assured("the OTEL metric request constructor always installs one resource");
                let scope = resource
                    .scope_metrics
                    .first()
                    .assured("the OTEL metric request constructor always installs one scope");
                let metric = scope
                    .metrics
                    .first()
                    .assured("the OTEL metric request constructor always installs one metric");
                let data = match metric
                    .data
                    .as_ref()
                    .assured("the OTEL metric request constructor always installs metric data")
                {
                    metric::Data::Gauge(gauge) => Some(metric::Data::Gauge(Gauge {
                        data_points: gauge.data_points[range].to_vec(),
                    })),
                    metric::Data::Sum(sum) => Some(metric::Data::Sum(Sum {
                        data_points: sum.data_points[range].to_vec(),
                        aggregation_temporality: sum.aggregation_temporality,
                        is_monotonic: sum.is_monotonic,
                    })),
                    metric::Data::Histogram(histogram) => {
                        Some(metric::Data::Histogram(Histogram {
                            data_points: histogram.data_points[range].to_vec(),
                            aggregation_temporality: histogram.aggregation_temporality,
                        }))
                    }
                    _ => None,
                }
                .assured("the OTEL metric constructor builds only gauge, sum, or histogram data");
                Self::Metrics(ExportMetricsServiceRequest {
                    resource_metrics: vec![ResourceMetrics {
                        resource: resource.resource.clone(),
                        scope_metrics: vec![ScopeMetrics {
                            scope: scope.scope.clone(),
                            metrics: vec![Metric {
                                name: metric.name.clone(),
                                description: metric.description.clone(),
                                unit: metric.unit.clone(),
                                metadata: metric.metadata.clone(),
                                data: Some(data),
                            }],
                            schema_url: scope.schema_url.clone(),
                        }],
                        schema_url: resource.schema_url.clone(),
                    }],
                })
            }
        }
    }
}

struct OtelPartialSuccess {
    rejected: i64,
    error_message: String,
}

enum OtelTransportOutcome {
    Accepted(Option<OtelPartialSuccess>),
    /// The receiver answered the request with a status other than success.
    Answered(OtlpAnswer),
    /// The receiver may have accepted the export, but its answer over `protocol` exceeded the
    /// Export response bound, including after decompression.
    OversizedResponse {
        protocol: OtelProtocol,
    },
    /// Nothing says whether the receiver took the request: it timed out, the connection was lost,
    /// or the answer could not be read.
    Failed(Report<EmitterWriteError>),
}

#[derive(Debug, Error)]
#[error("{reason}")]
struct OtelRecordError {
    key: String,
    reason: String,
}

impl OtelRecordError {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed name and error conversions at the OTEL boundary"
        )
    )]
    fn new(key: impl Into<String>, reason: impl Into<String>) -> Report<Self> {
        Report::new(Self {
            key: key.into(),
            reason: reason.into(),
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed name and error conversions at the OTEL boundary"
        )
    )]
    fn from_value(key: impl Into<String>, error: Report<OtelValueError>) -> Report<Self> {
        let reason = error.current_context().to_string();
        error.change_context(Self {
            key: key.into(),
            reason,
        })
    }

    /// The rejection the host delivers for the row this value came from.
    fn rejected(
        error: Report<Self>,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordPosition> {
        let context = error.current_context();
        let connector = ConnectorKind::Otel.keyword();
        let mut path = [connector, ".", context.key.as_str()].concat();
        // Field paths lowercase the connector's name and keep the mapped key as written.
        let (namespace, _) = path.split_at_mut(connector.len());
        namespace.make_ascii_lowercase();
        RejectedEmitterMember::invalid(
            position,
            occurred_at,
            context.reason.clone(),
            [FieldPath::new(path)],
        )
    }
}

#[derive(Debug, Error)]
enum OtelValueError {
    #[error("OTEL {signal} VALUES key '{key}' requires {expected}, found {actual}")]
    InvalidMappedType {
        signal: &'static str,
        key: String,
        expected: &'static str,
        actual: DataType,
    },
    #[error("OTEL ATTRIBUTE '{key}' has unsupported exact type {actual}")]
    InvalidAttributeMappingType { key: String, actual: DataType },
    #[error("OTEL RESOURCE arrays do not support NULL elements")]
    NullResourceArrayElement,
    #[error("OTEL array value has an invalid Arrow representation")]
    InvalidArrayRepresentation,
    #[error("OTEL value requires ARRAY or VEC, found {actual}")]
    ExpectedList { actual: DataType },
    #[error("OTEL integer exceeds the OTLP signed 64-bit range")]
    SignedIntegerRange,
    #[error("OTEL unsigned value cannot be negative")]
    NegativeUnsigned,
    #[error("OTEL value requires an integer-family type, found {actual}")]
    ExpectedInteger { actual: DataType },
    #[error("OTEL value requires a numeric type, found {actual}")]
    ExpectedNumeric { actual: DataType },
    #[error("OTEL metric value requires a numeric type, found {actual}")]
    ExpectedMetricNumeric { actual: DataType },
    #[error("OTEL DATETIME has an invalid Arrow representation")]
    InvalidDatetimeRepresentation,
    #[error("OTEL attribute arrays do not support NULL elements")]
    NullAttributeArrayElement,
    #[error("OTEL attribute type {actual} is unsupported")]
    UnsupportedAttributeType { actual: DataType },
    #[error("OTEL VALUES and ATTRIBUTES map {expected} columns, and the host projected {actual}")]
    MappedColumnCount { expected: usize, actual: usize },
}

type OtelValueResult<T> = error_stack::Result<T, OtelValueError>;

/// Why an OTEL client's settings cannot open an emitter. A cause a library reported stays beneath
/// the variant that names what it refuses.
#[derive(Debug, Error)]
enum OtelClientConfigError {
    /// The `endpoint` is no address the transport can dial: the URL parser's or Tonic's error is
    /// beneath.
    #[error("invalid OTEL endpoint")]
    Endpoint,
    #[error("OTEL endpoint must use http or https, found '{scheme}'")]
    EndpointScheme { scheme: String },
    #[error("OTEL endpoint must include a host")]
    EndpointHost,
    #[error("invalid OTEL protocol '{protocol}'; expected 'grpc' or 'http/protobuf'")]
    Protocol { protocol: String },
    #[error("invalid OTEL compression '{compression}'; expected 'gzip'")]
    Compression { compression: String },
    /// Tonic refused the TLS configuration built from the client's files: its error is beneath.
    #[error("invalid OTEL TLS configuration")]
    Tls,
    #[error("OTEL TLS files require an https endpoint")]
    TlsWithoutHttps,
    /// A `RESOURCE` attribute holds a value OTLP cannot carry: the value's error is beneath.
    #[error("invalid OTEL RESOURCE attribute '{key}'")]
    ResourceAttribute { key: String },
}

impl OtelClientConfigError {
    /// The emitter's refusal to open with the settings this names.
    fn refusal(self) -> Report<EmitterOpenError> {
        OtlpEncoder::invalid_configuration(Report::new(self))
    }
}

impl OtlpEncoder {
    /// The one name every failure of an OTEL emitter carries, as the vocabulary displays the
    /// connector its logs, metrics and traces entities share.
    fn connector_name() -> &'static str {
        ConnectorKind::Otel.keyword()
    }

    /// A configuration the emitter cannot open with. `cause` stays beneath the refusal, and its
    /// rendering is the description the host shows for the emitter.
    fn invalid_configuration<C: error_stack::Context>(
        cause: Report<C>,
    ) -> Report<EmitterOpenError> {
        let description = format!("{cause:#}");
        cause
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: Self::connector_name(),
            })
            .attach_printable(description)
    }
}

/// Interprets the receiver's `Retry-After` using UTC at the point the answer arrives.
fn http_retry_after(headers: &HeaderMap) -> Option<BackoffHint> {
    BackoffHint::retry_after(headers, nervix_connector::physical_time::actual_utc_now())
}

impl OtelClientSettings {
    fn parse(config: &[ClientConfigEntry]) -> EmitterStartResult<Self> {
        let schema = nervix_models::CreateClientOtel::<u64>::DECLARATION.config;
        schema.validate_rendered(config).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: OtlpEncoder::connector_name(),
            },
        )?;

        let endpoint = client_config_value(config, "endpoint", ConnectorKind::Otel)
            .map_err(OtlpEncoder::invalid_configuration)?;
        let endpoint = url::Url::parse(&endpoint)
            .change_context(OtelClientConfigError::Endpoint)
            .map_err(OtlpEncoder::invalid_configuration)?;
        if endpoint.scheme() != "http" && endpoint.scheme() != "https" {
            let scheme = endpoint.scheme().to_string();
            return Err(OtelClientConfigError::EndpointScheme { scheme }.refusal());
        }
        if endpoint.host_str().is_none() {
            return Err(OtelClientConfigError::EndpointHost.refusal());
        }

        let protocol = client_config_value(config, "protocol", ConnectorKind::Otel)
            .map_err(OtlpEncoder::invalid_configuration)?;
        let protocol = match protocol.as_str() {
            "grpc" => OtelProtocol::Grpc,
            "http/protobuf" => OtelProtocol::HttpProtobuf,
            _ => return Err(OtelClientConfigError::Protocol { protocol }.refusal()),
        };

        let compression = match optional_client_config_value(config, "compression") {
            None => OtelCompression::None,
            Some("gzip") => OtelCompression::Gzip,
            Some(compression) => {
                let compression = compression.to_string();
                return Err(OtelClientConfigError::Compression { compression }.refusal());
            }
        };
        let timeout = ConfiguredDeadline::timeout(config)
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: OtlpEncoder::connector_name(),
            })?
            .verified("the OTEL schema above requires a positive timeout_ms")
            .bound();
        let headers = match optional_client_config_value(config, "headers") {
            Some(raw) => Self::parse_headers(raw)?,
            None => Vec::new(),
        };

        Ok(Self {
            endpoint,
            protocol,
            headers,
            compression,
            timeout,
        })
    }

    fn parse_headers(raw: &str) -> EmitterStartResult<Vec<HeaderPair>> {
        let headers = PercentEncodedHeaders::parse(raw).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: OtlpEncoder::connector_name(),
            },
        )?;
        Ok(headers.into_pairs())
    }
}

impl OtlpEncoder {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies typed name and error conversions at the OTEL boundary"
        )
    )]
    pub(super) fn new(config: OtlpEncoderConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        let OtlpEncoderConfig {
            config,
            signal,
            batch,
            values,
            attributes,
            resource,
            scope,
            mapped_schema,
        } = config;
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its configuration says.
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: Self::connector_name(),
        })?;
        let tls_policy = host.tls_policy();
        let client = OtelClient {
            transport: Self::transport_from_config(&config, &dns, &tls_policy)?,
        };
        Self::validate_mapped_types(&signal, &values, &attributes, &mapped_schema)
            .verified("registry validation and mapped projection establish exact OTEL plan types");
        // A key mapped twice keeps its first column, which is the one the signal reads.
        let mut value_columns = HashMap::with_capacity(values.len());
        for (index, key) in values.iter().enumerate() {
            value_columns.entry(key.clone()).or_insert(index);
        }
        let mut attribute_values = Vec::with_capacity(resource.len());
        for attribute in resource {
            let value = attribute
                .value
                .any_value()
                .change_context_lazy(|| OtelClientConfigError::ResourceAttribute {
                    key: attribute.key.clone(),
                })
                .map_err(Self::invalid_configuration)?;
            if let Some(value) = value {
                attribute_values.push(KeyValue {
                    key: attribute.key,
                    value: Some(value),
                });
            }
        }
        let resource = Resource {
            attributes: attribute_values,
            dropped_attributes_count: 0,
            entity_refs: Vec::new(),
        };
        let scope = scope.map(|scope| InstrumentationScope {
            name: scope.name,
            version: scope.version.unwrap_or_default(),
            attributes: Vec::new(),
            dropped_attributes_count: 0,
        });
        Ok(Self {
            client,
            service: OtelExportService::from(&signal),
            signal,
            batch: RowRequestLimits::from(batch),
            batch_max_size: batch.max_size,
            buffer_memory: host.held_buffer_line(),
            host,
            attribute_offset: values.len(),
            value_columns,
            attributes,
            resource,
            scope,
        })
    }

    fn transport_from_config(
        config: &[ClientConfigEntry],
        dns: &nervix_dns::DnsResolver,
        tls_policy: &nervix_connector::OutwardTlsPolicy,
    ) -> EmitterStartResult<OtelTransport> {
        let settings = OtelClientSettings::parse(config)?;
        match settings.protocol {
            OtelProtocol::Grpc => {
                let mut endpoint = Endpoint::from_shared(settings.endpoint.to_string())
                    .change_context(OtelClientConfigError::Endpoint)
                    .map_err(Self::invalid_configuration)?;
                let windows = Http2Windows::read(config, Self::connector_name())
                    .map_err(Self::invalid_configuration)?;
                endpoint = endpoint
                    .timeout(settings.timeout)
                    .connect_timeout(settings.timeout)
                    .initial_stream_window_size(windows.stream)
                    .initial_connection_window_size(windows.connection);
                let tls = client_tls_paths(config);
                if settings.endpoint.scheme() == "https" {
                    let host = settings.endpoint.host_str().verified(
                        "the check above accepted an https endpoint, and the url crate always \
                         gives a special-scheme URL a host",
                    );
                    let mut tls_config = ClientTlsConfig::new()
                        .with_webpki_roots()
                        .domain_name(host.to_string());
                    if let Some(ca_file) = tls.ca_file.as_ref() {
                        let ca = read_tls_file(ca_file, "OTEL TLS CA certificate")
                            .map_err(Self::invalid_configuration)?;
                        tls_config = tls_config.ca_certificate(Certificate::from_pem(ca));
                    }
                    match (&tls.cert_file, &tls.key_file) {
                        (Some(cert_file), Some(key_file)) => {
                            let cert = read_tls_file(cert_file, "OTEL TLS certificate")
                                .map_err(Self::invalid_configuration)?;
                            let key = read_tls_file(key_file, "OTEL TLS private key")
                                .map_err(Self::invalid_configuration)?;
                            tls_config = tls_config.identity(Identity::from_pem(cert, key));
                        }
                        (None, None) => {}
                        _ => {
                            return Err(Self::invalid_configuration(Report::new(
                                ClientConfigError::IncompleteTlsIdentity,
                            )));
                        }
                    }
                    endpoint = endpoint
                        .tls_config(tls_config)
                        .change_context(OtelClientConfigError::Tls)
                        .map_err(Self::invalid_configuration)?;
                } else if !tls.is_empty() {
                    return Err(OtelClientConfigError::TlsWithoutHttps.refusal());
                }
                // Tonic keeps the configured URI for authority and TLS. Its custom connector
                // still wraps DNS, TCP and TLS in the endpoint's connection deadline.
                let mut connector = HttpConnector::new_with_resolver(dns.clone());
                connector.enforce_http(false);
                connector.set_nodelay(endpoint.get_tcp_nodelay());
                connector.set_keepalive(endpoint.get_tcp_keepalive());
                connector.set_keepalive_interval(endpoint.get_tcp_keepalive_interval());
                connector.set_keepalive_retries(endpoint.get_tcp_keepalive_retries());
                connector.set_connect_timeout(endpoint.get_connect_timeout());
                let channel = endpoint.connect_with_connector_lazy(connector);
                let metadata = Self::grpc_metadata(&settings.headers)?;
                Ok(OtelTransport::Grpc {
                    channel,
                    metadata,
                    compression: settings.compression,
                })
            }
            OtelProtocol::HttpProtobuf => {
                let client = HttpClientConfig::new(config, Self::connector_name(), dns, tls_policy)
                    .build()
                    .map_err(Self::invalid_configuration)?;
                let headers = Self::http_headers(&settings.headers)?;
                Ok(OtelTransport::HttpProtobuf {
                    client,
                    endpoint: settings.endpoint,
                    headers,
                    compression: settings.compression,
                })
            }
        }
    }

    fn grpc_metadata(headers: &[HeaderPair]) -> EmitterStartResult<MetadataMap> {
        let mut metadata = MetadataMap::new();
        for pair in headers {
            let key = MetadataKey::<Ascii>::from_bytes(pair.name().as_bytes()).change_context(
                EmitterOpenError::InvalidConfiguration {
                    connector: Self::connector_name(),
                },
            )?;
            let value = MetadataValue::<Ascii>::from_str(pair.value()).change_context(
                EmitterOpenError::InvalidConfiguration {
                    connector: Self::connector_name(),
                },
            )?;
            metadata.insert(key, value);
        }
        Ok(metadata)
    }

    fn http_headers(headers: &[HeaderPair]) -> EmitterStartResult<HeaderMap> {
        let mut parsed = HeaderMap::new();
        for pair in headers {
            let name = HeaderName::from_bytes(pair.name().as_bytes()).change_context(
                EmitterOpenError::InvalidConfiguration {
                    connector: Self::connector_name(),
                },
            )?;
            let value = HeaderValue::from_str(pair.value()).change_context(
                EmitterOpenError::InvalidConfiguration {
                    connector: Self::connector_name(),
                },
            )?;
            parsed.insert(name, value);
        }
        Ok(parsed)
    }

    /// Verifies the plan's established exact types before the first batch arrives.
    ///
    /// The signal's own keys come first and its attributes follow, in the order the host projects
    /// them, so a column is read by position rather than by a name a mapping may have used twice.
    fn validate_mapped_types(
        signal: &OtlpSignal,
        values: &[String],
        attributes: &[String],
        mapped_schema: &StdArc<arrow_schema::Schema>,
    ) -> OtelValueResult<()> {
        let expected = values
            .len()
            .checked_add(attributes.len())
            .assured("an emitter maps fewer columns than usize can count");
        if mapped_schema.fields().len() != expected {
            return Err(Report::new(OtelValueError::MappedColumnCount {
                expected,
                actual: mapped_schema.fields().len(),
            }));
        }
        for (index, key) in values.iter().enumerate() {
            let field = mapped_schema.field(index);
            let (valid, expected) = Self::valid_value_type(signal, key, field.data_type());
            if !valid {
                return Err(Report::new(OtelValueError::InvalidMappedType {
                    signal: Self::signal_label(signal),
                    key: key.clone(),
                    expected,
                    actual: field.data_type().clone(),
                }));
            }
        }
        for (offset, key) in attributes.iter().enumerate() {
            let index = values
                .len()
                .checked_add(offset)
                .assured("an emitter maps fewer columns than usize can count");
            let field = mapped_schema.field(index);
            if !nervix_models::MappedValueType::Attribute.admits(field.data_type()) {
                return Err(Report::new(OtelValueError::InvalidAttributeMappingType {
                    key: key.clone(),
                    actual: field.data_type().clone(),
                }));
            }
        }
        Ok(())
    }

    fn signal_label(signal: &OtlpSignal) -> &'static str {
        match signal {
            OtlpSignal::Logs => "LOGS",
            OtlpSignal::Traces => "TRACES",
            OtlpSignal::Metric(_) => "METRIC",
        }
    }

    fn valid_value_type(signal: &OtlpSignal, key: &str, ty: &DataType) -> (bool, &'static str) {
        let declaration = match signal {
            OtlpSignal::Logs => nervix_models::OTEL_LOG_VALUE_TYPES,
            OtlpSignal::Traces => nervix_models::OTEL_TRACE_VALUE_TYPES,
            OtlpSignal::Metric(metric) => match metric.kind {
                OtelMetricKind::Gauge | OtelMetricKind::Sum { .. } => {
                    nervix_models::OTEL_NUMBER_VALUE_TYPES
                }
                OtelMetricKind::Histogram { .. } => nervix_models::OTEL_HISTOGRAM_VALUE_TYPES,
            },
        };
        match declaration.value_type(nervix_models::MappedValueSection::Values, key) {
            Some(expected) => (expected.admits(ty), expected.into()),
            None => (false, "a declared value type"),
        }
    }

    fn timestamp_to_unix_nano(value: i64, key: &str) -> error_stack::Result<u64, OtelRecordError> {
        u64::try_from(value).map_err(|source| {
            Report::new(source).change_context(OtelRecordError {
                key: key.to_string(),
                reason: format!("OTEL {key} cannot be before the Unix epoch"),
            })
        })
    }

    fn observation_time_unix_nano() -> error_stack::Result<u64, OtelRecordError> {
        Self::timestamp_to_unix_nano(
            nervix_connector::physical_time::actual_utc_now().unix_nanos(),
            "observed_time",
        )
    }
}

impl OtlpEncoder {
    /// Each Export request is answered before the publish returns, so the client holds nothing.
    pub(super) async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

impl OtlpEncoder {
    /// Converts every selected row once and divides the converted records of each carrier, in
    /// source order, into Export requests of one resource and one scope, encoding each request
    /// exactly once.
    ///
    /// Every log record carries the observed time this call samples, so a request sent again after
    /// an unknown outcome carries the time of its first attempt. A request holds at most the
    /// required `BATCH`'s `MAX MESSAGES` records and at most its `MAX SIZE` encoded bytes: a
    /// candidate larger than that is halved, and a record that alone exceeds it is refused.
    pub(super) async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowRequestPreparation> {
        let mut preparation = RowRequestPreparation::default();
        let mut prepared_memory = RequestMemory::new(self.buffer_memory.as_ref());
        let observed_time = {
            let mapping_input = OtlpEncoder::observation_time_unix_nano();
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err({
                    let reason = error.current_context().reason.clone();
                    error
                        .change_context(EmitterWriteError::Publish {
                            connector: Self::connector_name(),
                        })
                        .attach_printable(reason)
                }),
            }
        }?;
        for carrier in &rows.carriers {
            nervix_primitives::task::consume_budget().await;
            self.prepare_carrier(
                carrier,
                observed_time,
                &mut preparation,
                &mut prepared_memory,
            )
            .await;
        }
        Ok(preparation)
    }

    /// Sends each prepared request, in order, exactly as it was prepared.
    ///
    /// An accepted request is delivered. A status the receiver answers with settles the request by
    /// the outcome the OTEL emitters declare for it:
    ///
    /// - A refusal of a request of one record rejects that record: as larger than the receiver
    ///   takes for `413`, and as refused otherwise. The write goes on.
    /// - A refusal of a request of several records names none of them. For `413` the emitter's
    ///   requests are larger than the receiver takes, a misconfiguration of its `BATCH MAX SIZE`;
    ///   any other refusal divides the request into one request for each record it carries, so
    ///   that each record's own answer settles it. Either ends the write.
    /// - A transient answer, a misconfiguration and a request without an answer end the write.
    ///
    /// A write that ends leaves every request after the one it ended at unanswered for the host to
    /// hand over again, and the one it ended at too unless the write divided it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "external OTEL conversion and SDK publication own their \
                                   callback effects; no internal runtime ownership is inferred")
    )]
    pub(super) async fn publish(&mut self, requests: Vec<EmitterRowRequest>) -> RowRequestOutcome {
        let mut outcome = RowRequestOutcome::with_capacity(requests.len());
        let mut pending_memory = RequestMemory::new(self.buffer_memory.as_ref());
        let pending_bytes = requests
            .iter()
            .map(|request| request.body.capacity())
            .try_fold(0_usize, usize::checked_add)
            .assured("the distinct request bodies fit the process address space");
        pending_memory.add(pending_bytes);
        for request in requests {
            nervix_primitives::task::consume_budget().await;
            let EmitterRowRequest {
                id,
                members,
                body,
                occurred_at,
            } = request;
            // The request keeps its bytes while the transport sends them, in case the receiver
            // refuses the request as a whole and it is divided: sharing them copies nothing.
            let held = pending_memory.split_off(body.capacity());
            let body = TransportBody::into_bytes(body, held);
            let answer = match self
                .client
                .export(self.service, body.clone(), self.buffer_memory.as_ref())
                .await
            {
                OtelTransportOutcome::Accepted(partial_success) => {
                    if let Some(partial) = partial_success
                        && (partial.rejected != 0 || !partial.error_message.is_empty())
                    {
                        warn!(
                            rejected_records = partial.rejected,
                            receiver_supplied_message = !partial.error_message.is_empty(),
                            "OTEL receiver returned partial_success; request records are \
                             acknowledged without retry"
                        );
                    }
                    outcome.deliver(id);
                    continue;
                }
                OtelTransportOutcome::Failed(error) => {
                    outcome.fail(error);
                    return outcome;
                }
                OtelTransportOutcome::OversizedResponse { protocol } => {
                    let transport = protocol.transport();
                    outcome.unavailable(UnavailableRowRequest::new(
                        id,
                        occurred_at,
                        format!(
                            "OTEL {transport} export response exceeded Nervix's 4 MiB receive \
                             limit; the collector may have accepted the export"
                        ),
                    ));
                    return outcome;
                }
                OtelTransportOutcome::Answered(answer) => answer,
            };
            let refused = RefusedExport {
                id,
                members,
                body: &body,
                occurred_at,
            };
            match self.settle(refused, answer) {
                SettledExport::Rejected(rejected) => outcome.reject(rejected),
                SettledExport::Divided(division) => {
                    outcome.divide(division);
                    return outcome;
                }
                SettledExport::Failed(error) => {
                    outcome.fail(error);
                    return outcome;
                }
            }
        }
        outcome
    }
}

impl OtlpEncoder {
    /// Prepares the Export requests that carry the rows of one carrier: requests of at most
    /// `MAX MESSAGES` records whose protobuf encoding is at most `MAX SIZE` bytes.
    async fn prepare_carrier(
        &self,
        carrier: &MappedEmitterCarrier<'_>,
        observed_time: u64,
        preparation: &mut RowRequestPreparation,
        prepared_memory: &mut RequestMemory,
    ) {
        let mapped = OtelMappedBatch {
            batch: carrier.batch,
            value_columns: &self.value_columns,
            attributes: &self.attributes,
            attribute_offset: self.attribute_offset,
        };
        let position = |row: usize| EmitterRecordPosition {
            batch_index: carrier.batch_index,
            row_index: row,
        };
        let mut positions = Vec::with_capacity(carrier.selected_rows.len());
        let mut building = RequestMemory::new(self.buffer_memory.as_ref());
        let request = match &self.signal {
            OtlpSignal::Logs => {
                let mut records = Vec::with_capacity(carrier.selected_rows.len());
                building.add(request_memory::slots(&records));
                for row in carrier.selected_rows {
                    nervix_primitives::task::consume_budget().await;
                    match mapped.log_record(*row, observed_time) {
                        Ok(record) => {
                            building.add(request_memory::log_bytes(&record));
                            records.push(record);
                            positions.push(position(*row));
                        }
                        Err(error) => preparation.rejected.push(OtelRecordError::rejected(
                            error,
                            position(*row),
                            carrier.occurred_at,
                        )),
                    }
                }
                OtelExportRequest::Logs(ExportLogsServiceRequest {
                    resource_logs: vec![ResourceLogs {
                        resource: Some(self.resource.clone()),
                        scope_logs: vec![ScopeLogs {
                            scope: self.scope.clone(),
                            log_records: records,
                            schema_url: String::new(),
                        }],
                        schema_url: String::new(),
                    }],
                })
            }
            OtlpSignal::Traces => {
                let mut spans = Vec::with_capacity(carrier.selected_rows.len());
                building.add(request_memory::slots(&spans));
                for row in carrier.selected_rows {
                    nervix_primitives::task::consume_budget().await;
                    match mapped.span(*row) {
                        Ok(span) => {
                            building.add(request_memory::span_bytes(&span));
                            spans.push(span);
                            positions.push(position(*row));
                        }
                        Err(error) => preparation.rejected.push(OtelRecordError::rejected(
                            error,
                            position(*row),
                            carrier.occurred_at,
                        )),
                    }
                }
                OtelExportRequest::Traces(ExportTraceServiceRequest {
                    resource_spans: vec![ResourceSpans {
                        resource: Some(self.resource.clone()),
                        scope_spans: vec![ScopeSpans {
                            scope: self.scope.clone(),
                            spans,
                            schema_url: String::new(),
                        }],
                        schema_url: String::new(),
                    }],
                })
            }
            OtlpSignal::Metric(metric) => {
                let metric = mapped
                    .metric(
                        metric,
                        carrier,
                        &mut positions,
                        &mut preparation.rejected,
                        &mut building,
                    )
                    .await;
                OtelExportRequest::Metrics(ExportMetricsServiceRequest {
                    resource_metrics: vec![ResourceMetrics {
                        resource: Some(self.resource.clone()),
                        scope_metrics: vec![ScopeMetrics {
                            scope: self.scope.clone(),
                            metrics: vec![metric],
                            schema_url: String::new(),
                        }],
                        schema_url: String::new(),
                    }],
                })
            }
        };
        building.add(request.envelope_bytes());
        if positions.is_empty() {
            return;
        }

        let requests = self.batch.divide(positions.len(), |candidate| {
            let export = request.members(candidate);
            let size = u64::try_from(export.encoded_len())
                .assured("Nervix runs on 64-bit targets, so u64 holds a protobuf length");
            let held = export.hold_allocations(self.buffer_memory.as_ref());
            MeasuredRequest {
                size,
                request: (export, held),
            }
        });
        if requests.subdivisions > 0 {
            self.host.record_payload_subdivisions(requests.subdivisions);
            debug!(
                subdivisions = requests.subdivisions,
                "halved OTEL export requests that exceeded MAX SIZE"
            );
        }
        for request in requests.requests {
            match request {
                RowRequest::Write {
                    members,
                    request: (request, _held),
                    ..
                } => {
                    let carried = positions
                        .get(members)
                        .assured("a request carries records of the carrier it divided");
                    let body = request.encode_to_vec();
                    prepared_memory.add(body.capacity());
                    preparation.requests.push(PreparedRowRequest {
                        members: carried.to_vec(),
                        body,
                    });
                }
                RowRequest::Oversize { member, oversize } => {
                    preparation.rejected.push(oversize.rejected(
                        positions[member],
                        carrier.occurred_at,
                        MEASURED_REQUEST,
                    ));
                }
            }
        }
    }
}

macro_rules! declare_otel_export_services {
    ($($Service:ident => $http_path:literal, $grpc_path:literal, $Response:ident, $rejected:ident;)+) => {
        /// The OTLP export service one signal's requests are sent to, which fixes where a request
        /// goes over either transport and which response the receiver answers it with.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum OtelExportService {
            $($Service,)+
        }

        impl OtelExportService {
            /// The path segment an OTLP/HTTP request is posted to under `/v1/`.
            fn http_path(self) -> &'static str {
                match self {
                    $(Self::$Service => $http_path,)+
                }
            }

            /// The method an OTLP/gRPC request calls.
            fn grpc_path(self) -> &'static str {
                match self {
                    $(Self::$Service => $grpc_path,)+
                }
            }

            /// The partial success the receiver's Export response reports, if it reports one.
            fn decode_response(
                self,
                body: impl Buf,
            ) -> Result<Option<OtelPartialSuccess>, otel_prost::DecodeError> {
                let partial_success = match self {
                    $(Self::$Service => {
                        let response = $Response::decode(body)?;
                        response.partial_success.map(|value| OtelPartialSuccess {
                            rejected: value.$rejected,
                            error_message: value.error_message,
                        })
                    },)+
                };
                Ok(partial_success)
            }
        }
    };
}

declare_otel_export_services! {
    Logs => "logs", "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
        ExportLogsServiceResponse, rejected_log_records;
    Traces => "traces", "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
        ExportTraceServiceResponse, rejected_spans;
    Metrics => "metrics", "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
        ExportMetricsServiceResponse, rejected_data_points;
}

impl From<&OtlpSignal> for OtelExportService {
    fn from(signal: &OtlpSignal) -> Self {
        match signal {
            OtlpSignal::Logs => Self::Logs,
            OtlpSignal::Traces => Self::Traces,
            OtlpSignal::Metric(_) => Self::Metrics,
        }
    }
}

/// The mapped columns of one batch, read by the position the host projected them in.
struct OtelMappedBatch<'a> {
    batch: &'a RecordBatch,
    /// Where each signal key sits among the mapped columns.
    value_columns: &'a HashMap<String, usize>,
    /// The attribute keys, in the order their columns follow the signal's own.
    attributes: &'a [String],
    attribute_offset: usize,
}

impl OtelMappedBatch<'_> {
    /// The column one signal key was mapped to, or nothing when the emitter does not map it.
    fn value_array(&self, key: &str) -> error_stack::Result<Option<ArrayRef>, OtelRecordError> {
        let Some(index) = self.value_columns.get(key).copied() else {
            return Ok(None);
        };
        let array = self.batch.columns().get(index).ok_or_else(|| {
            OtelRecordError::new(key, format!("OTEL VALUES output omitted key '{key}'"))
        })?;
        Ok(Some(array.clone()))
    }

    fn required_string(
        &self,
        key: &str,
        row: usize,
    ) -> error_stack::Result<String, OtelRecordError> {
        self.optional_string(key, row)?.ok_or_else(|| {
            OtelRecordError::new(key, format!("OTEL VALUES key '{key}' cannot be NULL"))
        })
    }

    fn optional_string(
        &self,
        key: &str,
        row: usize,
    ) -> error_stack::Result<Option<String>, OtelRecordError> {
        let Some(array) = self.value_array(key)? else {
            return Ok(None);
        };
        if array.is_null(row) {
            return Ok(None);
        }
        let array = array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                OtelRecordError::new(key, format!("OTEL VALUES key '{key}' is not STRING"))
            })?;
        Ok(Some(array.value(row).to_string()))
    }

    fn required_timestamp(
        &self,
        key: &str,
        row: usize,
    ) -> error_stack::Result<u64, OtelRecordError> {
        self.optional_timestamp(key, row)?.ok_or_else(|| {
            OtelRecordError::new(key, format!("OTEL VALUES key '{key}' cannot be NULL"))
        })
    }

    fn optional_timestamp(
        &self,
        key: &str,
        row: usize,
    ) -> error_stack::Result<Option<u64>, OtelRecordError> {
        let Some(array) = self.value_array(key)? else {
            return Ok(None);
        };
        if array.is_null(row) {
            return Ok(None);
        }
        let array = array
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(|| {
                OtelRecordError::new(key, format!("OTEL VALUES key '{key}' is not DATETIME"))
            })?;
        OtlpEncoder::timestamp_to_unix_nano(array.value(row), key).map(Some)
    }

    fn attributes(&self, row: usize) -> error_stack::Result<Vec<KeyValue>, OtelRecordError> {
        let mut values = Vec::with_capacity(self.attributes.len());
        for (offset, key) in self.attributes.iter().enumerate() {
            let index = self
                .attribute_offset
                .checked_add(offset)
                .assured("an emitter maps fewer columns than usize can count");
            let array = self.batch.columns().get(index).ok_or_else(|| {
                OtelRecordError::new(
                    key.clone(),
                    format!("OTEL ATTRIBUTES output omitted key '{key}'"),
                )
            })?;
            if let Some(value) = any_value_at(array, row)
                .map_err(|error| OtelRecordError::from_value(key.clone(), error))?
            {
                values.push(KeyValue {
                    key: key.clone(),
                    value: Some(value),
                });
            }
        }
        Ok(values)
    }

    fn log_record(
        &self,
        row: usize,
        observed_time: u64,
    ) -> error_stack::Result<LogRecord, OtelRecordError> {
        let severity_number = match self.value_array("severity_number")? {
            Some(array) if !array.is_null(row) => {
                let value = array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        OtelRecordError::new("severity_number", "OTEL severity_number is not I32")
                    })?
                    .value(row);
                parse_severity_number(value)?
            }
            _ => 0,
        };
        let trace_id = self
            .optional_string("trace_id", row)?
            .map(|value| parse_hex_id(&value, 16, "trace_id"))
            .transpose()?
            .unwrap_or_default();
        let span_id = self
            .optional_string("span_id", row)?
            .map(|value| parse_hex_id(&value, 8, "span_id"))
            .transpose()?
            .unwrap_or_default();
        Ok(LogRecord {
            time_unix_nano: self.required_timestamp("time", row)?,
            observed_time_unix_nano: observed_time,
            severity_number,
            severity_text: self
                .optional_string("severity_text", row)?
                .unwrap_or_default(),
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(
                    self.required_string("body", row)?,
                )),
            }),
            attributes: self.attributes(row)?,
            dropped_attributes_count: 0,
            flags: 0,
            trace_id,
            span_id,
            event_name: String::new(),
        })
    }

    fn span(&self, row: usize) -> error_stack::Result<Span, OtelRecordError> {
        let kind = match self.optional_string("kind", row)?.as_deref() {
            None => i32::from(span::SpanKind::Unspecified),
            Some("INTERNAL") => i32::from(span::SpanKind::Internal),
            Some("SERVER") => i32::from(span::SpanKind::Server),
            Some("CLIENT") => i32::from(span::SpanKind::Client),
            Some("PRODUCER") => i32::from(span::SpanKind::Producer),
            Some("CONSUMER") => i32::from(span::SpanKind::Consumer),
            Some(_) => {
                return Err(OtelRecordError::new(
                    "kind",
                    "OTEL span kind must be INTERNAL, SERVER, CLIENT, PRODUCER, or CONSUMER",
                ));
            }
        };
        let status_code = match self.optional_string("status_code", row)?.as_deref() {
            None => None,
            Some("UNSET") => Some(i32::from(status::StatusCode::Unset)),
            Some("OK") => Some(i32::from(status::StatusCode::Ok)),
            Some("ERROR") => Some(i32::from(status::StatusCode::Error)),
            Some(_) => {
                return Err(OtelRecordError::new(
                    "status_code",
                    "OTEL span status_code must be UNSET, OK, or ERROR",
                ));
            }
        };
        let status_message = self.optional_string("status_message", row)?;
        let status = match (status_code, status_message) {
            (None, None) => None,
            (code, message) => Some(Status {
                message: message.unwrap_or_default(),
                code: code.unwrap_or(i32::from(status::StatusCode::Unset)),
            }),
        };
        Ok(Span {
            trace_id: parse_hex_id(&self.required_string("trace_id", row)?, 16, "trace_id")?,
            span_id: parse_hex_id(&self.required_string("span_id", row)?, 8, "span_id")?,
            trace_state: String::new(),
            parent_span_id: self
                .optional_string("parent_span_id", row)?
                .map(|value| parse_hex_id(&value, 8, "parent_span_id"))
                .transpose()?
                .unwrap_or_default(),
            flags: 0,
            name: self.required_string("name", row)?,
            kind,
            start_time_unix_nano: self.required_timestamp("start_time", row)?,
            end_time_unix_nano: self.required_timestamp("end_time", row)?,
            attributes: self.attributes(row)?,
            dropped_attributes_count: 0,
            events: Vec::new(),
            dropped_events_count: 0,
            links: Vec::new(),
            dropped_links_count: 0,
            status,
        })
    }

    async fn metric(
        &self,
        metric: &OtelMetric,
        carrier: &MappedEmitterCarrier<'_>,
        positions: &mut Vec<EmitterRecordPosition>,
        rejected: &mut Vec<RejectedEmitterMember<EmitterRecordPosition>>,
        building: &mut RequestMemory,
    ) -> Metric {
        let data = match &metric.kind {
            OtelMetricKind::Gauge => {
                let points = self
                    .number_points(carrier, false, positions, rejected, building)
                    .await;
                metric::Data::Gauge(Gauge {
                    data_points: points,
                })
            }
            OtelMetricKind::Sum {
                monotonic,
                temporality,
            } => {
                let require_start_time = *temporality == OtelAggregationTemporality::Delta;
                let points = self
                    .number_points(carrier, require_start_time, positions, rejected, building)
                    .await;
                metric::Data::Sum(Sum {
                    data_points: points,
                    aggregation_temporality: aggregation_temporality(*temporality),
                    is_monotonic: *monotonic,
                })
            }
            OtelMetricKind::Histogram { temporality } => {
                let require_start_time = *temporality == OtelAggregationTemporality::Delta;
                let mut points = Vec::with_capacity(carrier.selected_rows.len());
                building.add(request_memory::slots(&points));
                for row in carrier.selected_rows {
                    nervix_primitives::task::consume_budget().await;
                    let position = EmitterRecordPosition {
                        batch_index: carrier.batch_index,
                        row_index: *row,
                    };
                    match self.histogram_point(*row, require_start_time) {
                        Ok(point) => {
                            building.add(request_memory::histogram_bytes(&point));
                            points.push(point);
                            positions.push(position);
                        }
                        Err(error) => rejected.push(OtelRecordError::rejected(
                            error,
                            position,
                            carrier.occurred_at,
                        )),
                    }
                }
                metric::Data::Histogram(Histogram {
                    data_points: points,
                    aggregation_temporality: aggregation_temporality(*temporality),
                })
            }
        };
        Metric {
            name: metric.name.clone(),
            description: metric.description.clone().unwrap_or_default(),
            unit: metric.unit.clone(),
            metadata: Vec::new(),
            data: Some(data),
        }
    }

    async fn number_points(
        &self,
        carrier: &MappedEmitterCarrier<'_>,
        require_start_time: bool,
        positions: &mut Vec<EmitterRecordPosition>,
        rejected: &mut Vec<RejectedEmitterMember<EmitterRecordPosition>>,
        building: &mut RequestMemory,
    ) -> Vec<NumberDataPoint> {
        let mut points = Vec::with_capacity(carrier.selected_rows.len());
        building.add(request_memory::slots(&points));
        for row in carrier.selected_rows {
            nervix_primitives::task::consume_budget().await;
            let position = EmitterRecordPosition {
                batch_index: carrier.batch_index,
                row_index: *row,
            };
            match self.number_point(*row, require_start_time) {
                Ok(point) => {
                    building.add(request_memory::number_bytes(&point));
                    points.push(point);
                    positions.push(position);
                }
                Err(error) => rejected.push(OtelRecordError::rejected(
                    error,
                    position,
                    carrier.occurred_at,
                )),
            }
        }
        points
    }

    fn number_point(
        &self,
        row: usize,
        require_start_time: bool,
    ) -> error_stack::Result<NumberDataPoint, OtelRecordError> {
        let array = self.value_array("value")?.ok_or_else(|| {
            OtelRecordError::new("value", "OTEL metric VALUES requires key 'value'")
        })?;
        if array.is_null(row) {
            return Err(OtelRecordError::new(
                "value",
                "OTEL metric value cannot be NULL",
            ));
        }
        let value = number_value_at(&array, row)
            .map_err(|error| OtelRecordError::from_value("value", error))?;
        Ok(NumberDataPoint {
            attributes: self.attributes(row)?,
            start_time_unix_nano: if require_start_time {
                self.required_timestamp("start_time", row)?
            } else {
                self.optional_timestamp("start_time", row)?.unwrap_or(0)
            },
            time_unix_nano: self.required_timestamp("time", row)?,
            exemplars: Vec::new(),
            flags: 0,
            value: Some(value),
        })
    }

    fn histogram_point(
        &self,
        row: usize,
        require_start_time: bool,
    ) -> error_stack::Result<HistogramDataPoint, OtelRecordError> {
        let count = self.required_u64("count", row)?;
        let bucket_counts = self.required_u64_list("bucket_counts", row)?;
        let explicit_bounds = self.required_f64_list("explicit_bounds", row)?;
        validate_histogram_buckets(&bucket_counts, &explicit_bounds)?;
        Ok(HistogramDataPoint {
            attributes: self.attributes(row)?,
            start_time_unix_nano: if require_start_time {
                self.required_timestamp("start_time", row)?
            } else {
                self.optional_timestamp("start_time", row)?.unwrap_or(0)
            },
            time_unix_nano: self.required_timestamp("time", row)?,
            count,
            sum: self.optional_f64("sum", row)?,
            bucket_counts,
            explicit_bounds,
            exemplars: Vec::new(),
            flags: 0,
            min: self.optional_f64("min", row)?,
            max: self.optional_f64("max", row)?,
        })
    }

    fn required_u64(&self, key: &str, row: usize) -> error_stack::Result<u64, OtelRecordError> {
        let array = self.value_array(key)?.ok_or_else(|| {
            OtelRecordError::new(key, format!("OTEL VALUES requires key '{key}'"))
        })?;
        if array.is_null(row) {
            return Err(OtelRecordError::new(
                key,
                format!("OTEL VALUES key '{key}' cannot be NULL"),
            ));
        }
        integer_as_u64(&array, row).map_err(|error| OtelRecordError::from_value(key, error))
    }

    fn optional_f64(
        &self,
        key: &str,
        row: usize,
    ) -> error_stack::Result<Option<f64>, OtelRecordError> {
        let Some(array) = self.value_array(key)? else {
            return Ok(None);
        };
        if array.is_null(row) {
            return Ok(None);
        }
        {
            let mapping_input = numeric_as_f64(&array, row).map(Some);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err(OtelRecordError::from_value(key, error)),
            }
        }
    }

    fn required_u64_list(
        &self,
        key: &str,
        row: usize,
    ) -> error_stack::Result<Vec<u64>, OtelRecordError> {
        let array = self.value_array(key)?.ok_or_else(|| {
            OtelRecordError::new(key, format!("OTEL VALUES requires key '{key}'"))
        })?;
        let values = list_value(&array, row)
            .map_err(|error| OtelRecordError::from_value(key, error))?
            .ok_or_else(|| {
                OtelRecordError::new(key, format!("OTEL VALUES key '{key}' cannot be NULL"))
            })?;
        (0..values.len())
            .map(|index| {
                if values.is_null(index) {
                    return Err(OtelRecordError::new(
                        key,
                        format!("OTEL {key} cannot contain NULL elements"),
                    ));
                }
                integer_as_u64(&values, index)
                    .map_err(|error| OtelRecordError::from_value(key, error))
            })
            .collect()
    }

    fn required_f64_list(
        &self,
        key: &str,
        row: usize,
    ) -> error_stack::Result<Vec<f64>, OtelRecordError> {
        let array = self.value_array(key)?.ok_or_else(|| {
            OtelRecordError::new(key, format!("OTEL VALUES requires key '{key}'"))
        })?;
        let values = list_value(&array, row)
            .map_err(|error| OtelRecordError::from_value(key, error))?
            .ok_or_else(|| {
                OtelRecordError::new(key, format!("OTEL VALUES key '{key}' cannot be NULL"))
            })?;
        (0..values.len())
            .map(|index| {
                if values.is_null(index) {
                    return Err(OtelRecordError::new(
                        key,
                        format!("OTEL {key} cannot contain NULL elements"),
                    ));
                }
                numeric_as_f64(&values, index)
                    .map_err(|error| OtelRecordError::from_value(key, error))
            })
            .collect()
    }
}

fn aggregation_temporality(value: OtelAggregationTemporality) -> i32 {
    match value {
        OtelAggregationTemporality::Delta => i32::from(AggregationTemporality::Delta),
        OtelAggregationTemporality::Cumulative => i32::from(AggregationTemporality::Cumulative),
    }
}

fn parse_severity_number(value: i32) -> error_stack::Result<i32, OtelRecordError> {
    if OtelValueRule::SeverityNumber.admits_integer(i128::from(value)) {
        Ok(value)
    } else {
        Err(OtelRecordError::new(
            "severity_number",
            "OTEL severity_number must be in the range 0..=24",
        ))
    }
}

fn parse_hex_id(
    value: &str,
    byte_len: usize,
    key: &str,
) -> error_stack::Result<Vec<u8>, OtelRecordError> {
    let bytes = value.as_bytes();
    let mut decoded = vec![0_u8; byte_len];
    // faster-hex checks and decodes the digits of both cases in vector registers. An exact length
    // is checked first because it decodes a longer value's leading digits without complaint.
    if bytes.len() != byte_len * 2 || faster_hex::hex_decode(bytes, &mut decoded).is_err() {
        return Err(OtelRecordError::new(
            key,
            format!(
                "OTEL {key} must contain exactly {} hexadecimal characters",
                byte_len * 2
            ),
        ));
    }
    if decoded.iter().all(|byte| *byte == 0) {
        return Err(OtelRecordError::new(
            key,
            format!("OTEL {key} cannot be all zeroes"),
        ));
    }
    Ok(decoded)
}

fn validate_histogram_buckets(
    bucket_counts: &[u64],
    explicit_bounds: &[f64],
) -> error_stack::Result<(), OtelRecordError> {
    if bucket_counts.len() != explicit_bounds.len() + 1 {
        return Err(OtelRecordError::new(
            "bucket_counts",
            "OTEL histogram bucket_counts length must equal explicit_bounds length plus one",
        ));
    }
    Ok(())
}

fn list_value(array: &ArrayRef, row: usize) -> OtelValueResult<Option<ArrayRef>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::List(_) => match array.as_any().downcast_ref::<ListArray>() {
            Some(array) => Ok(Some(array.value(row))),
            None => Err(Report::new(OtelValueError::InvalidArrayRepresentation)),
        },
        DataType::FixedSizeList(_, _) => {
            match array.as_any().downcast_ref::<FixedSizeListArray>() {
                Some(array) => Ok(Some(array.value(row))),
                None => Err(Report::new(OtelValueError::InvalidArrayRepresentation)),
            }
        }
        ty => Err(Report::new(OtelValueError::ExpectedList {
            actual: ty.clone(),
        })),
    }
}

fn integer_as_i64(array: &ArrayRef, row: usize) -> OtelValueResult<i64> {
    match array.data_type() {
        DataType::UInt8 => Ok(array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::Int8 => Ok(array
            .as_any()
            .downcast_ref::<Int8Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::UInt16 => Ok(array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::Int16 => Ok(array
            .as_any()
            .downcast_ref::<Int16Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::UInt32 => Ok(array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::Int32 => Ok(array
            .as_any()
            .downcast_ref::<Int32Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::UInt64 => i64::try_from(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )
        .map_err(|_| Report::new(OtelValueError::SignedIntegerRange)),
        DataType::Int64 => Ok(array
            .as_any()
            .downcast_ref::<Int64Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)),
        ty => Err(Report::new(OtelValueError::ExpectedInteger {
            actual: ty.clone(),
        })),
    }
}

fn integer_as_u64(array: &ArrayRef, row: usize) -> OtelValueResult<u64> {
    match array.data_type() {
        DataType::UInt8 => Ok(array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::UInt16 => Ok(array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::UInt32 => Ok(array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::UInt64 => Ok(array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)),
        DataType::Int8 => u64::try_from(
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )
        .map_err(|_| Report::new(OtelValueError::NegativeUnsigned)),
        DataType::Int16 => u64::try_from(
            array
                .as_any()
                .downcast_ref::<Int16Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )
        .map_err(|_| Report::new(OtelValueError::NegativeUnsigned)),
        DataType::Int32 => u64::try_from(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )
        .map_err(|_| Report::new(OtelValueError::NegativeUnsigned)),
        DataType::Int64 => u64::try_from(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )
        .map_err(|_| Report::new(OtelValueError::NegativeUnsigned)),
        ty => Err(Report::new(OtelValueError::ExpectedInteger {
            actual: ty.clone(),
        })),
    }
}

fn numeric_as_f64(array: &ArrayRef, row: usize) -> OtelValueResult<f64> {
    match array.data_type() {
        DataType::Float32 => Ok(array
            .as_any()
            .downcast_ref::<Float32Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .into()),
        DataType::Float64 => Ok(array
            .as_any()
            .downcast_ref::<Float64Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)),
        DataType::UInt8 => Ok(f64::from(
            array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )),
        DataType::Int8 => Ok(f64::from(
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )),
        DataType::UInt16 => Ok(f64::from(
            array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )),
        DataType::Int16 => Ok(f64::from(
            array
                .as_any()
                .downcast_ref::<Int16Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )),
        DataType::UInt32 => Ok(f64::from(
            array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )),
        DataType::Int32 => Ok(f64::from(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )),
        DataType::UInt64 => Ok(array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .approx_into()),
        DataType::Int64 => Ok(array
            .as_any()
            .downcast_ref::<Int64Array>()
            .verified(
                "the match arm above narrowed this array's data type, which fixes its concrete \
                 Arrow array type",
            )
            .value(row)
            .approx_into()),
        ty => Err(Report::new(OtelValueError::ExpectedNumeric {
            actual: ty.clone(),
        })),
    }
}

fn number_value_at(array: &ArrayRef, row: usize) -> OtelValueResult<number_data_point::Value> {
    match array.data_type() {
        DataType::Float32 => Ok(number_data_point::Value::AsDouble(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row)
                .into(),
        )),
        DataType::Float64 => Ok(number_data_point::Value::AsDouble(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        )),
        ty if nervix_models::MappedValueType::Integer.admits(ty) => {
            integer_as_i64(array, row).map(number_data_point::Value::AsInt)
        }
        ty => Err(Report::new(OtelValueError::ExpectedMetricNumeric {
            actual: ty.clone(),
        })),
    }
}

fn any_value_at(array: &ArrayRef, row: usize) -> OtelValueResult<Option<AnyValue>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let value = match array.data_type() {
        DataType::Utf8 => any_value::Value::StringValue(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row)
                .to_string(),
        ),
        DataType::Boolean => any_value::Value::BoolValue(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        ),
        DataType::Float32 => any_value::Value::DoubleValue(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row)
                .into(),
        ),
        DataType::Float64 => any_value::Value::DoubleValue(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .verified(
                    "the match arm above narrowed this array's data type, which fixes its \
                     concrete Arrow array type",
                )
                .value(row),
        ),
        ty if nervix_models::MappedValueType::Integer.admits(ty) => {
            any_value::Value::IntValue(integer_as_i64(array, row)?)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let nanos = array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| Report::new(OtelValueError::InvalidDatetimeRepresentation))?
                .value(row);
            any_value::Value::StringValue(
                Timestamp::from_unix_nanos(nanos).as_datetime().to_rfc3339(),
            )
        }
        DataType::List(_) | DataType::FixedSizeList(_, _) => {
            let values = list_value(array, row)?.verified(
                "any_value_at returns early for a null row, so this list value is present",
            );
            let mut converted = Vec::with_capacity(values.len());
            for index in 0..values.len() {
                converted.push(
                    any_value_at(&values, index)?
                        .ok_or_else(|| Report::new(OtelValueError::NullAttributeArrayElement))?,
                );
            }
            any_value::Value::ArrayValue(ArrayValue { values: converted })
        }
        ty => {
            return Err(Report::new(OtelValueError::UnsupportedAttributeType {
                actual: ty.clone(),
            }));
        }
    };
    Ok(Some(AnyValue { value: Some(value) }))
}

mod refusal;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "identifier properties stay outside product execution"
    )
)]
mod hex_id_properties;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "refusal properties stay outside product execution")
)]
mod refusal_properties;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod prepared_request_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod record_error_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::BackoffHintSource;
    use nervix_dns::{DnsConfiguration, NameServers};
    use nervix_models::{ConnectorOutcome, ExternalErrorCode};
    use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};
    use otel_prost::bytes::Bytes;
    use tonic::{Code as GrpcCode, Status as GrpcStatus};
    use tonic_types::StatusExt;

    use super::{grpc_response::CollectorStatus, *};

    fn config(entries: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
        entries
            .iter()
            .map(|(key, value)| ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            })
            .collect()
    }

    /// What the host shows for `failure`: the first printable attachment, the description an
    /// emitter gives its own failure.
    pub(super) fn description<C>(failure: &Report<C>) -> Option<String> {
        failure.frames().find_map(|frame| match frame.kind() {
            error_stack::FrameKind::Attachment(error_stack::AttachmentKind::Printable(
                attachment,
            )) => Some(attachment.to_string()),
            error_stack::FrameKind::Context(_) | error_stack::FrameKind::Attachment(_) => None,
        })
    }

    async fn system_resolver() -> nervix_dns::DnsResolver {
        nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .assured("the host resolver configuration loads in tests")
    }

    #[test]
    fn config_requires_explicit_protocol_and_rejects_unknown_keys() {
        let missing_protocol =
            OtelClientSettings::parse(&config(&[("endpoint", "http://127.0.0.1:4317")]))
                .expect_err("protocol must be explicit");
        assert!(format!("{missing_protocol:?}").contains("protocol"));

        let unknown = OtelClientSettings::parse(&config(&[
            ("endpoint", "http://127.0.0.1:4317"),
            ("protocol", "grpc"),
            ("future", "value"),
        ]))
        .expect_err("unknown config keys must be rejected");
        assert!(matches!(
            unknown.downcast_ref::<nervix_models::ClientConfigSchemaError>(),
            Some(nervix_models::ClientConfigSchemaError::UnknownKey { key }) if key == "future"
        ));
    }

    #[test]
    fn protobuf_request_members_preserve_signal_values_resource_scope_and_order() {
        let resource = Resource {
            attributes: vec![KeyValue {
                key: "service.name".to_string(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("checkout".to_string())),
                }),
            }],
            ..Resource::default()
        };
        let scope = InstrumentationScope {
            name: "nervix/test".to_string(),
            ..InstrumentationScope::default()
        };
        let logs = OtelExportRequest::Logs(ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(resource.clone()),
                scope_logs: vec![ScopeLogs {
                    scope: Some(scope.clone()),
                    log_records: [(11, "first"), (22, "second"), (33, "third")]
                        .into_iter()
                        .map(|(time_unix_nano, value)| LogRecord {
                            time_unix_nano,
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(value.to_string())),
                            }),
                            ..LogRecord::default()
                        })
                        .collect(),
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        });
        let OtelExportRequest::Logs(logs) = logs.members(1..3) else {
            panic!("a log request must stay a log request");
        };
        let encoded = logs.encode_to_vec();
        assert_eq!(logs.encoded_len(), encoded.len());
        let decoded = ExportLogsServiceRequest::decode(encoded.as_slice())
            .assured("prost decodes the request bytes it just encoded");
        let resource_logs = &decoded.resource_logs[0];
        assert_eq!(resource_logs.resource.as_ref(), Some(&resource));
        let scope_logs = &resource_logs.scope_logs[0];
        assert_eq!(scope_logs.scope.as_ref(), Some(&scope));
        assert_eq!(scope_logs.log_records.len(), 2);
        assert_eq!(scope_logs.log_records[0].time_unix_nano, 22);
        assert_eq!(scope_logs.log_records[1].time_unix_nano, 33);
        assert_eq!(
            scope_logs.log_records[0]
                .body
                .as_ref()
                .and_then(|body| body.value.as_ref()),
            Some(&any_value::Value::StringValue("second".to_string()))
        );
        assert_eq!(
            scope_logs.log_records[1]
                .body
                .as_ref()
                .and_then(|body| body.value.as_ref()),
            Some(&any_value::Value::StringValue("third".to_string()))
        );

        let traces = OtelExportRequest::Traces(ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(resource.clone()),
                scope_spans: vec![ScopeSpans {
                    scope: Some(scope.clone()),
                    spans: [(11, "first"), (22, "second"), (33, "third")]
                        .into_iter()
                        .map(|(start_time_unix_nano, name)| Span {
                            name: name.to_string(),
                            start_time_unix_nano,
                            ..Span::default()
                        })
                        .collect(),
                    ..ScopeSpans::default()
                }],
                ..ResourceSpans::default()
            }],
        });
        let OtelExportRequest::Traces(traces) = traces.members(1..3) else {
            panic!("a trace request must stay a trace request");
        };
        let encoded = traces.encode_to_vec();
        assert_eq!(traces.encoded_len(), encoded.len());
        let decoded = ExportTraceServiceRequest::decode(encoded.as_slice())
            .assured("prost decodes the request bytes it just encoded");
        let resource_spans = &decoded.resource_spans[0];
        assert_eq!(resource_spans.resource.as_ref(), Some(&resource));
        let scope_spans = &resource_spans.scope_spans[0];
        assert_eq!(scope_spans.scope.as_ref(), Some(&scope));
        assert_eq!(scope_spans.spans[0].start_time_unix_nano, 22);
        assert_eq!(scope_spans.spans[1].start_time_unix_nano, 33);
        assert_eq!(
            scope_spans
                .spans
                .iter()
                .map(|span| span.name.as_str())
                .collect::<Vec<_>>(),
            vec!["second", "third"]
        );
    }

    #[test]
    fn protobuf_metric_request_members_keep_each_supported_point_container() {
        let number_points = [1, 2, 3]
            .into_iter()
            .map(|time_unix_nano| NumberDataPoint {
                time_unix_nano,
                ..NumberDataPoint::default()
            })
            .collect::<Vec<_>>();
        let histogram_points = [1, 2, 3]
            .into_iter()
            .map(|time_unix_nano| HistogramDataPoint {
                time_unix_nano,
                ..HistogramDataPoint::default()
            })
            .collect::<Vec<_>>();
        let data = [
            metric::Data::Gauge(Gauge {
                data_points: number_points.clone(),
            }),
            metric::Data::Sum(Sum {
                data_points: number_points,
                aggregation_temporality: i32::from(AggregationTemporality::Delta),
                is_monotonic: true,
            }),
            metric::Data::Histogram(Histogram {
                data_points: histogram_points,
                aggregation_temporality: i32::from(AggregationTemporality::Cumulative),
            }),
        ];
        for data in data {
            let request = OtelExportRequest::Metrics(ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    resource: Some(Resource::default()),
                    scope_metrics: vec![ScopeMetrics {
                        scope: Some(InstrumentationScope::default()),
                        metrics: vec![Metric {
                            name: "nervix.test".to_string(),
                            data: Some(data),
                            ..Metric::default()
                        }],
                        ..ScopeMetrics::default()
                    }],
                    ..ResourceMetrics::default()
                }],
            });
            let OtelExportRequest::Metrics(request) = request.members(1..3) else {
                panic!("a metric request must stay a metric request");
            };
            let encoded = request.encode_to_vec();
            assert_eq!(request.encoded_len(), encoded.len());
            let decoded = ExportMetricsServiceRequest::decode(encoded.as_slice())
                .assured("prost decodes the request bytes it just encoded");
            let metric = &decoded.resource_metrics[0].scope_metrics[0].metrics[0];
            assert_eq!(metric.name, "nervix.test");
            let point_times = match metric
                .data
                .as_ref()
                .assured("the test constructed one metric with data and protobuf preserved it")
            {
                metric::Data::Gauge(gauge) => gauge
                    .data_points
                    .iter()
                    .map(|point| point.time_unix_nano)
                    .collect::<Vec<_>>(),
                metric::Data::Sum(sum) => sum
                    .data_points
                    .iter()
                    .map(|point| point.time_unix_nano)
                    .collect::<Vec<_>>(),
                metric::Data::Histogram(histogram) => histogram
                    .data_points
                    .iter()
                    .map(|point| point.time_unix_nano)
                    .collect::<Vec<_>>(),
                _ => panic!("the test only constructs supported metric point containers"),
            };
            assert_eq!(point_times, vec![2, 3]);
        }
    }

    #[nervix_primitives::test]
    async fn grpc_transport_initialization_does_not_require_a_reachable_endpoint()
    -> Result<(), Report<nervix_dns::DnsConfigurationError>> {
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await?;
        let transport = OtlpEncoder::transport_from_config(
            &config(&[
                ("endpoint", "http://127.0.0.1:0"),
                ("protocol", "grpc"),
                ("timeout_ms", "1"),
            ]),
            &dns,
            &Default::default(),
        )
        .unwrap_or_else(|error| {
            panic!("an unavailable endpoint must initialize for publish-time retry: {error:?}")
        });
        let outcome = transport
            .export(OtelExportService::Logs, Bytes::new(), None)
            .await;
        let OtelTransportOutcome::Failed(error) = outcome else {
            panic!("an unavailable endpoint must fail as infrastructure");
        };
        assert_eq!(
            error.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Otel.keyword()
            },
            "an unreachable receiver is a failure the host retries"
        );
        // The status tonic reported stays beneath the failure, typed, and the description the host
        // shows names it by its code and message.
        assert!(
            matches!(
                error.downcast_ref::<transport::OtelExportError>(),
                Some(transport::OtelExportError::GrpcUnanswered)
            ),
            "{error:?}"
        );
        assert!(error.contains::<GrpcStatus>(), "{error:?}");
        let description = description(&error).assured("an export failure describes itself");
        assert!(
            description.starts_with("OTEL gRPC export ended without an answer from the receiver: "),
            "{description}"
        );
        Ok(())
    }

    /// A request that never reached a receiver keeps the request error beneath its failure, and
    /// the description the host shows names its cause but not the endpoint's URL, which can carry
    /// credentials.
    #[nervix_primitives::test]
    async fn an_http_export_without_an_answer_keeps_the_request_error_without_its_url() {
        let transport = OtlpEncoder::transport_from_config(
            &config(&[
                ("endpoint", "http://127.0.0.1:0"),
                ("protocol", "http/protobuf"),
                ("timeout_ms", "1000"),
            ]),
            &system_resolver().await,
            &Default::default(),
        )
        .unwrap_or_else(|error| {
            panic!("an unavailable endpoint must initialize for publish-time retry: {error:?}")
        });
        let outcome = transport
            .export(OtelExportService::Logs, Bytes::new(), None)
            .await;
        let OtelTransportOutcome::Failed(error) = outcome else {
            panic!("an unavailable endpoint must fail as infrastructure");
        };
        assert_eq!(
            error.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Otel.keyword()
            },
            "an unreachable receiver is a failure the host retries"
        );
        assert!(
            matches!(
                error.downcast_ref::<transport::OtelExportError>(),
                Some(transport::OtelExportError::HttpRequest)
            ),
            "{error:?}"
        );
        assert!(error.contains::<reqwest::Error>(), "{error:?}");
        let description = description(&error).assured("an export failure describes itself");
        assert!(
            description.starts_with("OTEL HTTP export request failed: error sending request"),
            "{description}"
        );
        assert!(
            !description.contains("127.0.0.1"),
            "the description names no URL: {description}"
        );
    }

    /// The emitter's own checks of its settings, behind the client schema's, keep each refusal typed
    /// under the connector's name and describe it with the wording the emitter always gave it.
    #[test]
    fn each_settings_refusal_stays_typed_and_keeps_its_wording() {
        let refusals = [
            (
                OtelClientConfigError::EndpointScheme {
                    scheme: "ftp".to_string(),
                },
                "OTEL endpoint must use http or https, found 'ftp'",
            ),
            (
                OtelClientConfigError::EndpointHost,
                "OTEL endpoint must include a host",
            ),
            (
                OtelClientConfigError::Protocol {
                    protocol: "thrift".to_string(),
                },
                "invalid OTEL protocol 'thrift'; expected 'grpc' or 'http/protobuf'",
            ),
            (
                OtelClientConfigError::Compression {
                    compression: "zstd".to_string(),
                },
                "invalid OTEL compression 'zstd'; expected 'gzip'",
            ),
            (
                OtelClientConfigError::TlsWithoutHttps,
                "OTEL TLS files require an https endpoint",
            ),
        ];
        for (refused, described) in refusals {
            let refusal = refused.refusal();
            assert_eq!(
                refusal.current_context(),
                &EmitterOpenError::InvalidConfiguration {
                    connector: ConnectorKind::Otel.keyword()
                }
            );
            assert!(refusal.contains::<OtelClientConfigError>(), "{refusal:?}");
            assert_eq!(description(&refusal).as_deref(), Some(described));
        }

        // The contract's refusal of a client certificate without its key, which the client schema
        // already makes before the emitter opens, keeps its type and wording beneath the emitter's.
        let incomplete = OtlpEncoder::invalid_configuration(Report::new(
            ClientConfigError::IncompleteTlsIdentity,
        ));
        assert!(
            matches!(
                incomplete.downcast_ref::<ClientConfigError>(),
                Some(ClientConfigError::IncompleteTlsIdentity)
            ),
            "{incomplete:?}"
        );
        assert_eq!(
            description(&incomplete).as_deref(),
            Some("TLS client authentication requires both 'tls_cert_file' and 'tls_key_file'")
        );

        // An address the URL parser refuses keeps the parser's error beneath the refusal.
        let unparsed = url::Url::parse("collector.nervix.test")
            .change_context(OtelClientConfigError::Endpoint)
            .map_err(OtlpEncoder::invalid_configuration)
            .expect_err("a host without a scheme is no absolute URL");
        assert!(unparsed.contains::<url::ParseError>(), "{unparsed:?}");
        assert_eq!(
            description(&unparsed).as_deref(),
            Some("invalid OTEL endpoint: relative URL without a base")
        );
    }

    /// A trust root the node cannot read keeps the contract's read failure beneath the emitter's,
    /// described by the file it names.
    #[nervix_primitives::test]
    async fn a_trust_root_that_cannot_be_read_keeps_the_contract_read_failure() {
        let missing = "/nervix/missing/ca.pem";
        let refused = OtlpEncoder::transport_from_config(
            &config(&[
                ("endpoint", "https://collector.nervix.test:4317"),
                ("protocol", "grpc"),
                ("timeout_ms", "1000"),
                ("tls_ca_file", missing),
            ]),
            &system_resolver().await,
            &Default::default(),
        );
        let Err(error) = refused else {
            panic!("an unreadable trust root cannot configure the client");
        };
        assert_eq!(
            error.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: ConnectorKind::Otel.keyword()
            }
        );
        assert!(
            matches!(
                error.downcast_ref::<nervix_connector::ClientConfigError>(),
                Some(nervix_connector::ClientConfigError::ReadTlsFile { path, .. })
                    if path.as_os_str() == missing
            ),
            "{error:?}"
        );
        assert_eq!(
            description(&error),
            Some(format!(
                "failed to read OTEL TLS CA certificate '{missing}'"
            ))
        );
    }

    #[nervix_primitives::test]
    async fn lazy_grpc_channel_resolves_only_when_an_export_needs_a_connection() {
        let authority = DnsAuthority::start_on_loopback()
            .await
            .assured("a loopback DNS port is available");
        let name = "otel-grpc.nervix.test";
        authority.set(
            name,
            DnsAnswer::NameNotFound {
                negative_ttl: Duration::from_secs(1),
            },
        );
        let files = tempfile::tempdir().assured("a DNS fixture directory can be created");
        let resolver_configuration = files.path().join("resolv.conf");
        let hosts_file = files.path().join("hosts");
        std::fs::write(
            &resolver_configuration,
            "search --\noptions ndots:1 timeout:1 attempts:1\n",
        )
        .assured("the fixture resolver configuration can be written");
        std::fs::write(&hosts_file, "").assured("the fixture hosts file can be written");
        let dns = nervix_dns::DnsResolver::load(
            DnsConfiguration {
                resolver_configuration,
                hosts_file,
                name_servers: NameServers::Explicit(vec![authority.address()]),
            },
            nervix_dns::DnsSettings::default(),
        )
        .await
        .assured("the fixture DNS configuration is valid");
        let transport = OtlpEncoder::transport_from_config(
            &config(&[
                ("endpoint", "http://otel-grpc.nervix.test:4317"),
                ("protocol", "grpc"),
                ("timeout_ms", "2000"),
            ]),
            &dns,
            &Default::default(),
        )
        .assured("a named endpoint constructs a lazy gRPC channel");
        nervix_primitives::task::yield_now().await;
        assert_eq!(authority.questions_for(name), 0);
        let outcome = transport
            .export(
                OtelExportService::Logs,
                Bytes::from(
                    ExportLogsServiceRequest {
                        resource_logs: Vec::new(),
                    }
                    .encode_to_vec(),
                ),
                None,
            )
            .await;
        assert!(matches!(outcome, OtelTransportOutcome::Failed(_)));
        assert!(authority.questions_for(name) > 0);
    }

    #[test]
    fn client_settings_use_the_declared_deadline_and_percent_decoded_headers() {
        struct ExpectedHeader {
            name: &'static str,
            value: &'static str,
        }
        for protocol in ["grpc", "http/protobuf"] {
            let missing = config(&[("endpoint", "http://127.0.0.1:1"), ("protocol", protocol)]);
            let error = OtelClientSettings::parse(&missing)
                .expect_err("a client without a deadline cannot open");
            assert!(matches!(
                error.downcast_ref::<nervix_models::ClientConfigSchemaError>(),
                Some(nervix_models::ClientConfigSchemaError::MissingRequired { key: "timeout_ms" })
            ));
            let settings = OtelClientSettings::parse(&config(&[
                ("endpoint", "http://127.0.0.1:1"),
                ("protocol", protocol),
                ("timeout_ms", "5000"),
                (
                    "headers",
                    " X-Trace = a%2Cb , Authorization=Bearer%20token=1,x-plus=a+b%2Bc%252C ",
                ),
            ]))
            .assured("both protocols use the same positive deadline and header decoder");
            assert_eq!(settings.timeout, Duration::from_millis(5000));
            assert_eq!(settings.headers.len(), 3);
            for (actual, expected) in settings.headers.iter().zip([
                ExpectedHeader {
                    name: "x-trace",
                    value: "a,b",
                },
                ExpectedHeader {
                    name: "authorization",
                    value: "Bearer token=1",
                },
                ExpectedHeader {
                    name: "x-plus",
                    value: "a+b+c%2C",
                },
            ]) {
                assert_eq!(actual.name(), expected.name);
                assert_eq!(actual.value(), expected.value);
            }
        }
    }

    #[test]
    fn validates_hex_ids_severity_and_histogram_lengths() {
        assert_eq!(
            parse_hex_id("00112233445566778899aabbccddeeff", 16, "trace_id")
                .expect("valid trace ID")
                .len(),
            16
        );
        assert_eq!(
            parse_hex_id("00112233445566778899AaBbCcDdEeFf", 16, "trace_id")
                .expect("hexadecimal digits of either case are valid"),
            [
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD,
                0xEE, 0xFF,
            ]
        );
        for invalid in [
            "not-hex",
            "0011223344556677889g",
            "00112233445566",
            "001122334455667",
            "001122334455667788",
            "0011223344556677 ",
        ] {
            let error = parse_hex_id(invalid, 8, "span_id").expect_err("not eight hex bytes");
            let error = error.current_context();
            assert_eq!(error.key, "span_id", "{invalid}");
            assert_eq!(
                error.reason, "OTEL span_id must contain exactly 16 hexadecimal characters",
                "{invalid}"
            );
        }
        assert!(parse_hex_id("0000000000000000", 8, "span_id").is_err());
        assert_eq!(parse_severity_number(24).expect("valid severity"), 24);
        assert!(parse_severity_number(25).is_err());
        validate_histogram_buckets(&[1, 2, 3], &[0.5, 1.0]).expect("matching histogram shapes");
        assert!(validate_histogram_buckets(&[1, 2], &[0.5, 1.0]).is_err());

        let unsigned: ArrayRef = StdArc::new(UInt64Array::from(vec![u64::MAX]));
        assert_eq!(
            numeric_as_f64(&unsigned, 0).expect("histogram numerics accept the U64 range"),
            u64::MAX.approx_into::<f64>()
        );
    }

    #[test]
    fn typed_otel_value_errors_classify_invalid_exact_types_and_ranges() {
        let error = OtelLiteral::Array(vec![OtelLiteral::Null])
            .any_value()
            .expect_err("resource arrays cannot contain nulls");
        assert!(matches!(
            error.current_context(),
            OtelValueError::NullResourceArrayElement
        ));

        let unsigned: ArrayRef = StdArc::new(UInt64Array::from(vec![u64::MAX]));
        let error = integer_as_i64(&unsigned, 0)
            .expect_err("the OTLP signed integer range must be enforced");
        assert!(matches!(
            error.current_context(),
            OtelValueError::SignedIntegerRange
        ));

        let negative_i8: ArrayRef = StdArc::new(Int8Array::from(vec![-1]));
        let negative_i16: ArrayRef = StdArc::new(Int16Array::from(vec![-1]));
        let negative_i32: ArrayRef = StdArc::new(Int32Array::from(vec![-1]));
        let negative_i64: ArrayRef = StdArc::new(Int64Array::from(vec![-1]));
        for array in [&negative_i8, &negative_i16, &negative_i32, &negative_i64] {
            let error = integer_as_u64(array, 0)
                .expect_err("negative integers cannot become OTLP unsigned values");
            assert!(matches!(
                error.current_context(),
                OtelValueError::NegativeUnsigned
            ));
        }

        let boolean: ArrayRef = StdArc::new(BooleanArray::from(vec![true]));
        for error in [
            integer_as_i64(&boolean, 0).expect_err("a boolean is not an integer"),
            integer_as_u64(&boolean, 0).expect_err("a boolean is not an unsigned integer"),
        ] {
            assert!(matches!(
                error.current_context(),
                OtelValueError::ExpectedInteger { .. }
            ));
        }
        let numeric = numeric_as_f64(&boolean, 0).expect_err("a boolean is not numeric");
        assert!(matches!(
            numeric.current_context(),
            OtelValueError::ExpectedNumeric { .. }
        ));
        let metric = number_value_at(&boolean, 0).expect_err("a boolean is not a metric number");
        assert!(matches!(
            metric.current_context(),
            OtelValueError::ExpectedMetricNumeric { .. }
        ));
        let list = list_value(&boolean, 0).expect_err("a boolean is not a list");
        assert!(matches!(
            list.current_context(),
            OtelValueError::ExpectedList { .. }
        ));

        let nullable_list: ArrayRef = StdArc::new(ListArray::from_iter_primitive::<
            arrow_array::types::Int64Type,
            _,
            _,
        >([Some(vec![None])]));
        let null_element = any_value_at(&nullable_list, 0)
            .expect_err("OTLP attribute arrays cannot contain null elements");
        assert!(matches!(
            null_element.current_context(),
            OtelValueError::NullAttributeArrayElement
        ));

        let binary: ArrayRef = StdArc::new(arrow_array::BinaryArray::from(vec![Some(
            b"opaque".as_slice(),
        )]));
        let unsupported =
            any_value_at(&binary, 0).expect_err("binary values are not an OTLP attribute type");
        assert!(matches!(
            unsupported.current_context(),
            OtelValueError::UnsupportedAttributeType { .. }
        ));
    }

    #[test]
    fn classifies_otlp_statuses_and_keeps_the_receivers_retry_info() {
        let OtelTransportOutcome::Answered(refused) =
            OtelTransport::grpc_failure(GrpcStatus::invalid_argument("bad record"))
        else {
            panic!("INVALID_ARGUMENT is the receiver's answer");
        };
        assert_eq!(refused.status.outcome(), ConnectorOutcome::RecordRejection);
        assert_eq!(
            refused.status.external_code(),
            ExternalErrorCode::new("3"),
            "a refusal carries the gRPC status code the receiver answered"
        );
        let OtelTransportOutcome::Answered(retried) =
            OtelTransport::grpc_failure(GrpcStatus::unavailable("retry"))
        else {
            panic!("UNAVAILABLE is the receiver's answer");
        };
        assert_eq!(retried.status.outcome(), ConnectorOutcome::Transient);
        assert_eq!(
            retried.status.external_code(),
            ExternalErrorCode::new("14"),
            "a retried export keeps the gRPC status code the receiver answered"
        );
        assert!(
            retried.hint.is_none(),
            "a status without RetryInfo states no hint"
        );
        let collector_status = GrpcStatus::with_error_details(
            GrpcCode::ResourceExhausted,
            "slow down",
            tonic_types::ErrorDetails::with_retry_info(Some(Duration::from_secs(2))),
        );
        let OtelTransportOutcome::Answered(hinted) =
            OtelTransport::grpc_failure(CollectorStatus::marked(collector_status))
        else {
            panic!("RESOURCE_EXHAUSTED is the receiver's answer");
        };
        assert_eq!(hinted.status.outcome(), ConnectorOutcome::Transient);
        let hint = hinted
            .hint
            .expect("the receiver's RetryInfo is the export's back-off hint");
        assert_eq!(hint.delay(), Duration::from_secs(2));
        assert_eq!(hint.source(), BackoffHintSource::GrpcRetryInfo);
    }

    #[test]
    fn row_conversion_keeps_its_typed_cause_without_a_value() {
        let report =
            OtelRecordError::from_value("value", Report::new(OtelValueError::NegativeUnsigned));
        assert!(report.contains::<OtelValueError>());
        assert_eq!(report.current_context().key, "value");
        assert_eq!(
            report.current_context().reason,
            "OTEL unsigned value cannot be negative"
        );

        let timestamp = OtlpEncoder::timestamp_to_unix_nano(-1, "time")
            .expect_err("negative event time is invalid for OTLP");
        assert!(timestamp.contains::<std::num::TryFromIntError>());
        assert_eq!(timestamp.current_context().key, "time");
    }

    #[test]
    fn observation_timestamp_samples_actual_utc() {
        let before = OtlpEncoder::timestamp_to_unix_nano(
            nervix_connector::physical_time::actual_utc_now().unix_nanos(),
            "before",
        )
        .expect("actual UTC must be after the Unix epoch");
        let observed = OtlpEncoder::observation_time_unix_nano()
            .expect("actual UTC observation time must be after the Unix epoch");
        let after = OtlpEncoder::timestamp_to_unix_nano(
            nervix_connector::physical_time::actual_utc_now().unix_nanos(),
            "after",
        )
        .expect("actual UTC must be after the Unix epoch");

        assert!(before <= observed);
        assert!(observed <= after);
        assert!(observed > 978_307_200_000_000_000);
    }
}
