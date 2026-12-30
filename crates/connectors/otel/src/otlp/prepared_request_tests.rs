//! Preparing Export requests from mapped rows, sending prepared requests unchanged over both OTLP
//! transports, and reading their answers within the Export response bound.

use std::{
    cell::Cell,
    collections::{BTreeSet, VecDeque},
    num::NonZeroUsize,
};

use async_trait::async_trait;
use nervix_connector::{
    BackoffHintSource, EmitterConnector as _, EmitterRecordId, PerRecordOutcomeParts,
    RowRequestDivision, RowRequestOutcomeParts, RowRequestWriteEnd,
};
use nervix_models::{
    ConnectorOutcome, EmitterEntityCapabilities, ExternalErrorCode, FailedErrorClass, FieldPath,
    MessageErrorOperation, OTEL_EXPORT_REQUEST, OTEL_EXPORT_RESPONSE, OTEL_EXPORT_RESPONSE_BYTES,
    RejectedErrorClass,
};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess;
use reqwest::StatusCode;
use tonic::{
    Code as GrpcCode, Request as GrpcRequest, Status as GrpcStatus, codec::CompressionEncoding,
};
use tonic_types::StatusExt as _;

use super::{
    failure_report_tests::description,
    grpc_response::CollectorStatus,
    refusal::{OtlpAnswerError, OtlpStatus},
    transport::{HttpAnswerError, OtelExportError},
    *,
};

fn config(entries: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
    entries
        .iter()
        .map(|(key, value)| ClientConfigEntry {
            key: (*key).to_string(),
            value: (*value).to_string(),
        })
        .collect()
}

const MAPPED_COLUMNS: [&str; 2] = ["time", "body"];

/// A logs emitter mapping `time` and `body`, with one resource attribute and a scope, that sends to
/// `endpoint` over `protocol`.
async fn logs_emitter(
    endpoint: &str,
    protocol: &str,
    compression: Option<&str>,
    batch: EmitterBatchPolicy,
) -> OtlpEncoder {
    OtlpEncoder::new(
        logs_emitter_config(endpoint, protocol, compression, batch),
        resolving_host().await,
    )
    .unwrap_or_else(|error| panic!("the test logs emitter configuration is valid: {error:?}"))
}

/// What [`logs_emitter`] opens with.
fn logs_emitter_config(
    endpoint: &str,
    protocol: &str,
    compression: Option<&str>,
    batch: EmitterBatchPolicy,
) -> OtlpEncoderConfig {
    let mut entries = vec![("endpoint", endpoint), ("protocol", protocol)];
    if let Some(compression) = compression {
        entries.push(("compression", compression));
    }
    entries.push(("timeout_ms", "5000"));
    let mapped_schema = StdArc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        ),
        arrow_schema::Field::new("body", DataType::Utf8, true),
    ]));
    OtlpEncoderConfig {
        config: config(&entries),
        signal: OtlpSignal::Logs,
        batch,
        values: MAPPED_COLUMNS.map(String::from).to_vec(),
        attributes: Vec::new(),
        resource: vec![OtelResourceAttribute {
            key: "service.name".to_string(),
            value: OtelLiteral::String("checkout".to_string()),
        }],
        scope: Some(OtelScope {
            name: "nervix/test".to_string(),
            version: Some("1.0".to_string()),
        }),
        mapped_schema,
    }
}

/// An emitter host whose node resolves names through the host's resolver configuration.
async fn resolving_host() -> EmitterHost {
    let dns = nervix_dns::DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .assured("the host resolver configuration loads in tests");
    nervix_connector_fake::FakeEmitterHost::default()
        .with_dns(dns)
        .host()
}

/// A `RESOURCE` attribute whose value OTLP cannot carry refuses the emitter's configuration: the
/// value's typed failure stays beneath the refusal, and its description names the attribute.
#[nervix_primitives::test]
async fn a_resource_attribute_otlp_cannot_carry_refuses_the_configuration_naming_its_key() {
    let mut config = logs_emitter_config(
        "http://127.0.0.1:4318",
        "http/protobuf",
        None,
        batch_limits(1, 1024 * 1024),
    );
    config.resource = vec![OtelResourceAttribute {
        key: "deployment.tags".to_string(),
        value: OtelLiteral::Array(vec![
            OtelLiteral::String("blue".to_string()),
            OtelLiteral::Null,
        ]),
    }];

    let Err(error) = OtlpEncoder::new(config, resolving_host().await) else {
        panic!("a resource array with a null element cannot be exported");
    };

    assert_eq!(
        error.current_context(),
        &EmitterOpenError::InvalidConfiguration {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert!(
        matches!(
            error.downcast_ref::<OtelClientConfigError>(),
            Some(OtelClientConfigError::ResourceAttribute { key }) if key == "deployment.tags"
        ),
        "{error:?}"
    );
    assert!(
        matches!(
            error.downcast_ref::<OtelValueError>(),
            Some(OtelValueError::NullResourceArrayElement)
        ),
        "{error:?}"
    );
    assert_eq!(
        description(&error).as_deref(),
        Some(
            "invalid OTEL RESOURCE attribute 'deployment.tags': OTEL RESOURCE arrays do not \
             support NULL elements"
        )
    );
}

/// An answer with a success status whose body is no Export response says nothing about the export:
/// the write fails for the host's retry, keeping the decoder's error beneath it.
#[nervix_primitives::test]
async fn an_http_export_answer_that_is_no_export_response_keeps_the_decode_error() {
    let (endpoint, _written) = scripted_http_receiver(vec![ScriptedHttpBody::Exact {
        bytes: vec![0xff],
        encoding: None,
    }])
    .await;
    let mut connector = logs_emitter(
        &endpoint,
        "http/protobuf",
        None,
        batch_limits(1, 1024 * 1024),
    )
    .await;
    let preparation = prepare_all(
        &mut connector,
        &mapped_logs(&[Some("answered with no export response")]),
    )
    .await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .expect("an undecodable answer leaves the export unanswered for a retry");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert!(
        matches!(
            failure.downcast_ref::<OtelExportError>(),
            Some(OtelExportError::HttpResponse)
        ),
        "{failure:?}"
    );
    assert!(failure.contains::<prost::DecodeError>(), "{failure:?}");
    let description = description(&failure).assured("an export failure describes itself");
    assert!(
        description.starts_with("failed to decode OTEL HTTP protobuf response: "),
        "{description}"
    );
}

/// The mapped columns of one batch: a time for every row and the given bodies, where `None` is a
/// null body.
fn mapped_logs(bodies: &[Option<&str>]) -> RecordBatch {
    let times = (1_i64..).take(bodies.len()).collect::<Vec<_>>();
    RecordBatch::try_new(
        StdArc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
            arrow_schema::Field::new("body", DataType::Utf8, true),
        ])),
        vec![
            StdArc::new(TimestampNanosecondArray::from(times)),
            StdArc::new(StringArray::from(bodies.to_vec())),
        ],
    )
    .assured("both test columns carry one value per row")
}

fn batch_limits(max_messages: u32, max_size: u64) -> EmitterBatchPolicy {
    EmitterBatchPolicy {
        max_messages: nervix_models::BatchMessageLimit::try_from(max_messages)
            .assured("every test limit is within the declared range"),
        max_size: format!("{max_size}B")
            .parse()
            .assured("every test size is a positive byte limit"),
    }
}

/// Prepares every row of `batch` as batch 3 of the host's buffer, the one carrier the host hands a
/// preparation.
async fn prepare_all(connector: &mut OtlpEncoder, batch: &RecordBatch) -> RowRequestPreparation {
    let target_columns = MAPPED_COLUMNS.map(String::from);
    let selected_rows = (0..batch.num_rows()).collect::<Vec<_>>();
    connector
        .prepare(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 3,
                batch,
                selected_rows: &selected_rows,
                occurred_at: Timestamp::from_unix_nanos(42),
                acknowledgements: None,
            }],
        })
        .await
        .unwrap_or_else(|error| panic!("preparing mapped rows succeeds: {error:?}"))
}

fn position(row_index: usize) -> EmitterRecordPosition {
    EmitterRecordPosition {
        batch_index: 3,
        row_index,
    }
}

fn members(request: &PreparedRowRequest) -> Vec<usize> {
    request
        .members
        .iter()
        .map(|member| member.row_index)
        .collect()
}

/// The log records a prepared or sent Export request carries, after checking that it carries
/// the emitter's one resource and one scope.
fn log_records(body: &[u8]) -> Vec<LogRecord> {
    let request = ExportLogsServiceRequest::decode(body)
        .assured("the emitter prepares Export requests prost can decode");
    let [resource_logs] = request.resource_logs.as_slice() else {
        panic!("an Export request carries one resource");
    };
    let resource = resource_logs
        .resource
        .as_ref()
        .assured("the emitter installs its resource in every request");
    assert_eq!(resource.attributes.len(), 1);
    assert_eq!(resource.attributes[0].key, "service.name");
    let [scope_logs] = resource_logs.scope_logs.as_slice() else {
        panic!("an Export request carries one scope");
    };
    let scope = scope_logs
        .scope
        .as_ref()
        .assured("the emitter installs its scope in every request");
    assert_eq!(
        (scope.name.as_str(), scope.version.as_str()),
        ("nervix/test", "1.0")
    );
    scope_logs.log_records.clone()
}

fn bodies(records: &[LogRecord]) -> Vec<String> {
    let mut bodies = Vec::with_capacity(records.len());
    for record in records {
        match record.body.as_ref().and_then(|body| body.value.as_ref()) {
            Some(any_value::Value::StringValue(body)) => bodies.push(body.clone()),
            other => panic!("a mapped log body is a string, found {other:?}"),
        }
    }
    bodies
}

#[nervix_primitives::test]
async fn a_yielding_export_preparation_counts_the_request_until_handover() {
    use std::{
        future::{Future as _, poll_fn},
        pin::pin,
    };

    let mut connector = logs_emitter(
        "http://127.0.0.1:9",
        "http/protobuf",
        None,
        batch_limits(1024, 1024 * 1024),
    )
    .await;
    let host = nervix_connector_fake::FakeEmitterHost::on(Default::default()).host();
    let memory = host.executor().held_memory().clone();
    connector.buffer_memory = ExportMemory::of(&host);
    let batch = mapped_logs(&vec![Some("one log record"); 1024]);
    nervix_primitives::task::spawn(async move {
        let mut observed = false;
        let mut prepare = pin!(prepare_all(&mut connector, &batch));
        let requests = poll_fn(|context| {
            let prepared = prepare.as_mut().poll(context);
            if prepared.is_pending() && memory.report().total_bytes > 0 {
                observed = true;
            }
            prepared
        })
        .await;
        assert!(
            observed,
            "the request owns storage while its builder yields"
        );
        assert_eq!(requests.requests.len(), 1);
        drop(requests);
        assert_eq!(memory.report().total_bytes, 0);
    })
    .await
    .assured("the preparation task completes");
}

#[nervix_primitives::test]
async fn prepared_requests_divide_records_by_count_and_share_one_observed_time() {
    let mut connector = logs_emitter(
        "http://127.0.0.1:9",
        "http/protobuf",
        None,
        batch_limits(2, 1024 * 1024),
    )
    .await;
    let batch = mapped_logs(&[Some("a"), Some("b"), Some("c"), Some("d"), Some("e")]);

    let preparation = prepare_all(&mut connector, &batch).await;

    assert!(preparation.rejected.is_empty());
    let requests = &preparation.requests;
    assert_eq!(
        requests.iter().map(members).collect::<Vec<_>>(),
        vec![vec![0, 1], vec![2, 3], vec![4]]
    );
    let mut observed_times = Vec::new();
    let mut carried = Vec::new();
    for request in requests {
        let records = log_records(&request.body);
        observed_times.extend(records.iter().map(|record| record.observed_time_unix_nano));
        carried.push(bodies(&records));
    }
    assert_eq!(
        carried,
        vec![
            vec!["a".to_string(), "b".to_string()],
            vec!["c".to_string(), "d".to_string()],
            vec!["e".to_string()],
        ]
    );
    let first_observed = observed_times[0];
    assert!(first_observed > 0);
    assert!(
        observed_times.iter().all(|time| *time == first_observed),
        "every record prepared together carries the one observed time sampled for them: \
         {observed_times:?}"
    );
}

#[nervix_primitives::test]
async fn preparation_halves_a_candidate_above_max_size_and_refuses_an_oversized_record() {
    let mut unbounded = logs_emitter(
        "http://127.0.0.1:9",
        "http/protobuf",
        None,
        batch_limits(3, 1024 * 1024),
    )
    .await;
    let short = mapped_logs(&[Some("aaaa"), Some("bbbb")]);
    let [pair] = prepare_all(&mut unbounded, &short)
        .await
        .requests
        .try_into()
        .unwrap_or_else(|requests: Vec<PreparedRowRequest>| {
            panic!(
                "two short records fit one request, found {}",
                requests.len()
            )
        });
    let pair_size = u64::try_from(pair.body.len()).assured("a test request fits in u64");
    // A limit one byte below the pair's request admits each record alone, but not both.
    let mut connector = logs_emitter(
        "http://127.0.0.1:9",
        "http/protobuf",
        None,
        batch_limits(3, pair_size - 1),
    )
    .await;
    let oversized = "x".repeat(usize::try_from(pair_size).assured("small"));
    let batch = mapped_logs(&[Some("aaaa"), Some("bbbb"), Some(oversized.as_str())]);

    let preparation = prepare_all(&mut connector, &batch).await;

    assert_eq!(
        preparation.requests.iter().map(members).collect::<Vec<_>>(),
        vec![vec![0], vec![1]],
        "the three-record candidate is halved until each request fits"
    );
    for request in &preparation.requests {
        assert!(u64::try_from(request.body.len()).assured("small") < pair_size);
    }
    let [refused] = preparation.rejected.as_slice() else {
        panic!("only the oversized record is refused");
    };
    assert_eq!(refused.id, position(2));
    assert_eq!(
        refused.error.class,
        nervix_models::RejectedErrorClass::Limit
    );
    assert_eq!(
        refused.error.operation,
        nervix_models::MessageErrorOperation::Encode
    );
    assert!(
        refused
            .error
            .message
            .starts_with("OTEL export request of one row")
    );
    let limit = pair_size - 1;
    assert!(
        refused
            .error
            .message
            .contains(&format!("above MAX SIZE {limit}B")),
        "the refusal names the limit: {}",
        refused.error.message
    );
}

#[nervix_primitives::test]
async fn preparation_refuses_a_record_whose_values_are_invalid_and_carries_the_rest() {
    let mut connector = logs_emitter(
        "http://127.0.0.1:9",
        "http/protobuf",
        None,
        batch_limits(10, 1024 * 1024),
    )
    .await;
    let batch = mapped_logs(&[Some("a"), None, Some("c")]);

    let preparation = prepare_all(&mut connector, &batch).await;

    let [request] = preparation.requests.as_slice() else {
        panic!("the valid records share one request");
    };
    assert_eq!(members(request), vec![0, 2]);
    let [refused] = preparation.rejected.as_slice() else {
        panic!("the record without a body is refused");
    };
    assert_eq!(refused.id, position(1));
    assert_eq!(
        refused.error.class,
        nervix_models::RejectedErrorClass::Validation
    );
    let fields: Vec<_> = refused.error.fields.iter().map(FieldPath::as_str).collect();
    assert_eq!(fields, ["otel.body"]);
}

#[nervix_primitives::test]
async fn numeric_metrics_require_a_start_time_only_for_delta_sums() {
    let time: ArrayRef = StdArc::new(TimestampNanosecondArray::from(vec![10, 20]));
    let start_time: ArrayRef = StdArc::new(TimestampNanosecondArray::from(vec![Some(5), None]));
    let values: ArrayRef = StdArc::new(Int64Array::from(vec![3, 7]));
    let batch = RecordBatch::try_from_iter([
        ("time", time),
        ("start_time", start_time),
        ("value", values),
    ])
    .assured("each mapped column has two rows");
    let value_columns = [
        ("time".to_owned(), 0),
        ("start_time".to_owned(), 1),
        ("value".to_owned(), 2),
    ]
    .into_iter()
    .collect();
    let mapped = OtelMappedBatch {
        batch: &batch,
        value_columns: &value_columns,
        attributes: &[],
        attribute_offset: batch.num_columns(),
    };
    let carrier = MappedEmitterCarrier {
        batch_index: 3,
        batch: &batch,
        selected_rows: &[0, 1],
        occurred_at: Timestamp::from_unix_nanos(42),
        acknowledgements: None,
    };
    for aggregation in [
        None,
        Some(OtelAggregationTemporality::Cumulative),
        Some(OtelAggregationTemporality::Delta),
    ] {
        let kind = match aggregation {
            None => OtelMetricKind::Gauge,
            Some(temporality) => OtelMetricKind::Sum {
                monotonic: true,
                temporality,
            },
        };
        let mut positions = Vec::new();
        let mut rejected = Vec::new();
        let metric = OtelMetric {
            kind,
            ..entity_metric()
        };
        let exported = mapped
            .metric(
                &metric,
                &carrier,
                &mut positions,
                &mut rejected,
                &mut RequestMemory::new(None),
            )
            .await;
        let points = match (aggregation, exported.data) {
            (None, Some(metric::Data::Gauge(gauge))) => gauge.data_points,
            (Some(temporality), Some(metric::Data::Sum(sum))) => {
                let expected = match temporality {
                    OtelAggregationTemporality::Cumulative => AggregationTemporality::Cumulative,
                    OtelAggregationTemporality::Delta => AggregationTemporality::Delta,
                };
                assert_eq!(sum.aggregation_temporality, i32::from(expected));
                assert!(sum.is_monotonic);
                sum.data_points
            }
            other => panic!("unexpected metric data for the selected aggregation: {other:?}"),
        };
        assert_eq!(points[0].time_unix_nano, 10);
        assert_eq!(points[0].start_time_unix_nano, 5);
        assert_eq!(points[0].value, Some(number_data_point::Value::AsInt(3)));
        if aggregation == Some(OtelAggregationTemporality::Delta) {
            assert_eq!(points.len(), 1);
            assert_eq!(positions, [position(0)]);
            let [refused] = rejected.as_slice() else {
                panic!("only the point without a start time is refused");
            };
            assert_eq!(refused.id, position(1));
            assert_eq!(refused.error.class, RejectedErrorClass::Validation);
            let fields: Vec<_> = refused.error.fields.iter().map(FieldPath::as_str).collect();
            assert_eq!(fields, ["otel.start_time"]);
        } else {
            assert!(rejected.is_empty());
            assert_eq!(positions, [position(0), position(1)]);
            assert_eq!(points.len(), 2);
            assert_eq!(points[1].time_unix_nano, 20);
            assert_eq!(points[1].start_time_unix_nano, 0);
            assert_eq!(points[1].value, Some(number_data_point::Value::AsInt(7)));
        }
    }
}

/// One HTTP request the test receiver read.
#[derive(Debug)]
struct ReceivedHttpExport {
    target: String,
    content_encoding: Option<String>,
    body: Vec<u8>,
}

/// Reads the next request on `stream` whole, keeping in `buffer` what arrived after it, or `None`
/// when the client closed the connection before it began another request.
async fn read_http_request(
    stream: &mut nervix_primitives::net::TcpStream,
    buffer: &mut Vec<u8>,
) -> Option<ReceivedHttpExport> {
    use tokio::io::AsyncReadExt as _;

    let head_end = loop {
        nervix_primitives::task::consume_budget().await;
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break end + 4;
        }
        let mut chunk = [0_u8; 4096];
        let read = match stream.read(&mut chunk).await {
            Ok(read) => read,
            Err(_) if buffer.is_empty() => return None,
            Err(error) => panic!("the test client writes: {error}"),
        };
        if read == 0 {
            assert!(
                buffer.is_empty(),
                "the client closed before its request ended"
            );
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8(buffer[..head_end].to_vec()).assured("ASCII head");
    let mut lines = head.split("\r\n");
    let target = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .assured("a request line names its target")
        .to_string();
    let mut length = 0;
    let mut content_encoding = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse::<usize>().assured("a length");
        }
        if name.eq_ignore_ascii_case("content-encoding") {
            content_encoding = Some(value.trim().to_string());
        }
    }
    buffer.drain(..head_end);
    while buffer.len() < length {
        let mut chunk = [0_u8; 4096];
        let read = stream
            .read(&mut chunk)
            .await
            .assured("the test client writes");
        assert!(read > 0, "the client closed before its body ended");
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = buffer.drain(..length).collect::<Vec<_>>();
    Some(ReceivedHttpExport {
        target,
        content_encoding,
        body,
    })
}

/// An HTTP/1.1 receiver on one loopback connection that captures every request and answers each
/// with the next of `answers`: a status and a body.
async fn http_receiver(
    answers: Vec<(u16, Vec<u8>)>,
) -> (
    String,
    StdArc<nervix_primitives::sync::blocking::Mutex<Vec<ReceivedHttpExport>>>,
) {
    use tokio::io::AsyncWriteExt as _;

    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .assured("the loopback interface accepts a test listener");
    let endpoint = format!(
        "http://{}",
        listener
            .local_addr()
            .assured("a bound listener has an address")
    );
    let received = StdArc::new(nervix_primitives::sync::blocking::Mutex::new(Vec::new()));
    let captured = received.clone();
    nervix_primitives::task::spawn(async move {
        let (mut stream, _) = listener
            .accept()
            .await
            .assured("the emitter under test connects once");
        let mut buffer = Vec::new();
        for (status, answer) in answers {
            let request = read_http_request(&mut stream, &mut buffer)
                .await
                .assured("the client sends each request it is answered for");
            captured.lock().push(request);
            let mut response = format!(
                "HTTP/1.1 {status} Test\r\ncontent-type: \
                 application/x-protobuf\r\ncontent-length: {}\r\n\r\n",
                answer.len()
            )
            .into_bytes();
            response.extend_from_slice(&answer);
            stream
                .write_all(&response)
                .await
                .assured("the test client reads its answer");
        }
    });
    (endpoint, received)
}

fn gunzip(bytes: &[u8]) -> Vec<u8> {
    use std::io::Read as _;

    let mut decoded = Vec::new();
    flate2::read::GzDecoder::new(bytes)
        .read_to_end(&mut decoded)
        .assured("the emitter gzips what it sends with a valid stream");
    decoded
}

/// The requests prepared from `batch`, as the host hands them to the emitter.
fn handed_over(preparation: &RowRequestPreparation) -> Vec<EmitterRowRequest> {
    preparation
        .requests
        .iter()
        .enumerate()
        .map(|(index, request)| EmitterRowRequest {
            id: EmitterRecordId::new(index),
            members: NonZeroUsize::new(request.members.len())
                .assured("the emitter prepares no request without records"),
            body: request.body.clone(),
            occurred_at: Timestamp::from_unix_nanos(7),
        })
        .collect()
}

/// The answers of a write that divided no request.
fn undivided(outcome: RowRequestOutcome) -> PerRecordOutcomeParts<EmitterRecordId> {
    let RowRequestOutcomeParts { answers, end } = outcome.into_parts();
    assert!(end.is_none(), "the write ended at {end:?}");
    answers.into_parts()
}

#[nervix_primitives::test]
async fn publish_sends_each_prepared_request_unchanged_over_http_and_answers_for_it() {
    let partial_success = ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: 1,
            error_message: "one record was dropped".to_string(),
        }),
    }
    .encode_to_vec();
    let (endpoint, received) = http_receiver(vec![
        (200, partial_success),
        (400, Vec::new()),
        (503, Vec::new()),
    ])
    .await;
    let mut connector = logs_emitter(
        &endpoint,
        "http/protobuf",
        Some("gzip"),
        batch_limits(1, 1024 * 1024),
    )
    .await;
    let batch = mapped_logs(&[Some("a"), Some("b"), Some("c"), Some("d")]);
    let preparation = prepare_all(&mut connector, &batch).await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    assert_eq!(
        outcome.delivered,
        vec![EmitterRecordId::new(0)],
        "a partial_success acknowledges the whole request"
    );
    let [refused] = outcome.rejected.as_slice() else {
        panic!("the request the receiver refused with 400 is rejected");
    };
    assert_eq!(refused.id, EmitterRecordId::new(1));
    assert_eq!(refused.error.occurred_at, Timestamp::from_unix_nanos(7));
    assert_eq!(
        refused.error.external_code,
        ExternalErrorCode::new("400"),
        "the refused request carries the HTTP status the receiver answered"
    );
    let failure = outcome
        .infrastructure_error
        .expect("a 503 leaves the request and the ones after it unanswered");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("503").as_ref(),
        "the retried request keeps the HTTP status the receiver answered"
    );
    assert!(
        matches!(
            failure.downcast_ref::<OtlpAnswerError>(),
            Some(OtlpAnswerError::HttpRetry { status })
                if *status == StatusCode::SERVICE_UNAVAILABLE
        ),
        "{failure:?}"
    );
    assert_eq!(
        description(&failure).as_deref(),
        Some("OTEL HTTP export returned status 503 Service Unavailable")
    );
    let received = received.lock();
    assert_eq!(received.len(), 3, "the request after the 503 is never sent");
    for (index, export) in received.iter().enumerate() {
        assert_eq!(export.target, "/v1/logs");
        assert_eq!(export.content_encoding.as_deref(), Some("gzip"));
        assert_eq!(
            gunzip(&export.body),
            preparation.requests[index].body,
            "request {index} is sent exactly as it was prepared"
        );
    }
}

/// Captures every logs Export request it serves and answers each from a script, then accepts.
struct ScriptedLogsService {
    received: StdArc<nervix_primitives::sync::blocking::Mutex<Vec<ExportLogsServiceRequest>>>,
    answers: nervix_primitives::sync::blocking::Mutex<
        VecDeque<Result<ExportLogsServiceResponse, GrpcStatus>>,
    >,
}

#[async_trait]
impl opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsService
    for ScriptedLogsService
{
    async fn export(
        &self,
        request: GrpcRequest<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, GrpcStatus> {
        self.received.lock().push(request.into_inner());
        let answer = self.answers.lock().pop_front();
        match answer {
            Some(Ok(response)) => Ok(tonic::Response::new(response)),
            Some(Err(status)) => Err(status),
            None => Ok(tonic::Response::new(ExportLogsServiceResponse::default())),
        }
    }
}

/// An OTLP/gRPC logs receiver on a loopback port that accepts gzip-compressed requests.
async fn grpc_receiver(
    answers: Vec<Result<ExportLogsServiceResponse, GrpcStatus>>,
) -> (
    String,
    StdArc<nervix_primitives::sync::blocking::Mutex<Vec<ExportLogsServiceRequest>>>,
) {
    use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsServiceServer;

    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .assured("the loopback interface accepts a test listener");
    let endpoint = format!(
        "http://{}",
        listener
            .local_addr()
            .assured("a bound listener has an address")
    );
    let received = StdArc::new(nervix_primitives::sync::blocking::Mutex::new(Vec::new()));
    let service = ScriptedLogsService {
        received: received.clone(),
        answers: nervix_primitives::sync::blocking::Mutex::new(answers.into_iter().collect()),
    };
    nervix_primitives::task::spawn(
        tonic::transport::Server::builder()
            .add_service(
                LogsServiceServer::new(service).accept_compressed(CompressionEncoding::Gzip),
            )
            .serve_with_incoming(nervix_primitives::stream::wrappers::TcpListenerStream::new(
                listener,
            )),
    );
    (endpoint, received)
}

#[nervix_primitives::test]
async fn publish_sends_each_prepared_request_unchanged_over_grpc_and_answers_for_it() {
    for compression in [None, Some("gzip")] {
        let (endpoint, received) = grpc_receiver(vec![
            Ok(ExportLogsServiceResponse {
                partial_success: Some(ExportLogsPartialSuccess {
                    rejected_log_records: 1,
                    error_message: String::new(),
                }),
            }),
            Err(GrpcStatus::invalid_argument("refused")),
            Err(GrpcStatus::unavailable("try again")),
        ])
        .await;
        let mut connector =
            logs_emitter(&endpoint, "grpc", compression, batch_limits(1, 1024 * 1024)).await;
        let batch = mapped_logs(&[Some("a"), Some("b"), Some("c"), Some("d")]);
        let preparation = prepare_all(&mut connector, &batch).await;

        let outcome = undivided(connector.publish(handed_over(&preparation)).await);

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        let [refused] = outcome.rejected.as_slice() else {
            panic!("the request refused with INVALID_ARGUMENT is rejected");
        };
        assert_eq!(refused.id, EmitterRecordId::new(1));
        let failure = outcome
            .infrastructure_error
            .expect("UNAVAILABLE leaves the request and the ones after it unanswered");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Otel.keyword()
            }
        );
        let received = received.lock();
        assert_eq!(
            received.len(),
            3,
            "the request after UNAVAILABLE is never sent"
        );
        for (index, request) in received.iter().enumerate() {
            assert_eq!(
                request.encode_to_vec(),
                preparation.requests[index].body,
                "request {index} reaches the receiver exactly as it was prepared"
            );
        }
    }
}

#[nervix_primitives::test]
async fn an_oversized_grpc_export_response_does_not_leave_the_request_for_retry() {
    let response = ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: 0,
            error_message: "x".repeat(4 * 1024 * 1024),
        }),
    };
    let (endpoint, received) = grpc_receiver(vec![Ok(response)]).await;
    let mut connector = logs_emitter(&endpoint, "grpc", None, batch_limits(1, 1024 * 1024)).await;
    let batch = mapped_logs(&[
        Some("accepted with an oversized reply"),
        Some("next export"),
    ]);
    let preparation = prepare_all(&mut connector, &batch).await;

    let RowRequestOutcomeParts { answers, end } = connector
        .publish(handed_over(&preparation))
        .await
        .into_parts();
    let Some(RowRequestWriteEnd::Unavailable(unavailable)) = end else {
        panic!("the unreadable response must end its export without a resend");
    };
    assert_eq!(unavailable.id, EmitterRecordId::new(0));
    let error = (*unavailable).into_error();
    assert_eq!(error.class, FailedErrorClass::Unavailable);
    assert_eq!(error.operation, MessageErrorOperation::Publish);
    assert!(error.external_code.is_none());
    let answers = answers.into_parts();
    assert!(answers.infrastructure_error.is_none());
    assert!(answers.rejected.is_empty());
    assert!(answers.delivered.is_empty());

    let next = handed_over(&preparation).into_iter().skip(1).collect();
    let next_outcome = undivided(connector.publish(next).await);
    assert_eq!(next_outcome.delivered, [EmitterRecordId::new(1)]);
    let received = received.lock();
    assert_eq!(received.len(), 2);
    for (request, original) in received.iter().zip(&preparation.requests) {
        assert_eq!(request.encode_to_vec(), original.body);
    }
}

/// How the scripted receiver writes the body of one `200` answer.
enum ScriptedHttpBody {
    /// Exactly these bytes, after a head that declares their length and, when given, the
    /// `content-encoding` they are compressed with.
    Exact {
        bytes: Vec<u8>,
        encoding: Option<&'static str>,
    },
    /// A head declaring this many bytes, with no body written after it, waiting for the client to
    /// close the connection without reading the body.
    DeclaredUnfinished(usize),
    /// This many generated bytes in chunked transfer coding without the terminating zero-length
    /// chunk, waiting for the client to close the connection without draining the rest of the body.
    ChunkedUnfinished(usize),
}

/// Whether the scripted receiver wrote an answer whole or saw the client close its connection
/// before the answer ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WrittenAnswer {
    Whole,
    CutShort,
    /// The client sent another request on the same connection instead of closing an unfinished
    /// answer.
    ConnectionKeptOpen,
}

/// The bytes a generated body is written from, one piece at a time, so the receiver never holds
/// a body it generates.
static GENERATED_PIECE: [u8; 64 * 1024] = [b'x'; 64 * 1024];

impl ScriptedHttpBody {
    /// Writes this answer on `stream`, as far as the client reads it.
    async fn write_to(self, stream: &mut nervix_primitives::net::TcpStream) -> WrittenAnswer {
        let head = "HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\n";
        match self {
            Self::Exact { bytes, encoding } => {
                let encoding = match encoding {
                    Some(encoding) => format!("content-encoding: {encoding}\r\n"),
                    None => String::new(),
                };
                let length = bytes.len();
                let head = format!("{head}{encoding}content-length: {length}\r\n\r\n");
                if Self::write(stream, head.as_bytes()).await && Self::write(stream, &bytes).await {
                    WrittenAnswer::Whole
                } else {
                    WrittenAnswer::CutShort
                }
            }
            Self::DeclaredUnfinished(length) => {
                let head = format!("{head}content-length: {length}\r\n\r\n");
                if !Self::write(stream, head.as_bytes()).await {
                    return WrittenAnswer::CutShort;
                }
                Self::await_early_close(stream).await
            }
            Self::ChunkedUnfinished(length) => {
                let head = format!("{head}transfer-encoding: chunked\r\n\r\n");
                if !Self::write(stream, head.as_bytes()).await
                    || !Self::write_chunked(stream, length).await
                {
                    return WrittenAnswer::CutShort;
                }
                Self::await_early_close(stream).await
            }
        }
    }

    /// Writes `length` generated bytes framed in chunked transfer coding without a terminating
    /// chunk, stopping at the first write the closed connection refuses.
    async fn write_chunked(stream: &mut nervix_primitives::net::TcpStream, length: usize) -> bool {
        use std::fmt::Write as _;

        let mut remaining = length;
        let mut header = String::new();
        let mut frame = Vec::with_capacity(GENERATED_PIECE.len() + 16);
        while remaining > 0 {
            nervix_primitives::task::consume_budget().await;
            let piece = &GENERATED_PIECE[..remaining.min(GENERATED_PIECE.len())];
            header.clear();
            write!(&mut header, "{:x}\r\n", piece.len())
                .assured("writing a chunk length into a String is infallible");
            frame.clear();
            frame.extend_from_slice(header.as_bytes());
            frame.extend_from_slice(piece);
            frame.extend_from_slice(b"\r\n");
            if !Self::write(stream, &frame).await {
                return false;
            }
            remaining = remaining
                .checked_sub(piece.len())
                .verified("piece length is at most remaining");
        }
        true
    }

    /// Waits for the client to close its end of an unfinished answer instead of racing loopback
    /// TCP socket buffers against a finite body write.
    async fn await_early_close(stream: &mut nervix_primitives::net::TcpStream) -> WrittenAnswer {
        use tokio::io::AsyncReadExt as _;

        let mut byte = [0_u8; 1];
        match stream.read(&mut byte).await {
            Ok(0) | Err(_) => WrittenAnswer::CutShort,
            Ok(_) => WrittenAnswer::ConnectionKeptOpen,
        }
    }

    async fn write(stream: &mut nervix_primitives::net::TcpStream, bytes: &[u8]) -> bool {
        use tokio::io::AsyncWriteExt as _;

        stream.write_all(bytes).await.is_ok()
    }
}

/// An HTTP/1.1 receiver on loopback that reads each request whole and answers it `200` with the
/// next of `script`, or with an empty Export response once the script has ended. A client that
/// stops reading an answer closes its connection, so the receiver serves one connection after
/// another, and it records whether it wrote each answer whole.
async fn scripted_http_receiver(
    script: Vec<ScriptedHttpBody>,
) -> (
    String,
    StdArc<nervix_primitives::sync::blocking::Mutex<Vec<WrittenAnswer>>>,
) {
    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .assured("the loopback interface accepts a test listener");
    let endpoint = format!(
        "http://{}",
        listener
            .local_addr()
            .assured("a bound listener has an address")
    );
    let written = StdArc::new(nervix_primitives::sync::blocking::Mutex::new(Vec::new()));
    let recorded = written.clone();
    nervix_primitives::task::spawn(async move {
        let mut script = VecDeque::from(script);
        while let Ok((mut stream, _)) = listener.accept().await {
            nervix_primitives::task::consume_budget().await;
            let mut buffer = Vec::new();
            while read_http_request(&mut stream, &mut buffer).await.is_some() {
                nervix_primitives::task::consume_budget().await;
                let answer = script.pop_front().unwrap_or(ScriptedHttpBody::Exact {
                    bytes: Vec::new(),
                    encoding: None,
                });
                let written = answer.write_to(&mut stream).await;
                recorded.lock().push(written);
                if written != WrittenAnswer::Whole {
                    break;
                }
            }
        }
    });
    (endpoint, written)
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write as _;

    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(bytes)
        .assured("a gzip stream into memory takes every byte");
    encoder
        .finish()
        .assured("a gzip stream into memory finishes")
}

/// The Export response bound as a length in memory.
fn response_bound() -> usize {
    usize::try_from(OTEL_EXPORT_RESPONSE_BYTES).assured("the 4 MiB bound fits usize")
}

/// A logs Export response of exactly the bound's protobuf bytes: a partial success whose message
/// fills it, after the two tags and two four-byte lengths that frame the message.
fn logs_export_response_of_the_bound() -> Vec<u8> {
    let response = ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: 0,
            error_message: "x".repeat(response_bound() - 10),
        }),
    };
    assert_eq!(response.encoded_len(), response_bound());
    response.encode_to_vec()
}

/// What one write did, and every total the emitter's held memory showed whenever the write waited.
struct ObservedPublish {
    outcome: RowRequestOutcome,
    held_totals: Vec<u64>,
}

/// Publishes `requests` through `connector`, sampling `held_total`, the total of the held memory
/// the connector counts on, each time the write waits: for the answer's next bytes, or for its
/// turn on the task's budget.
async fn publish_observing_held_memory(
    connector: &mut OtlpEncoder,
    requests: Vec<EmitterRowRequest>,
    held_total: impl Fn() -> u64,
) -> ObservedPublish {
    use std::{
        future::{Future as _, poll_fn},
        pin::pin,
    };

    let mut held_totals = Vec::new();
    let mut publish = pin!(connector.publish(requests));
    let outcome = poll_fn(|context| {
        let published = publish.as_mut().poll(context);
        if published.is_pending() {
            held_totals.push(held_total());
        }
        published
    })
    .await;
    ObservedPublish {
        outcome,
        held_totals,
    }
}

/// The OTLP specification makes a client limit an Export response, including after decompression,
/// and recommends 4 MiB: an answer of exactly the bound is read whole and acknowledges its export,
/// compressed or not, and the emitter counts what it holds of it while it reads it.
#[nervix_primitives::test]
async fn an_http_export_response_of_exactly_the_bound_is_read_whole_compressed_or_not() {
    let response = logs_export_response_of_the_bound();
    for encoding in [None, Some("gzip")] {
        let bytes = match encoding {
            Some(_) => gzip(&response),
            None => response.clone(),
        };
        let (endpoint, written) =
            scripted_http_receiver(vec![ScriptedHttpBody::Exact { bytes, encoding }]).await;
        let mut connector = logs_emitter(
            &endpoint,
            "http/protobuf",
            None,
            batch_limits(1, 1024 * 1024),
        )
        .await;
        let host = nervix_connector_fake::FakeEmitterHost::on(Default::default()).host();
        let memory = host.executor().held_memory().clone();
        connector.buffer_memory = ExportMemory::of(&host);
        let batch = mapped_logs(&[Some("answered at the bound")]);
        let preparation = prepare_all(&mut connector, &batch).await;
        let request_bytes = u64::try_from(preparation.requests[0].body.capacity())
            .assured("a request allocation fits u64");

        let observed =
            publish_observing_held_memory(&mut connector, handed_over(&preparation), || {
                memory.report().total_bytes
            })
            .await;

        let outcome = undivided(observed.outcome);
        assert_eq!(
            outcome.delivered,
            [EmitterRecordId::new(0)],
            "a {encoding:?} answer of exactly the bound acknowledges its export"
        );
        assert!(
            observed
                .held_totals
                .iter()
                .any(|total| *total > request_bytes),
            "the emitter counts the answer while it reads it: {:?}",
            observed.held_totals
        );
        assert!(
            observed
                .held_totals
                .iter()
                .all(|total| *total <= request_bytes + OTEL_EXPORT_RESPONSE_BYTES),
            "the emitter never holds more of an answer than the bound: {:?}",
            observed.held_totals
        );
        assert_eq!(memory.report().total_bytes, 0);
        assert_eq!(*written.lock(), [WrittenAnswer::Whole]);
    }
}

/// A memory report shows an export's request and its answer as two buffers, because the emitter
/// counts each of them in the line its entity declares for it, and takes no other line.
#[nervix_primitives::test]
async fn an_export_counts_its_request_and_its_answer_in_the_buffers_its_entity_declares() {
    let (endpoint, _written) = scripted_http_receiver(vec![ScriptedHttpBody::Exact {
        bytes: logs_export_response_of_the_bound(),
        encoding: None,
    }])
    .await;
    let mut connector = logs_emitter(
        &endpoint,
        "http/protobuf",
        None,
        batch_limits(1, 1024 * 1024),
    )
    .await;
    let host = nervix_connector_fake::FakeEmitterHost::on(Default::default());
    connector.buffer_memory = ExportMemory::of(&host.host());
    let counted: BTreeSet<_> = host.observations().counted_buffers.into_keys().collect();
    let entity = EmitterEntityCapabilities::of(EmitterEntityKind::Otel(OtelEmitterEntity::Logs));
    assert_eq!(counted, entity.bounds.measured_buffers());

    let batch = mapped_logs(&[Some("answered at the bound")]);
    let preparation = prepare_all(&mut connector, &batch).await;
    let request_bytes = u64::try_from(preparation.requests[0].body.capacity())
        .assured("a request allocation fits u64");
    let held = |buffer| host.observations().counted_buffers[&buffer];
    let largest_request = Cell::new(0);
    let observed = publish_observing_held_memory(&mut connector, handed_over(&preparation), || {
        largest_request.set(largest_request.get().max(held(OTEL_EXPORT_REQUEST)));
        held(OTEL_EXPORT_RESPONSE)
    })
    .await;

    let outcome = undivided(observed.outcome);
    assert_eq!(outcome.delivered, [EmitterRecordId::new(0)]);
    assert_eq!(largest_request.get(), request_bytes);
    assert!(
        observed.held_totals.iter().any(|answer| *answer > 0),
        "the answer counts while the emitter reads it: {:?}",
        observed.held_totals
    );
    assert_eq!(held(OTEL_EXPORT_REQUEST), 0);
    assert_eq!(held(OTEL_EXPORT_RESPONSE), 0);
}

/// An answer past the bound followed an export the collector may have accepted. Whether its body
/// declares a longer length, grows past the bound without declaring one, or passes it only once
/// decompressed, the emitter stops reading it, reports its records as unavailable and does not
/// send the export again; the next export goes on.
#[nervix_primitives::test]
async fn an_http_export_response_past_the_bound_fails_its_export_without_a_resend() {
    /// One way an answer passes the bound, and whether the receiver must see it cut short.
    struct Oversized {
        answer: ScriptedHttpBody,
        cut_short: bool,
    }

    let past_the_bound = response_bound() + 1;
    let cases = [
        Oversized {
            answer: ScriptedHttpBody::DeclaredUnfinished(past_the_bound),
            cut_short: true,
        },
        Oversized {
            answer: ScriptedHttpBody::ChunkedUnfinished(past_the_bound),
            cut_short: true,
        },
        Oversized {
            answer: ScriptedHttpBody::Exact {
                bytes: gzip(&vec![b'x'; past_the_bound]),
                encoding: Some("gzip"),
            },
            // A gzip body this repetitive is a few kilobytes, which the connection takes whole.
            cut_short: false,
        },
    ];
    for Oversized { answer, cut_short } in cases {
        let (endpoint, written) = scripted_http_receiver(vec![answer]).await;
        let mut connector = logs_emitter(
            &endpoint,
            "http/protobuf",
            None,
            batch_limits(1, 1024 * 1024),
        )
        .await;
        let host = nervix_connector_fake::FakeEmitterHost::on(Default::default()).host();
        let memory = host.executor().held_memory().clone();
        connector.buffer_memory = ExportMemory::of(&host);
        let batch = mapped_logs(&[Some("accepted with an oversized answer"), Some("next")]);
        let preparation = prepare_all(&mut connector, &batch).await;
        let request_bytes = preparation
            .requests
            .iter()
            .map(|request| request.body.capacity())
            .sum::<usize>();
        let request_bytes = u64::try_from(request_bytes).assured("the requests fit u64");

        let observed =
            publish_observing_held_memory(&mut connector, handed_over(&preparation), || {
                memory.report().total_bytes
            })
            .await;

        let RowRequestOutcomeParts { answers, end } = observed.outcome.into_parts();
        let Some(RowRequestWriteEnd::Unavailable(unavailable)) = end else {
            panic!("an answer past the bound must end its export without a resend: {end:?}");
        };
        assert_eq!(unavailable.id, EmitterRecordId::new(0));
        let error = (*unavailable).into_error();
        assert_eq!(error.class, FailedErrorClass::Unavailable);
        assert_eq!(error.operation, MessageErrorOperation::Publish);
        assert!(error.external_code.is_none());
        assert!(
            error
                .message
                .contains("OTEL HTTP export response exceeded Nervix's 4 MiB receive limit"),
            "{}",
            error.message
        );
        let answers = answers.into_parts();
        assert!(answers.infrastructure_error.is_none());
        assert!(answers.rejected.is_empty());
        assert!(answers.delivered.is_empty());
        assert!(
            observed
                .held_totals
                .iter()
                .all(|total| *total <= request_bytes + OTEL_EXPORT_RESPONSE_BYTES),
            "the emitter never holds more of an answer than the bound: {:?}",
            observed.held_totals
        );

        let next = handed_over(&preparation).into_iter().skip(1).collect();
        let next_outcome = undivided(connector.publish(next).await);
        assert_eq!(next_outcome.delivered, [EmitterRecordId::new(1)]);
        assert_eq!(memory.report().total_bytes, 0);
        let written = written.lock();
        assert_eq!(
            written.len(),
            2,
            "the export the oversized answer followed is never sent again: {written:?}"
        );
        if cut_short {
            assert_eq!(
                written[0],
                WrittenAnswer::CutShort,
                "the emitter stops reading an answer once it passes the bound"
            );
        }
    }
}

/// An answer whose body cannot be read, here a body its `content-encoding` calls gzip that is no
/// gzip stream, says nothing about the export: the write fails as the host's retry expects, with
/// the read's typed cause, holds nothing afterwards, and the export is delivered when it is sent
/// again.
#[nervix_primitives::test]
async fn an_http_export_response_that_cannot_be_read_leaves_its_export_for_a_retry() {
    let (endpoint, written) = scripted_http_receiver(vec![ScriptedHttpBody::Exact {
        bytes: b"this is no gzip stream".to_vec(),
        encoding: Some("gzip"),
    }])
    .await;
    let mut connector = logs_emitter(
        &endpoint,
        "http/protobuf",
        None,
        batch_limits(1, 1024 * 1024),
    )
    .await;
    let host = nervix_connector_fake::FakeEmitterHost::on(Default::default()).host();
    let memory = host.executor().held_memory().clone();
    connector.buffer_memory = ExportMemory::of(&host);
    let batch = mapped_logs(&[Some("answered with an unreadable body")]);
    let preparation = prepare_all(&mut connector, &batch).await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .expect("an unreadable answer leaves the export unanswered for a retry");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert!(
        matches!(
            failure.downcast_ref::<HttpAnswerError>(),
            Some(HttpAnswerError::Read)
        ),
        "the failure keeps the read's typed cause: {failure:?}"
    );
    assert_eq!(memory.report().total_bytes, 0);

    let retried = undivided(connector.publish(handed_over(&preparation)).await);
    assert_eq!(retried.delivered, [EmitterRecordId::new(0)]);
    assert_eq!(
        *written.lock(),
        [WrittenAnswer::Whole, WrittenAnswer::Whole],
        "the export is sent again once, and its second answer is read"
    );
}

/// A transient answer that asks for a wait keeps it: the failure carries the receiver's `RetryInfo`
/// as its back-off hint, beside the typed answer that names the status.
#[nervix_primitives::test]
async fn a_transient_answer_keeps_the_wait_its_receiver_asked_for() {
    let (endpoint, _received) = grpc_receiver(vec![Err(GrpcStatus::with_error_details(
        GrpcCode::Unavailable,
        "slow down",
        tonic_types::ErrorDetails::with_retry_info(Some(Duration::from_secs(2))),
    ))])
    .await;
    let mut connector = logs_emitter(&endpoint, "grpc", None, batch_limits(1, 1024 * 1024)).await;
    let preparation = prepare_all(
        &mut connector,
        &mapped_logs(&[Some("send again once the receiver's wait has passed")]),
    )
    .await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    let failure = outcome
        .infrastructure_error
        .expect("an UNAVAILABLE answer leaves the export for a retry");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert!(
        matches!(
            failure.downcast_ref::<OtlpAnswerError>(),
            Some(OtlpAnswerError::GrpcRetry { code }) if *code == GrpcCode::Unavailable
        ),
        "{failure:?}"
    );
    let hint = failure
        .downcast_ref::<BackoffHint>()
        .expect("the receiver's RetryInfo is the export's back-off hint");
    assert_eq!(hint.delay(), Duration::from_secs(2));
    assert_eq!(hint.source(), BackoffHintSource::GrpcRetryInfo);
    assert_eq!(
        description(&failure),
        Some(format!(
            "OTEL gRPC export failed with {}",
            GrpcCode::Unavailable
        ))
    );
}

#[nervix_primitives::test]
async fn a_collector_out_of_range_answer_keeps_its_code_and_can_be_retried() {
    let (endpoint, received) = grpc_receiver(vec![Err(GrpcStatus::out_of_range(
        "the collector asked the sender to retry",
    ))])
    .await;
    let mut connector = logs_emitter(&endpoint, "grpc", None, batch_limits(1, 1024 * 1024)).await;
    let batch = mapped_logs(&[Some("send again when the collector answers OUT_OF_RANGE")]);
    let preparation = prepare_all(&mut connector, &batch).await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    let failure = outcome
        .infrastructure_error
        .assured("an OUT_OF_RANGE answer from the collector is transient");
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("11").as_ref()
    );
    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let retried = undivided(connector.publish(handed_over(&preparation)).await);
    assert_eq!(retried.delivered, [EmitterRecordId::new(0)]);
    let received = received.lock();
    assert_eq!(received.len(), 2);
    assert_eq!(received[0], received[1]);
}

/// Asserts that `division` divides request `id` of `prepared` into one request for each record
/// it carries, in its order, each with the resource and scope of the request and its record
/// exactly as the request carried it, observed time included.
fn assert_divided_one_record_at_a_time(
    division: &RowRequestDivision,
    id: EmitterRecordId,
    prepared: &PreparedRowRequest,
) {
    assert_eq!(division.id, id);
    let records = log_records(&prepared.body);
    assert_eq!(division.parts.len(), records.len());
    for (part, record) in division.parts.iter().zip(&records) {
        assert_eq!(part.members, NonZeroUsize::MIN);
        assert_eq!(log_records(&part.body), vec![record.clone()]);
    }
}

#[nervix_primitives::test]
async fn a_request_of_several_records_refused_over_http_is_divided_one_record_at_a_time() {
    let (endpoint, received) = http_receiver(vec![(400, Vec::new())]).await;
    let mut connector = logs_emitter(
        &endpoint,
        "http/protobuf",
        Some("gzip"),
        batch_limits(3, 1024 * 1024),
    )
    .await;
    let host = nervix_connector_fake::FakeEmitterHost::on(Default::default()).host();
    let executor = host.executor();
    connector.buffer_memory = ExportMemory::of(&host);
    let batch = mapped_logs(&[Some("a"), Some("b"), Some("c"), Some("d")]);
    let preparation = prepare_all(&mut connector, &batch).await;
    assert_eq!(preparation.requests.len(), 2);

    let RowRequestOutcomeParts { answers, end } = connector
        .publish(handed_over(&preparation))
        .await
        .into_parts();
    assert_eq!(executor.held_memory().report().total_bytes, 0);

    let Some(RowRequestWriteEnd::Divide(division)) = end else {
        panic!("a refused request of three records is divided");
    };
    assert_divided_one_record_at_a_time(
        &division,
        EmitterRecordId::new(0),
        &preparation.requests[0],
    );
    let answers = answers.into_parts();
    assert!(answers.delivered.is_empty());
    assert!(answers.rejected.is_empty());
    assert!(
        answers.infrastructure_error.is_none(),
        "a division ends the write without a failure"
    );
    assert_eq!(
        received.lock().len(),
        1,
        "the request after the divided one waits for its parts"
    );
}

#[nervix_primitives::test]
async fn a_request_of_several_records_refused_over_grpc_is_divided_one_record_at_a_time() {
    let (endpoint, received) =
        grpc_receiver(vec![Err(GrpcStatus::invalid_argument("refused"))]).await;
    let mut connector = logs_emitter(&endpoint, "grpc", None, batch_limits(3, 1024 * 1024)).await;
    let batch = mapped_logs(&[Some("a"), Some("b"), Some("c"), Some("d")]);
    let preparation = prepare_all(&mut connector, &batch).await;

    let RowRequestOutcomeParts { answers, end } = connector
        .publish(handed_over(&preparation))
        .await
        .into_parts();

    let Some(RowRequestWriteEnd::Divide(division)) = end else {
        panic!("a refused request of three records is divided");
    };
    assert_divided_one_record_at_a_time(
        &division,
        EmitterRecordId::new(0),
        &preparation.requests[0],
    );
    let answers = answers.into_parts();
    assert!(answers.delivered.is_empty());
    assert!(answers.rejected.is_empty());
    assert!(answers.infrastructure_error.is_none());
    assert_eq!(received.lock().len(), 1);
}

#[nervix_primitives::test]
async fn a_413_rejects_a_request_of_one_record_as_over_the_receivers_limit_and_the_write_goes_on() {
    let (endpoint, received) = http_receiver(vec![(413, Vec::new()), (200, Vec::new())]).await;
    let mut connector = logs_emitter(
        &endpoint,
        "http/protobuf",
        None,
        batch_limits(1, 1024 * 1024),
    )
    .await;
    let batch = mapped_logs(&[Some("large"), Some("small")]);
    let preparation = prepare_all(&mut connector, &batch).await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    let [rejected] = outcome.rejected.as_slice() else {
        panic!("the request of one record the receiver finds too large is rejected");
    };
    assert_eq!(rejected.id, EmitterRecordId::new(0));
    assert_eq!(rejected.error.class, RejectedErrorClass::DestinationLimit);
    assert_eq!(rejected.error.external_code, ExternalErrorCode::new("413"));
    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(1)]);
    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(received.lock().len(), 2);
}

#[nervix_primitives::test]
async fn a_413_for_a_request_of_several_records_misconfigures_the_emitter_by_its_batch_bound() {
    for (batch, reason) in [(
        batch_limits(2, 1024 * 1024),
        "OTEL HTTP export of 2 records returned non-retryable status 413 Payload Too Large: the \
         receiver takes less than BATCH MAX SIZE 1048576B in one request",
    )] {
        let (endpoint, received) = http_receiver(vec![(413, Vec::new())]).await;
        let mut connector = logs_emitter(&endpoint, "http/protobuf", None, batch).await;
        let rows = mapped_logs(&[Some("a"), Some("b"), Some("c")]);
        let preparation = prepare_all(&mut connector, &rows).await;

        let outcome = undivided(connector.publish(handed_over(&preparation)).await);

        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .expect("a 413 for several records leaves them unanswered");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Otel.keyword()
            }
        );
        assert_eq!(
            failure.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new("413").as_ref()
        );
        assert!(
            matches!(
                failure.downcast_ref::<OtlpAnswerError>(),
                Some(OtlpAnswerError::TooLarge { members, .. }) if members.get() == 2
            ),
            "{failure:?}"
        );
        // The reason is the failure's printable attachment, which the host shows as the
        // misconfiguration.
        assert_eq!(description(&failure).as_deref(), Some(reason));
        assert_eq!(received.lock().len(), 1);
    }
}

/// A receiver that refuses the client's credentials says nothing of the records: the write ends as
/// a misconfiguration keeping the status, and every request stays unanswered, the first one
/// included, for the host to hand over again unchanged.
#[nervix_primitives::test]
async fn refused_credentials_misconfigure_the_emitter_and_leave_every_request_unanswered() {
    let (endpoint, received) = http_receiver(vec![(401, Vec::new())]).await;
    let mut connector = logs_emitter(
        &endpoint,
        "http/protobuf",
        None,
        batch_limits(1, 1024 * 1024),
    )
    .await;
    let preparation = prepare_all(&mut connector, &mapped_logs(&[Some("a"), Some("b")])).await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .expect("a refused credential leaves the requests unanswered");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("401").as_ref()
    );
    assert!(
        matches!(
            failure.downcast_ref::<OtlpAnswerError>(),
            Some(OtlpAnswerError::HttpRefused { status }) if *status == StatusCode::UNAUTHORIZED
        ),
        "{failure:?}"
    );
    assert_eq!(
        description(&failure).as_deref(),
        Some("OTEL HTTP export returned non-retryable status 401 Unauthorized")
    );
    assert_eq!(
        received.lock().len(),
        1,
        "the write ends at the first request"
    );

    let (endpoint, received) =
        grpc_receiver(vec![Err(GrpcStatus::unauthenticated("no token"))]).await;
    let mut connector = logs_emitter(&endpoint, "grpc", None, batch_limits(1, 1024 * 1024)).await;
    let preparation = prepare_all(&mut connector, &mapped_logs(&[Some("a"), Some("b")])).await;

    let outcome = undivided(connector.publish(handed_over(&preparation)).await);

    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .expect("a refused credential leaves the requests unanswered");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: ConnectorKind::Otel.keyword()
        }
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("16").as_ref()
    );
    assert!(
        matches!(
            failure.downcast_ref::<OtlpAnswerError>(),
            Some(OtlpAnswerError::GrpcRefused { code }) if *code == GrpcCode::Unauthenticated
        ),
        "{failure:?}"
    );
    assert_eq!(
        description(&failure),
        Some(format!(
            "OTEL gRPC export failed with non-retryable {}",
            GrpcCode::Unauthenticated
        ))
    );
    assert_eq!(
        received.lock().len(),
        1,
        "the write ends at the first request"
    );
}

#[nervix_primitives::test]
async fn a_prepared_grpc_export_reaches_its_receiver_after_a_negative_dns_answer_expires() {
    use nervix_dns::{DnsConfiguration, NameServers};
    use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};

    let (endpoint, received) = grpc_receiver(Vec::new()).await;
    let name = "otel-recovery.nervix.test";
    let authority = DnsAuthority::start_on_loopback()
        .await
        .assured("a loopback DNS port is available");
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
    let named_endpoint = endpoint.replacen("127.0.0.1", name, 1);
    let mut connector = logs_emitter(&endpoint, "grpc", None, batch_limits(100, 1024 * 1024)).await;
    connector.client.transport = OtlpEncoder::transport_from_config(
        &config(&[
            ("endpoint", &named_endpoint),
            ("protocol", "grpc"),
            ("timeout_ms", "5000"),
        ]),
        &dns,
        &Default::default(),
    )
    .assured("a named endpoint constructs a lazy gRPC channel");
    let batch = mapped_logs(&[Some("dns-recovery-record")]);
    let preparation = prepare_all(&mut connector, &batch).await;

    let failed = undivided(connector.publish(handed_over(&preparation)).await);
    assert!(failed.infrastructure_error.is_some());
    assert!(failed.delivered.is_empty());
    assert!(failed.rejected.is_empty());
    assert!(received.lock().is_empty());
    let questions_before_publication = authority.questions_for(name);
    assert!(questions_before_publication > 0);

    authority.set(
        name,
        DnsAnswer::Addresses {
            addresses: vec![std::net::Ipv4Addr::LOCALHOST.into()],
            ttl: Duration::from_secs(1),
        },
    );
    let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(10);
    loop {
        let outcome = undivided(
            nervix_primitives::time::timeout_at(
                deadline,
                connector.publish(handed_over(&preparation)),
            )
            .await
            .assured("the prepared export recovers within the existing public ten-second bound"),
        );
        assert!(outcome.rejected.is_empty());
        if outcome.infrastructure_error.is_none() {
            assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
            break;
        }
        assert!(outcome.delivered.is_empty());
        nervix_primitives::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(authority.questions_for(name) > questions_before_publication);
    let received = received.lock();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].encode_to_vec(), preparation.requests[0].body);
}

#[test]
fn a_grpc_export_without_an_answer_is_retried_whatever_code_tonic_reports() {
    let lost_connection =
        GrpcStatus::from_error(Box::new(std::io::Error::other("connection closed")));
    assert_eq!(lost_connection.code(), GrpcCode::Unknown);
    let timed_out = GrpcStatus::from_error(Box::new(tonic::TimeoutExpired(())));
    assert_eq!(timed_out.code(), GrpcCode::Cancelled);
    let unreadable_answer = OtelExportService::Logs
        .decode_response(&b"\xff"[..])
        .map(|_| ())
        .map_err(|error| GrpcStatus::from_error(Box::new(error)))
        .expect_err("one 0xff byte is not a protobuf message");
    for status in [lost_connection, timed_out, unreadable_answer] {
        let OtelTransportOutcome::Failed(error) = OtelTransport::grpc_failure(status) else {
            panic!("an export without an answer is a failure the host retries");
        };
        assert_eq!(
            error.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Otel.keyword()
            }
        );
    }
}

#[test]
fn an_answered_grpc_status_keeps_its_code_and_the_outcome_the_otel_emitters_declare() {
    let expected = [
        (GrpcCode::InvalidArgument, ConnectorOutcome::RecordRejection),
        (GrpcCode::Cancelled, ConnectorOutcome::Transient),
        (GrpcCode::DeadlineExceeded, ConnectorOutcome::Transient),
        (GrpcCode::ResourceExhausted, ConnectorOutcome::Transient),
        (GrpcCode::Aborted, ConnectorOutcome::Transient),
        (GrpcCode::OutOfRange, ConnectorOutcome::Transient),
        (GrpcCode::Unavailable, ConnectorOutcome::Transient),
        (GrpcCode::DataLoss, ConnectorOutcome::Transient),
        (
            GrpcCode::Unauthenticated,
            ConnectorOutcome::Misconfiguration,
        ),
        (
            GrpcCode::PermissionDenied,
            ConnectorOutcome::Misconfiguration,
        ),
        (GrpcCode::NotFound, ConnectorOutcome::Misconfiguration),
        (GrpcCode::Unimplemented, ConnectorOutcome::Misconfiguration),
        // Codes the OTEL emitters name nowhere are not retried unchanged.
        (GrpcCode::Unknown, ConnectorOutcome::Misconfiguration),
        (GrpcCode::Internal, ConnectorOutcome::Misconfiguration),
        (
            GrpcCode::FailedPrecondition,
            ConnectorOutcome::Misconfiguration,
        ),
        (GrpcCode::AlreadyExists, ConnectorOutcome::Misconfiguration),
    ];
    for (code, outcome) in expected {
        let status = GrpcStatus::new(code, "answered");
        let status = match code {
            GrpcCode::OutOfRange | GrpcCode::ResourceExhausted => CollectorStatus::marked(status),
            _ => status,
        };
        let OtelTransportOutcome::Answered(answer) = OtelTransport::grpc_failure(status) else {
            panic!("{code:?} the receiver answered with is an answer");
        };
        assert_eq!(answer.status, OtlpStatus::Grpc(code));
        assert_eq!(answer.status.outcome(), outcome, "{code:?}");
        assert_eq!(
            answer.status.external_code(),
            ExternalErrorCode::new(i32::from(code).to_string()),
            "{code:?} keeps its decimal code"
        );
    }
}

#[test]
fn an_answered_http_status_keeps_its_digits_and_the_outcome_the_otel_emitters_declare() {
    let expected = [
        (StatusCode::BAD_REQUEST, ConnectorOutcome::RecordRejection),
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            ConnectorOutcome::RecordRejection,
        ),
        (StatusCode::UNAUTHORIZED, ConnectorOutcome::Misconfiguration),
        (StatusCode::FORBIDDEN, ConnectorOutcome::Misconfiguration),
        (StatusCode::NOT_FOUND, ConnectorOutcome::Misconfiguration),
        (StatusCode::TOO_MANY_REQUESTS, ConnectorOutcome::Transient),
        // Every server error is transient, and any other status the OTEL emitters name nowhere is
        // not retried unchanged.
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            ConnectorOutcome::Transient,
        ),
        (StatusCode::SERVICE_UNAVAILABLE, ConnectorOutcome::Transient),
        (
            StatusCode::METHOD_NOT_ALLOWED,
            ConnectorOutcome::Misconfiguration,
        ),
        (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ConnectorOutcome::Misconfiguration,
        ),
        (
            StatusCode::MOVED_PERMANENTLY,
            ConnectorOutcome::Misconfiguration,
        ),
    ];
    for (status, outcome) in expected {
        let status = OtlpStatus::Http(status);
        assert_eq!(status.outcome(), outcome, "{status}");
        assert_eq!(
            status.external_code(),
            ExternalErrorCode::new(status.number().to_string()),
            "{status} keeps its three digits"
        );
    }
    assert!(OtlpStatus::Http(StatusCode::PAYLOAD_TOO_LARGE).is_too_large());
    assert!(!OtlpStatus::Http(StatusCode::BAD_REQUEST).is_too_large());
    assert!(!OtlpStatus::Grpc(GrpcCode::ResourceExhausted).is_too_large());
}

/// What every entity opens with in the tests that open it through its own constructor: a valid
/// client and no mapped column.
fn entity_export() -> crate::OtelExportConfig {
    crate::OtelExportConfig {
        config: config(&[
            ("endpoint", "http://127.0.0.1:9"),
            ("protocol", "http/protobuf"),
            ("timeout_ms", "5000"),
        ]),
        batch: batch_limits(100, 1024 * 1024),
        values: Vec::new(),
        attributes: Vec::new(),
        resource: Vec::new(),
        scope: None,
        mapped_schema: StdArc::new(arrow_schema::Schema::empty()),
    }
}

/// The gauge the metrics entity exports in those tests.
fn entity_metric() -> OtelMetric {
    OtelMetric {
        name: "requests".to_string(),
        unit: "1".to_string(),
        description: None,
        kind: OtelMetricKind::Gauge,
    }
}

#[nervix_primitives::test]
async fn entity_constructors_keep_their_kind_through_the_lifecycle_contract() {
    use nervix_connector::EmitterLifecycle;
    use nervix_models::{EmitterEntityKind, OtelEmitterEntity};

    use crate::{
        OtelLogsEmitter, OtelLogsEmitterConfig, OtelMetricsEmitter, OtelMetricsEmitterConfig,
        OtelTracesEmitter, OtelTracesEmitterConfig,
    };

    let dns = nervix_dns::DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .expect("the host resolver loads");
    let node = nervix_connector_fake::FakeEmitterHost::default().with_dns(dns);
    let mut emitters: [(Box<dyn EmitterLifecycle>, OtelEmitterEntity); 3] = [
        (
            Box::new(
                OtelLogsEmitter::open(
                    OtelLogsEmitterConfig {
                        export: entity_export(),
                    },
                    node.host(),
                )
                .await
                .expect("logs opens"),
            ),
            OtelEmitterEntity::Logs,
        ),
        (
            Box::new(
                OtelTracesEmitter::open(
                    OtelTracesEmitterConfig {
                        export: entity_export(),
                    },
                    node.host(),
                )
                .await
                .expect("traces opens"),
            ),
            OtelEmitterEntity::Traces,
        ),
        (
            Box::new(
                OtelMetricsEmitter::open(
                    OtelMetricsEmitterConfig {
                        export: entity_export(),
                        metric: entity_metric(),
                    },
                    node.host(),
                )
                .await
                .expect("metrics opens"),
            ),
            OtelEmitterEntity::Metrics,
        ),
    ];
    for (emitter, entity) in &mut emitters {
        assert_eq!(emitter.kind(), EmitterEntityKind::Otel(*entity));
        assert!(matches!(
            emitter.finish(Instant::now()).await,
            Ok(EmitterFinish::NothingHeld)
        ));
    }
}

/// Asserts that an emitter opened on a node without its resolver failed as the node's failure, not
/// its configuration's, and named the resolver beneath it.
fn assert_names_the_missing_resolver<Emitter>(opened: EmitterStartResult<Emitter>) {
    let error = match opened {
        Ok(_) => panic!("an emitter that dials by name needs its node's resolver"),
        Err(error) => error,
    };

    // The failure is the node's, not the configuration's, so the host opens the emitter again.
    assert_eq!(
        *error.current_context(),
        EmitterOpenError::Initialize {
            connector: ConnectorKind::Otel.keyword()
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
async fn a_logs_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
    let opened = crate::OtelLogsEmitter::open(
        crate::OtelLogsEmitterConfig {
            export: entity_export(),
        },
        nervix_connector_fake::FakeEmitterHost::default().host(),
    )
    .await;

    assert_names_the_missing_resolver(opened);
}

#[nervix_primitives::test]
async fn a_traces_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
    let opened = crate::OtelTracesEmitter::open(
        crate::OtelTracesEmitterConfig {
            export: entity_export(),
        },
        nervix_connector_fake::FakeEmitterHost::default().host(),
    )
    .await;

    assert_names_the_missing_resolver(opened);
}

#[nervix_primitives::test]
async fn a_metrics_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
    let opened = crate::OtelMetricsEmitter::open(
        crate::OtelMetricsEmitterConfig {
            export: entity_export(),
            metric: entity_metric(),
        },
        nervix_connector_fake::FakeEmitterHost::default().host(),
    )
    .await;

    assert_names_the_missing_resolver(opened);
}
