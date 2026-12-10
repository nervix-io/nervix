//! OTLP statuses against the outcomes the OTEL emitters declare, and the division of an Export
//! request a receiver refused as a whole against the records, resource and scope it carried.
//! Checks the size of the export's owned storage separately from its serialized size.
//!
//! Layer: test harness.
//! - **Owns.** Bounded statuses and Export requests of every signal drawn from bytes, the reference
//!   outcome of a status read straight from the declaration, and the reference request of each
//!   record.
//! - **Depends on.** The production status classification and request division, the declared
//!   status table, the OTLP protocol messages and Bolero.
//! - **Must not know.** Export transport, retries, the host's retained requests or graph routing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the refusal harness declared above")
)]

use std::{mem::size_of, num::NonZeroUsize};

use nervix_connector::EmitterRecordId;
use nervix_models::{ConnectorOutcome, ExternalResponseCode, OTEL_EXPORT_STATUS_CODES};
use otel_tonic::Code as GrpcCode;
use reqwest::StatusCode;

use super::{refusal::OtlpStatus, *};

/// The bytes one draw reads its values from, a byte at a time and from the start again once it
/// runs out, so that every input draws a complete value.
struct Draw<'input> {
    input: &'input [u8],
    position: usize,
}

impl<'input> Draw<'input> {
    fn new(input: &'input [u8]) -> Self {
        Self { input, position: 0 }
    }

    fn byte(&mut self) -> u8 {
        let Some(byte) = self.input.get(self.position % self.input.len().max(1)) else {
            return 0;
        };
        self.position = self
            .position
            .checked_add(1)
            .assured("a draw reads far fewer bytes than usize counts");
        *byte
    }

    fn u64(&mut self) -> u64 {
        let mut bytes = [0; 8];
        for byte in &mut bytes {
            *byte = self.byte();
        }
        u64::from_le_bytes(bytes)
    }

    /// Text of at most eight characters, each a letter or digit the draw selects.
    fn text(&mut self) -> String {
        const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
        let length = usize::from(self.byte() % 9);
        let mut text = String::with_capacity(length);
        for _ in 0..length {
            let index = usize::from(self.byte()) % ALPHABET.len();
            text.push(char::from(ALPHABET[index]));
        }
        text
    }

    fn bytes(&mut self, length: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(length);
        for _ in 0..length {
            bytes.push(self.byte());
        }
        bytes
    }
}

/// A status drawn from `draw`: an HTTP status from 100 to 599, or a gRPC status code from 0 to 16.
fn drawn_status(draw: &mut Draw<'_>) -> OtlpStatus {
    if draw.byte().is_multiple_of(2) {
        let offset = u16::from_le_bytes([draw.byte(), draw.byte()]) % 500;
        let status = StatusCode::from_u16(100 + offset)
            .assured("every number from 100 to 599 is an HTTP status");
        OtlpStatus::Http(status)
    } else {
        OtlpStatus::Grpc(GrpcCode::from_i32(i32::from(draw.byte() % 17)))
    }
}

/// The number the transport carries `status` as: an HTTP status's three digits, or a gRPC status
/// code's decimal number.
fn reference_number(status: OtlpStatus) -> u32 {
    match status {
        OtlpStatus::Http(status) => u32::from(status.as_u16()),
        OtlpStatus::Grpc(code) => {
            u32::try_from(i32::from(code)).assured("gRPC status codes run from 0 to 16")
        }
    }
}

/// What the OTEL emitters say of `status`, read straight from their declaration, and for a status
/// they name nowhere, the documented rule: a transient failure for an HTTP server error and a
/// misconfiguration otherwise.
fn reference_outcome(status: OtlpStatus) -> ConnectorOutcome {
    let number = reference_number(status);
    let mut declared = Vec::new();
    for row in OTEL_EXPORT_STATUS_CODES.outcomes {
        if row.answer == ExternalResponseCode::Number(number) {
            declared.push(row.outcome);
        }
    }
    match declared.as_slice() {
        [outcome] => *outcome,
        [] => match status {
            OtlpStatus::Http(status) if (500..=599).contains(&status.as_u16()) => {
                ConnectorOutcome::Transient
            }
            OtlpStatus::Http(_) | OtlpStatus::Grpc(_) => ConnectorOutcome::Misconfiguration,
        },
        _ => panic!("status {number} is declared more than once"),
    }
}

#[test]
fn bolero_otlp_statuses_keep_their_declared_outcome_and_external_code() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(3)
        .for_each(|input: &[u8]| {
            let status = drawn_status(&mut Draw::new(input));
            assert_eq!(status.outcome(), reference_outcome(status), "{status}");
            let code = status
                .external_code()
                .assured("a status's number is never empty text");
            let read_back = code
                .as_str()
                .parse::<u32>()
                .assured("an OTLP status's external code is its decimal number");
            assert_eq!(read_back, reference_number(status), "{status}");
            assert_eq!(
                status.is_too_large(),
                status == OtlpStatus::Http(StatusCode::PAYLOAD_TOO_LARGE),
                "{status}"
            );
        });
}

/// The resource and scope every drawn request carries.
fn drawn_resource_and_scope(draw: &mut Draw<'_>) -> (Resource, InstrumentationScope) {
    let resource = Resource {
        attributes: vec![KeyValue {
            key: "service.name".to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(draw.text())),
            }),
        }],
        dropped_attributes_count: 0,
        entity_refs: Vec::new(),
    };
    let scope = InstrumentationScope {
        name: draw.text(),
        version: draw.text(),
        attributes: Vec::new(),
        dropped_attributes_count: 0,
    };
    (resource, scope)
}

fn drawn_log_record(draw: &mut Draw<'_>, seq: i64) -> LogRecord {
    LogRecord {
        time_unix_nano: draw.u64(),
        observed_time_unix_nano: draw.u64(),
        severity_number: i32::from(draw.byte() % 25),
        body: Some(AnyValue {
            value: Some(any_value::Value::StringValue(draw.text())),
        }),
        attributes: vec![KeyValue {
            key: "seq".to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::IntValue(seq)),
            }),
        }],
        ..LogRecord::default()
    }
}

fn drawn_span(draw: &mut Draw<'_>) -> Span {
    Span {
        trace_id: draw.bytes(16),
        span_id: draw.bytes(8),
        name: draw.text(),
        start_time_unix_nano: draw.u64(),
        end_time_unix_nano: draw.u64(),
        ..Span::default()
    }
}

fn drawn_number_point(draw: &mut Draw<'_>, seq: i64) -> NumberDataPoint {
    NumberDataPoint {
        time_unix_nano: draw.u64(),
        value: Some(number_data_point::Value::AsInt(seq)),
        ..NumberDataPoint::default()
    }
}

fn drawn_histogram_point(draw: &mut Draw<'_>) -> HistogramDataPoint {
    HistogramDataPoint {
        time_unix_nano: draw.u64(),
        count: u64::from(draw.byte()),
        bucket_counts: vec![u64::from(draw.byte()), u64::from(draw.byte())],
        explicit_bounds: vec![1.5],
        ..HistogramDataPoint::default()
    }
}

/// The metric data of `kind` holding `points` records drawn from `draw`.
fn drawn_metric_data(draw: &mut Draw<'_>, kind: u8, points: usize) -> Vec<metric::Data> {
    let mut data = Vec::with_capacity(points);
    for seq in 0..points {
        let seq = i64::try_from(seq).assured("a drawn request carries at most eight records");
        data.push(match kind % 3 {
            0 => metric::Data::Gauge(Gauge {
                data_points: vec![drawn_number_point(draw, seq)],
            }),
            1 => metric::Data::Sum(Sum {
                data_points: vec![drawn_number_point(draw, seq)],
                aggregation_temporality: 1,
                is_monotonic: true,
            }),
            _ => metric::Data::Histogram(Histogram {
                data_points: vec![drawn_histogram_point(draw)],
                aggregation_temporality: 2,
            }),
        });
    }
    data
}

/// The metric data `parts` hold together, one point each, as one container.
fn joined_metric_data(parts: Vec<metric::Data>) -> metric::Data {
    let mut joined: Option<metric::Data> = None;
    for part in parts {
        joined = Some(match (joined, part) {
            (None, part) => part,
            (Some(metric::Data::Gauge(mut gauge)), metric::Data::Gauge(part)) => {
                gauge.data_points.extend(part.data_points);
                metric::Data::Gauge(gauge)
            }
            (Some(metric::Data::Sum(mut sum)), metric::Data::Sum(part)) => {
                sum.data_points.extend(part.data_points);
                metric::Data::Sum(sum)
            }
            (Some(metric::Data::Histogram(mut histogram)), metric::Data::Histogram(part)) => {
                histogram.data_points.extend(part.data_points);
                metric::Data::Histogram(histogram)
            }
            (joined, part) => panic!("one drawn metric mixes {joined:?} and {part:?}"),
        });
    }
    joined.assured("a drawn request carries at least two records")
}

/// A drawn Export request of the signal `draw` selects, carrying two to eight records under one
/// resource and one scope, and, for each record, the Export request that carries it alone.
struct DrawnRequest {
    service: OtelExportService,
    request: Vec<u8>,
    alone: Vec<Vec<u8>>,
}

fn drawn_request(draw: &mut Draw<'_>) -> DrawnRequest {
    let signal = draw.byte();
    let records = 2 + usize::from(draw.byte() % 7);
    let (resource, scope) = drawn_resource_and_scope(draw);
    match signal % 3 {
        0 => {
            let mut log_records = Vec::with_capacity(records);
            for seq in 0..records {
                let seq = i64::try_from(seq).assured("a drawn request carries at most eight");
                log_records.push(drawn_log_record(draw, seq));
            }
            let request = |log_records: Vec<LogRecord>| ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    resource: Some(resource.clone()),
                    scope_logs: vec![ScopeLogs {
                        scope: Some(scope.clone()),
                        log_records,
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            };
            let mut alone = Vec::with_capacity(records);
            for record in &log_records {
                alone.push(request(vec![record.clone()]).encode_to_vec());
            }
            DrawnRequest {
                service: OtelExportService::Logs,
                request: request(log_records).encode_to_vec(),
                alone,
            }
        }
        1 => {
            let mut spans = Vec::with_capacity(records);
            for _ in 0..records {
                spans.push(drawn_span(draw));
            }
            let request = |spans: Vec<Span>| ExportTraceServiceRequest {
                resource_spans: vec![ResourceSpans {
                    resource: Some(resource.clone()),
                    scope_spans: vec![ScopeSpans {
                        scope: Some(scope.clone()),
                        spans,
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            };
            let mut alone = Vec::with_capacity(records);
            for span in &spans {
                alone.push(request(vec![span.clone()]).encode_to_vec());
            }
            DrawnRequest {
                service: OtelExportService::Traces,
                request: request(spans).encode_to_vec(),
                alone,
            }
        }
        _ => {
            let kind = draw.byte();
            let name = draw.text();
            let unit = draw.text();
            let points = drawn_metric_data(draw, kind, records);
            let request = |data: metric::Data| ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    resource: Some(resource.clone()),
                    scope_metrics: vec![ScopeMetrics {
                        scope: Some(scope.clone()),
                        metrics: vec![Metric {
                            name: name.clone(),
                            description: String::new(),
                            unit: unit.clone(),
                            metadata: Vec::new(),
                            data: Some(data),
                        }],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            };
            let mut alone = Vec::with_capacity(records);
            for point in &points {
                alone.push(request(point.clone()).encode_to_vec());
            }
            DrawnRequest {
                service: OtelExportService::Metrics,
                request: request(joined_metric_data(points)).encode_to_vec(),
                alone,
            }
        }
    }
}

#[test]
fn bolero_a_divided_export_request_keeps_each_record_with_its_resource_and_scope() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .for_each(|input: &[u8]| {
            let mut draw = Draw::new(input);
            let drawn = drawn_request(&mut draw);
            let id = EmitterRecordId::new(usize::from(draw.byte()));

            let division = drawn.service.divide(id, &drawn.request, None);

            assert_eq!(division.id, id);
            assert_eq!(
                division.parts.len(),
                drawn.alone.len(),
                "one part for each record, in order"
            );
            for (index, (part, alone)) in division.parts.iter().zip(&drawn.alone).enumerate() {
                assert_eq!(part.members, NonZeroUsize::MIN, "part {index}");
                assert_eq!(
                    &part.body, alone,
                    "part {index} carries its record alone, exactly as the request carried it"
                );
            }

            assert_export_storage(&mut draw);
        });
}

fn assert_export_storage(draw: &mut Draw<'_>) {
    let text = draw.text();
    let text_bytes = text.capacity();
    let mut values = Vec::with_capacity(usize::from(draw.byte() % 8) + 1);
    values.push(AnyValue {
        value: Some(any_value::Value::StringValue(text)),
    });
    let array_bytes = values.capacity() * size_of::<AnyValue>();
    let records = vec![LogRecord {
        body: Some(AnyValue {
            value: Some(any_value::Value::ArrayValue(ArrayValue { values })),
        }),
        ..LogRecord::default()
    }];
    let record_bytes = records.capacity() * size_of::<LogRecord>();
    let scopes = vec![ScopeLogs {
        log_records: records,
        ..ScopeLogs::default()
    }];
    let scope_bytes = scopes.capacity() * size_of::<ScopeLogs>();
    let resources = vec![ResourceLogs {
        scope_logs: scopes,
        ..ResourceLogs::default()
    }];
    let resource_bytes = resources.capacity() * size_of::<ResourceLogs>();
    let export = OtelExportRequest::Logs(ExportLogsServiceRequest {
        resource_logs: resources,
    });

    assert_eq!(
        export.allocated_bytes(),
        resource_bytes + scope_bytes + record_bytes + array_bytes + text_bytes
    );
}
