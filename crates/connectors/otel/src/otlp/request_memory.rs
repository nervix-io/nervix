//! Allocations owned by an export while the connector prepares it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The held-byte charge and measurement of OTLP request allocations, and the lines in
//!   which the emitter's measured buffers count.
//! - **Depends on.** The export's protobuf storage and the host's held-memory handle.
//! - **Must not know.** The graph, its memory limits or the delivery decision.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "measures storage the export request owns")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{EmitterHost, HeldBytes, HeldLine};
use nervix_models::{OTEL_EXPORT_REQUEST, OTEL_EXPORT_RESPONSE};
use opentelemetry_proto::tonic::metrics::v1::Exemplar;

use super::{
    AnyValue, HistogramDataPoint, InstrumentationScope, KeyValue, LogRecord, Metric,
    NumberDataPoint, OtelExportRequest, Resource, Span, any_value, metric,
};

/// Where the emitter counts each buffer its entity declares as measured.
#[derive(Debug, Clone, Default)]
pub(super) struct ExportMemory {
    pub(super) request: Option<HeldLine>,
    pub(super) response: Option<HeldLine>,
}

impl ExportMemory {
    pub(super) fn of(host: &EmitterHost) -> Self {
        Self {
            request: host.held_buffer_line(OTEL_EXPORT_REQUEST),
            response: host.held_buffer_line(OTEL_EXPORT_RESPONSE),
        }
    }
}

pub(super) struct RequestMemory(Option<HeldBytes>);

impl RequestMemory {
    pub(super) fn new(line: Option<&HeldLine>) -> Self {
        Self(line.map(|line| line.hold(0)))
    }

    pub(super) fn add(&mut self, bytes: usize) {
        if let Some(held) = self.0.as_mut() {
            let bytes = u64::try_from(bytes).assured("the request's allocations fit u64");
            let total = held
                .bytes()
                .checked_add(bytes)
                .assured("the request's distinct live allocations fit u64");
            held.resize(total);
        }
    }

    pub(super) fn split_off(&mut self, bytes: usize) -> Option<HeldBytes> {
        let bytes = u64::try_from(bytes).assured("the request body allocation fits u64");
        self.0.as_mut().map(|held| held.split_off(bytes))
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the iterators walk byte counts and owned protobuf fields to measure storage"
    )
)]
fn sum(bytes: impl IntoIterator<Item = usize>) -> usize {
    bytes
        .into_iter()
        .try_fold(0_usize, usize::checked_add)
        .assured("the distinct live allocations fit the process address space")
}

pub(super) fn slots<T>(values: &Vec<T>) -> usize {
    values
        .capacity()
        .checked_mul(std::mem::size_of::<T>())
        .assured("the allocated capacity of a live vector fits usize")
}

fn elements<T>(values: &Vec<T>, owned: impl Fn(&T) -> usize) -> usize {
    sum(std::iter::once(slots(values)).chain(values.iter().map(owned)))
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "each supplied callback reads the capacity of owned protobuf storage"
    )
)]
fn optional<T>(value: &Option<T>, owned: impl FnOnce(&T) -> usize) -> usize {
    match value {
        Some(value) => owned(value),
        None => 0,
    }
}

fn value_bytes(value: &AnyValue) -> usize {
    match value.value.as_ref() {
        Some(any_value::Value::StringValue(value)) => value.capacity(),
        Some(any_value::Value::BytesValue(value)) => value.capacity(),
        Some(any_value::Value::ArrayValue(value)) => elements(&value.values, value_bytes),
        Some(any_value::Value::KvlistValue(value)) => attributes(&value.values),
        Some(
            any_value::Value::BoolValue(_)
            | any_value::Value::IntValue(_)
            | any_value::Value::DoubleValue(_),
        )
        | None => 0,
    }
}

fn attributes(values: &Vec<KeyValue>) -> usize {
    elements(values, |value| {
        sum([value.key.capacity(), optional(&value.value, value_bytes)])
    })
}

fn resource_bytes(resource: &Resource) -> usize {
    // The export builds its resource from declared attributes and leaves entity references empty.
    sum([
        attributes(&resource.attributes),
        slots(&resource.entity_refs),
    ])
}

fn scope_bytes(scope: &InstrumentationScope) -> usize {
    sum([
        scope.name.capacity(),
        scope.version.capacity(),
        attributes(&scope.attributes),
    ])
}

pub(super) fn log_bytes(log: &LogRecord) -> usize {
    sum([
        log.severity_text.capacity(),
        log.event_name.capacity(),
        log.trace_id.capacity(),
        log.span_id.capacity(),
        optional(&log.body, value_bytes),
        attributes(&log.attributes),
    ])
}

pub(super) fn span_bytes(span: &Span) -> usize {
    sum([
        span.trace_id.capacity(),
        span.span_id.capacity(),
        span.parent_span_id.capacity(),
        span.trace_state.capacity(),
        span.name.capacity(),
        attributes(&span.attributes),
        elements(&span.events, |event| {
            sum([event.name.capacity(), attributes(&event.attributes)])
        }),
        elements(&span.links, |link| {
            sum([
                link.trace_id.capacity(),
                link.span_id.capacity(),
                link.trace_state.capacity(),
                attributes(&link.attributes),
            ])
        }),
        optional(&span.status, |status| status.message.capacity()),
    ])
}

fn exemplar_bytes(exemplar: &Exemplar) -> usize {
    sum([
        attributes(&exemplar.filtered_attributes),
        exemplar.span_id.capacity(),
        exemplar.trace_id.capacity(),
    ])
}

pub(super) fn number_bytes(point: &NumberDataPoint) -> usize {
    sum([
        attributes(&point.attributes),
        elements(&point.exemplars, exemplar_bytes),
    ])
}

pub(super) fn histogram_bytes(point: &HistogramDataPoint) -> usize {
    sum([
        attributes(&point.attributes),
        elements(&point.exemplars, exemplar_bytes),
        slots(&point.bucket_counts),
        slots(&point.explicit_bounds),
    ])
}

fn metric_header(metric: &Metric) -> usize {
    sum([
        metric.name.capacity(),
        metric.description.capacity(),
        metric.unit.capacity(),
        attributes(&metric.metadata),
    ])
}

fn metric_data(metric: &Metric) -> usize {
    let bytes = match metric
        .data
        .as_ref()
        .assured("the emitter constructs metric data before division")
    {
        metric::Data::Gauge(gauge) => Some(elements(&gauge.data_points, number_bytes)),
        metric::Data::Sum(counter) => Some(elements(&counter.data_points, number_bytes)),
        metric::Data::Histogram(histogram) => {
            Some(elements(&histogram.data_points, histogram_bytes))
        }
        metric::Data::ExponentialHistogram(_) | metric::Data::Summary(_) => None,
    };
    bytes.assured("the exporter prepares only gauge, sum and histogram data")
}

impl OtelExportRequest {
    /// Count an independent request while its owner holds it.
    pub(super) fn hold_allocations(&self, line: Option<&HeldLine>) -> Option<HeldBytes> {
        let line = line?;
        let bytes =
            u64::try_from(self.allocated_bytes()).assured("the export's live allocations fit u64");
        Some(line.hold(bytes))
    }

    /// The exported structure around the records, which the builder adds after the rows.
    pub(super) fn envelope_bytes(&self) -> usize {
        match self {
            Self::Logs(request) => elements(&request.resource_logs, |resource| {
                sum([
                    resource.schema_url.capacity(),
                    optional(&resource.resource, resource_bytes),
                    elements(&resource.scope_logs, |scope| {
                        sum([
                            scope.schema_url.capacity(),
                            optional(&scope.scope, scope_bytes),
                        ])
                    }),
                ])
            }),
            Self::Traces(request) => elements(&request.resource_spans, |resource| {
                sum([
                    resource.schema_url.capacity(),
                    optional(&resource.resource, resource_bytes),
                    elements(&resource.scope_spans, |scope| {
                        sum([
                            scope.schema_url.capacity(),
                            optional(&scope.scope, scope_bytes),
                        ])
                    }),
                ])
            }),
            Self::Metrics(request) => elements(&request.resource_metrics, |resource| {
                sum([
                    resource.schema_url.capacity(),
                    optional(&resource.resource, resource_bytes),
                    elements(&resource.scope_metrics, |scope| {
                        sum([
                            scope.schema_url.capacity(),
                            optional(&scope.scope, scope_bytes),
                            elements(&scope.metrics, metric_header),
                        ])
                    }),
                ])
            }),
        }
    }

    /// A divided request owns independent copies of its exported rows and its envelope.
    pub(super) fn allocated_bytes(&self) -> usize {
        let rows: usize = match self {
            Self::Logs(request) => sum(request.resource_logs.iter().flat_map(|resource| {
                resource
                    .scope_logs
                    .iter()
                    .map(|scope| elements(&scope.log_records, log_bytes))
            })),
            Self::Traces(request) => sum(request.resource_spans.iter().flat_map(|resource| {
                resource
                    .scope_spans
                    .iter()
                    .map(|scope| elements(&scope.spans, span_bytes))
            })),
            Self::Metrics(request) => sum(request.resource_metrics.iter().flat_map(|resource| {
                resource
                    .scope_metrics
                    .iter()
                    .flat_map(|scope| scope.metrics.iter().map(metric_data))
            })),
        };
        sum([self.envelope_bytes(), rows])
    }
}
