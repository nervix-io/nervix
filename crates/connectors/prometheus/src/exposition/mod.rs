//! The `PROMETHEUS EXPOSITION EMITTER` connector owner.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The emitter's bounded series map (`HashMap<Vec<String>, SeriesHandle>`), lock-free
//!   snapshot publication via `nervix_primitives::publication::ArcSwap`, per-emitter `Collector`
//!   registration into the endpoint's `prometheus::Registry` with drop-guard unregistration, and
//!   per-row Arrow value/label decoding and validation.
//! - **Depends on.** The connector contract, vocabulary values, Arrow arrays, `nervix-approx-into`,
//!   `nervix-primitives`, and the `prometheus` crate.
//! - **Must not know.** Models or Plexus, HTTP endpoint routing, graph planning, registry state,
//!   or other connectors.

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

use std::{fmt, num::NonZeroU64};

use ahash::HashMap;
use arrow_array::{
    Array as _, ArrayRef, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch,
    StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::DataType;
use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_connector::{
    ConnectorDeclarations, ConnectorDefinedNames, EmitterConnector, EmitterFinish,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterLifecycleStep, EmitterOpenError,
    EmitterRecordPosition, EmitterStartResult, MappedEmitterRows, PerRecordOutcome,
    RejectedEmitterMember, RowEmitter,
};
use nervix_connector_prometheus_declarations::{EXPOSITION_VALUE_FIELD, PrometheusDeclarations};
use nervix_models::{
    DomainName, EmitterEntityKind, EmitterName, FieldPath, PROMETHEUS_DOMAIN_LABEL,
    PROMETHEUS_EMITTER_LABEL, PROMETHEUS_HISTOGRAM_BUCKET_LABEL, PrometheusEmitterEntity,
    PrometheusExpositionMetric, PrometheusLabelName, PrometheusMetricKind, Timestamp,
};
use nervix_primitives::{publication::ArcSwap, sync::StdArc, time::Instant};
use prometheus::{
    Counter, Gauge, Histogram, HistogramOpts, IntCounter, Opts, Registry,
    core::{Collector, Desc, Metric as _},
    proto::{MetricFamily, MetricType},
};

/// One projected label column read by a [`PrometheusExpositionEmitter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrometheusExpositionLabelColumn {
    pub name: PrometheusLabelName,
    pub column: usize,
}

/// The host-decided plan a [`PrometheusExpositionEmitter`] opens from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrometheusExpositionEmitterPlan {
    pub domain: DomainName,
    pub emitter: EmitterName,
    pub metric: PrometheusExpositionMetric,
    pub max_series: NonZeroU64,
    pub value_column: usize,
    pub label_columns: Vec<PrometheusExpositionLabelColumn>,
}

/// A single-series Prometheus handle owned by the emitter task and shared in read-only snapshots.
#[derive(Clone)]
enum SeriesHandle {
    IntCounter(IntCounter),
    FloatCounter(Counter),
    Gauge(Gauge),
    Histogram(Histogram),
}

impl SeriesHandle {
    fn metric(&self) -> prometheus::proto::Metric {
        match self {
            Self::IntCounter(counter) => counter.metric(),
            Self::FloatCounter(counter) => counter.metric(),
            Self::Gauge(gauge) => gauge.metric(),
            Self::Histogram(histogram) => histogram.metric(),
        }
    }
}

/// The parsed numeric value of one row, ready to apply to a counter, gauge, or histogram series.
#[derive(Debug, Clone, Copy)]
enum RowValue {
    UnsignedCounter(u64),
    FloatCounter(f64),
    Gauge(f64),
    Histogram(f64),
}

struct ExpositionCollectorState {
    desc: Desc,
    metric_name: String,
    help: Option<String>,
    metric_type: MetricType,
    snapshot: ArcSwap<Vec<SeriesHandle>>,
}

#[derive(Clone)]
struct ExpositionCollector(StdArc<ExpositionCollectorState>);

impl ExpositionCollector {
    fn new(plan: &PrometheusExpositionEmitterPlan) -> Result<Self, Report<EmitterOpenError>> {
        let connector = PrometheusExpositionEmitter::KIND.connector().keyword();
        if matches!(plan.metric.kind, PrometheusMetricKind::Histogram { .. })
            && plan
                .label_columns
                .iter()
                .any(|label| label.name.as_str() == PROMETHEUS_HISTOGRAM_BUCKET_LABEL)
        {
            return Err(
                Report::new(EmitterOpenError::InvalidConfiguration { connector }).attach_printable(
                    format!(
                        "Prometheus histogram label name '{PROMETHEUS_HISTOGRAM_BUCKET_LABEL}' is \
                         reserved for bucket upper bounds"
                    ),
                ),
            );
        }
        let desc_help = plan
            .metric
            .help
            .as_deref()
            .unwrap_or(plan.metric.name.as_str())
            .to_owned();
        let variable_labels = plan
            .label_columns
            .iter()
            .map(|label| label.name.as_str().to_owned())
            .collect::<Vec<_>>();
        let const_labels = Opts::new(plan.metric.name.as_str(), desc_help.as_str())
            .const_label(PROMETHEUS_DOMAIN_LABEL, plan.domain.as_str())
            .const_label(PROMETHEUS_EMITTER_LABEL, plan.emitter.as_str())
            .const_labels;
        let desc = Desc::new(
            plan.metric.name.as_str().to_owned(),
            desc_help,
            variable_labels,
            const_labels,
        )
        .change_context(EmitterOpenError::InvalidConfiguration { connector })?;
        let metric_type = match &plan.metric.kind {
            PrometheusMetricKind::Counter => MetricType::COUNTER,
            PrometheusMetricKind::Gauge => MetricType::GAUGE,
            PrometheusMetricKind::Histogram { .. } => MetricType::HISTOGRAM,
        };
        Ok(Self(StdArc::new(ExpositionCollectorState {
            desc,
            metric_name: plan.metric.name.as_str().to_owned(),
            help: plan.metric.help.clone(),
            metric_type,
            snapshot: ArcSwap::from_pointee(Vec::new()),
        })))
    }

    fn publish(&self, snapshot: StdArc<Vec<SeriesHandle>>) {
        self.0.snapshot.store(snapshot);
    }

    fn clear(&self) {
        self.0.snapshot.store(StdArc::new(Vec::new()));
    }
}

impl Collector for ExpositionCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.0.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let snapshot = self.0.snapshot.load();
        if snapshot.is_empty() {
            return Vec::new();
        }
        let mut family = MetricFamily::default();
        family.set_name(self.0.metric_name.clone());
        if let Some(help) = &self.0.help {
            family.set_help(help.clone());
        }
        family.set_field_type(self.0.metric_type);
        family.set_metric(snapshot.iter().map(SeriesHandle::metric).collect());
        vec![family]
    }
}

/// Unregisters the emitter's collector from the endpoint registry when closed or dropped.
struct CollectorRegistrationGuard {
    registry: StdArc<Registry>,
    collector: ExpositionCollector,
}

impl Drop for CollectorRegistrationGuard {
    fn drop(&mut self) {
        self.collector.clear();
        self.registry
            .unregister(Box::new(self.collector.clone()))
            .assured(
                "a Prometheus exposition emitter unregisters the collector it registered once",
            );
    }
}

/// Emitter owner for `PROMETHEUS EXPOSITION EMITTER`.
pub struct PrometheusExpositionEmitter {
    plan: PrometheusExpositionEmitterPlan,
    collector: ExpositionCollector,
    registration: Option<CollectorRegistrationGuard>,
    series: HashMap<Vec<String>, SeriesHandle>,
    snapshot_handles: Vec<SeriesHandle>,
    value_field_path: FieldPath,
    label_field_paths: Vec<FieldPath>,
}

fn field_path(key: &str) -> FieldPath {
    let connector = PrometheusExpositionEmitter::KIND.connector().keyword();
    let mut path = format!("{connector}.{key}");
    path.get_mut(..connector.len())
        .assured("the path starts with the connector keyword as written above")
        .make_ascii_lowercase();
    FieldPath::new(path)
}

impl PrometheusExpositionEmitter {
    /// Opens an exposition emitter registered directly into `registry` without requiring a full
    /// host handle; used by unit, Bolero, and Shuttle checks of the production owner.
    pub(crate) fn open_with_registry(
        plan: PrometheusExpositionEmitterPlan,
        registry: StdArc<Registry>,
    ) -> EmitterStartResult<Self> {
        let connector = PrometheusExpositionEmitter::KIND.connector().keyword();
        let collector = ExpositionCollector::new(&plan)?;
        registry
            .register(Box::new(collector.clone()))
            .change_context(EmitterOpenError::Initialize { connector })?;
        let value_key = EXPOSITION_VALUE_FIELD.key;
        let value_field_path = field_path(value_key);
        let label_field_paths = plan
            .label_columns
            .iter()
            .map(|label| field_path(label.name.as_str()))
            .collect();
        Ok(Self {
            plan,
            collector: collector.clone(),
            registration: Some(CollectorRegistrationGuard {
                registry,
                collector,
            }),
            series: HashMap::default(),
            snapshot_handles: Vec::new(),
            value_field_path,
            label_field_paths,
        })
    }

    fn build_series_handle(&self, label_values: &[String], initial: RowValue) -> SeriesHandle {
        let desc_help = self
            .plan
            .metric
            .help
            .as_deref()
            .unwrap_or(self.plan.metric.name.as_str())
            .to_owned();
        let mut opts = Opts::new(self.plan.metric.name.as_str().to_owned(), desc_help)
            .const_label(PROMETHEUS_DOMAIN_LABEL, self.plan.domain.as_str())
            .const_label(PROMETHEUS_EMITTER_LABEL, self.plan.emitter.as_str());
        for (column, value) in self.plan.label_columns.iter().zip(label_values) {
            opts = opts.const_label(column.name.as_str(), value.as_str());
        }
        match initial {
            RowValue::UnsignedCounter(delta) => {
                let counter = IntCounter::with_opts(opts)
                    .assured("validated metric and label names build an IntCounter");
                counter.inc_by(delta);
                SeriesHandle::IntCounter(counter)
            }
            RowValue::FloatCounter(delta) => {
                let counter = Counter::with_opts(opts)
                    .assured("validated metric and label names build a Counter");
                counter.inc_by(delta);
                SeriesHandle::FloatCounter(counter)
            }
            RowValue::Gauge(value) => {
                let gauge = Gauge::with_opts(opts)
                    .assured("validated metric and label names build a Gauge");
                gauge.set(value);
                SeriesHandle::Gauge(gauge)
            }
            RowValue::Histogram(observation) => {
                let buckets = match &self.plan.metric.kind {
                    PrometheusMetricKind::Histogram { buckets } => Some(buckets),
                    PrometheusMetricKind::Counter | PrometheusMetricKind::Gauge => None,
                }
                .verified("RowValue::Histogram is only extracted for Histogram plans");
                let histogram_opts = HistogramOpts::from(opts).buckets(buckets.to_f64_vec());
                let histogram = Histogram::with_opts(histogram_opts)
                    .assured("validated metric, labels, and buckets build a Histogram");
                histogram.observe(observation);
                SeriesHandle::Histogram(histogram)
            }
        }
    }

    fn apply_existing(handle: &SeriesHandle, value: RowValue) {
        match (handle, value) {
            (SeriesHandle::IntCounter(counter), RowValue::UnsignedCounter(delta)) => {
                counter.inc_by(delta);
            }
            (SeriesHandle::FloatCounter(counter), RowValue::FloatCounter(delta)) => {
                counter.inc_by(delta);
            }
            (SeriesHandle::FloatCounter(counter), RowValue::UnsignedCounter(delta)) => {
                counter.inc_by(delta.approx_into());
            }
            (SeriesHandle::Gauge(gauge), RowValue::Gauge(v)) => {
                gauge.set(v);
            }
            (SeriesHandle::Histogram(histogram), RowValue::Histogram(v)) => {
                histogram.observe(v);
            }
            (
                SeriesHandle::IntCounter(_),
                RowValue::FloatCounter(_) | RowValue::Gauge(_) | RowValue::Histogram(_),
            )
            | (SeriesHandle::FloatCounter(_), RowValue::Gauge(_) | RowValue::Histogram(_))
            | (
                SeriesHandle::Gauge(_),
                RowValue::UnsignedCounter(_) | RowValue::FloatCounter(_) | RowValue::Histogram(_),
            )
            | (
                SeriesHandle::Histogram(_),
                RowValue::UnsignedCounter(_) | RowValue::FloatCounter(_) | RowValue::Gauge(_),
            ) => {}
        }
    }

    fn extract_labels(
        &self,
        batch: &RecordBatch,
        row: usize,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> Result<Vec<String>, Box<RejectedEmitterMember<EmitterRecordPosition>>> {
        let mut values = Vec::with_capacity(self.plan.label_columns.len());
        for (index, label) in self.plan.label_columns.iter().enumerate() {
            let Some(column) = batch.columns().get(label.column) else {
                return Err(Box::new(RejectedEmitterMember::invalid(
                    position,
                    occurred_at,
                    format!(
                        "{} LABELS column '{}' is missing from batch",
                        Self::KIND,
                        label.name.as_str()
                    ),
                    [self.label_field_paths[index].clone()],
                )));
            };
            if column.is_null(row) {
                return Err(Box::new(RejectedEmitterMember::invalid(
                    position,
                    occurred_at,
                    format!(
                        "{} LABELS column '{}' must not be null",
                        Self::KIND,
                        label.name.as_str()
                    ),
                    [self.label_field_paths[index].clone()],
                )));
            }
            let Some(array) = column.as_any().downcast_ref::<StringArray>() else {
                return Err(Box::new(RejectedEmitterMember::invalid(
                    position,
                    occurred_at,
                    format!(
                        "{} LABELS column '{}' requires STRING values, got {:?}",
                        Self::KIND,
                        label.name.as_str(),
                        column.data_type()
                    ),
                    [self.label_field_paths[index].clone()],
                )));
            };
            values.push(array.value(row).to_owned());
        }
        Ok(values)
    }

    fn extract_value(
        &self,
        batch: &RecordBatch,
        row: usize,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> Result<RowValue, Box<RejectedEmitterMember<EmitterRecordPosition>>> {
        let Some(column) = batch.columns().get(self.plan.value_column) else {
            return Err(Box::new(RejectedEmitterMember::invalid(
                position,
                occurred_at,
                format!("{} VALUES column 'value' is missing from batch", Self::KIND),
                [self.value_field_path.clone()],
            )));
        };
        if column.is_null(row) {
            return Err(Box::new(RejectedEmitterMember::invalid(
                position,
                occurred_at,
                format!("{} VALUES column 'value' must not be null", Self::KIND),
                [self.value_field_path.clone()],
            )));
        }
        let extracted = match &self.plan.metric.kind {
            PrometheusMetricKind::Counter => extract_counter_value(column, row),
            PrometheusMetricKind::Gauge => extract_gauge_value(column, row),
            PrometheusMetricKind::Histogram { .. } => extract_histogram_value(column, row),
        };
        match extracted {
            RowValueOutcome::Value(value) => Ok(value),
            RowValueOutcome::Invalid(reason) => Err(Box::new(RejectedEmitterMember::invalid(
                position,
                occurred_at,
                format!("{} VALUES column 'value': {reason}", Self::KIND),
                [self.value_field_path.clone()],
            ))),
        }
    }

    fn publish_row(
        &mut self,
        batch: &RecordBatch,
        row: usize,
        position: EmitterRecordPosition,
        occurred_at: Timestamp,
    ) -> Result<bool, Box<RejectedEmitterMember<EmitterRecordPosition>>> {
        let value = self.extract_value(batch, row, position, occurred_at)?;
        let labels = self.extract_labels(batch, row, position, occurred_at)?;
        if let Some(existing) = self.series.get(&labels) {
            Self::apply_existing(existing, value);
            return Ok(false);
        }
        let current_count = u64::try_from(self.series.len()).verified("series count fits in u64");
        if current_count >= self.plan.max_series.get() {
            return Err(Box::new(RejectedEmitterMember::limit(
                position,
                occurred_at,
                format!(
                    "{} exceeded MAX SERIES {}",
                    Self::KIND,
                    self.plan.max_series
                ),
            )));
        }
        let handle = self.build_series_handle(&labels, value);
        self.series.insert(labels, handle.clone());
        self.snapshot_handles.push(handle);
        Ok(true)
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn collector_clone(&self) -> impl Collector + Clone + 'static {
        self.collector.clone()
    }

    pub(crate) fn publish_batch(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> PerRecordOutcome<EmitterRecordPosition> {
        let mut outcome = PerRecordOutcome::with_capacity(rows.member_count());
        let mut added_series = false;
        for carrier in &rows.carriers {
            for &row in carrier.selected_rows {
                let position = EmitterRecordPosition {
                    batch_index: carrier.batch_index,
                    row_index: row,
                };
                match self.publish_row(carrier.batch, row, position, carrier.occurred_at) {
                    Ok(added) => {
                        added_series |= added;
                        outcome.deliver(position);
                    }
                    Err(rejected) => {
                        outcome.reject(*rejected);
                    }
                }
            }
        }
        if added_series {
            self.collector
                .publish(StdArc::new(self.snapshot_handles.clone()));
        }
        outcome
    }
}

#[derive(Debug)]
enum RowValueRejection {
    NegativeCounterIncrement,
    NonFiniteCounterValue,
    NonFiniteGaugeValue,
    NonFiniteHistogramValue,
    UnexpectedCounterType(DataType),
    UnexpectedGaugeType(DataType),
    UnexpectedHistogramType(DataType),
}

impl fmt::Display for RowValueRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NegativeCounterIncrement => f.write_str("counter increment must be non-negative"),
            Self::NonFiniteCounterValue => f.write_str("counter value must be finite"),
            Self::NonFiniteGaugeValue => f.write_str("gauge value must be finite"),
            Self::NonFiniteHistogramValue => f.write_str("histogram value must be finite"),
            Self::UnexpectedCounterType(ty) => {
                write!(f, "expected integer or F64 counter value, got {ty:?}")
            }
            Self::UnexpectedGaugeType(ty) => {
                write!(f, "expected integer or F64 gauge value, got {ty:?}")
            }
            Self::UnexpectedHistogramType(ty) => {
                write!(f, "expected integer or F64 histogram value, got {ty:?}")
            }
        }
    }
}

enum RowValueOutcome {
    Value(RowValue),
    Invalid(RowValueRejection),
}

fn read_signed_non_negative(value: i64) -> RowValueOutcome {
    match u64::try_from(value) {
        Ok(unsigned) => RowValueOutcome::Value(RowValue::UnsignedCounter(unsigned)),
        Err(_) => RowValueOutcome::Invalid(RowValueRejection::NegativeCounterIncrement),
    }
}

fn extract_counter_value(column: &ArrayRef, row: usize) -> RowValueOutcome {
    match column.data_type() {
        DataType::Int8 => {
            let v = column
                .as_any()
                .downcast_ref::<Int8Array>()
                .verified("data type narrowed to Int8")
                .value(row);
            read_signed_non_negative(i64::from(v))
        }
        DataType::Int16 => {
            let v = column
                .as_any()
                .downcast_ref::<Int16Array>()
                .verified("data type narrowed to Int16")
                .value(row);
            read_signed_non_negative(i64::from(v))
        }
        DataType::Int32 => {
            let v = column
                .as_any()
                .downcast_ref::<Int32Array>()
                .verified("data type narrowed to Int32")
                .value(row);
            read_signed_non_negative(i64::from(v))
        }
        DataType::Int64 => {
            let v = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .verified("data type narrowed to Int64")
                .value(row);
            read_signed_non_negative(v)
        }
        DataType::UInt8 => RowValueOutcome::Value(RowValue::UnsignedCounter(u64::from(
            column
                .as_any()
                .downcast_ref::<UInt8Array>()
                .verified("data type narrowed to UInt8")
                .value(row),
        ))),
        DataType::UInt16 => RowValueOutcome::Value(RowValue::UnsignedCounter(u64::from(
            column
                .as_any()
                .downcast_ref::<UInt16Array>()
                .verified("data type narrowed to UInt16")
                .value(row),
        ))),
        DataType::UInt32 => RowValueOutcome::Value(RowValue::UnsignedCounter(u64::from(
            column
                .as_any()
                .downcast_ref::<UInt32Array>()
                .verified("data type narrowed to UInt32")
                .value(row),
        ))),
        DataType::UInt64 => RowValueOutcome::Value(RowValue::UnsignedCounter(
            column
                .as_any()
                .downcast_ref::<UInt64Array>()
                .verified("data type narrowed to UInt64")
                .value(row),
        )),
        DataType::Float64 => {
            let v = column
                .as_any()
                .downcast_ref::<Float64Array>()
                .verified("data type narrowed to Float64")
                .value(row);
            if !v.is_finite() {
                return RowValueOutcome::Invalid(RowValueRejection::NonFiniteCounterValue);
            }
            if v < 0.0 {
                return RowValueOutcome::Invalid(RowValueRejection::NegativeCounterIncrement);
            }
            RowValueOutcome::Value(RowValue::FloatCounter(v))
        }
        ty => RowValueOutcome::Invalid(RowValueRejection::UnexpectedCounterType(ty.clone())),
    }
}

enum FiniteF64Outcome {
    Value(f64),
    NonFinite,
    UnexpectedType(DataType),
}

fn extract_finite_f64(column: &ArrayRef, row: usize) -> FiniteF64Outcome {
    let value = match column.data_type() {
        DataType::Int8 => f64::from(
            column
                .as_any()
                .downcast_ref::<Int8Array>()
                .verified("data type narrowed to Int8")
                .value(row),
        ),
        DataType::Int16 => f64::from(
            column
                .as_any()
                .downcast_ref::<Int16Array>()
                .verified("data type narrowed to Int16")
                .value(row),
        ),
        DataType::Int32 => f64::from(
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .verified("data type narrowed to Int32")
                .value(row),
        ),
        DataType::Int64 => column
            .as_any()
            .downcast_ref::<Int64Array>()
            .verified("data type narrowed to Int64")
            .value(row)
            .approx_into(),
        DataType::UInt8 => f64::from(
            column
                .as_any()
                .downcast_ref::<UInt8Array>()
                .verified("data type narrowed to UInt8")
                .value(row),
        ),
        DataType::UInt16 => f64::from(
            column
                .as_any()
                .downcast_ref::<UInt16Array>()
                .verified("data type narrowed to UInt16")
                .value(row),
        ),
        DataType::UInt32 => f64::from(
            column
                .as_any()
                .downcast_ref::<UInt32Array>()
                .verified("data type narrowed to UInt32")
                .value(row),
        ),
        DataType::UInt64 => column
            .as_any()
            .downcast_ref::<UInt64Array>()
            .verified("data type narrowed to UInt64")
            .value(row)
            .approx_into(),
        DataType::Float64 => {
            let v = column
                .as_any()
                .downcast_ref::<Float64Array>()
                .verified("data type narrowed to Float64")
                .value(row);
            if !v.is_finite() {
                return FiniteF64Outcome::NonFinite;
            }
            v
        }
        ty => return FiniteF64Outcome::UnexpectedType(ty.clone()),
    };
    FiniteF64Outcome::Value(value)
}

fn extract_gauge_value(column: &ArrayRef, row: usize) -> RowValueOutcome {
    match extract_finite_f64(column, row) {
        FiniteF64Outcome::Value(value) => RowValueOutcome::Value(RowValue::Gauge(value)),
        FiniteF64Outcome::NonFinite => {
            RowValueOutcome::Invalid(RowValueRejection::NonFiniteGaugeValue)
        }
        FiniteF64Outcome::UnexpectedType(ty) => {
            RowValueOutcome::Invalid(RowValueRejection::UnexpectedGaugeType(ty))
        }
    }
}

fn extract_histogram_value(column: &ArrayRef, row: usize) -> RowValueOutcome {
    match extract_finite_f64(column, row) {
        FiniteF64Outcome::Value(value) => RowValueOutcome::Value(RowValue::Histogram(value)),
        FiniteF64Outcome::NonFinite => {
            RowValueOutcome::Invalid(RowValueRejection::NonFiniteHistogramValue)
        }
        FiniteF64Outcome::UnexpectedType(ty) => {
            RowValueOutcome::Invalid(RowValueRejection::UnexpectedHistogramType(ty))
        }
    }
}

impl ConnectorDeclarations for PrometheusExpositionEmitter {
    const DEFINED_NAMES: ConnectorDefinedNames = PrometheusDeclarations::DEFINED_NAMES;
}

impl EmitterConnector for PrometheusExpositionEmitter {
    const KIND: EmitterEntityKind =
        EmitterEntityKind::Prometheus(PrometheusEmitterEntity::Exposition);
    type Plan = PrometheusExpositionEmitterPlan;

    #[cfg_attr(
        nervix_lint,
        nervix::host_services(
            listener,
            reason = "takes the endpoint's exposition registry when opening the emitter"
        )
    )]
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        let connector = Self::KIND.connector().keyword();
        let registry = host
            .exposition_registry::<Registry>()
            .change_context(EmitterOpenError::Initialize { connector })?;
        Self::open_with_registry(plan, registry)
    }
}

#[async_trait]
impl EmitterLifecycle for PrometheusExpositionEmitter {
    fn kind(&self) -> EmitterEntityKind {
        Self::KIND
    }

    fn close(&mut self) -> EmitterLifecycleStep<'_, ()> {
        self.registration.take();
        EmitterLifecycleStep::ready(Ok(()))
    }

    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RowEmitter for PrometheusExpositionEmitter {
    async fn publish(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> PerRecordOutcome<EmitterRecordPosition> {
        self.publish_batch(rows)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
