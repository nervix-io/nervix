//! Every series a node records into, and the registry they are exported through.
//!
//! Layer: engines and infrastructure, with an edge inside it.
//!
//! - **Owns.** The counters, gauges and histograms a node records, their per-domain and
//!   per-branch aggregation, the snapshot branch-aggregated state replicates, and the Prometheus
//!   registry and encoder that expose them.
//! - **Depends on.** The vocabulary for the names it labels with, and the dataflow-graph
//!   description for the statistics it fills in.
//! - **Must not know.** How the values it records were produced. It is handed observations and
//!   never reaches back into the runtime for more.
//!
//! This module breaks its own contract: recording is infrastructure the data plane calls inward,
//! but the Prometheus exposition beside it is an edge. The two separate when the crate does.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "metrics registration, snapshot and inspection observe membership; recurring \
                  series recorders carry their own contract"
    )
)]

use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    time::Duration,
};

use arch_into::ArchInto as _;
use hdrhistogram::Histogram as HdrHistogram;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::{ApproxInto as _, CheckedApproxInto as _};
use nervix_dataflow_graph::{DataflowBranchStatistics, DataflowMetricRef, DataflowStatistics};
use nervix_execution::{HeldBytes, HeldLine, HeldMemory};
use nervix_interconnect::RelayUnitWaits;
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeName, DomainName, DomainNodeRef, EmitterName,
    HeldMemoryHolder, IngestorName, ModelKind, ModelName, NodeRef, NodeUnitRef, ParametrizerName,
    PartitionEpochNumber, RelayName, Timestamp, Unit,
};
use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering as AtomicOrdering},
        blocking::Mutex,
    },
    time::Instant,
};
use nervix_recovery::{Discarded as _, Reported as _};
use nervix_simd_kernels::{ElapsedHistogram, ElapsedLayout, elapsed_nanos};
use prometheus::{
    Counter, CounterVec, Encoder, Gauge, Histogram, HistogramOpts, HistogramVec, IntCounter,
    IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry, TextEncoder,
    core::{Collector, Desc},
    proto::{LabelPair, MetricFamily, MetricType},
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use strum::{AsRefStr, EnumIter, IntoEnumIterator};
use tikv_jemalloc_ctl::{epoch, epoch_mib, stats};

use crate::memory_accounts::MemoryAccounts;

mod command_execution;
mod inferencer;
mod message_errors;
pub(crate) use inferencer::{
    InferencerBranchBytes, InferencerSessionCount, InferencerSessionTotals, InferencerSessionUse,
    InferencerStateMetrics,
};
pub(crate) use message_errors::NodeMessageErrors;
mod connector;
mod control_plane;
mod interconnection;
mod maintenance;
mod measured_memory;
mod node_loss;
mod physical_memory;
mod planned_memory;
mod relay_waits;
mod restore_staging;
mod session;
mod state_changes;
mod storage_keys;
use command_execution::CommandExecutionMetrics;
use connector::ConnectorInteractionMetrics;
pub(crate) use connector::{
    EmitterAttemptOperation, EmitterAttemptOutcome, EmitterFinishOutcome,
    EmitterInteractionMetrics, EmitterOpenOutcome, EmitterRetryCause, EmitterWork, EmitterWorkKind,
    EndpointIntakeOutcome, EndpointPauseRefusal, IngestorEndpointMetrics,
    IngestorInteractionMetrics, TaskFailureBinding,
};
pub use interconnection::NodeObservations;
use interconnection::{InterconnectionCollector, InterconnectionCollectorHandle};
pub(crate) use maintenance::MaintenanceLoop;
use maintenance::MaintenanceMetrics;
pub(crate) use measured_memory::MeasuredMemorySeries;
use node_loss::NodeLossMetrics;
pub(crate) use node_loss::{NodeLossProposalOutcome, NodeLossRuling};
pub(crate) use physical_memory::PhysicalMemorySeries;
pub(crate) use planned_memory::{DomainMemoryPlans, PlannedMemorySeries};
#[cfg(test)]
pub(crate) use relay_waits::CountedSends;
pub(crate) use relay_waits::{RelayWaits, SenderWait, relay_wait_line};
use restore_staging::RestoreStagingMetrics;
pub(crate) use restore_staging::RestoreStagingObservation;
pub(crate) use session::ClientTrafficMetrics;
pub(crate) use state_changes::{ChangedRows, ChangedRowsOutcome, NodeStateChanges};
pub(crate) use storage_keys::StorageKeyObservations;

/// Why withdrawing a label set discards its outcome. See [`PrometheusMetrics::remove`].
const WITHDRAWN_SERIES_MAY_NOT_EXIST: &str =
    "an entity torn down before its first observation has no series to withdraw";

const MESSAGES_TOTAL: &str = "messages_total";
const BATCHES_TOTAL: &str = "batches_total";
const BYTES_TOTAL: &str = "bytes_total";
const MESSAGES_PER_BATCH: &str = "messages_per_batch";
const DELIVERY_LATENCY_SECONDS: &str = "delivery_latency_seconds";
const RELAY_BUFFER_LEN: &str = "relay_buffer_len";
const BRANCHES: &str = "branches";
const ENTRYPOINT_BRANCHES: &str = "entrypoint_branches";
const PLACEMENT_VIOLATING_UNITS: &str = "placement_violating_units";
const PLACEMENT_WAITING_UNITS: &str = "placement_waiting_units";
const PLACEMENT_UNDER_REPLICATED_UNITS: &str = "placement_under_replicated_units";
/// A domain's placement gauges carry only the domain: no label names a node, a rule or a tag.
const PLACEMENT_UNIT_LABELS: &[&str] = &["domain"];
const BRANCH_EVICTIONS_TOTAL: &str = "branch_evictions_total";
const WINDOW_STATE_RECOVERIES_TOTAL: &str = "window_state_recoveries_total";
const WINDOW_DROPPED_ROWS_TOTAL: &str = "window_dropped_rows_total";
const GRAPH_NODE_LOST_BRANCHES_TOTAL: &str = "graph_node_lost_branches_total";
const PARAMETRIZER_PARTITION_EPOCH: &str = "parametrizer_partition_epoch";
const PARAMETRIZER_PARTITION_KEYS_PENDING: &str = "parametrizer_partition_keys_pending";
const PARAMETRIZER_PARTITION_KEYS_CLAIMED_TOTAL: &str = "parametrizer_partition_keys_claimed_total";
const INGESTOR_QUIESCE_BUFFERED_RECORDS: &str = "ingestor_quiesce_buffered_records";
const INGESTOR_QUIESCE_BUFFERED_BYTES: &str = "ingestor_quiesce_buffered_bytes";
const INGESTOR_QUIESCE_DROPPED_TOTAL: &str = "ingestor_quiesce_dropped_total";
const INGESTOR_QUIESCE_REJECTED_TOTAL: &str = "ingestor_quiesce_rejected_total";
const INGESTOR_UNFOLDING_REFUSED_TOTAL: &str = "ingestor_unfolding_refused_total";
const INGESTOR_TRANSPORT_REDELIVERIES_TOTAL: &str = "ingestor_transport_redeliveries_total";
const INGESTOR_DECODE_REJECTIONS_TOTAL: &str = "ingestor_decode_rejections_total";
const INGESTOR_OVERSIZED_PAYLOADS_TOTAL: &str = "ingestor_oversized_payloads_total";
const INGESTOR_HEADER_VALUES_DROPPED_TOTAL: &str = "ingestor_header_values_dropped_total";
const INGESTOR_RATE_LIMIT_PAUSED_TOTAL: &str = "ingestor_rate_limit_paused_total";
const INGESTOR_RATE_LIMIT_RETURNED_TOTAL: &str = "ingestor_rate_limit_returned_total";
const INGESTOR_RATE_LIMIT_THROTTLED_TOTAL: &str = "ingestor_rate_limit_throttled_total";
const INGESTOR_RATE_LIMIT_PAUSE_SECONDS_TOTAL: &str = "ingestor_rate_limit_pause_seconds_total";
const INGESTOR_RATE_LIMIT_REJECTED_TOTAL: &str = "ingestor_rate_limit_rejected_total";
const INGESTOR_RATE_LIMIT_PROGRAM_REJECTIONS_TOTAL: &str =
    "ingestor_rate_limit_program_rejections_total";
const SESSION_SUBSCRIPTIONS: &str = "session_subscriptions";
const CLIENT_INGESTOR_PRODUCERS: &str = "client_ingestor_producers";
const CLIENT_INGESTOR_FORWARDED_PRODUCERS: &str = "client_ingestor_forwarded_producers";
const CLIENT_INGESTOR_OUTSTANDING_BATCHES: &str = "client_ingestor_outstanding_batches";
const CLIENT_INGESTOR_OUTSTANDING_BYTES: &str = "client_ingestor_outstanding_bytes";
const CLIENT_INGESTOR_ADMITTED_BATCHES: &str = "client_ingestor_admitted_batches";
const CLIENT_INGESTOR_SUBMISSIONS_TOTAL: &str = "client_ingestor_submissions_total";
const CLIENT_EMITTER_CONSUMERS: &str = "client_emitter_consumers";
const CLIENT_EMITTER_FORWARDED_CONSUMERS: &str = "client_emitter_forwarded_consumers";
const CLIENT_EMITTER_FORWARDED_RETAINED_BATCHES: &str = "client_emitter_forwarded_retained_batches";
const CLIENT_EMITTER_FORWARDED_RETAINED_BYTES: &str = "client_emitter_forwarded_retained_bytes";
const CLIENT_EMITTER_RETAINED_BATCHES: &str = "client_emitter_retained_batches";
const CLIENT_EMITTER_RETAINED_BYTES: &str = "client_emitter_retained_bytes";
const CLIENT_EMITTER_INCOMPLETE_BATCHES: &str = "client_emitter_incomplete_batches";
const CLIENT_EMITTER_RETRIES_TOTAL: &str = "client_emitter_retries_total";
const CLIENT_EMITTER_ACKS_TOTAL: &str = "client_emitter_acks_total";
const CLIENT_EMITTER_REJECTIONS_TOTAL: &str = "client_emitter_rejections_total";
const SESSION_SUBSCRIPTION_DROPPED_ROWS_TOTAL: &str = "session_subscription_dropped_rows_total";
const JEMALLOC_SUBSYSTEM: &str = "jemalloc";
const DOMAIN_TARGET_KIND: &str = "DOMAIN";
const DOMAIN_INPUT_OUTPUT_TARGET: &str = "input_output";
const DOMAIN_PROCESSED_TARGET: &str = "processed";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the exported messages-per-batch histogram publishes these bucket boundaries as \
                  its series schema"
    )
)]
const MESSAGE_BATCH_BUCKETS: &[f64] = &[
    1.0, 2.0, 5.0, 10.0, 50.0, 100.0, 500.0, 1000.0, 1024.0, 2048.0, 4096.0, 8192.0, 16_384.0,
    32_768.0, 65_536.0,
];
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the exported delivery-latency histogram publishes these bucket boundaries as \
                  its series schema"
    )
)]
const LATENCY_BUCKETS: &[f64] = &[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0];
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the exported relay-buffer histogram publishes these bucket boundaries as its \
                  series schema"
    )
)]
const RELAY_BUFFER_LEN_BUCKETS: &[f64] = &[
    1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0, 2048.0,
];
const INTERNAL_MESSAGE_BATCH_BUCKETS: &[f64] = &[
    1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 12.0, 15.0, 20.0, 30.0, 40.0, 50.0, 75.0,
    100.0, 150.0, 200.0, 300.0, 500.0, 750.0, 1000.0, 1024.0, 2048.0, 4096.0, 8192.0, 16_384.0,
    32_768.0, 65_536.0,
];
const INTERNAL_LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0,
];
const PROMETHEUS_LABELS: &[&str] = &[
    "domain",
    "target_kind",
    "target",
    "physical_node_id",
    "direction",
    "relay",
    "peer_kind",
    "peer",
    "partition",
    "instance",
];
const BRANCH_PROMETHEUS_LABELS: &[&str] = &["domain", "parametrizer", "physical_node_id"];
const WINDOW_PROMETHEUS_LABELS: &[&str] = &["domain", "window", "physical_node_id"];
const GRAPH_NODE_LOST_BRANCHES_LABELS: &[&str] = &["domain", "kind", "node", "physical_node_id"];
const ENTRYPOINT_BRANCH_PROMETHEUS_LABELS: &[&str] = &[
    "domain",
    "target_kind",
    "target",
    "physical_node_id",
    "relay",
    "partition",
    "instance",
];
const BRANCH_EVICTION_PROMETHEUS_LABELS: &[&str] =
    &["domain", "parametrizer", "physical_node_id", "reason"];
const INGESTOR_QUIESCE_PROMETHEUS_LABELS: &[&str] = &[
    "domain",
    "ingestor",
    "physical_node_id",
    "instance",
    "connector",
    "entity",
];
const SESSION_SUBSCRIPTION_PROMETHEUS_LABELS: &[&str] = &["domain", "relay"];
const CLIENT_INGESTOR_PROMETHEUS_LABELS: &[&str] = &["domain", "ingestor"];
const CLIENT_EMITTER_PROMETHEUS_LABELS: &[&str] = &["domain", "emitter"];
const CLIENT_INGESTOR_SUBMISSION_PROMETHEUS_LABELS: &[&str] =
    &["domain", "ingestor", "outcome", "cause"];
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed atomic domain timestamp reserves i64::MIN, the earliest Unix \
                  nanosecond count, to encode absence"
    )
)]
const NO_DOMAIN_TIMESTAMP: i64 = i64::MIN;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed atomic histogram capacity reserves u64::MAX, which no declared \
                  capacity reaches, to encode absence"
    )
)]
const NO_HISTOGRAM_CAPACITY: u64 = u64::MAX;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed atomic elapsed time reserves u64::MAX nanoseconds, over 584 years, \
                  to encode absence"
    )
)]
const NO_WALL_ELAPSED_NANOS: u64 = u64::MAX;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed atomic rate reserves NaN's bits, which no average of finite rates \
                  produces, to encode absence"
    )
)]
const NO_EMA_VALUE_BITS: u64 = f64::NAN.to_bits();
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the one-minute rate display has a fixed observation window"
    )
)]
const ONE_MINUTE: Duration = Duration::from_secs(60);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the fifteen-minute rate display has a fixed observation window"
    )
)]
const FIFTEEN_MINUTES: Duration = Duration::from_secs(15 * 60);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the rate display's decay horizon is twenty time constants per named window"
    )
)]
const RATE_DECAY_TAU_FRACTION: f64 = 20.0;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the metrics chapter fixes ten-second steps for the one-minute percentile window"
    )
)]
const WALL_HISTOGRAM_1M_STEP: Duration = Duration::from_secs(10);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the metrics chapter fixes one-minute steps for the fifteen-minute percentile \
                  window"
    )
)]
const WALL_HISTOGRAM_15M_STEP: Duration = Duration::from_secs(60);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the metrics chapter fixes ten-second steps for the one-minute percentile window"
    )
)]
const DOMAIN_HISTOGRAM_1M_STEP: Duration = Duration::from_secs(10);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the metrics chapter fixes one-minute steps for the fifteen-minute percentile \
                  window"
    )
)]
const DOMAIN_HISTOGRAM_15M_STEP: Duration = Duration::from_secs(60);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "snapshotted and replicated HDR histograms hold samples in thousandths of their \
                  unit"
    )
)]
const HISTOGRAM_VALUE_SCALE: f64 = 1_000.0;
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "one SI second contains one billion nanoseconds")
)]
const NANOS_PER_SECOND: f64 = 1_000_000_000.0;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "DESCRIBE renders a histogram estimate of one or more to one decimal place"
    )
)]
const HISTOGRAM_DISPLAY_DECIMAL_SCALE: f64 = 10.0;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "snapshotted and replicated HDR histograms record and restore at two significant \
                  figures"
    )
)]
const HDR_HISTOGRAM_SIGFIG: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct MetricKey {
    domain: String,
    target_kind: String,
    target: String,
    physical_node_id: Option<ClusterNodeName>,
    relay: String,
    peer_kind: String,
    peer: String,
    direction: String,
    /// The unit of the target that records this series: one partition of a partitioned relay,
    /// and the `Single` unit of every other target.
    unit: Unit,
    metric: &'static str,
}

impl MetricKey {
    fn relay(
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
        metric: &'static str,
    ) -> Self {
        Self {
            domain: domain.as_str().to_string(),
            target_kind: "RELAY".to_string(),
            target: relay.as_str().to_string(),
            physical_node_id: physical_node_id.cloned(),
            relay: relay.as_str().to_string(),
            peer_kind: String::new(),
            peer: String::new(),
            direction: direction.to_string(),
            unit,
            metric,
        }
    }

    fn node(
        domain: &DomainName,
        kind: ModelKind,
        node: &ModelName,
        physical_node_id: Option<&ClusterNodeName>,
        relay: &RelayName,
        direction: &'static str,
        metric: &'static str,
    ) -> Self {
        Self {
            domain: domain.as_str().to_string(),
            target_kind: kind.as_str().to_ascii_uppercase(),
            target: node.as_str().to_string(),
            physical_node_id: physical_node_id.cloned(),
            relay: relay.as_str().to_string(),
            peer_kind: "RELAY".to_string(),
            peer: relay.as_str().to_string(),
            direction: direction.to_string(),
            unit: Unit::SINGLE,
            metric,
        }
    }

    fn node_without_stream(
        domain: &DomainName,
        kind: ModelKind,
        node: &ModelName,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
        metric: &'static str,
    ) -> Self {
        Self {
            domain: domain.as_str().to_string(),
            target_kind: kind.as_str().to_ascii_uppercase(),
            target: node.as_str().to_string(),
            physical_node_id: physical_node_id.cloned(),
            relay: "-".to_string(),
            peer_kind: String::new(),
            peer: String::new(),
            direction: direction.to_string(),
            unit: Unit::SINGLE,
            metric,
        }
    }

    fn matches_dataflow_metric_ref(&self, domain: &DomainName, metric: &DataflowMetricRef) -> bool {
        self.domain == domain.as_str()
            && self.target_kind.eq_ignore_ascii_case(&metric.target_kind)
            && self.target == metric.target
            && self.direction == metric.direction
            && self.relay == metric.relay.as_deref().unwrap_or("-")
    }

    fn is_relay_buffer_len(&self) -> bool {
        self.metric == RELAY_BUFFER_LEN
    }

    fn belongs_to_relay_unit(&self, domain: &DomainName, relay: &RelayName, unit: Unit) -> bool {
        self.domain == domain.as_str()
            && self.target_kind == "RELAY"
            && self.target == relay.as_str()
            && self.unit == unit
    }
}

/// A series recorded for one branch, which it names by the fingerprint of its key: the
/// statistics it feeds reach sessions, and a branch's key fields may be `SENSITIVE`.
///
/// The metric identity is shared via `Arc<MetricKey>` across every branch of the same edge so
/// adding a branch allocates no label strings.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct BranchMetricKey {
    branch: BranchKeyFingerprint,
    key: Arc<MetricKey>,
}

/// Switches a rolling histogram bucket from a small sorted pair list to a dense `HdrHistogram`
/// once it holds more distinct clamped values than a sparse list should scan.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "caps the sparse sorted-pair histogram representation before promoting to dense \
                  HdrHistogram storage"
    )
)]
const SPARSE_HISTOGRAM_MAX_VALUES: usize = 16;

/// Fixed heap bytes accounted for one entry in `branch_counters` (map slot + `Arc<CounterSeries>`).
fn branch_counter_entry_bytes() -> u64 {
    let bytes = std::mem::size_of::<BranchMetricKey>()
        .checked_add(std::mem::size_of::<BranchCounterEntry>())
        .assured("constant struct sizes of one counter entry fit in usize");
    let bytes = bytes
        .checked_add(std::mem::size_of::<CounterSeries>())
        .assured("constant struct sizes of one counter entry fit in usize");
    let bytes = bytes
        .checked_add(16)
        .assured("constant struct sizes of one counter entry fit in usize");
    bytes.arch_into()
}

/// Fixed heap bytes accounted for one entry in `branch_histograms` (map slot +
/// `Arc<HistogramSeries>`), before any dynamic rolling-bucket heap buffers.
fn branch_histogram_entry_bytes() -> u64 {
    let bytes = std::mem::size_of::<BranchMetricKey>()
        .checked_add(std::mem::size_of::<BranchHistogramEntry>())
        .assured("constant struct sizes of one histogram entry fit in usize");
    let bytes = bytes
        .checked_add(std::mem::size_of::<HistogramSeries>())
        .assured("constant struct sizes of one histogram entry fit in usize");
    let bytes = bytes
        .checked_add(16)
        .assured("constant struct sizes of one histogram entry fit in usize");
    bytes.arch_into()
}

/// Fixed heap bytes accounted for one live-branch reference entry in `branch_references`.
fn branch_reference_entry_bytes() -> u64 {
    let bytes = std::mem::size_of::<LiveBranchMetricKey>()
        .checked_add(std::mem::size_of::<BranchReferences>())
        .assured("constant struct sizes of one branch reference entry fit in usize");
    bytes.arch_into()
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct WallEmaSnapshot {
    value: Option<f64>,
    last_elapsed_seconds: Option<f64>,
    last_at_wall_nanos: Option<i64>,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct DomainEmaSnapshot {
    value: Option<f64>,
    last_at_nanos: Option<i64>,
}

#[derive(Debug)]
struct WallEma {
    value_bits: AtomicU64,
    last_elapsed_nanos: AtomicU64,
}

impl WallEma {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new() -> Self {
        Self {
            value_bits: AtomicU64::new(NO_EMA_VALUE_BITS),
            last_elapsed_nanos: AtomicU64::new(NO_WALL_ELAPSED_NANOS),
        }
    }

    fn snapshot_last_at(snapshot: &WallEmaSnapshot, series_started_at: Instant) -> Option<Instant> {
        match snapshot
            .last_at_wall_nanos
            .and_then(instant_from_wall_unix_nanos)
        {
            Some(last_at) => Some(last_at),
            None => snapshot
                .last_elapsed_seconds
                .map(|elapsed| instant_from_series_elapsed(series_started_at, elapsed)),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot(
        snapshot: &WallEmaSnapshot,
        series_started_at: Instant,
        last_at: Option<Instant>,
    ) -> Self {
        let mut last_elapsed_nanos = NO_WALL_ELAPSED_NANOS;
        if let Some(last_at) = last_at
            && let Some(elapsed) = last_at.checked_duration_since(series_started_at)
            && let Ok(elapsed_nanos) = u64::try_from(elapsed.as_nanos())
        {
            last_elapsed_nanos = elapsed_nanos;
        }
        Self {
            value_bits: AtomicU64::new(ema_value_bits(snapshot.value)),
            last_elapsed_nanos: AtomicU64::new(last_elapsed_nanos),
        }
    }

    fn observe_rate_delta(
        &self,
        delta: u64,
        now: Instant,
        series_started_at: Instant,
        tau_seconds: f64,
    ) {
        let Some(now_elapsed_nanos) = now
            .checked_duration_since(series_started_at)
            .and_then(|elapsed| u64::try_from(elapsed.as_nanos()).ok())
        else {
            return;
        };
        let Some(last_elapsed_nanos) =
            advance_wall_elapsed(&self.last_elapsed_nanos, now_elapsed_nanos)
        else {
            return;
        };
        let elapsed_nanos = now_elapsed_nanos
            .checked_sub(last_elapsed_nanos)
            .verified("advance_wall_elapsed returns only an earlier elapsed timestamp");
        let elapsed_seconds = Duration::from_nanos(elapsed_nanos).as_secs_f64();
        if elapsed_seconds <= 0.0 {
            return;
        }
        observe_ema_sample(
            &self.value_bits,
            delta.approx_into::<f64>() / elapsed_seconds,
            elapsed_seconds,
            tau_seconds,
        );
    }

    fn value_at(&self, now: Instant, series_started_at: Instant, tau_seconds: f64) -> Option<f64> {
        let value = load_ema_value(&self.value_bits)?;
        let last_elapsed_nanos = self.last_elapsed_nanos.load(AtomicOrdering::Relaxed);
        if last_elapsed_nanos == NO_WALL_ELAPSED_NANOS {
            return None;
        }
        let now_elapsed_nanos = now
            .checked_duration_since(series_started_at)
            .and_then(|elapsed| u64::try_from(elapsed.as_nanos()).ok())?;
        let elapsed_nanos = now_elapsed_nanos.checked_sub(last_elapsed_nanos)?;
        let elapsed_seconds = Duration::from_nanos(elapsed_nanos).as_secs_f64();
        Some(value * decay_factor(elapsed_seconds, tau_seconds))
    }

    fn to_snapshot(&self, series_started_at: Instant) -> WallEmaSnapshot {
        let last_elapsed_nanos = self.last_elapsed_nanos.load(AtomicOrdering::Relaxed);
        let last_elapsed = if last_elapsed_nanos == NO_WALL_ELAPSED_NANOS {
            None
        } else {
            Some(Duration::from_nanos(last_elapsed_nanos))
        };
        let last_at = last_elapsed.and_then(|elapsed| series_started_at.checked_add(elapsed));
        WallEmaSnapshot {
            value: load_ema_value(&self.value_bits),
            last_elapsed_seconds: last_elapsed.map(|elapsed| elapsed.as_secs_f64()),
            last_at_wall_nanos: last_at.and_then(wall_unix_nanos_from_instant),
        }
    }
}

#[derive(Debug)]
struct DomainEma {
    value_bits: AtomicU64,
    last_at_nanos: AtomicI64,
}

impl DomainEma {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new() -> Self {
        Self {
            value_bits: AtomicU64::new(NO_EMA_VALUE_BITS),
            last_at_nanos: AtomicI64::new(NO_DOMAIN_TIMESTAMP),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot(snapshot: &DomainEmaSnapshot) -> Self {
        Self {
            value_bits: AtomicU64::new(ema_value_bits(snapshot.value)),
            last_at_nanos: AtomicI64::new(snapshot.last_at_nanos.unwrap_or(NO_DOMAIN_TIMESTAMP)),
        }
    }

    fn observe_rate_delta(&self, delta: u64, now: Timestamp, tau_seconds: f64) {
        let now = now.unix_nanos();
        if now == NO_DOMAIN_TIMESTAMP {
            return;
        }
        let Some(last_at) = advance_domain_timestamp(&self.last_at_nanos, now) else {
            return;
        };
        let elapsed_nanos = now
            .checked_sub(last_at)
            .verified("advance_domain_timestamp returns only an earlier domain timestamp");
        let Ok(elapsed_nanos) = u64::try_from(elapsed_nanos) else {
            return;
        };
        let elapsed_seconds = Duration::from_nanos(elapsed_nanos).as_secs_f64();
        if elapsed_seconds <= 0.0 {
            return;
        }
        observe_ema_sample(
            &self.value_bits,
            delta.approx_into::<f64>() / elapsed_seconds,
            elapsed_seconds,
            tau_seconds,
        );
    }

    fn value_at(&self, now: Option<Timestamp>, tau_seconds: f64) -> Option<f64> {
        let value = load_ema_value(&self.value_bits)?;
        let last_at = self.last_at_nanos.load(AtomicOrdering::Relaxed);
        if last_at == NO_DOMAIN_TIMESTAMP {
            return None;
        }
        let now = now?.unix_nanos();
        let elapsed_nanos = now.checked_sub(last_at)?;
        let Ok(elapsed_nanos) = u64::try_from(elapsed_nanos) else {
            return Some(value);
        };
        let elapsed_seconds = Duration::from_nanos(elapsed_nanos).as_secs_f64();
        Some(value * decay_factor(elapsed_seconds, tau_seconds))
    }

    fn to_snapshot(&self) -> DomainEmaSnapshot {
        let last_at_nanos = self.last_at_nanos.load(AtomicOrdering::Relaxed);
        DomainEmaSnapshot {
            value: load_ema_value(&self.value_bits),
            last_at_nanos: (last_at_nanos != NO_DOMAIN_TIMESTAMP).then_some(last_at_nanos),
        }
    }
}

fn advance_wall_elapsed(target: &AtomicU64, elapsed_nanos: u64) -> Option<u64> {
    if elapsed_nanos == NO_WALL_ELAPSED_NANOS {
        return None;
    }
    let mut current = target.load(AtomicOrdering::Relaxed);
    loop {
        if current != NO_WALL_ELAPSED_NANOS && elapsed_nanos <= current {
            return None;
        }
        match target.compare_exchange_weak(
            current,
            elapsed_nanos,
            AtomicOrdering::Relaxed,
            AtomicOrdering::Relaxed,
        ) {
            Ok(previous) => {
                if previous == NO_WALL_ELAPSED_NANOS {
                    return None;
                }
                return Some(previous);
            }
            Err(observed) => current = observed,
        }
    }
}

fn advance_domain_timestamp(target: &AtomicI64, timestamp: i64) -> Option<i64> {
    if timestamp == NO_DOMAIN_TIMESTAMP {
        return None;
    }
    let mut current = target.load(AtomicOrdering::Relaxed);
    loop {
        if current != NO_DOMAIN_TIMESTAMP && timestamp <= current {
            return None;
        }
        match target.compare_exchange_weak(
            current,
            timestamp,
            AtomicOrdering::Relaxed,
            AtomicOrdering::Relaxed,
        ) {
            Ok(previous) => {
                if previous == NO_DOMAIN_TIMESTAMP {
                    return None;
                }
                return Some(previous);
            }
            Err(observed) => current = observed,
        }
    }
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct RollingRatesSnapshot {
    wall_1m: WallEmaSnapshot,
    wall_15m: WallEmaSnapshot,
    domain_1m: DomainEmaSnapshot,
    domain_15m: DomainEmaSnapshot,
}

#[derive(Debug)]
struct RollingRates {
    wall_1m: WallEma,
    wall_15m: WallEma,
    domain_1m: DomainEma,
    domain_15m: DomainEma,
}

impl RollingRates {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new() -> Self {
        Self {
            wall_1m: WallEma::new(),
            wall_15m: WallEma::new(),
            domain_1m: DomainEma::new(),
            domain_15m: DomainEma::new(),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot(
        snapshot: Option<&RollingRatesSnapshot>,
        mut series_started_at: Instant,
    ) -> (Instant, Self) {
        let Some(snapshot) = snapshot else {
            return (series_started_at, Self::new());
        };
        let wall_1m_last_at = WallEma::snapshot_last_at(&snapshot.wall_1m, series_started_at);
        let wall_15m_last_at = WallEma::snapshot_last_at(&snapshot.wall_15m, series_started_at);
        for last_at in [wall_1m_last_at, wall_15m_last_at].into_iter().flatten() {
            if last_at < series_started_at {
                series_started_at = last_at;
            }
        }
        let rates = Self {
            wall_1m: WallEma::from_snapshot(&snapshot.wall_1m, series_started_at, wall_1m_last_at),
            wall_15m: WallEma::from_snapshot(
                &snapshot.wall_15m,
                series_started_at,
                wall_15m_last_at,
            ),
            domain_1m: DomainEma::from_snapshot(&snapshot.domain_1m),
            domain_15m: DomainEma::from_snapshot(&snapshot.domain_15m),
        };
        (series_started_at, rates)
    }

    fn observe(
        &self,
        delta: u64,
        series_started_at: Instant,
        domain_timestamp: Option<Timestamp>,
        now: Instant,
    ) {
        let tau_1m = rate_decay_tau_seconds(ONE_MINUTE);
        let tau_15m = rate_decay_tau_seconds(FIFTEEN_MINUTES);
        self.wall_1m
            .observe_rate_delta(delta, now, series_started_at, tau_1m);
        self.wall_15m
            .observe_rate_delta(delta, now, series_started_at, tau_15m);
        if let Some(domain_timestamp) = domain_timestamp {
            self.domain_1m
                .observe_rate_delta(delta, domain_timestamp, tau_1m);
            self.domain_15m
                .observe_rate_delta(delta, domain_timestamp, tau_15m);
        }
    }

    fn summary(
        &self,
        series_started_at: Instant,
        domain_timestamp: Option<Timestamp>,
    ) -> RollingRateSummary {
        let now = Instant::now();
        let tau_1m = rate_decay_tau_seconds(ONE_MINUTE);
        let tau_15m = rate_decay_tau_seconds(FIFTEEN_MINUTES);
        RollingRateSummary {
            wall_1m_per_sec: self.wall_1m.value_at(now, series_started_at, tau_1m),
            wall_15m_per_sec: self.wall_15m.value_at(now, series_started_at, tau_15m),
            domain_1m_per_sec: self.domain_1m.value_at(domain_timestamp, tau_1m),
            domain_15m_per_sec: self.domain_15m.value_at(domain_timestamp, tau_15m),
        }
    }

    fn to_snapshot(&self, series_started_at: Instant) -> RollingRatesSnapshot {
        RollingRatesSnapshot {
            wall_1m: self.wall_1m.to_snapshot(series_started_at),
            wall_15m: self.wall_15m.to_snapshot(series_started_at),
            domain_1m: self.domain_1m.to_snapshot(),
            domain_15m: self.domain_15m.to_snapshot(),
        }
    }
}

#[derive(Debug, Clone)]
struct RollingRateSummary {
    wall_1m_per_sec: Option<f64>,
    wall_15m_per_sec: Option<f64>,
    domain_1m_per_sec: Option<f64>,
    domain_15m_per_sec: Option<f64>,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct HdrRecordedValueSnapshot {
    value: u64,
    count: u64,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct RollingHistogramBucketSnapshot {
    start_at_nanos: i64,
    values: Vec<HdrRecordedValueSnapshot>,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct WallRollingHistogramSnapshot {
    buckets: Vec<RollingHistogramBucketSnapshot>,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct DomainRollingHistogramSnapshot {
    buckets: Vec<RollingHistogramBucketSnapshot>,
}

/// Compact rolling-bucket histogram storage that avoids allocating a multi-kilobyte
/// `HdrHistogram` array until a bucket actually sees many distinct values.
///
/// Exact percentiles match `HdrHistogram<u64>` because reads fold every active bucket into a
/// fresh `HdrHistogram` under the same [`HistogramConfig`].
#[derive(Debug, Clone)]
enum CompactHistogram {
    Empty,
    Single { value: u64, count: u64 },
    Sparse(Vec<(u64, u64)>),
    Dense(Box<HdrHistogram<u64>>),
}

impl CompactHistogram {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    /// Records `count` observations of `value`, returning `true` when this bucket's heap
    /// allocation or representation changed and its held-memory reservation may need resizing.
    fn record_n(&mut self, value: u64, count: u64, config: HistogramConfig) -> bool {
        if count == 0 {
            return false;
        }
        let clamped = value.min(config.highest_trackable_value);
        match self {
            Self::Empty => {
                *self = Self::Single {
                    value: clamped,
                    count,
                };
                false
            }
            Self::Single {
                value: existing,
                count: existing_count,
            } => {
                if *existing == clamped {
                    *existing_count = existing_count
                        .checked_add(count)
                        .assured("observed histogram sample counts fit in u64");
                    false
                } else {
                    let pairs = if clamped < *existing {
                        vec![(clamped, count), (*existing, *existing_count)]
                    } else {
                        vec![(*existing, *existing_count), (clamped, count)]
                    };
                    *self = Self::Sparse(pairs);
                    true
                }
            }
            Self::Sparse(pairs) => {
                match pairs.binary_search_by_key(&clamped, |(recorded, _)| *recorded) {
                    Ok(index) => {
                        pairs[index].1 = pairs[index]
                            .1
                            .checked_add(count)
                            .assured("observed histogram sample counts fit in u64");
                        false
                    }
                    Err(index) if pairs.len() < SPARSE_HISTOGRAM_MAX_VALUES => {
                        let cap_before = pairs.capacity();
                        pairs.insert(index, (clamped, count));
                        pairs.capacity() != cap_before
                    }
                    Err(_) => {
                        let mut dense = config.new_histogram();
                        for (recorded, recorded_count) in pairs.drain(..) {
                            dense.record_n(recorded, recorded_count).assured(
                                "sparse values were clamped to config.highest_trackable_value",
                            );
                        }
                        dense.record_n(clamped, count).assured(
                            "the incoming value was clamped to config.highest_trackable_value",
                        );
                        *self = Self::Dense(Box::new(dense));
                        true
                    }
                }
            }
            Self::Dense(dense) => {
                dense
                    .record_n(clamped, count)
                    .assured("the value was clamped to the histogram's own maximum");
                false
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "histogram recording iterates the retained external histogram bucket \
                      interface"
        )
    )]
    fn record_elapsed(&mut self, latencies: &ElapsedHistogram, config: HistogramConfig) -> bool {
        if let Self::Dense(dense) = self {
            for bucket in latencies.buckets() {
                dense
                    .record_n(bucket.lowest_units, bucket.count)
                    .assured("elapsed latency buckets are clamped to the histogram maximum");
            }
            return false;
        }
        let mut changed = false;
        let mut iter = latencies.buckets();
        while let Some(bucket) = iter.next() {
            if self.record_n(bucket.lowest_units, bucket.count, config) {
                changed = true;
            }
            if let Self::Dense(dense) = self {
                for remaining in iter {
                    dense
                        .record_n(remaining.lowest_units, remaining.count)
                        .assured("elapsed latency buckets are clamped to the histogram maximum");
                }
                break;
            }
        }
        changed
    }

    fn add_to_hdr(&self, target: &mut HdrHistogram<u64>) {
        match self {
            Self::Empty => {}
            Self::Single { value, count } => {
                target
                    .record_n(*value, *count)
                    .assured("stored values were clamped to the target histogram's maximum");
            }
            Self::Sparse(pairs) => {
                for &(value, count) in pairs {
                    target
                        .record_n(value, count)
                        .assured("stored values were clamped to the target histogram's maximum");
                }
            }
            Self::Dense(dense) => {
                target
                    .add(dense.as_ref())
                    .assured("merged was built from the same config as every dense bucket");
            }
        }
    }

    fn merge_from(&mut self, other: &Self, config: HistogramConfig) {
        match other {
            Self::Empty => {}
            Self::Single { value, count } => {
                let _ = self.record_n(*value, *count, config);
            }
            Self::Sparse(pairs) => {
                for &(value, count) in pairs {
                    let _ = self.record_n(value, count, config);
                }
            }
            Self::Dense(other_dense) => {
                if !matches!(self, Self::Dense(_)) {
                    let mut dense = config.new_histogram();
                    self.add_to_hdr(&mut dense);
                    *self = Self::Dense(Box::new(dense));
                }
                if let Self::Dense(dense) = self {
                    dense.add(other_dense.as_ref()).assured(
                        "both ladders come from internal_buckets_for_metric, and aggregation only \
                         merges series whose aggregate key carries the same metric",
                    );
                }
            }
        }
    }

    fn to_snapshot(&self) -> Vec<HdrRecordedValueSnapshot> {
        match self {
            Self::Empty => Vec::new(),
            Self::Single { value, count } => vec![HdrRecordedValueSnapshot {
                value: *value,
                count: *count,
            }],
            Self::Sparse(pairs) => pairs
                .iter()
                .map(|&(value, count)| HdrRecordedValueSnapshot { value, count })
                .collect(),
            Self::Dense(dense) => hdr_histogram_to_snapshot(dense),
        }
    }

    fn from_snapshot(snapshot: &[HdrRecordedValueSnapshot], config: HistogramConfig) -> Self {
        let mut histogram = Self::Empty;
        for entry in snapshot {
            let _ = histogram.record_n(entry.value, entry.count, config);
        }
        histogram
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Empty | Self::Single { .. } => 0,
            Self::Sparse(pairs) => pairs
                .capacity()
                .checked_mul(std::mem::size_of::<(u64, u64)>())
                .assured("an allocated Vec's capacity in bytes fits in usize"),
            Self::Dense(dense) => std::mem::size_of::<HdrHistogram<u64>>()
                .checked_add(
                    dense
                        .distinct_values()
                        .checked_mul(std::mem::size_of::<u64>())
                        .assured("an allocated HdrHistogram count array fits in usize"),
                )
                .assured("an allocated HdrHistogram total byte size fits in usize"),
        }
    }
}

#[derive(Debug, Clone)]
struct HistogramBucket {
    start_at_nanos: i64,
    histogram: CompactHistogram,
}

#[derive(Debug, Clone, Copy)]
struct HistogramConfig {
    highest_trackable_value: u64,
    significant_figures: u8,
}

impl HistogramConfig {
    fn for_buckets(buckets: &'static [f64]) -> Self {
        let highest_bucket = buckets
            .iter()
            .copied()
            .filter(|bucket| bucket.is_finite() && *bucket > 0.0)
            .fold(1.0, f64::max);
        Self {
            highest_trackable_value: scaled_histogram_value(highest_bucket)
                .assured(
                    "the fold above starts at 1.0 and keeps only finite positive buckets, and \
                     every bucket ladder in this module ends far below the u64 range",
                )
                .max(2),
            significant_figures: HDR_HISTOGRAM_SIGFIG,
        }
    }

    fn new_histogram(self) -> HdrHistogram<u64> {
        HdrHistogram::<u64>::new_with_max(self.highest_trackable_value, self.significant_figures)
            .assured(
                "for_buckets raises the maximum to at least 2 and HDR_HISTOGRAM_SIGFIG is within \
                 the 0..=5 hdrhistogram accepts",
            )
    }

    /// How a batch of delivery latencies folds into these histograms' buckets: elapsed nanoseconds
    /// rounded to the recorded unit, clamped at the same maximum, at the same precision.
    fn delivery_latency_layout(self) -> ElapsedLayout {
        let unit_nanos: u64 = (NANOS_PER_SECOND / HISTOGRAM_VALUE_SCALE)
            .checked_approx_into()
            .assured("a second divides into the recorded units as a whole number of nanoseconds");
        let unit_nanos = NonZeroU64::new(unit_nanos)
            .assured("a recorded unit is a thousandth of a second, which is not zero nanoseconds");
        ElapsedLayout::new(
            unit_nanos,
            self.highest_trackable_value,
            self.significant_figures,
        )
        .assured(
            "the latency ladder tops out at 30 s, far inside the range the kernel rounds exactly, \
             for_buckets raises the maximum to at least 2, and HDR_HISTOGRAM_SIGFIG is within \
             0..=5",
        )
    }
}

/// What one recording adds to a histogram series.
#[derive(Debug, Clone, Copy)]
enum HistogramSamples<'a> {
    /// One observation, in recorded units.
    One(u64),
    /// So many observations of zero.
    Zeros(u64),
    /// Every delivery latency of one batch, already folded into recorded-unit buckets.
    Elapsed(&'a ElapsedHistogram),
}

impl HistogramSamples<'_> {
    /// One observation in recorded units, or `None` for one that has none: a negative sample, or
    /// one whose recorded magnitude leaves the `u64` range. Neither belongs in a histogram.
    fn one(value: f64) -> Option<Self> {
        if value < 0.0 {
            return None;
        }
        let units = scaled_histogram_value(value)?;
        Some(Self::One(units))
    }

    fn record_into(self, histogram: &mut CompactHistogram, config: HistogramConfig) -> bool {
        // The configured maximum is the top of this metric's bucket ladder, so a sample above it
        // belongs in the top bucket exactly as one past the last explicit boundary does. Clamping
        // here is what puts it there; letting `record` reject it instead would drop the sample and
        // pull every percentile below the truth, which is the one outcome a latency histogram must
        // not produce. The kernel already clamps a batch at the same maximum.
        match self {
            Self::One(units) => histogram.record_n(units, 1, config),
            Self::Zeros(count) => histogram.record_n(0, count, config),
            Self::Elapsed(latencies) => histogram.record_elapsed(latencies, config),
        }
    }
}

#[derive(Debug)]
struct TimeRollingHistogram {
    buckets: Vec<HistogramBucket>,
}

impl TimeRollingHistogram {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new() -> Self {
        Self {
            buckets: Vec::new(),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot(snapshot: &[RollingHistogramBucketSnapshot], config: HistogramConfig) -> Self {
        let mut buckets = snapshot
            .iter()
            .map(|bucket| HistogramBucket {
                start_at_nanos: bucket.start_at_nanos,
                histogram: CompactHistogram::from_snapshot(&bucket.values, config),
            })
            .filter(|bucket| !bucket.histogram.is_empty())
            .collect::<Vec<_>>();
        buckets.sort_by_key(|bucket| bucket.start_at_nanos);
        buckets.shrink_to_fit();
        Self { buckets }
    }

    /// Records `samples` in the bucket of the window step that holds `now_nanos`.
    ///
    /// A step the window has already moved past keeps samples only while its bucket still exists;
    /// an older step is never reopened, so its samples are not recorded.
    fn record_at(
        &mut self,
        samples: HistogramSamples<'_>,
        now_nanos: i64,
        window: Duration,
        step: Duration,
        config: HistogramConfig,
    ) -> bool {
        let current_start = bucket_start(now_nanos, step);
        let mut changed = self.ensure_current_bucket(current_start, window, step);
        // Buckets are ordered by start, and the current step is normally the newest.
        let current = self
            .buckets
            .iter_mut()
            .rev()
            .find(|bucket| bucket.start_at_nanos == current_start);
        if let Some(bucket) = current
            && samples.record_into(&mut bucket.histogram, config)
        {
            changed = true;
        }
        changed
    }

    fn summary_at(
        &self,
        now_nanos: i64,
        window: Duration,
        step: Duration,
        config: HistogramConfig,
    ) -> HistogramPercentileSummary {
        let current_start = bucket_start(now_nanos, step);
        let Some(oldest_start) = oldest_bucket_start(current_start, window, step) else {
            return HistogramPercentileSummary::empty();
        };
        let mut merged = None::<HdrHistogram<u64>>;
        for bucket in self.buckets.iter().filter(|bucket| {
            bucket.start_at_nanos >= oldest_start
                && bucket.start_at_nanos <= current_start
                && !bucket.histogram.is_empty()
        }) {
            let target = merged.get_or_insert_with(|| config.new_histogram());
            bucket.histogram.add_to_hdr(target);
        }
        match merged {
            Some(merged) => HistogramPercentileSummary::from_histogram(&merged),
            None => HistogramPercentileSummary::empty(),
        }
    }

    fn to_snapshot(&self) -> Vec<RollingHistogramBucketSnapshot> {
        self.buckets
            .iter()
            .filter(|bucket| !bucket.histogram.is_empty())
            .map(|bucket| RollingHistogramBucketSnapshot {
                start_at_nanos: bucket.start_at_nanos,
                values: bucket.histogram.to_snapshot(),
            })
            .collect()
    }

    fn merge_from(&mut self, other: &Self, config: HistogramConfig) {
        for bucket in &other.buckets {
            if let Some(existing) = self
                .buckets
                .iter_mut()
                .find(|existing| existing.start_at_nanos == bucket.start_at_nanos)
            {
                existing.histogram.merge_from(&bucket.histogram, config);
            } else {
                self.buckets.push(bucket.clone());
            }
        }
        self.buckets.sort_by_key(|bucket| bucket.start_at_nanos);
    }

    fn ensure_current_bucket(
        &mut self,
        current_start: i64,
        window: Duration,
        step: Duration,
    ) -> bool {
        let Some(last_start) = self.buckets.last().map(|bucket| bucket.start_at_nanos) else {
            // Allocate room for one bucket at first instead of Vec's default of four, because an
            // idle branch usually holds only the step its last batch arrived in.
            self.buckets.reserve_exact(1);
            self.buckets.push(HistogramBucket {
                start_at_nanos: current_start,
                histogram: CompactHistogram::Empty,
            });
            return true;
        };
        if current_start < last_start {
            return false;
        }
        let mut changed = false;
        if current_start > last_start {
            self.buckets.push(HistogramBucket {
                start_at_nanos: current_start,
                histogram: CompactHistogram::Empty,
            });
            changed = true;
        }
        if self.drop_expired(current_start, window, step) {
            changed = true;
        }
        changed
    }

    fn prune_expired_at(&mut self, now_nanos: i64, window: Duration, step: Duration) -> bool {
        if self.buckets.is_empty() {
            return false;
        }
        let current_start = bucket_start(now_nanos, step);
        self.drop_expired(current_start, window, step)
    }

    fn drop_expired(&mut self, current_start: i64, window: Duration, step: Duration) -> bool {
        let Some(oldest_start) = oldest_bucket_start(current_start, window, step) else {
            self.buckets.clear();
            self.buckets.shrink_to_fit();
            return true;
        };
        let expired = self
            .buckets
            .iter()
            .take_while(|bucket| bucket.start_at_nanos < oldest_start)
            .count();
        if expired > 0 {
            self.buckets.drain(..expired);
            if self.buckets.is_empty() {
                self.buckets.shrink_to_fit();
            }
            return true;
        }
        false
    }

    fn heap_bytes(&self) -> usize {
        let vec_bytes = self
            .buckets
            .capacity()
            .checked_mul(std::mem::size_of::<HistogramBucket>())
            .assured("an allocated Vec's capacity in bytes fits in usize");
        self.buckets.iter().fold(vec_bytes, |acc, bucket| {
            acc.checked_add(bucket.histogram.heap_bytes())
                .assured("allocated histogram bytes in one rolling window fit in usize")
        })
    }
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct RollingHistogramsSnapshot {
    wall_1m: WallRollingHistogramSnapshot,
    wall_15m: WallRollingHistogramSnapshot,
    domain_1m: DomainRollingHistogramSnapshot,
    domain_15m: DomainRollingHistogramSnapshot,
}

#[derive(Debug)]
struct RollingHistograms {
    config: HistogramConfig,
    wall_1m: TimeRollingHistogram,
    wall_15m: TimeRollingHistogram,
    domain_1m: TimeRollingHistogram,
    domain_15m: TimeRollingHistogram,
    /// Dynamic heap bytes of the four rolling bucket vectors and any sparse/dense histograms,
    /// counted on `HeldMemoryHolder::Branches` for per-branch series only.
    held: Option<HeldBytes>,
}

impl RollingHistograms {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new(buckets: &'static [f64], held: Option<HeldBytes>) -> Self {
        Self {
            config: HistogramConfig::for_buckets(buckets),
            wall_1m: TimeRollingHistogram::new(),
            wall_15m: TimeRollingHistogram::new(),
            domain_1m: TimeRollingHistogram::new(),
            domain_15m: TimeRollingHistogram::new(),
            held,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot(
        snapshot: Option<&RollingHistogramsSnapshot>,
        _series_started_at: Instant,
        buckets: &'static [f64],
        held: Option<HeldBytes>,
    ) -> Self {
        let Some(snapshot) = snapshot else {
            return Self::new(buckets, held);
        };
        let config = HistogramConfig::for_buckets(buckets);
        let mut rolling = Self {
            config,
            wall_1m: TimeRollingHistogram::from_snapshot(&snapshot.wall_1m.buckets, config),
            wall_15m: TimeRollingHistogram::from_snapshot(&snapshot.wall_15m.buckets, config),
            domain_1m: TimeRollingHistogram::from_snapshot(&snapshot.domain_1m.buckets, config),
            domain_15m: TimeRollingHistogram::from_snapshot(&snapshot.domain_15m.buckets, config),
            held,
        };
        rolling.sync_held_bytes();
        rolling
    }

    fn heap_bytes(&self) -> u64 {
        let bytes = self
            .wall_1m
            .heap_bytes()
            .checked_add(self.wall_15m.heap_bytes())
            .assured("allocated rolling histogram bytes fit in usize");
        let bytes = bytes
            .checked_add(self.domain_1m.heap_bytes())
            .assured("allocated rolling histogram bytes fit in usize");
        let bytes = bytes
            .checked_add(self.domain_15m.heap_bytes())
            .assured("allocated rolling histogram bytes fit in usize");
        bytes.arch_into()
    }

    fn sync_held_bytes(&mut self) {
        if self.held.is_none() {
            return;
        }
        let bytes = self.heap_bytes();
        if let Some(held) = self.held.as_mut()
            && held.bytes() != bytes
        {
            held.resize(bytes);
        }
    }

    /// Records `samples` in every window: the wall windows at `wall_now_nanos` when the wall clock
    /// has a nanosecond reading, the domain windows at `domain_now_nanos` when the samples carry
    /// domain time.
    fn record(
        &mut self,
        samples: HistogramSamples<'_>,
        wall_now_nanos: Option<i64>,
        domain_now_nanos: Option<i64>,
    ) {
        let mut changed = false;
        if let Some(wall_now_nanos) = wall_now_nanos {
            if self.wall_1m.record_at(
                samples,
                wall_now_nanos,
                ONE_MINUTE,
                WALL_HISTOGRAM_1M_STEP,
                self.config,
            ) {
                changed = true;
            }
            if self.wall_15m.record_at(
                samples,
                wall_now_nanos,
                FIFTEEN_MINUTES,
                WALL_HISTOGRAM_15M_STEP,
                self.config,
            ) {
                changed = true;
            }
        }
        if let Some(domain_now_nanos) = domain_now_nanos {
            if self.domain_1m.record_at(
                samples,
                domain_now_nanos,
                ONE_MINUTE,
                DOMAIN_HISTOGRAM_1M_STEP,
                self.config,
            ) {
                changed = true;
            }
            if self.domain_15m.record_at(
                samples,
                domain_now_nanos,
                FIFTEEN_MINUTES,
                DOMAIN_HISTOGRAM_15M_STEP,
                self.config,
            ) {
                changed = true;
            }
        }
        if changed {
            self.sync_held_bytes();
        }
    }

    fn summary(&mut self, domain_timestamp: Option<Timestamp>) -> RollingHistogramSummary {
        let (wall_1m, wall_15m) = match current_wall_unix_nanos() {
            Some(now) => {
                let mut pruned =
                    self.wall_1m
                        .prune_expired_at(now, ONE_MINUTE, WALL_HISTOGRAM_1M_STEP);
                if self
                    .wall_15m
                    .prune_expired_at(now, FIFTEEN_MINUTES, WALL_HISTOGRAM_15M_STEP)
                {
                    pruned = true;
                }
                if pruned {
                    self.sync_held_bytes();
                }
                (
                    self.wall_1m
                        .summary_at(now, ONE_MINUTE, WALL_HISTOGRAM_1M_STEP, self.config),
                    self.wall_15m.summary_at(
                        now,
                        FIFTEEN_MINUTES,
                        WALL_HISTOGRAM_15M_STEP,
                        self.config,
                    ),
                )
            }
            None => (
                HistogramPercentileSummary::empty(),
                HistogramPercentileSummary::empty(),
            ),
        };
        let domain_1m = domain_timestamp.map(|now| {
            self.domain_1m.summary_at(
                now.unix_nanos(),
                ONE_MINUTE,
                DOMAIN_HISTOGRAM_1M_STEP,
                self.config,
            )
        });
        let domain_15m = domain_timestamp.map(|now| {
            self.domain_15m.summary_at(
                now.unix_nanos(),
                FIFTEEN_MINUTES,
                DOMAIN_HISTOGRAM_15M_STEP,
                self.config,
            )
        });
        RollingHistogramSummary {
            wall_1m,
            wall_15m,
            domain_1m,
            domain_15m,
        }
    }

    fn capture_snapshot(&mut self, _series_started_at: Instant) -> RollingHistogramsSnapshot {
        if let Some(now) = current_wall_unix_nanos() {
            let mut pruned = self
                .wall_1m
                .prune_expired_at(now, ONE_MINUTE, WALL_HISTOGRAM_1M_STEP);
            if self
                .wall_15m
                .prune_expired_at(now, FIFTEEN_MINUTES, WALL_HISTOGRAM_15M_STEP)
            {
                pruned = true;
            }
            if pruned {
                self.sync_held_bytes();
            }
        }
        RollingHistogramsSnapshot {
            wall_1m: WallRollingHistogramSnapshot {
                buckets: self.wall_1m.to_snapshot(),
            },
            wall_15m: WallRollingHistogramSnapshot {
                buckets: self.wall_15m.to_snapshot(),
            },
            domain_1m: DomainRollingHistogramSnapshot {
                buckets: self.domain_1m.to_snapshot(),
            },
            domain_15m: DomainRollingHistogramSnapshot {
                buckets: self.domain_15m.to_snapshot(),
            },
        }
    }
}

#[derive(Debug)]
struct AggregatedRollingHistograms {
    config: HistogramConfig,
    wall_1m: TimeRollingHistogram,
    wall_15m: TimeRollingHistogram,
    domain_1m: TimeRollingHistogram,
    domain_15m: TimeRollingHistogram,
    domain_last_at_nanos: Option<i64>,
}

impl AggregatedRollingHistograms {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new(buckets: &'static [f64]) -> Self {
        Self {
            config: HistogramConfig::for_buckets(buckets),
            wall_1m: TimeRollingHistogram::new(),
            wall_15m: TimeRollingHistogram::new(),
            domain_1m: TimeRollingHistogram::new(),
            domain_15m: TimeRollingHistogram::new(),
            domain_last_at_nanos: None,
        }
    }

    fn add_series(&mut self, series: &HistogramSeries) {
        let rolling = series.rolling_histograms.lock();
        self.wall_1m.merge_from(&rolling.wall_1m, self.config);
        self.wall_15m.merge_from(&rolling.wall_15m, self.config);
        self.domain_1m.merge_from(&rolling.domain_1m, self.config);
        self.domain_15m.merge_from(&rolling.domain_15m, self.config);
        if let Some(last_at_nanos) = optional_domain_timestamp(&series.domain_last_at_nanos) {
            self.domain_last_at_nanos = Some(match self.domain_last_at_nanos {
                Some(current) => current.max(last_at_nanos),
                None => last_at_nanos,
            });
        }
    }

    fn summary(&self) -> HistogramSummary {
        let domain_timestamp = self.domain_last_at_nanos.map(Timestamp::from_unix_nanos);
        HistogramSummary {
            capacity: None,
            rolling_histograms: RollingHistogramSummary {
                wall_1m: match current_wall_unix_nanos() {
                    Some(now) => self.wall_1m.summary_at(
                        now,
                        ONE_MINUTE,
                        WALL_HISTOGRAM_1M_STEP,
                        self.config,
                    ),
                    None => HistogramPercentileSummary::empty(),
                },
                wall_15m: match current_wall_unix_nanos() {
                    Some(now) => self.wall_15m.summary_at(
                        now,
                        FIFTEEN_MINUTES,
                        WALL_HISTOGRAM_15M_STEP,
                        self.config,
                    ),
                    None => HistogramPercentileSummary::empty(),
                },
                domain_1m: domain_timestamp.map(|now| {
                    self.domain_1m.summary_at(
                        now.unix_nanos(),
                        ONE_MINUTE,
                        DOMAIN_HISTOGRAM_1M_STEP,
                        self.config,
                    )
                }),
                domain_15m: domain_timestamp.map(|now| {
                    self.domain_15m.summary_at(
                        now.unix_nanos(),
                        FIFTEEN_MINUTES,
                        DOMAIN_HISTOGRAM_15M_STEP,
                        self.config,
                    )
                }),
            },
        }
    }
}

#[derive(Debug, Clone)]
struct HistogramPercentileSummary {
    p50: Option<f64>,
    p90: Option<f64>,
    p99: Option<f64>,
}

impl HistogramPercentileSummary {
    fn empty() -> Self {
        Self {
            p50: None,
            p90: None,
            p99: None,
        }
    }

    fn from_histogram(histogram: &HdrHistogram<u64>) -> Self {
        if histogram.is_empty() {
            return Self::empty();
        }
        Self {
            p50: Some(unscale_histogram_value(histogram.value_at_quantile(0.50))),
            p90: Some(unscale_histogram_value(histogram.value_at_quantile(0.90))),
            p99: Some(unscale_histogram_value(histogram.value_at_quantile(0.99))),
        }
    }
}

#[derive(Debug, Clone)]
struct RollingHistogramSummary {
    wall_1m: HistogramPercentileSummary,
    wall_15m: HistogramPercentileSummary,
    domain_1m: Option<HistogramPercentileSummary>,
    domain_15m: Option<HistogramPercentileSummary>,
}

#[derive(Debug)]
struct CounterSeries {
    started_at: Instant,
    domain_started_at_nanos: AtomicI64,
    domain_last_at_nanos: AtomicI64,
    value: AtomicU64,
    rolling: RollingRates,
}

impl Default for CounterSeries {
    fn default() -> Self {
        let started_at = Instant::now();
        Self {
            started_at,
            domain_started_at_nanos: AtomicI64::new(NO_DOMAIN_TIMESTAMP),
            domain_last_at_nanos: AtomicI64::new(NO_DOMAIN_TIMESTAMP),
            value: AtomicU64::new(0),
            rolling: RollingRates::new(),
        }
    }
}

impl CounterSeries {
    /// Inspection samples a cumulative counter without adding work to its recorder.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "claims each cumulative event delta once outside publication"
        )
    )]
    fn observe_total(&self, total: u64) {
        let previous = self.value.fetch_max(total, AtomicOrdering::Relaxed);
        if total >= previous {
            let delta = total
                .checked_sub(previous)
                .assured("the sampled total does not precede its previously claimed value");
            self.rolling
                .observe(delta, self.started_at, None, Instant::now());
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot(snapshot: &MetricCounterSnapshot) -> Self {
        let started_at = match snapshot
            .started_at_wall_nanos
            .and_then(instant_from_wall_unix_nanos)
        {
            Some(started_at) => started_at,
            None => started_at_from_elapsed(snapshot.elapsed_seconds),
        };
        let (started_at, rolling) =
            RollingRates::from_snapshot(snapshot.rolling.as_ref(), started_at);
        Self {
            started_at,
            domain_started_at_nanos: AtomicI64::new(
                snapshot
                    .domain_started_at_nanos
                    .unwrap_or(NO_DOMAIN_TIMESTAMP),
            ),
            domain_last_at_nanos: AtomicI64::new(
                snapshot.domain_last_at_nanos.unwrap_or(NO_DOMAIN_TIMESTAMP),
            ),
            value: AtomicU64::new(snapshot.value),
            rolling,
        }
    }

    fn increment(&self, value: u64, domain_timestamp: Option<Timestamp>) {
        self.increment_at(value, domain_timestamp, Instant::now());
    }

    /// As [`Self::increment`], at a reading of the clock that the series of one batch share.
    fn increment_at(&self, value: u64, domain_timestamp: Option<Timestamp>, now: Instant) {
        self.value.fetch_add(value, AtomicOrdering::Relaxed);
        self.observe_domain_timestamp(domain_timestamp);
        self.rolling
            .observe(value, self.started_at, domain_timestamp, now);
    }

    fn observe_domain_timestamp(&self, domain_timestamp: Option<Timestamp>) {
        if let Some(domain_timestamp) = domain_timestamp {
            observe_domain_timestamp(
                &self.domain_started_at_nanos,
                &self.domain_last_at_nanos,
                domain_timestamp,
            );
        }
    }

    fn to_snapshot(&self, key: MetricKey) -> MetricCounterSnapshot {
        MetricCounterSnapshot {
            key: key.into(),
            elapsed_seconds: self.started_at.elapsed().as_secs_f64(),
            started_at_wall_nanos: wall_unix_nanos_from_instant(self.started_at),
            domain_started_at_nanos: optional_domain_timestamp(&self.domain_started_at_nanos),
            domain_last_at_nanos: optional_domain_timestamp(&self.domain_last_at_nanos),
            rolling: Some(self.rolling.to_snapshot(self.started_at)),
            value: self.value.load(AtomicOrdering::Relaxed),
        }
    }

    fn summary(&self) -> CounterSummary {
        let value = self.value.load(AtomicOrdering::Relaxed);
        CounterSummary {
            value,
            wall_rate_per_sec: wall_rate(value, self.started_at),
            domain_rate_per_sec: domain_rate(
                value,
                &self.domain_started_at_nanos,
                &self.domain_last_at_nanos,
            ),
            rolling: self.rolling.summary(
                self.started_at,
                optional_domain_timestamp(&self.domain_last_at_nanos)
                    .map(Timestamp::from_unix_nanos),
            ),
        }
    }
}

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one retained metric series",
        bound = "fixed rolling histogram buckets and one admitted observation or batch; no guard \
                 crosses await",
        reason = "the recorder retains this series instead of discovering it per observation"
    )
)]
struct HistogramSeries {
    started_at: Instant,
    domain_started_at_nanos: AtomicI64,
    domain_last_at_nanos: AtomicI64,
    capacity: AtomicU64,
    /// Whether anything was ever recorded. It is set while the rolling histograms are locked for
    /// the recording, so a reader that sees it and then locks them also sees that recording.
    observed: AtomicBool,
    rolling_histograms: Mutex<RollingHistograms>,
}

impl HistogramSeries {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new(buckets: &'static [f64]) -> Self {
        Self::with_held(buckets, None)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn with_held(buckets: &'static [f64], held: Option<HeldBytes>) -> Self {
        Self {
            started_at: Instant::now(),
            domain_started_at_nanos: AtomicI64::new(NO_DOMAIN_TIMESTAMP),
            domain_last_at_nanos: AtomicI64::new(NO_DOMAIN_TIMESTAMP),
            capacity: AtomicU64::new(NO_HISTOGRAM_CAPACITY),
            observed: AtomicBool::new(false),
            rolling_histograms: Mutex::new(RollingHistograms::new(buckets, held)),
        }
    }

    /// Records one observation or one batch: it reads the wall clock once and locks the rolling
    /// histograms once, however many samples a batch holds.
    fn record(
        &self,
        samples: HistogramSamples<'_>,
        capacity: Option<u64>,
        domain_timestamp: Option<Timestamp>,
    ) {
        if let Some(capacity) = capacity {
            self.capacity.store(capacity, AtomicOrdering::Relaxed);
        }
        let domain_now_nanos = match domain_timestamp {
            Some(domain_timestamp) => {
                observe_domain_timestamp(
                    &self.domain_started_at_nanos,
                    &self.domain_last_at_nanos,
                    domain_timestamp,
                );
                Some(domain_timestamp.unix_nanos())
            }
            None => None,
        };
        let wall_now_nanos = current_wall_unix_nanos();
        let mut rolling_histograms = self.rolling_histograms.lock();
        rolling_histograms.record(samples, wall_now_nanos, domain_now_nanos);
        self.observed.store(true, AtomicOrdering::Relaxed);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot(snapshot: &MetricHistogramSnapshot) -> Self {
        Self::from_snapshot_with_held(snapshot, None)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "snapshot installation constructs one retained metric generation"
        )
    )]
    fn from_snapshot_with_held(
        snapshot: &MetricHistogramSnapshot,
        held: Option<HeldBytes>,
    ) -> Self {
        let started_at = match snapshot
            .started_at_wall_nanos
            .and_then(instant_from_wall_unix_nanos)
        {
            Some(started_at) => started_at,
            None => started_at_from_elapsed(snapshot.elapsed_seconds),
        };
        let buckets = internal_buckets_for_metric(&snapshot.key.metric);
        Self {
            started_at,
            domain_started_at_nanos: AtomicI64::new(
                snapshot
                    .domain_started_at_nanos
                    .unwrap_or(NO_DOMAIN_TIMESTAMP),
            ),
            domain_last_at_nanos: AtomicI64::new(
                snapshot.domain_last_at_nanos.unwrap_or(NO_DOMAIN_TIMESTAMP),
            ),
            capacity: AtomicU64::new(NO_HISTOGRAM_CAPACITY),
            observed: AtomicBool::new(snapshot.rolling_histograms.is_some()),
            rolling_histograms: Mutex::new(RollingHistograms::from_snapshot(
                snapshot.rolling_histograms.as_ref(),
                started_at,
                buckets,
                held,
            )),
        }
    }

    fn to_snapshot(&self, key: MetricKey) -> MetricHistogramSnapshot {
        MetricHistogramSnapshot {
            key: key.into(),
            elapsed_seconds: self.started_at.elapsed().as_secs_f64(),
            started_at_wall_nanos: wall_unix_nanos_from_instant(self.started_at),
            domain_started_at_nanos: optional_domain_timestamp(&self.domain_started_at_nanos),
            domain_last_at_nanos: optional_domain_timestamp(&self.domain_last_at_nanos),
            rolling_rates: None,
            rolling_histograms: Some(
                self.rolling_histograms
                    .lock()
                    .capture_snapshot(self.started_at),
            ),
            bucket_counts: Vec::new(),
            count: 0,
            sum: 0.0,
        }
    }

    fn summary(&self) -> HistogramSummary {
        let domain_timestamp =
            optional_domain_timestamp(&self.domain_last_at_nanos).map(Timestamp::from_unix_nanos);
        HistogramSummary {
            capacity: optional_histogram_capacity(&self.capacity),
            rolling_histograms: self.rolling_histograms.lock().summary(domain_timestamp),
        }
    }

    fn was_observed(&self) -> bool {
        self.observed.load(AtomicOrdering::Relaxed)
    }
}

#[derive(Debug, Clone)]
struct HistogramSummary {
    capacity: Option<u64>,
    rolling_histograms: RollingHistogramSummary,
}

#[derive(Debug, Clone)]
struct CounterSummary {
    value: u64,
    wall_rate_per_sec: f64,
    domain_rate_per_sec: Option<f64>,
    rolling: RollingRateSummary,
}

#[derive(Debug, Clone, Default)]
struct AggregatedRollingRateSummary {
    wall_1m_per_sec: Option<f64>,
    wall_15m_per_sec: Option<f64>,
    domain_1m_per_sec: Option<f64>,
    domain_15m_per_sec: Option<f64>,
}

#[derive(Debug, Clone, Default)]
struct AggregatedCounterSummary {
    value: u64,
    wall_rate_per_sec: f64,
    domain_rate_per_sec: Option<f64>,
    rolling: AggregatedRollingRateSummary,
}

impl AggregatedCounterSummary {
    fn add(&mut self, summary: CounterSummary) {
        self.value = self
            .value
            .checked_add(summary.value)
            .assured("both totals count events this cluster already observed");
        self.wall_rate_per_sec += summary.wall_rate_per_sec;
        self.domain_rate_per_sec =
            add_optional_metric(self.domain_rate_per_sec, summary.domain_rate_per_sec);
        self.rolling.wall_1m_per_sec = add_optional_metric(
            self.rolling.wall_1m_per_sec,
            summary.rolling.wall_1m_per_sec,
        );
        self.rolling.wall_15m_per_sec = add_optional_metric(
            self.rolling.wall_15m_per_sec,
            summary.rolling.wall_15m_per_sec,
        );
        self.rolling.domain_1m_per_sec = add_optional_metric(
            self.rolling.domain_1m_per_sec,
            summary.rolling.domain_1m_per_sec,
        );
        self.rolling.domain_15m_per_sec = add_optional_metric(
            self.rolling.domain_15m_per_sec,
            summary.rolling.domain_15m_per_sec,
        );
    }
}

/// The handle a runtime, an ingestor quiesce control, or a branch task keeps to record
/// measurements. Every series lives together for as long as the node does, so the handle is one
/// `Arc` over all of them and cloning it costs a single refcount.
#[derive(Debug, Clone)]
pub struct RuntimeMetrics {
    series: Arc<MetricSeries>,
}

impl RuntimeMetrics {
    /// The counters of every error `node` in `domain` handles, which its domain's routing and its
    /// intake resolve once and count through without looking anything up.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds a node's retained error counters once")
    )]
    pub(crate) fn node_message_errors(
        &self,
        domain: &DomainName,
        node: &NodeRef,
    ) -> NodeMessageErrors {
        message_errors::MessageErrorMetrics::node(&self.series.message_errors, domain, node)
    }

    /// Sets how many of `domain`'s units break a node rule now.
    pub(crate) fn set_placement_node_rule_units(
        &self,
        domain: &DomainName,
        counts: crate::registry::NodeRuleUnitCounts,
    ) {
        let prometheus = &self.series.prometheus;
        prometheus
            .placement_violating_units
            .with_label_values(&[domain.as_str()])
            .set(i64::try_from(counts.violating).assured("a count of scheduled units fits in i64"));
        prometheus
            .placement_waiting_units
            .with_label_values(&[domain.as_str()])
            .set(i64::try_from(counts.waiting).assured("a count of scheduled units fits in i64"));
    }

    /// Removes `domain`'s placement gauges, once it has no node rule or no longer exists.
    pub(crate) fn remove_placement_node_rule_units(&self, domain: &DomainName) {
        let prometheus = &self.series.prometheus;
        for gauge in [
            &prometheus.placement_violating_units,
            &prometheus.placement_waiting_units,
        ] {
            if let Err(error) = gauge.remove_label_values(&[domain.as_str()]) {
                tracing::debug!(
                    domain = domain.as_str(),
                    %error,
                    "placement gauge had no series for the domain"
                );
            }
        }
    }

    /// Sets how many stateful units of `domain` currently have fewer assigned replicas than the
    /// cluster asks for.
    pub(crate) fn set_placement_under_replicated_units(&self, domain: &DomainName, count: usize) {
        self.series
            .prometheus
            .placement_under_replicated_units
            .with_label_values(&[domain.as_str()])
            .set(i64::try_from(count).assured("a count of scheduled units fits in i64"));
    }

    /// Removes `domain`'s under-replicated units gauge once the domain leaves the schedule.
    pub(crate) fn remove_placement_under_replicated_units(&self, domain: &DomainName) {
        if let Err(error) = self
            .series
            .prometheus
            .placement_under_replicated_units
            .remove_label_values(&[domain.as_str()])
        {
            tracing::debug!(
                domain = domain.as_str(),
                %error,
                "under-replicated placement gauge had no series for the domain"
            );
        }
    }

    /// Install the families projecting the node's storage keys and its key-source checks.
    pub(crate) fn install_storage_keys(
        &self,
        keys: nervix_storage_keys::StorageKeys,
        observations: StorageKeyObservations,
    ) {
        self.series
            .prometheus
            .registry
            .register(storage_keys::collector(keys, observations))
            .assured(
                "a node installs its storage key families once, before publishing its listeners",
            );
    }

    pub(crate) fn install_control_plane_cadences(
        &self,
        capabilities: &nervix_models::ControlPlaneCapabilities,
    ) {
        self.series
            .prometheus
            .registry
            .register(Box::new(control_plane::ControlPlaneCadences::new(
                capabilities,
            )))
            .assured(
                "a node installs its immutable cadence family once, before publishing its \
                 listeners",
            );
    }
}

#[derive(Debug)]
struct BranchCounterEntry {
    series: Arc<CounterSeries>,
    _held: HeldBytes,
}

#[derive(Debug)]
struct BranchHistogramEntry {
    series: Arc<HistogramSeries>,
    _held: HeldBytes,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LiveBranchScope {
    domain: String,
    parametrizer: String,
    physical_node_id: Option<ClusterNodeName>,
}

/// Every series one node records into, plus the Prometheus registry they are exported through.
#[derive(Debug)]
struct MetricSeries {
    inferencer: Arc<inferencer::InferencerStateMetricSeries>,
    message_errors: Arc<message_errors::MessageErrorMetrics>,
    relay_waits: Arc<relay_waits::RelayWaitMetrics>,
    state_changes: Arc<state_changes::StateChangeMetrics>,
    connector: ConnectorInteractionMetrics,
    /// Whose account the series kept for one branch count in.
    accounts: MemoryAccounts,
    shared_keys: DashMap<MetricKey, Arc<MetricKey>>,
    live_branch_scopes: DashMap<LiveBranchScope, Arc<LiveBranchScope>>,
    counters: DashMap<MetricKey, Arc<CounterSeries>>,
    histograms: DashMap<MetricKey, Arc<HistogramSeries>>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the node's metric store keeps series per branch; move each branch's series into its parts in https://app.clickup.com/t/1k5v1m77bnr"
        )
    )]
    branch_counters: DashMap<BranchMetricKey, BranchCounterEntry>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the node's metric store keeps series per branch; move each branch's series into its parts in https://app.clickup.com/t/1k5v1m77bnr"
        )
    )]
    branch_histograms: DashMap<BranchMetricKey, BranchHistogramEntry>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the node's metric store keeps series per branch; move each branch's series into its parts in https://app.clickup.com/t/1k5v1m77bnr"
        )
    )]
    branch_references: DashMap<LiveBranchMetricKey, BranchReferences>,
    entrypoint_branches: DashMap<EntrypointBranchMetricKey, Arc<AtomicU64>>,
    prometheus: PrometheusMetrics,
}

impl MetricSeries {
    fn intern_key(&self, key: MetricKey) -> Arc<MetricKey> {
        if let Some(existing) = self.shared_keys.get(&key) {
            return Arc::clone(existing.value());
        }
        match self.shared_keys.entry(key.clone()) {
            Entry::Occupied(entry) => Arc::clone(entry.get()),
            Entry::Vacant(entry) => {
                let shared = Arc::new(key);
                entry.insert(Arc::clone(&shared));
                shared
            }
        }
    }

    fn lookup_interned_key(&self, key: &MetricKey) -> Option<Arc<MetricKey>> {
        self.shared_keys
            .get(key)
            .map(|entry| Arc::clone(entry.value()))
    }

    fn intern_live_branch_scope(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        physical_node_id: Option<&ClusterNodeName>,
    ) -> Arc<LiveBranchScope> {
        let scope = LiveBranchScope {
            domain: domain.as_str().to_string(),
            parametrizer: parametrizer.as_str().to_string(),
            physical_node_id: physical_node_id.cloned(),
        };
        if let Some(existing) = self.live_branch_scopes.get(&scope) {
            return Arc::clone(existing.value());
        }
        match self.live_branch_scopes.entry(scope.clone()) {
            Entry::Occupied(entry) => Arc::clone(entry.get()),
            Entry::Vacant(entry) => {
                let shared = Arc::new(scope);
                entry.insert(Arc::clone(&shared));
                shared
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, EnumIter)]
#[strum(serialize_all = "lowercase")]
pub(crate) enum BranchEvictionReason {
    Lru,
    Ttl,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LiveBranchMetricKey {
    scope: Arc<LiveBranchScope>,
    fingerprint: Option<BranchKeyFingerprint>,
}

#[derive(Debug)]
struct BranchReferences {
    count: usize,
    eviction_reason: Option<BranchEvictionReason>,
    _held: HeldBytes,
}

#[derive(Debug, Clone)]
struct PrometheusMetrics {
    registry: Registry,
    command_execution: CommandExecutionMetrics,
    restore_staging: RestoreStagingMetrics,
    maintenance: MaintenanceMetrics,
    node_loss: NodeLossMetrics,
    client_traffic: ClientTrafficMetrics,
    /// Registered empty and filled in once the node's transport, executor and consensus observer
    /// exist. See [`RuntimeMetrics::install_node_observations`].
    interconnection: Arc<InterconnectionCollector>,
    messages_total: IntCounterVec,
    batches_total: IntCounterVec,
    bytes_total: IntCounterVec,
    messages_per_batch: HistogramVec,
    delivery_latency_seconds: HistogramVec,
    relay_buffer_len: HistogramVec,
    branches: IntGaugeVec,
    entrypoint_branches: IntGaugeVec,
    placement_violating_units: IntGaugeVec,
    placement_waiting_units: IntGaugeVec,
    placement_under_replicated_units: IntGaugeVec,
    branch_evictions_total: IntCounterVec,
    window_state_recoveries_total: IntCounterVec,
    window_dropped_rows_total: IntCounterVec,
    graph_node_lost_branches_total: IntCounterVec,
    parametrizer_partition_epoch: IntGaugeVec,
    parametrizer_partition_keys_pending: IntGaugeVec,
    parametrizer_partition_keys_claimed_total: IntCounterVec,
    ingestor_quiesce_buffered_records: IntGaugeVec,
    ingestor_quiesce_buffered_bytes: IntGaugeVec,
    ingestor_quiesce_dropped_total: IntCounterVec,
    ingestor_quiesce_rejected_total: IntCounterVec,
    ingestor_unfolding_refused_total: IntCounterVec,
    ingestor_transport_redeliveries_total: IntCounterVec,
    ingestor_decode_rejections_total: IntCounterVec,
    ingestor_oversized_payloads_total: IntCounterVec,
    ingestor_header_values_dropped_total: IntCounterVec,
    ingestor_rate_limit_paused_total: IntCounterVec,
    ingestor_rate_limit_returned_total: IntCounterVec,
    ingestor_rate_limit_throttled_total: IntCounterVec,
    ingestor_rate_limit_pause_seconds_total: CounterVec,
    ingestor_rate_limit_rejected_total: IntCounterVec,
    ingestor_rate_limit_program_rejections_total: IntCounterVec,
    session_subscriptions: IntGaugeVec,
    session_subscription_dropped_rows_total: IntCounterVec,
    client_ingestor_producers: IntGaugeVec,
    client_ingestor_forwarded_producers: IntGaugeVec,
    client_ingestor_outstanding_batches: IntGaugeVec,
    client_ingestor_outstanding_bytes: IntGaugeVec,
    client_ingestor_admitted_batches: IntGaugeVec,
    client_ingestor_submissions_total: IntCounterVec,
    client_emitter_consumers: IntGaugeVec,
    client_emitter_forwarded_consumers: IntGaugeVec,
    client_emitter_forwarded_retained_batches: IntGaugeVec,
    client_emitter_forwarded_retained_bytes: IntGaugeVec,
    client_emitter_retained_batches: IntGaugeVec,
    client_emitter_retained_bytes: IntGaugeVec,
    client_emitter_incomplete_batches: IntGaugeVec,
    client_emitter_retries_total: IntCounterVec,
    client_emitter_acks_total: IntCounterVec,
    client_emitter_rejections_total: IntCounterVec,
}

#[derive(Debug, Clone)]
pub(crate) struct IngestorQuiesceMetrics {
    series: Arc<IngestorQuiesceSeries>,
}

#[derive(Debug)]
struct IngestorQuiesceSeries {
    /// The entity the series name, whose quiesce they count.
    entity: nervix_models::IngestorEntityKind,
    buffered_records: IntGauge,
    buffered_bytes: IntGauge,
    dropped: IntCounter,
    rejected: IntCounter,
    endpoint: Option<IngestorEndpointMetrics>,
}

struct JemallocMetricsCollector {
    epoch: epoch_mib,
    active: stats::active_mib,
    allocated: stats::allocated_mib,
    mapped: stats::mapped_mib,
    metadata: stats::metadata_mib,
    resident: stats::resident_mib,
    retained: stats::retained_mib,
    active_gauge: Gauge,
    allocated_gauge: Gauge,
    mapped_gauge: Gauge,
    metadata_gauge: Gauge,
    resident_gauge: Gauge,
    retained_gauge: Gauge,
    descs: Vec<Desc>,
}

impl Default for RuntimeMetrics {
    fn default() -> Self {
        Self::counting_in(MemoryAccounts::of_node(&HeldMemory::new()))
    }
}

impl RuntimeMetrics {
    /// Metrics whose per-branch series report their retained memory on the `branches` line of the
    /// account, among `accounts`, of the unit that records them.
    pub(crate) fn counting_in(accounts: MemoryAccounts) -> Self {
        let prometheus = PrometheusMetrics::new();
        let connector = ConnectorInteractionMetrics::register(&prometheus.registry);
        let inferencer = inferencer::InferencerStateMetricSeries::register(&prometheus.registry);
        let message_errors = message_errors::MessageErrorMetrics::register(&prometheus.registry);
        let relay_waits = relay_waits::RelayWaitMetrics::register(&prometheus.registry);
        let state_changes = state_changes::StateChangeMetrics::register(&prometheus.registry);
        Self {
            series: Arc::new(MetricSeries {
                inferencer,
                message_errors,
                relay_waits,
                state_changes,
                connector,
                accounts,
                shared_keys: DashMap::new(),
                live_branch_scopes: DashMap::new(),
                counters: DashMap::new(),
                histograms: DashMap::new(),
                branch_counters: DashMap::new(),
                branch_histograms: DashMap::new(),
                branch_references: DashMap::new(),
                entrypoint_branches: DashMap::new(),
                prometheus,
            }),
        }
    }
}

impl PrometheusMetrics {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new() -> Self {
        let registry = Registry::new();
        let messages_total = IntCounterVec::new(
            Opts::new(
                MESSAGES_TOTAL,
                "Total graph messages observed by Nervix runtime targets.",
            )
            .namespace("nervix"),
            PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let batches_total = IntCounterVec::new(
            Opts::new(
                BATCHES_TOTAL,
                "Total graph batches observed by Nervix runtime targets.",
            )
            .namespace("nervix"),
            PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let bytes_total = IntCounterVec::new(
            Opts::new(
                BYTES_TOTAL,
                "Total graph bytes observed by Nervix runtime targets.",
            )
            .namespace("nervix"),
            PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let messages_per_batch = HistogramVec::new(
            HistogramOpts::new(
                MESSAGES_PER_BATCH,
                "Raw graph messages per batch observed by Nervix runtime targets.",
            )
            .namespace("nervix")
            .buckets(MESSAGE_BATCH_BUCKETS.to_vec()),
            PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let delivery_latency_seconds = HistogramVec::new(
            HistogramOpts::new(
                DELIVERY_LATENCY_SECONDS,
                "Raw graph delivery latency in seconds observed by Nervix runtime targets.",
            )
            .namespace("nervix")
            .buckets(LATENCY_BUCKETS.to_vec()),
            PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let relay_buffer_len = HistogramVec::new(
            HistogramOpts::new(
                RELAY_BUFFER_LEN,
                "Runtime relay buffer occupancy observed by Nervix runtime targets.",
            )
            .namespace("nervix")
            .buckets(RELAY_BUFFER_LEN_BUCKETS.to_vec()),
            PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let branches = IntGaugeVec::new(
            Opts::new(BRANCHES, "Live branches observed on this Nervix node.").namespace("nervix"),
            BRANCH_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let entrypoint_branches = IntGaugeVec::new(
            Opts::new(
                ENTRYPOINT_BRANCHES,
                "Current branch runtimes retained by a parametrized ingestor or reingestor route \
                 on this Nervix node.",
            )
            .namespace("nervix"),
            ENTRYPOINT_BRANCH_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let placement_violating_units = IntGaugeVec::new(
            Opts::new(
                PLACEMENT_VIOLATING_UNITS,
                "Units of a domain whose live owner a winning REQUIRE node rule does not admit, \
                 as this Nervix node observes them.",
            )
            .namespace("nervix"),
            PLACEMENT_UNIT_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let placement_waiting_units = IntGaugeVec::new(
            Opts::new(
                PLACEMENT_WAITING_UNITS,
                "Units of a domain with no live owner their node rules admit and no cluster node \
                 that satisfies them, as this Nervix node observes them.",
            )
            .namespace("nervix"),
            PLACEMENT_UNIT_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let placement_under_replicated_units = IntGaugeVec::new(
            Opts::new(
                PLACEMENT_UNDER_REPLICATED_UNITS,
                "Stateful units of a domain that currently have fewer assigned replicas than the \
                 cluster asks for, as this Nervix node observes the committed schedule.",
            )
            .namespace("nervix"),
            PLACEMENT_UNIT_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let parametrizer_partition_epoch = IntGaugeVec::new(
            Opts::new(
                PARAMETRIZER_PARTITION_EPOCH,
                "The partition epoch a parametrizer executes in on this Nervix node.",
            )
            .namespace("nervix"),
            BRANCH_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let parametrizer_partition_keys_pending = IntGaugeVec::new(
            Opts::new(
                PARAMETRIZER_PARTITION_KEYS_PENDING,
                "Branch keys this Nervix node's units still have to move while their parametrizer \
                 changes its partition count: keys held outside their partition and keys being \
                 claimed.",
            )
            .namespace("nervix"),
            BRANCH_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let parametrizer_partition_keys_claimed_total = IntCounterVec::new(
            Opts::new(
                PARAMETRIZER_PARTITION_KEYS_CLAIMED_TOTAL,
                "Total branch keys this Nervix node's units claimed from the partition a previous \
                 partition count placed them in.",
            )
            .namespace("nervix"),
            BRANCH_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let window_state_recoveries_total = IntCounterVec::new(
            Opts::new(
                WINDOW_STATE_RECOVERIES_TOTAL,
                "Total restores of a window processor on this node in which branches continued \
                 from a copy published while they ran, losing the rows the window confirmed after \
                 it.",
            )
            .namespace("nervix"),
            WINDOW_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let window_dropped_rows_total = IntCounterVec::new(
            Opts::new(
                WINDOW_DROPPED_ROWS_TOTAL,
                "Total rows that rested in a window on this node when their branch was removed, \
                 by its TTL, by the limit of branches or because their parametrizer's list of \
                 branches came back without it. The window had confirmed them, and no result will \
                 include them.",
            )
            .namespace("nervix"),
            WINDOW_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let graph_node_lost_branches_total = IntCounterVec::new(
            Opts::new(
                GRAPH_NODE_LOST_BRANCHES_TOTAL,
                "Total branches of a graph node that ended on this node, with the state the graph \
                 node kept of them, because their parametrizer's list of branches came back from \
                 an older copy that does not name them.",
            )
            .namespace("nervix"),
            GRAPH_NODE_LOST_BRANCHES_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let branch_evictions_total = IntCounterVec::new(
            Opts::new(
                BRANCH_EVICTIONS_TOTAL,
                "Total branch keys evicted by Nervix.",
            )
            .namespace("nervix"),
            BRANCH_EVICTION_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_quiesce_buffered_records = IntGaugeVec::new(
            Opts::new(
                INGESTOR_QUIESCE_BUFFERED_RECORDS,
                "Current raw source payloads buffered while an ingestor is quiesced.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_quiesce_buffered_bytes = IntGaugeVec::new(
            Opts::new(
                INGESTOR_QUIESCE_BUFFERED_BYTES,
                "Current raw source payload bytes buffered while an ingestor is quiesced.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_quiesce_dropped_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_QUIESCE_DROPPED_TOTAL,
                "Total source payloads discarded under an ingestor quiesce contract.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_quiesce_rejected_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_QUIESCE_REJECTED_TOTAL,
                "Total endpoint requests rejected while an ingestor is quiesced.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_unfolding_refused_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_UNFOLDING_REFUSED_TOTAL,
                "Total endpoint payloads an ingestor did not deliver because the node could not \
                 unfold them at all: it is stopping, or the unfolding needs a charge larger than \
                 its whole memory class.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_transport_redeliveries_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_TRANSPORT_REDELIVERIES_TOTAL,
                "Total pending acknowledgements and rejections an ingestor discarded after its \
                 source reconnected, because the broker redelivers what the lost connection did \
                 not acknowledge.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_decode_rejections_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_DECODE_REJECTIONS_TOTAL,
                "Total payloads an ingestor consumed because its codec refused them, each offered \
                 as a decode rejection to the ingestor's own error arms.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_rate_limit_paused_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_RATE_LIMIT_PAUSED_TOTAL,
                "Total times an ingestor's execution unit paused its source because a RATE LIMIT \
                 PAUSE allowance had no room for the next payload.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_rate_limit_returned_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_RATE_LIMIT_RETURNED_TOTAL,
                "Total messages a RATE LIMIT PAUSE clause returned unconsumed to an ingestor's \
                 transport or answered not taken.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_rate_limit_throttled_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_RATE_LIMIT_THROTTLED_TOTAL,
                "Total payloads an ingestor consumed as THROTTLED errors because a RATE LIMIT \
                 SKIP allowance had no room at arrival.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_rate_limit_pause_seconds_total = CounterVec::new(
            Opts::new(
                INGESTOR_RATE_LIMIT_PAUSE_SECONDS_TOTAL,
                "Total seconds an ingestor's execution unit paused its source for its RATE LIMIT \
                 PAUSE allowances, on the physical clock.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_rate_limit_rejected_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_RATE_LIMIT_REJECTED_TOTAL,
                "Total payloads an ingestor consumed as rate_limit rejections because they cost \
                 more than a RATE LIMIT clause's BURST, so no allowance could ever admit them.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_rate_limit_program_rejections_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_RATE_LIMIT_PROGRAM_REJECTIONS_TOTAL,
                "Total payloads an ingestor consumed as rate_limit rejections because a RATE \
                 LIMIT measure failed on them.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_oversized_payloads_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_OVERSIZED_PAYLOADS_TOTAL,
                "Total payloads an ingestor's source dropped because they exceed its client's \
                 message size bound, such as a Syslog UDP datagram larger than max_message_size.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let ingestor_header_values_dropped_total = IntCounterVec::new(
            Opts::new(
                INGESTOR_HEADER_VALUES_DROPPED_TOTAL,
                "Total transport header values an ingestor discarded because their bytes are not \
                 valid UTF-8, without discarding the containing message.",
            )
            .namespace("nervix"),
            INGESTOR_QUIESCE_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        registry.register(Box::new(messages_total.clone())).assured(
            "this registry is built here and each metric is registered once under a distinct name",
        );
        registry.register(Box::new(batches_total.clone())).assured(
            "this registry is built here and each metric is registered once under a distinct name",
        );
        registry.register(Box::new(bytes_total.clone())).assured(
            "this registry is built here and each metric is registered once under a distinct name",
        );
        registry
            .register(Box::new(messages_per_batch.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(delivery_latency_seconds.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(relay_buffer_len.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry.register(Box::new(branches.clone())).assured(
            "this registry is built here and each metric is registered once under a distinct name",
        );
        registry
            .register(Box::new(entrypoint_branches.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        for collector in [
            &placement_violating_units,
            &placement_waiting_units,
            &placement_under_replicated_units,
        ] {
            registry.register(Box::new(collector.clone())).assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        }
        for collector in [
            &parametrizer_partition_epoch,
            &parametrizer_partition_keys_pending,
        ] {
            registry.register(Box::new(collector.clone())).assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        }
        registry
            .register(Box::new(parametrizer_partition_keys_claimed_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(branch_evictions_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(window_state_recoveries_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(window_dropped_rows_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(graph_node_lost_branches_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_quiesce_buffered_records.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_quiesce_buffered_bytes.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_quiesce_dropped_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_quiesce_rejected_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_unfolding_refused_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_transport_redeliveries_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_decode_rejections_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_oversized_payloads_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        for family in [
            &ingestor_rate_limit_paused_total,
            &ingestor_rate_limit_returned_total,
            &ingestor_rate_limit_throttled_total,
            &ingestor_rate_limit_rejected_total,
            &ingestor_rate_limit_program_rejections_total,
        ] {
            registry.register(Box::new(family.clone())).assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        }
        registry
            .register(Box::new(ingestor_rate_limit_pause_seconds_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        registry
            .register(Box::new(ingestor_header_values_dropped_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        let session_subscriptions = IntGaugeVec::new(
            Opts::new(
                SESSION_SUBSCRIPTIONS,
                "Open session subscriptions this node delivers from the relay. The node \
                 advertises interest in the relay to the cluster exactly while this is above zero.",
            )
            .namespace("nervix"),
            SESSION_SUBSCRIPTION_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        registry
            .register(Box::new(session_subscriptions.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        let session_subscription_dropped_rows_total = IntCounterVec::new(
            Opts::new(
                SESSION_SUBSCRIPTION_DROPPED_ROWS_TOTAL,
                "Rows dropping session subscriptions on this node discarded because their session \
                 could not take them in time.",
            )
            .namespace("nervix"),
            SESSION_SUBSCRIPTION_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        registry
            .register(Box::new(session_subscription_dropped_rows_total.clone()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        let client_ingestor_producers = IntGaugeVec::new(
            Opts::new(
                CLIENT_INGESTOR_PRODUCERS,
                "Producers attached to a client ingestor this node executes.",
            )
            .namespace("nervix"),
            CLIENT_INGESTOR_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let client_ingestor_forwarded_producers = IntGaugeVec::new(
            Opts::new(
                CLIENT_INGESTOR_FORWARDED_PRODUCERS,
                "Producers of a client ingestor this node executes whose sessions another node \
                 serves.",
            )
            .namespace("nervix"),
            CLIENT_INGESTOR_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let client_ingestor_outstanding_batches = IntGaugeVec::new(
            Opts::new(
                CLIENT_INGESTOR_OUTSTANDING_BATCHES,
                "Batches the producers of a client ingestor submitted and have no outcome for yet.",
            )
            .namespace("nervix"),
            CLIENT_INGESTOR_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let client_ingestor_outstanding_bytes = IntGaugeVec::new(
            Opts::new(
                CLIENT_INGESTOR_OUTSTANDING_BYTES,
                "Arrow IPC bytes of the batches a client ingestor's producers have outstanding.",
            )
            .namespace("nervix"),
            CLIENT_INGESTOR_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let client_ingestor_admitted_batches = IntGaugeVec::new(
            Opts::new(
                CLIENT_INGESTOR_ADMITTED_BATCHES,
                "Batches of a client ingestor holding a slot of its acknowledgement window: being \
                 admitted, or admitted and awaiting their acknowledgement.",
            )
            .namespace("nervix"),
            CLIENT_INGESTOR_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let client_ingestor_submissions_total = IntCounterVec::new(
            Opts::new(
                CLIENT_INGESTOR_SUBMISSIONS_TOTAL,
                "Batches a client ingestor answered, by outcome and cause.",
            )
            .namespace("nervix"),
            CLIENT_INGESTOR_SUBMISSION_PROMETHEUS_LABELS,
        )
        .assured(
            "the metric name, help text and label names are constants that satisfy Prometheus \
             naming rules",
        );
        let client_ingestor_collectors: [Box<dyn prometheus::core::Collector>; 6] = [
            Box::new(client_ingestor_producers.clone()),
            Box::new(client_ingestor_forwarded_producers.clone()),
            Box::new(client_ingestor_outstanding_batches.clone()),
            Box::new(client_ingestor_outstanding_bytes.clone()),
            Box::new(client_ingestor_admitted_batches.clone()),
            Box::new(client_ingestor_submissions_total.clone()),
        ];
        for collector in client_ingestor_collectors {
            registry.register(collector).assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        }
        let emitter_gauge = |name, help| {
            IntGaugeVec::new(
                Opts::new(name, help).namespace("nervix"),
                CLIENT_EMITTER_PROMETHEUS_LABELS,
            )
            .assured("client emitter metric names and labels are fixed valid Prometheus names")
        };
        let emitter_counter = |name, help| {
            IntCounterVec::new(
                Opts::new(name, help).namespace("nervix"),
                CLIENT_EMITTER_PROMETHEUS_LABELS,
            )
            .assured("client emitter metric names and labels are fixed valid Prometheus names")
        };
        let client_emitter_consumers = emitter_gauge(
            CLIENT_EMITTER_CONSUMERS,
            "Application consumers attached to this client emitter.",
        );
        let client_emitter_forwarded_consumers = emitter_gauge(
            CLIENT_EMITTER_FORWARDED_CONSUMERS,
            "Client emitter consumers served on another node.",
        );
        let client_emitter_forwarded_retained_batches = emitter_gauge(
            CLIENT_EMITTER_FORWARDED_RETAINED_BATCHES,
            "Retained output batches assigned to consumers served on another node.",
        );
        let client_emitter_forwarded_retained_bytes = emitter_gauge(
            CLIENT_EMITTER_FORWARDED_RETAINED_BYTES,
            "Arrow IPC bytes retained for consumers served on another node.",
        );
        let client_emitter_retained_batches = emitter_gauge(
            CLIENT_EMITTER_RETAINED_BATCHES,
            "Client emitter output batches still awaiting application settlement.",
        );
        let client_emitter_retained_bytes = emitter_gauge(
            CLIENT_EMITTER_RETAINED_BYTES,
            "Arrow IPC bytes retained while client emitter output awaits application settlement.",
        );
        let client_emitter_incomplete_batches = emitter_gauge(
            CLIENT_EMITTER_INCOMPLETE_BATCHES,
            "Assigned output batches awaiting application processing.",
        );
        let client_emitter_retries_total = emitter_counter(
            CLIENT_EMITTER_RETRIES_TOTAL,
            "Client emitter output attempts revoked for retry, timeout or consumer loss.",
        );
        let client_emitter_acks_total = emitter_counter(
            CLIENT_EMITTER_ACKS_TOTAL,
            "Client emitter output batches acknowledged by applications.",
        );
        let client_emitter_rejections_total = emitter_counter(
            CLIENT_EMITTER_REJECTIONS_TOTAL,
            "Client emitter output batches rejected by applications.",
        );
        let client_emitter_collectors: [Box<dyn prometheus::core::Collector>; 10] = [
            Box::new(client_emitter_consumers.clone()),
            Box::new(client_emitter_forwarded_consumers.clone()),
            Box::new(client_emitter_forwarded_retained_batches.clone()),
            Box::new(client_emitter_forwarded_retained_bytes.clone()),
            Box::new(client_emitter_retained_batches.clone()),
            Box::new(client_emitter_retained_bytes.clone()),
            Box::new(client_emitter_incomplete_batches.clone()),
            Box::new(client_emitter_retries_total.clone()),
            Box::new(client_emitter_acks_total.clone()),
            Box::new(client_emitter_rejections_total.clone()),
        ];
        for collector in client_emitter_collectors {
            registry.register(collector).assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        }
        registry
            .register(Box::new(JemallocMetricsCollector::new()))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );
        let interconnection = Arc::new(InterconnectionCollector::new());
        registry
            .register(Box::new(InterconnectionCollectorHandle {
                collector: Arc::clone(&interconnection),
            }))
            .assured(
                "this registry is built here and each metric is registered once under a distinct \
                 name",
            );

        let command_execution = CommandExecutionMetrics::register(&registry);
        let restore_staging = RestoreStagingMetrics::register(&registry);
        let maintenance = MaintenanceMetrics::register(&registry);
        let node_loss = NodeLossMetrics::register(&registry);
        let client_traffic = ClientTrafficMetrics::register(&registry);
        Self {
            registry,
            command_execution,
            restore_staging,
            maintenance,
            node_loss,
            client_traffic,
            interconnection,
            messages_total,
            batches_total,
            bytes_total,
            messages_per_batch,
            delivery_latency_seconds,
            relay_buffer_len,
            branches,
            entrypoint_branches,
            placement_violating_units,
            placement_waiting_units,
            placement_under_replicated_units,
            branch_evictions_total,
            window_state_recoveries_total,
            window_dropped_rows_total,
            graph_node_lost_branches_total,
            parametrizer_partition_epoch,
            parametrizer_partition_keys_pending,
            parametrizer_partition_keys_claimed_total,
            ingestor_quiesce_buffered_records,
            ingestor_quiesce_buffered_bytes,
            ingestor_quiesce_dropped_total,
            ingestor_quiesce_rejected_total,
            ingestor_unfolding_refused_total,
            ingestor_transport_redeliveries_total,
            ingestor_decode_rejections_total,
            ingestor_oversized_payloads_total,
            ingestor_header_values_dropped_total,
            ingestor_rate_limit_paused_total,
            ingestor_rate_limit_returned_total,
            ingestor_rate_limit_throttled_total,
            ingestor_rate_limit_pause_seconds_total,
            ingestor_rate_limit_rejected_total,
            ingestor_rate_limit_program_rejections_total,
            session_subscriptions,
            session_subscription_dropped_rows_total,
            client_ingestor_producers,
            client_ingestor_forwarded_producers,
            client_ingestor_outstanding_batches,
            client_ingestor_outstanding_bytes,
            client_ingestor_admitted_batches,
            client_ingestor_submissions_total,
            client_emitter_consumers,
            client_emitter_forwarded_consumers,
            client_emitter_forwarded_retained_batches,
            client_emitter_forwarded_retained_bytes,
            client_emitter_retained_batches,
            client_emitter_retained_bytes,
            client_emitter_incomplete_batches,
            client_emitter_retries_total,
            client_emitter_acks_total,
            client_emitter_rejections_total,
        }
    }

    fn counter(&self, key: &MetricKey) -> Option<IntCounter> {
        match key.metric {
            MESSAGES_TOTAL => Some(
                self.messages_total
                    .with_label_values(&prometheus_label_values(key)),
            ),
            BATCHES_TOTAL => Some(
                self.batches_total
                    .with_label_values(&prometheus_label_values(key)),
            ),
            BYTES_TOTAL => Some(
                self.bytes_total
                    .with_label_values(&prometheus_label_values(key)),
            ),
            _ => None,
        }
    }

    fn histogram(&self, key: &MetricKey) -> Option<Histogram> {
        match key.metric {
            MESSAGES_PER_BATCH => Some(
                self.messages_per_batch
                    .with_label_values(&prometheus_label_values(key)),
            ),
            DELIVERY_LATENCY_SECONDS => Some(
                self.delivery_latency_seconds
                    .with_label_values(&prometheus_label_values(key)),
            ),
            RELAY_BUFFER_LEN => Some(
                self.relay_buffer_len
                    .with_label_values(&prometheus_label_values(key)),
            ),
            _ => None,
        }
    }

    /// Withdraw one label set from the Prometheus registry.
    ///
    /// Removal reports an error when the label set was never registered, which happens whenever an
    /// entity is torn down before it produced its first observation of that metric. There is
    /// nothing to withdraw and nothing to report, which is what
    /// [`WITHDRAWN_SERIES_MAY_NOT_EXIST`] states at each removal below.
    fn remove(&self, key: &MetricKey) {
        let labels = prometheus_label_values(key);
        match key.metric {
            MESSAGES_TOTAL => {
                self.messages_total
                    .remove_label_values(&labels)
                    .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
            }
            BATCHES_TOTAL => {
                self.batches_total
                    .remove_label_values(&labels)
                    .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
            }
            BYTES_TOTAL => {
                self.bytes_total
                    .remove_label_values(&labels)
                    .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
            }
            MESSAGES_PER_BATCH => {
                self.messages_per_batch
                    .remove_label_values(&labels)
                    .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
            }
            DELIVERY_LATENCY_SECONDS => {
                self.delivery_latency_seconds
                    .remove_label_values(&labels)
                    .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
            }
            RELAY_BUFFER_LEN => {
                self.relay_buffer_len
                    .remove_label_values(&labels)
                    .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
            }
            _ => {}
        }
    }

    /// Every registered family, and `observed`: those built from what was read for this scrape
    /// alone.
    fn text(&self, observed: Vec<MetricFamily>) -> String {
        let encoder = TextEncoder::new();
        let mut metric_families = self.registry.gather();
        metric_families.extend(observed);
        metric_families.sort_by(|left, right| left.name().cmp(right.name()));
        for family in &mut metric_families {
            if family.get_field_type() != MetricType::HISTOGRAM
                || family.name() == connector::PUBLISH_DURATION
            {
                continue;
            }
            family
                .mut_metric()
                .retain(|metric| metric.get_histogram().sample_count() > 0);
        }
        metric_families.retain(|family| !family.get_metric().is_empty());
        let mut buffer = Vec::new();
        if encoder
            .encode(&metric_families, &mut buffer)
            .inspect_err(|error| Err::<(), _>(error).reported("encode Prometheus metrics"))
            .is_err()
        {
            return String::new();
        }
        match String::from_utf8(buffer) {
            Ok(text) => text,
            Err(error) => {
                Err::<(), _>(error).reported("decode Prometheus text exposition");
                String::new()
            }
        }
    }
}

impl JemallocMetricsCollector {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new() -> Self {
        let mut descs = Vec::new();
        let active_gauge = jemalloc_gauge(
            "active_bytes",
            "Total number of bytes in active pages allocated by the process.",
            &mut descs,
        );
        let allocated_gauge = jemalloc_gauge(
            "allocated_bytes",
            "Total number of bytes allocated by the process.",
            &mut descs,
        );
        let mapped_gauge = jemalloc_gauge(
            "mapped_bytes",
            "Total number of bytes in active extents mapped by the allocator.",
            &mut descs,
        );
        let metadata_gauge = jemalloc_gauge(
            "metadata_bytes",
            "Total number of bytes dedicated to jemalloc metadata.",
            &mut descs,
        );
        let resident_gauge = jemalloc_gauge(
            "resident_bytes",
            "Total number of bytes in physically resident data pages mapped by the allocator.",
            &mut descs,
        );
        let retained_gauge = jemalloc_gauge(
            "retained_bytes",
            "Total number of bytes in virtual memory mappings retained by jemalloc.",
            &mut descs,
        );

        Self {
            epoch: epoch::mib()
                .assured("the statically linked tikv-jemalloc build exposes this control key"),
            active: stats::active::mib()
                .assured("the statically linked tikv-jemalloc build exposes this control key"),
            allocated: stats::allocated::mib()
                .assured("the statically linked tikv-jemalloc build exposes this control key"),
            mapped: stats::mapped::mib()
                .assured("the statically linked tikv-jemalloc build exposes this control key"),
            metadata: stats::metadata::mib()
                .assured("the statically linked tikv-jemalloc build exposes this control key"),
            resident: stats::resident::mib()
                .assured("the statically linked tikv-jemalloc build exposes this control key"),
            retained: stats::retained::mib()
                .assured("the statically linked tikv-jemalloc build exposes this control key"),
            active_gauge,
            allocated_gauge,
            mapped_gauge,
            metadata_gauge,
            resident_gauge,
            retained_gauge,
            descs,
        }
    }
}

impl Collector for JemallocMetricsCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.epoch
            .advance()
            .verified("this MIB was resolved when the collector was built");
        self.active_gauge.set(
            self.active
                .read()
                .verified("this MIB was resolved when the collector was built")
                .approx_into(),
        );
        self.allocated_gauge.set(
            self.allocated
                .read()
                .verified("this MIB was resolved when the collector was built")
                .approx_into(),
        );
        self.mapped_gauge.set(
            self.mapped
                .read()
                .verified("this MIB was resolved when the collector was built")
                .approx_into(),
        );
        self.metadata_gauge.set(
            self.metadata
                .read()
                .verified("this MIB was resolved when the collector was built")
                .approx_into(),
        );
        self.resident_gauge.set(
            self.resident
                .read()
                .verified("this MIB was resolved when the collector was built")
                .approx_into(),
        );
        self.retained_gauge.set(
            self.retained
                .read()
                .verified("this MIB was resolved when the collector was built")
                .approx_into(),
        );

        let mut metric_families = Vec::with_capacity(self.descs.len());
        metric_families.extend(self.active_gauge.collect());
        metric_families.extend(self.allocated_gauge.collect());
        metric_families.extend(self.mapped_gauge.collect());
        metric_families.extend(self.metadata_gauge.collect());
        metric_families.extend(self.resident_gauge.collect());
        metric_families.extend(self.retained_gauge.collect());
        metric_families
    }
}

fn jemalloc_gauge(name: &str, help: &str, descs: &mut Vec<Desc>) -> Gauge {
    let gauge = Gauge::with_opts(
        Opts::new(name, help)
            .namespace("nervix")
            .subsystem(JEMALLOC_SUBSYSTEM),
    )
    .assured(
        "the metric name, help text and label names are constants that satisfy Prometheus naming \
         rules",
    );
    descs.extend(gauge.desc().into_iter().cloned());
    gauge
}

#[derive(Debug, Clone, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct RuntimeMetricsSnapshot {
    counters: Vec<MetricCounterSnapshot>,
    histograms: Vec<MetricHistogramSnapshot>,
}

#[derive(Debug, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a disjoint metric-history join refuses a repeated series identity before \
                  publication"
    )
)]
pub(crate) enum MetricSnapshotMergeError {
    #[error("intake checkpoints contain the same counter series more than once")]
    DuplicateCounter,
    #[error("intake checkpoints contain the same histogram series more than once")]
    DuplicateHistogram,
}

impl RuntimeMetricsSnapshot {
    pub(crate) fn units(&self) -> BTreeSet<Unit> {
        self.counters
            .iter()
            .map(|series| series.key.unit)
            .chain(self.histograms.iter().map(|series| series.key.unit))
            .collect()
    }

    /// Keep complete series, including their original instance and physical-node identities.
    /// A retired instance's history has one checkpoint owner until that instance is declared again.
    pub(crate) fn select_instances(mut self, index: u64, count: NonZeroU64) -> Self {
        let selected = |unit: Unit| matches!(unit.kind(), nervix_models::UnitKind::Instance(origin) if origin % count == index);
        self.counters.retain(|series| selected(series.key.unit));
        self.histograms.retain(|series| selected(series.key.unit));
        self
    }

    pub(crate) fn merge_disjoint(
        snapshots: impl IntoIterator<Item = Self>,
    ) -> Result<Self, MetricSnapshotMergeError> {
        let mut merged = Self::default();
        for snapshot in snapshots {
            merged.counters.extend(snapshot.counters);
            merged.histograms.extend(snapshot.histograms);
        }
        merged
            .counters
            .sort_by(|left, right| left.key.cmp(&right.key));
        merged
            .histograms
            .sort_by(|left, right| left.key.cmp(&right.key));
        if merged
            .counters
            .windows(2)
            .any(|pair| pair[0].key == pair[1].key)
        {
            return Err(MetricSnapshotMergeError::DuplicateCounter);
        }
        if merged
            .histograms
            .windows(2)
            .any(|pair| pair[0].key == pair[1].key)
        {
            return Err(MetricSnapshotMergeError::DuplicateHistogram);
        }
        Ok(merged)
    }
}

#[cfg(test)]
impl RuntimeMetricsSnapshot {
    /// Up to three counter and three histogram series with any key text, any elapsed time and
    /// moving averages of any bit pattern, and any recorded buckets, for generated storage
    /// properties.
    pub(crate) fn generated(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Self {
        let counters = arbitrary.records(|arbitrary| MetricCounterSnapshot {
            key: MetricSnapshotKey::generated(arbitrary),
            elapsed_seconds: generated_f64(arbitrary),
            started_at_wall_nanos: generated_nanos(arbitrary),
            domain_started_at_nanos: generated_nanos(arbitrary),
            domain_last_at_nanos: generated_nanos(arbitrary),
            rolling: if arbitrary.entropy().flag() {
                Some(RollingRatesSnapshot::generated(arbitrary))
            } else {
                None
            },
            value: arbitrary.entropy().any_u64(),
        });
        let histograms = arbitrary.records(|arbitrary| MetricHistogramSnapshot {
            key: MetricSnapshotKey::generated(arbitrary),
            elapsed_seconds: generated_f64(arbitrary),
            started_at_wall_nanos: generated_nanos(arbitrary),
            domain_started_at_nanos: generated_nanos(arbitrary),
            domain_last_at_nanos: generated_nanos(arbitrary),
            rolling_rates: if arbitrary.entropy().flag() {
                Some(RollingRatesSnapshot::generated(arbitrary))
            } else {
                None
            },
            rolling_histograms: if arbitrary.entropy().flag() {
                Some(RollingHistogramsSnapshot::generated(arbitrary))
            } else {
                None
            },
            bucket_counts: arbitrary.records(|arbitrary| arbitrary.entropy().any_u64()),
            count: arbitrary.entropy().any_u64(),
            sum: generated_f64(arbitrary),
        });
        Self {
            counters,
            histograms,
        }
    }
}

/// A float of any bit pattern.
#[cfg(test)]
fn generated_f64(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> f64 {
    f64::from_bits(arbitrary.entropy().any_u64())
}

/// A float of any bit pattern, or none.
#[cfg(test)]
fn generated_optional_f64(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Option<f64> {
    if arbitrary.entropy().flag() {
        Some(generated_f64(arbitrary))
    } else {
        None
    }
}

/// A Unix-nanosecond instant, or none.
#[cfg(test)]
fn generated_nanos(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Option<i64> {
    if arbitrary.entropy().flag() {
        Some(arbitrary.entropy().any_i64())
    } else {
        None
    }
}

#[cfg(test)]
impl MetricSnapshotKey {
    fn generated(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Self {
        Self {
            domain: arbitrary.string(),
            target_kind: arbitrary.string(),
            target: arbitrary.string(),
            physical_node_id: arbitrary.optional_cluster_node(),
            relay: arbitrary.string(),
            peer_kind: arbitrary.string(),
            peer: arbitrary.string(),
            direction: arbitrary.string(),
            unit: arbitrary.unit(),
            metric: arbitrary.string(),
        }
    }
}

#[cfg(test)]
impl RollingRatesSnapshot {
    fn generated(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Self {
        let wall = |arbitrary: &mut nervix_arbitrary::Arbitrary<'_>| WallEmaSnapshot {
            value: generated_optional_f64(arbitrary),
            last_elapsed_seconds: generated_optional_f64(arbitrary),
            last_at_wall_nanos: generated_nanos(arbitrary),
        };
        let domain = |arbitrary: &mut nervix_arbitrary::Arbitrary<'_>| DomainEmaSnapshot {
            value: generated_optional_f64(arbitrary),
            last_at_nanos: generated_nanos(arbitrary),
        };
        Self {
            wall_1m: wall(arbitrary),
            wall_15m: wall(arbitrary),
            domain_1m: domain(arbitrary),
            domain_15m: domain(arbitrary),
        }
    }
}

#[cfg(test)]
impl RollingHistogramsSnapshot {
    fn generated(arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> Self {
        let buckets = |arbitrary: &mut nervix_arbitrary::Arbitrary<'_>| {
            arbitrary.records(|arbitrary| RollingHistogramBucketSnapshot {
                start_at_nanos: arbitrary.entropy().any_i64(),
                values: arbitrary.records(|arbitrary| HdrRecordedValueSnapshot {
                    value: arbitrary.entropy().any_u64(),
                    count: arbitrary.entropy().any_u64(),
                }),
            })
        };
        Self {
            wall_1m: WallRollingHistogramSnapshot {
                buckets: buckets(arbitrary),
            },
            wall_15m: WallRollingHistogramSnapshot {
                buckets: buckets(arbitrary),
            },
            domain_1m: DomainRollingHistogramSnapshot {
                buckets: buckets(arbitrary),
            },
            domain_15m: DomainRollingHistogramSnapshot {
                buckets: buckets(arbitrary),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Archive, RkyvSerialize, RkyvDeserialize)]
struct MetricSnapshotKey {
    domain: String,
    target_kind: String,
    target: String,
    physical_node_id: Option<ClusterNodeName>,
    relay: String,
    peer_kind: String,
    peer: String,
    direction: String,
    unit: Unit,
    metric: String,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct MetricCounterSnapshot {
    key: MetricSnapshotKey,
    elapsed_seconds: f64,
    started_at_wall_nanos: Option<i64>,
    domain_started_at_nanos: Option<i64>,
    domain_last_at_nanos: Option<i64>,
    rolling: Option<RollingRatesSnapshot>,
    value: u64,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct MetricHistogramSnapshot {
    key: MetricSnapshotKey,
    elapsed_seconds: f64,
    started_at_wall_nanos: Option<i64>,
    domain_started_at_nanos: Option<i64>,
    domain_last_at_nanos: Option<i64>,
    rolling_rates: Option<RollingRatesSnapshot>,
    rolling_histograms: Option<RollingHistogramsSnapshot>,
    bucket_counts: Vec<u64>,
    count: u64,
    sum: f64,
}

#[derive(Debug)]
struct CounterRecorder {
    /// The registry owns this series independently so snapshots and descriptions can outlive the
    /// task handle that records it.
    series: Arc<CounterSeries>,
    prometheus: Option<IntCounter>,
}

impl CounterRecorder {
    fn increment(&self, value: u64, domain_timestamp: Option<Timestamp>, now: Instant) {
        self.series.increment_at(value, domain_timestamp, now);
        if let Some(prometheus) = &self.prometheus {
            prometheus.inc_by(value);
        }
    }
}

#[derive(Debug)]
struct CounterRecorders {
    primary: CounterRecorder,
    secondary: Option<CounterRecorder>,
}

impl CounterRecorders {
    fn increment(&self, value: u64, domain_timestamp: Option<Timestamp>, now: Instant) {
        self.primary.increment(value, domain_timestamp, now);
        if let Some(secondary) = &self.secondary {
            secondary.increment(value, domain_timestamp, now);
        }
    }
}

#[derive(Debug)]
struct HistogramRecorder {
    /// The registry owns this series independently so snapshots and descriptions can outlive the
    /// task handle that records it.
    series: Arc<HistogramSeries>,
    prometheus: Option<Histogram>,
}

impl HistogramRecorder {
    fn observe(&self, value: f64, capacity: Option<u64>, domain_timestamp: Option<Timestamp>) {
        if !value.is_finite() {
            return;
        }
        if let Some(samples) = HistogramSamples::one(value) {
            self.series.record(samples, capacity, domain_timestamp);
        }
        if let Some(prometheus) = &self.prometheus {
            prometheus.observe(value);
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "latency recording iterates the selected timestamp projection without \
                      changing its retained histogram owner"
        )
    )]
    fn observe_delivery_latencies(&self, latencies: &DeliveryLatencies<'_>) {
        self.series.record(
            HistogramSamples::Elapsed(&latencies.buckets),
            None,
            latencies.domain_timestamp,
        );
        let Some(prometheus) = &self.prometheus else {
            return;
        };
        // The Prometheus client takes one sample per call. Its local histogram folds the batch
        // without touching the shared child, which then takes the whole batch in one flush.
        let local = prometheus.local();
        for elapsed in elapsed_nanos(latencies.delivered_at_nanos, latencies.ingested_at) {
            local.observe(Duration::from_nanos(elapsed).as_secs_f64());
        }
        local.flush();
    }
}

#[derive(Debug)]
struct HistogramRecorders {
    primary: HistogramRecorder,
    secondary: Option<HistogramRecorder>,
}

impl HistogramRecorders {
    fn observe(&self, value: f64, capacity: Option<u64>, domain_timestamp: Option<Timestamp>) {
        self.primary.observe(value, capacity, domain_timestamp);
        if let Some(secondary) = &self.secondary {
            secondary.observe(value, capacity, domain_timestamp);
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "latency recording iterates the selected timestamp projection without \
                      changing its retained histogram owner"
        )
    )]
    fn observe_delivery_latencies(&self, latencies: &DeliveryLatencies<'_>) {
        self.primary.observe_delivery_latencies(latencies);
        if let Some(secondary) = &self.secondary {
            secondary.observe_delivery_latencies(latencies);
        }
    }
}

/// One batch as a node input accepts it.
pub(crate) struct DeliveryObservation<'a> {
    pub(crate) messages: u64,
    pub(crate) bytes: u64,
    /// The instant the input accepted the batch, which every row's delivery latency is measured
    /// to.
    pub(crate) delivered_at: Timestamp,
    /// Every row's ingestion high watermark in Unix nanoseconds, the instant its delivery latency
    /// is measured from.
    pub(crate) ingested_at: &'a [i64],
}

/// The delivery latencies of one batch, as every latency series of a node input records them.
struct DeliveryLatencies<'a> {
    /// The kernel's fold of every latency, which the rolling histograms merge bucket by bucket.
    buckets: ElapsedHistogram,
    delivered_at_nanos: i64,
    ingested_at: &'a [i64],
    /// The batch's latest ingestion watermark, which places it in the domain-time windows.
    domain_timestamp: Option<Timestamp>,
}

#[derive(Debug)]
struct BatchMetricRecorders {
    messages: CounterRecorders,
    batches: CounterRecorders,
    bytes: CounterRecorders,
    messages_per_batch: HistogramRecorders,
}

/// A task-local handle for one node/relay/direction label set.
///
/// Every map lookup, label construction and Prometheus child lookup happens when this handle is
/// resolved. Recording through it touches only the resolved series.
#[derive(Debug, Clone)]
pub(crate) struct BatchMetricsHandle {
    inner: Arc<BatchMetricRecorders>,
}

impl BatchMetricsHandle {
    pub(crate) fn observe(&self, messages: u64, bytes: u64, domain_timestamp: Option<Timestamp>) {
        self.inner
            .observe(messages, bytes, domain_timestamp, Instant::now());
    }
}

impl BatchMetricRecorders {
    /// Records one batch, every rate of it at the one reading `now`.
    fn observe(
        &self,
        messages: u64,
        bytes: u64,
        domain_timestamp: Option<Timestamp>,
        now: Instant,
    ) {
        self.messages.increment(messages, domain_timestamp, now);
        self.batches.increment(1, domain_timestamp, now);
        self.bytes.increment(bytes, domain_timestamp, now);
        self.messages_per_batch
            .observe(messages.approx_into(), None, domain_timestamp);
    }
}

#[derive(Debug)]
struct MessageMetricRecorders {
    messages: CounterRecorders,
    bytes: CounterRecorders,
}

/// A task-local handle for node observations that have no relay batch boundary.
#[derive(Debug, Clone)]
pub(crate) struct MessageMetricsHandle {
    inner: Arc<MessageMetricRecorders>,
}

impl MessageMetricsHandle {
    pub(crate) fn observe(&self, messages: u64, bytes: u64, domain_timestamp: Option<Timestamp>) {
        let now = Instant::now();
        self.inner
            .messages
            .increment(messages, domain_timestamp, now);
        self.inner.bytes.increment(bytes, domain_timestamp, now);
    }
}

#[derive(Debug)]
struct NodeInputMetricRecorders {
    batch: BatchMetricRecorders,
    delivery_latency: HistogramRecorders,
    /// How one batch's delivery latencies fold into the latency histograms' buckets.
    delivery_latency_layout: ElapsedLayout,
}

/// A task-local handle for one node input edge, including delivery latency.
#[derive(Debug, Clone)]
pub(crate) struct NodeInputMetricsHandle {
    inner: Arc<NodeInputMetricRecorders>,
}

impl NodeInputMetricsHandle {
    /// Records one delivered batch.
    ///
    /// The batch's traffic is stamped with its latest ingestion watermark. Every row ingested at or
    /// before the delivery instant adds its delivery latency: one kernel pass folds them all into
    /// buckets, and each latency series merges those buckets in one recording.
    pub(crate) fn observe_delivery(&self, delivery: &DeliveryObservation<'_>) {
        let delivered_at_nanos = delivery.delivered_at.unix_nanos();
        let buckets = ElapsedHistogram::new(
            &self.inner.delivery_latency_layout,
            delivered_at_nanos,
            delivery.ingested_at,
        );
        let domain_timestamp = buckets.latest().map(Timestamp::from_unix_nanos);
        self.observe_batch(delivery.messages, delivery.bytes, domain_timestamp);
        if buckets.total() == 0 {
            return;
        }
        self.inner
            .delivery_latency
            .observe_delivery_latencies(&DeliveryLatencies {
                buckets,
                delivered_at_nanos,
                ingested_at: delivery.ingested_at,
                domain_timestamp,
            });
    }

    fn observe_batch(&self, messages: u64, bytes: u64, domain_timestamp: Option<Timestamp>) {
        self.inner
            .batch
            .observe(messages, bytes, domain_timestamp, Instant::now());
    }
}

#[derive(Debug)]
pub(crate) struct RelayMetricRecorders {
    batch: BatchMetricRecorders,
    buffer: HistogramRecorders,
}

/// A task-local handle for one relay and branch.
#[derive(Debug, Clone)]
pub(crate) struct RelayMetricsHandle {
    inner: Arc<RelayMetricRecorders>,
}

impl RelayMetricsHandle {
    /// Records one batch the relay took in `now`.
    pub(crate) fn observe_batch(
        &self,
        messages: u64,
        bytes: u64,
        domain_timestamp: Option<Timestamp>,
        now: Instant,
    ) {
        self.inner
            .batch
            .observe(messages, bytes, domain_timestamp, now);
    }

    pub(crate) fn observe_buffer(&self, len: usize, capacity: usize) {
        self.inner
            .buffer
            .observe(len.approx_into(), Some(capacity.arch_into()), None);
    }
}

#[derive(Debug, Clone, Copy)]
enum RecordingScope<'a> {
    Global,
    Branch(&'a RecordedBranch),
    GlobalAndBranch(&'a RecordedBranch),
}

/// A branch that a unit keeps series for, and where the memory of those series counts.
#[derive(Debug)]
struct RecordedBranch {
    branch: BranchKeyFingerprint,
    memory: HeldLine,
}

pub(crate) struct NodeBatchMetricsSpec<'a> {
    pub(crate) unit: Unit,
    pub(crate) domain: &'a DomainName,
    pub(crate) kind: ModelKind,
    pub(crate) node: &'a ModelName,
    pub(crate) relay: &'a RelayName,
    pub(crate) physical_node_id: Option<&'a ClusterNodeName>,
    pub(crate) direction: &'static str,
    /// The branch the series also records per branch, by the fingerprint of its key.
    pub(crate) branch: Option<BranchKeyFingerprint>,
}

/// One ingestor unit's rate-limit counters, resolved once when the unit starts.
#[derive(Debug, Clone)]
pub(crate) struct IngestorRateLimitCounters {
    /// How many times the unit paused its source for its `PAUSE` allowances.
    pub(crate) paused: IntCounter,
    /// Messages a `PAUSE` clause returned unconsumed to the transport or answered not taken.
    pub(crate) returned: IntCounter,
    /// Payloads consumed when a `SKIP` allowance cannot admit them now.
    pub(crate) throttled: IntCounter,
    /// How long, in seconds of the physical clock, the unit paused its source.
    pub(crate) pause_seconds: Counter,
    /// Payloads consumed because they cost more than a clause's burst.
    pub(crate) rejected: IntCounter,
    /// Payloads consumed because a clause's measure failed on them.
    pub(crate) program_rejections: IntCounter,
}

impl RuntimeMetrics {
    pub(crate) fn resolve_node_batch_metrics(
        &self,
        spec: NodeBatchMetricsSpec<'_>,
    ) -> BatchMetricsHandle {
        let NodeBatchMetricsSpec {
            unit,
            domain,
            kind,
            node,
            relay,
            physical_node_id,
            direction,
            branch,
        } = spec;
        let owner = NodeUnitRef::new(NodeRef::new(kind, node), unit);
        let recorded = branch.map(|branch| self.recorded_branch(domain, &owner, branch));
        let scope = match &recorded {
            Some(branch) => RecordingScope::GlobalAndBranch(branch),
            None => RecordingScope::Global,
        };
        let mut key = MetricKey::node(
            domain,
            kind,
            node,
            physical_node_id,
            relay,
            direction,
            MESSAGES_TOTAL,
        );
        key.unit = unit;
        self.resolve_batch_metrics(key, scope)
    }

    pub(crate) fn resolve_global_node_message_metrics(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        node: &ModelName,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
    ) -> MessageMetricsHandle {
        self.resolve_message_metrics(
            MetricKey::node_without_stream(
                domain,
                kind,
                node,
                physical_node_id,
                direction,
                MESSAGES_TOTAL,
            ),
            RecordingScope::Global,
        )
    }

    pub(crate) fn resolve_unit_node_message_metrics(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        node: &ModelName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
    ) -> MessageMetricsHandle {
        let mut key = MetricKey::node_without_stream(
            domain,
            kind,
            node,
            physical_node_id,
            direction,
            MESSAGES_TOTAL,
        );
        key.unit = unit;
        self.resolve_message_metrics(key, RecordingScope::Global)
    }

    pub(crate) fn resolve_unit_branch_message_metrics(
        &self,
        domain: &DomainName,
        owner: &NodeUnitRef,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
        branch: BranchKeyFingerprint,
    ) -> MessageMetricsHandle {
        let mut key = MetricKey::node_without_stream(
            domain,
            owner.node.kind,
            &owner.node.identifier,
            physical_node_id,
            direction,
            MESSAGES_TOTAL,
        );
        key.unit = owner.unit;
        let recorded = self.recorded_branch(domain, owner, branch);
        self.resolve_message_metrics(key, RecordingScope::Branch(&recorded))
    }

    /// `branch` of the unit `owner`, whose series count in the unit's account.
    fn recorded_branch(
        &self,
        domain: &DomainName,
        owner: &NodeUnitRef,
        branch: BranchKeyFingerprint,
    ) -> RecordedBranch {
        let memory = self.series.accounts.of_unit(domain, owner);
        RecordedBranch {
            branch,
            memory: memory.line(HeldMemoryHolder::Branches),
        }
    }

    pub(crate) fn resolve_node_input_metrics(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        node: &ModelName,
        relay: &RelayName,
        physical_node_id: Option<&ClusterNodeName>,
        branch: Option<BranchKeyFingerprint>,
    ) -> NodeInputMetricsHandle {
        self.resolve_unit_node_input_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain,
            kind,
            node,
            relay,
            physical_node_id,
            branch,
            direction: "received",
        })
    }

    pub(crate) fn resolve_unit_node_input_metrics(
        &self,
        spec: NodeBatchMetricsSpec<'_>,
    ) -> NodeInputMetricsHandle {
        let NodeBatchMetricsSpec {
            unit,
            domain,
            kind,
            node,
            relay,
            physical_node_id,
            branch,
            ..
        } = spec;
        let owner = NodeUnitRef::new(NodeRef::new(kind, node), unit);
        let recorded = branch.map(|branch| self.recorded_branch(domain, &owner, branch));
        let scope = match &recorded {
            Some(branch) => RecordingScope::GlobalAndBranch(branch),
            None => RecordingScope::Global,
        };
        let mut messages_key = MetricKey::node(
            domain,
            kind,
            node,
            physical_node_id,
            relay,
            "received",
            MESSAGES_TOTAL,
        );
        messages_key.unit = unit;
        let delivery_latency_layout =
            HistogramConfig::for_buckets(internal_buckets_for_metric(DELIVERY_LATENCY_SECONDS))
                .delivery_latency_layout();
        NodeInputMetricsHandle {
            inner: Arc::new(NodeInputMetricRecorders {
                batch: self.resolve_batch_metric_recorders(messages_key.clone(), scope),
                delivery_latency: self.resolve_histogram_recorders(
                    with_metric(&messages_key, DELIVERY_LATENCY_SECONDS),
                    scope,
                ),
                delivery_latency_layout,
            }),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "resolves and caches one relay or branch's retained metric series once per \
                      ownership lifetime"
        )
    )]
    pub(crate) fn resolve_relay_metrics(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
        branch: Option<BranchKeyFingerprint>,
    ) -> RelayMetricsHandle {
        RelayMetricsHandle {
            inner: Arc::new(self.resolve_relay_metric_recorders(
                domain,
                relay,
                unit,
                physical_node_id,
                direction,
                branch,
            )),
        }
    }

    pub(crate) fn resolve_relay_metric_recorders(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
        branch: Option<BranchKeyFingerprint>,
    ) -> RelayMetricRecorders {
        let owner = NodeUnitRef::new(NodeRef::new(ModelKind::Relay, relay), unit);
        let recorded = branch.map(|branch| self.recorded_branch(domain, &owner, branch));
        let scope = match &recorded {
            Some(branch) => RecordingScope::GlobalAndBranch(branch),
            None => RecordingScope::Global,
        };
        let messages_key = MetricKey::relay(
            domain,
            relay,
            unit,
            physical_node_id,
            "received",
            MESSAGES_TOTAL,
        );
        let buffer_key = MetricKey::relay(
            domain,
            relay,
            unit,
            physical_node_id,
            direction,
            RELAY_BUFFER_LEN,
        );
        RelayMetricRecorders {
            batch: self.resolve_batch_metric_recorders(messages_key, scope),
            buffer: self.resolve_histogram_recorders(buffer_key, scope),
        }
    }

    fn resolve_batch_metrics(
        &self,
        messages_key: MetricKey,
        scope: RecordingScope<'_>,
    ) -> BatchMetricsHandle {
        let recorders = self.resolve_batch_metric_recorders(messages_key, scope);
        BatchMetricsHandle {
            inner: Arc::new(recorders),
        }
    }

    fn resolve_batch_metric_recorders(
        &self,
        messages_key: MetricKey,
        scope: RecordingScope<'_>,
    ) -> BatchMetricRecorders {
        BatchMetricRecorders {
            messages: self.resolve_counter_recorders(messages_key.clone(), scope),
            batches: self
                .resolve_counter_recorders(with_metric(&messages_key, BATCHES_TOTAL), scope),
            bytes: self.resolve_counter_recorders(with_metric(&messages_key, BYTES_TOTAL), scope),
            messages_per_batch: self
                .resolve_histogram_recorders(with_metric(&messages_key, MESSAGES_PER_BATCH), scope),
        }
    }

    fn resolve_message_metrics(
        &self,
        messages_key: MetricKey,
        scope: RecordingScope<'_>,
    ) -> MessageMetricsHandle {
        let recorders = MessageMetricRecorders {
            messages: self.resolve_counter_recorders(messages_key.clone(), scope),
            bytes: self.resolve_counter_recorders(with_metric(&messages_key, BYTES_TOTAL), scope),
        };
        MessageMetricsHandle {
            inner: Arc::new(recorders),
        }
    }

    fn resolve_counter_recorders(
        &self,
        key: MetricKey,
        scope: RecordingScope<'_>,
    ) -> CounterRecorders {
        match scope {
            RecordingScope::Global => CounterRecorders {
                primary: self.resolve_global_counter(key),
                secondary: None,
            },
            RecordingScope::Branch(branch) => CounterRecorders {
                primary: self.resolve_branch_counter(branch, key),
                secondary: None,
            },
            RecordingScope::GlobalAndBranch(branch) => CounterRecorders {
                primary: self.resolve_global_counter(key.clone()),
                secondary: Some(self.resolve_branch_counter(branch, key)),
            },
        }
    }

    fn resolve_histogram_recorders(
        &self,
        key: MetricKey,
        scope: RecordingScope<'_>,
    ) -> HistogramRecorders {
        match scope {
            RecordingScope::Global => HistogramRecorders {
                primary: self.resolve_global_histogram(key),
                secondary: None,
            },
            RecordingScope::Branch(branch) => HistogramRecorders {
                primary: self.resolve_branch_histogram(branch, key),
                secondary: None,
            },
            RecordingScope::GlobalAndBranch(branch) => HistogramRecorders {
                primary: self.resolve_global_histogram(key.clone()),
                secondary: Some(self.resolve_branch_histogram(branch, key)),
            },
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    fn resolve_global_counter(&self, key: MetricKey) -> CounterRecorder {
        let prometheus = self
            .series
            .prometheus
            .counter(&key)
            .assured("counter metric keys are built with one of the three counter constants");
        let series = match self.series.counters.entry(key) {
            Entry::Occupied(entry) => Arc::clone(entry.get()),
            Entry::Vacant(entry) => {
                let series = Arc::new(CounterSeries::default());
                entry.insert(Arc::clone(&series));
                series
            }
        };
        CounterRecorder {
            series,
            prometheus: Some(prometheus),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    fn resolve_branch_counter(&self, recorded: &RecordedBranch, key: MetricKey) -> CounterRecorder {
        let key = BranchMetricKey {
            branch: recorded.branch,
            key: self.series.intern_key(key),
        };
        let series = match self.series.branch_counters.entry(key) {
            Entry::Occupied(entry) => Arc::clone(&entry.get().series),
            Entry::Vacant(entry) => {
                let series = Arc::new(CounterSeries::default());
                let held = recorded.memory.hold(branch_counter_entry_bytes());
                entry.insert(BranchCounterEntry {
                    series: Arc::clone(&series),
                    _held: held,
                });
                series
            }
        };
        CounterRecorder {
            series,
            prometheus: None,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    fn resolve_global_histogram(&self, key: MetricKey) -> HistogramRecorder {
        let prometheus =
            self.series.prometheus.histogram(&key).assured(
                "histogram metric keys are built with one of the three histogram constants",
            );
        let buckets = internal_buckets_for_metric(key.metric);
        let series = match self.series.histograms.entry(key) {
            Entry::Occupied(entry) => Arc::clone(entry.get()),
            Entry::Vacant(entry) => {
                let series = Arc::new(HistogramSeries::new(buckets));
                entry.insert(Arc::clone(&series));
                series
            }
        };
        HistogramRecorder {
            series,
            prometheus: Some(prometheus),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    fn resolve_branch_histogram(
        &self,
        recorded: &RecordedBranch,
        key: MetricKey,
    ) -> HistogramRecorder {
        let buckets = internal_buckets_for_metric(key.metric);
        let key = BranchMetricKey {
            branch: recorded.branch,
            key: self.series.intern_key(key),
        };
        let series = match self.series.branch_histograms.entry(key) {
            Entry::Occupied(entry) => Arc::clone(&entry.get().series),
            Entry::Vacant(entry) => {
                let series = Arc::new(HistogramSeries::with_held(
                    buckets,
                    Some(recorded.memory.hold(0)),
                ));
                let held = recorded.memory.hold(branch_histogram_entry_bytes());
                entry.insert(BranchHistogramEntry {
                    series: Arc::clone(&series),
                    _held: held,
                });
                series
            }
        };
        HistogramRecorder {
            series,
            prometheus: None,
        }
    }

    fn remove_branch_counter(&self, branch: BranchKeyFingerprint, key: &MetricKey) {
        if let Some(shared) = self.series.lookup_interned_key(key) {
            self.series.branch_counters.remove(&BranchMetricKey {
                branch,
                key: shared,
            });
        }
    }

    fn remove_branch_histogram(&self, branch: BranchKeyFingerprint, key: &MetricKey) {
        if let Some(shared) = self.series.lookup_interned_key(key) {
            self.series.branch_histograms.remove(&BranchMetricKey {
                branch,
                key: shared,
            });
        }
    }

    /// Withdraws one branch's per-branch relay series in O(1) when the relay owner retires that
    /// branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "retires one branch's relay metric series once when the partition ends the \
                      branch"
        )
    )]
    pub(crate) fn remove_relay_branch(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
        branch: BranchKeyFingerprint,
    ) {
        let messages_key = MetricKey::relay(
            domain,
            relay,
            unit,
            physical_node_id,
            "received",
            MESSAGES_TOTAL,
        );
        self.remove_branch_counter(branch, &messages_key);
        self.remove_branch_counter(branch, &with_metric(&messages_key, BATCHES_TOTAL));
        self.remove_branch_counter(branch, &with_metric(&messages_key, BYTES_TOTAL));
        self.remove_branch_histogram(branch, &with_metric(&messages_key, MESSAGES_PER_BATCH));
        let buffer_key = MetricKey::relay(
            domain,
            relay,
            unit,
            physical_node_id,
            direction,
            RELAY_BUFFER_LEN,
        );
        self.remove_branch_histogram(branch, &buffer_key);
    }

    /// Withdraws one branch's batch series for a node edge in O(1).
    pub(crate) fn remove_node_branch_batch_series(&self, spec: NodeBatchMetricsSpec<'_>) {
        let Some(branch) = spec.branch else {
            return;
        };
        let mut key = MetricKey::node(
            spec.domain,
            spec.kind,
            spec.node,
            spec.physical_node_id,
            spec.relay,
            spec.direction,
            MESSAGES_TOTAL,
        );
        key.unit = spec.unit;
        self.remove_branch_counter(branch, &key);
        self.remove_branch_counter(branch, &with_metric(&key, BATCHES_TOTAL));
        self.remove_branch_counter(branch, &with_metric(&key, BYTES_TOTAL));
        self.remove_branch_histogram(branch, &with_metric(&key, MESSAGES_PER_BATCH));
    }

    /// Withdraws one branch's input edge series (including delivery latency) in O(1).
    pub(crate) fn remove_node_branch_input_series(&self, spec: NodeBatchMetricsSpec<'_>) {
        let Some(branch) = spec.branch else {
            return;
        };
        let mut key = MetricKey::node(
            spec.domain,
            spec.kind,
            spec.node,
            spec.physical_node_id,
            spec.relay,
            "received",
            MESSAGES_TOTAL,
        );
        key.unit = spec.unit;
        self.remove_branch_counter(branch, &key);
        self.remove_branch_counter(branch, &with_metric(&key, BATCHES_TOTAL));
        self.remove_branch_counter(branch, &with_metric(&key, BYTES_TOTAL));
        self.remove_branch_histogram(branch, &with_metric(&key, MESSAGES_PER_BATCH));
        self.remove_branch_histogram(branch, &with_metric(&key, DELIVERY_LATENCY_SECONDS));
    }

    /// Withdraws one branch's streamless message series in O(1).
    pub(crate) fn remove_unit_branch_message_series(
        &self,
        domain: &DomainName,
        owner: &NodeUnitRef,
        physical_node_id: Option<&ClusterNodeName>,
        direction: &'static str,
        branch: BranchKeyFingerprint,
    ) {
        let mut key = MetricKey::node_without_stream(
            domain,
            owner.node.kind,
            &owner.node.identifier,
            physical_node_id,
            direction,
            MESSAGES_TOTAL,
        );
        key.unit = owner.unit;
        self.remove_branch_counter(branch, &key);
        self.remove_branch_counter(branch, &with_metric(&key, BYTES_TOTAL));
    }

    /// Withdraws every per-branch series of one processor unit when that unit stops.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "withdrawing a stopped processor unit's per-branch series runs once at unit \
                      teardown"
        )
    )]
    pub(crate) fn remove_processor_unit_branch_series(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        processor: &ModelName,
        unit: Unit,
    ) {
        let target_kind = kind.as_str().to_ascii_uppercase();
        self.series
            .branch_counters
            .retain(|key, _| !key_matches_unit(&key.key, domain, &target_kind, processor, unit));
        self.series
            .branch_histograms
            .retain(|key, _| !key_matches_unit(&key.key, domain, &target_kind, processor, unit));
    }

    /// Withdraws every remaining per-branch series and branch reference of `domain` once its
    /// execution has stopped.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "withdrawing a stopped domain's per-branch series runs once at domain \
                      teardown"
        )
    )]
    pub(crate) fn remove_domain_branch_series(&self, domain: &DomainName) {
        let domain = domain.as_str();
        self.series
            .branch_counters
            .retain(|key, _| key.key.domain != domain);
        self.series
            .branch_histograms
            .retain(|key, _| key.key.domain != domain);
        self.series
            .branch_references
            .retain(|key, _| key.scope.domain != domain);
    }

    pub(crate) fn register_ingestor_quiesce(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) -> IngestorQuiesceMetrics {
        let reads = self.register_ingestor_reads(domain, ingestor, unit, physical_node_id, kind);
        let connector = kind.connector().to_string();
        let instance = instance_label(unit);
        let values = [
            domain.as_str(),
            ingestor.as_str(),
            physical_node_label(physical_node_id),
            instance.as_ref(),
            connector.as_str(),
            kind.entity_keyword(),
        ];
        let prometheus = &self.series.prometheus;
        let series = IngestorQuiesceSeries {
            entity: kind,
            buffered_records: prometheus
                .ingestor_quiesce_buffered_records
                .with_label_values(&values),
            buffered_bytes: prometheus
                .ingestor_quiesce_buffered_bytes
                .with_label_values(&values),
            dropped: prometheus
                .ingestor_quiesce_dropped_total
                .with_label_values(&values),
            rejected: prometheus
                .ingestor_quiesce_rejected_total
                .with_label_values(&values),
            endpoint: reads.endpoint_requests(),
        };
        series.buffered_records.set(0);
        series.buffered_bytes.set(0);
        IngestorQuiesceMetrics {
            series: Arc::new(series),
        }
    }

    /// Records how many open session subscriptions this node delivers from `relay`. A relay the
    /// node once delivered from keeps its series at zero after its last subscription closes, so
    /// the withdrawal of the node's interest is itself observable.
    pub(crate) fn set_session_subscriptions(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        subscriptions: usize,
    ) {
        self.series
            .prometheus
            .session_subscriptions
            .with_label_values(&[domain.as_str(), relay.as_str()])
            .set(
                i64::try_from(subscriptions)
                    .assured("every open subscription occupies memory, so the count fits in i64"),
            );
    }

    /// The series of one client ingestor this node executes. Its gauges are resolved once, so its
    /// endpoint sets them without looking their labels up again.
    pub(crate) fn client_ingestor_series(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> ClientIngestorSeries {
        let labels = [domain.as_str(), ingestor.as_str()];
        let prometheus = &self.series.prometheus;
        ClientIngestorSeries {
            producers: prometheus
                .client_ingestor_producers
                .with_label_values(&labels),
            forwarded_producers: prometheus
                .client_ingestor_forwarded_producers
                .with_label_values(&labels),
            outstanding_batches: prometheus
                .client_ingestor_outstanding_batches
                .with_label_values(&labels),
            outstanding_bytes: prometheus
                .client_ingestor_outstanding_bytes
                .with_label_values(&labels),
            admitted_batches: prometheus
                .client_ingestor_admitted_batches
                .with_label_values(&labels),
            submissions: ClientSubmissionCounters::new(
                &prometheus.client_ingestor_submissions_total,
                domain,
                ingestor,
            ),
        }
    }

    /// The per-emitter metrics that the volatile client delivery owner updates at each boundary.
    pub(crate) fn client_emitter_series(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
    ) -> ClientEmitterSeries {
        let labels = [domain.as_str(), emitter.as_str()];
        let prometheus = &self.series.prometheus;
        ClientEmitterSeries {
            consumers: prometheus
                .client_emitter_consumers
                .with_label_values(&labels),
            forwarded_consumers: prometheus
                .client_emitter_forwarded_consumers
                .with_label_values(&labels),
            forwarded_retained_batches: prometheus
                .client_emitter_forwarded_retained_batches
                .with_label_values(&labels),
            forwarded_retained_bytes: prometheus
                .client_emitter_forwarded_retained_bytes
                .with_label_values(&labels),
            retained_batches: prometheus
                .client_emitter_retained_batches
                .with_label_values(&labels),
            retained_bytes: prometheus
                .client_emitter_retained_bytes
                .with_label_values(&labels),
            incomplete_batches: prometheus
                .client_emitter_incomplete_batches
                .with_label_values(&labels),
            retries: prometheus
                .client_emitter_retries_total
                .with_label_values(&labels),
            acks: prometheus
                .client_emitter_acks_total
                .with_label_values(&labels),
            rejections: prometheus
                .client_emitter_rejections_total
                .with_label_values(&labels),
        }
    }

    /// Records rows a dropping session subscription to `relay` discarded.
    pub(crate) fn session_subscription_dropped_rows(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> IntCounter {
        self.series
            .prometheus
            .session_subscription_dropped_rows_total
            .with_label_values(&[domain.as_str(), relay.as_str()])
    }

    pub(crate) fn set_ingestor_quiesce_buffered(
        &self,
        metrics: &IngestorQuiesceMetrics,
        records: usize,
        bytes: usize,
    ) {
        metrics
            .series
            .buffered_records
            .set(i64::try_from(records).assured("buffered records occupy memory and fit in i64"));
        metrics
            .series
            .buffered_bytes
            .set(i64::try_from(bytes).assured("buffered bytes occupy memory and fit in i64"));
    }

    pub(crate) fn increment_ingestor_quiesce_dropped(
        &self,
        metrics: &IngestorQuiesceMetrics,
        count: u64,
    ) {
        metrics.series.dropped.inc_by(count);
    }

    pub(crate) fn increment_ingestor_quiesce_rejected(
        &self,
        metrics: &IngestorQuiesceMetrics,
        count: u64,
    ) {
        metrics.series.rejected.inc_by(count);
    }

    /// The count of `ingestor`'s endpoint payloads that `physical_node_id` did not deliver because
    /// it could not unfold them at all: it is stopping, or the unfolding needs a charge larger than
    /// its whole memory class. The series exists from the first time an ingestor host of the
    /// ingestor asks for it.
    pub(crate) fn ingestor_unfolding_refused(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) -> IntCounter {
        self.series
            .prometheus
            .ingestor_unfolding_refused_total
            .with_label_values(&[
                domain.as_str(),
                ingestor.as_str(),
                physical_node_label(physical_node_id),
                instance_label(unit).as_ref(),
                kind.connector().as_ref(),
                kind.entity_keyword(),
            ])
    }

    /// The count of positions an ingestor host of `ingestor` on `physical_node_id` discarded after a
    /// reconnect because the broker redelivers them. The series exists from the first time an
    /// ingestor host or a describe of the ingestor asks for it.
    pub(crate) fn ingestor_transport_redeliveries(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) -> IntCounter {
        self.series
            .prometheus
            .ingestor_transport_redeliveries_total
            .with_label_values(&[
                domain.as_str(),
                ingestor.as_str(),
                physical_node_label(physical_node_id),
                instance_label(unit).as_ref(),
                kind.connector().as_ref(),
                kind.entity_keyword(),
            ])
    }

    /// The count of payloads an ingestor host or endpoint binding of `ingestor` on `physical_node_id`
    /// consumed because the ingestor's codec refused them. The series exists from the first time an
    /// intake or a describe of the ingestor asks for it.
    pub(crate) fn ingestor_decode_rejections(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) -> IntCounter {
        self.series
            .prometheus
            .ingestor_decode_rejections_total
            .with_label_values(&[
                domain.as_str(),
                ingestor.as_str(),
                physical_node_label(physical_node_id),
                instance_label(unit).as_ref(),
                kind.connector().as_ref(),
                kind.entity_keyword(),
            ])
    }

    /// The rate-limit counters of the unit `unit` of `ingestor` on `physical_node_id`. A unit
    /// resolves them when it starts, so each series exists at zero before the first hold or
    /// rejection; a describe of the ingestor reads the same series.
    pub(crate) fn ingestor_rate_limit_counters(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) -> IngestorRateLimitCounters {
        let instance = instance_label(unit);
        let connector = kind.connector();
        let labels = [
            domain.as_str(),
            ingestor.as_str(),
            physical_node_label(physical_node_id),
            instance.as_ref(),
            connector.as_ref(),
            kind.entity_keyword(),
        ];
        let prometheus = &self.series.prometheus;
        IngestorRateLimitCounters {
            paused: prometheus
                .ingestor_rate_limit_paused_total
                .with_label_values(&labels),
            returned: prometheus
                .ingestor_rate_limit_returned_total
                .with_label_values(&labels),
            throttled: prometheus
                .ingestor_rate_limit_throttled_total
                .with_label_values(&labels),
            pause_seconds: prometheus
                .ingestor_rate_limit_pause_seconds_total
                .with_label_values(&labels),
            rejected: prometheus
                .ingestor_rate_limit_rejected_total
                .with_label_values(&labels),
            program_rejections: prometheus
                .ingestor_rate_limit_program_rejections_total
                .with_label_values(&labels),
        }
    }

    /// The count of payloads the connector of `ingestor` on `physical_node_id`
    /// dropped because they exceed its client's message size bound. The series exists from the
    /// first time an ingestor host or a describe of the ingestor asks for it.
    pub(crate) fn ingestor_oversized_payloads(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) -> IntCounter {
        self.series
            .prometheus
            .ingestor_oversized_payloads_total
            .with_label_values(&[
                domain.as_str(),
                ingestor.as_str(),
                physical_node_label(physical_node_id),
                instance_label(unit).as_ref(),
                kind.connector().as_ref(),
                kind.entity_keyword(),
            ])
    }

    /// The count of invalid UTF-8 transport header values an ingestor on this physical node
    /// discarded while retaining their messages. A host resolves it once when it starts and hands
    /// it to the endpoint intakes it binds, which count without reaching the registry.
    pub(crate) fn ingestor_header_values_dropped(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) -> IntCounter {
        self.series
            .prometheus
            .ingestor_header_values_dropped_total
            .with_label_values(&[
                domain.as_str(),
                ingestor.as_str(),
                physical_node_label(physical_node_id),
                instance_label(unit).as_ref(),
                kind.connector().as_ref(),
                kind.entity_keyword(),
            ])
    }

    /// Counts one restore of `window` on `physical_node_id` in which branches continued from
    /// running copies.
    pub(crate) fn record_window_state_recovery(
        &self,
        domain: &DomainName,
        window: &ModelName,
        physical_node_id: Option<&ClusterNodeName>,
    ) {
        self.series
            .prometheus
            .window_state_recoveries_total
            .with_label_values(&[
                domain.as_str(),
                window.as_str(),
                physical_node_label(physical_node_id),
            ])
            .inc();
    }

    /// Counts `branches` branches of the graph node `node` that ended on `physical_node_id`, with
    /// what it kept of them, because their parametrizer's list of branches came back from an older
    /// copy that does not name them.
    pub(crate) fn record_lost_branches(
        &self,
        domain: &DomainName,
        node: &NodeRef,
        physical_node_id: Option<&ClusterNodeName>,
        branches: usize,
    ) {
        self.series
            .prometheus
            .graph_node_lost_branches_total
            .with_label_values(&[
                domain.as_str(),
                node.kind.as_str(),
                node.identifier.as_str(),
                physical_node_label(physical_node_id),
            ])
            .inc_by(branches.arch_into());
    }

    /// Counts `rows` rows that rested in `window` on `physical_node_id` when their branch was
    /// removed.
    pub(crate) fn record_dropped_window_rows(
        &self,
        domain: &DomainName,
        window: &ModelName,
        physical_node_id: Option<&ClusterNodeName>,
        rows: usize,
    ) {
        self.series
            .prometheus
            .window_dropped_rows_total
            .with_label_values(&[
                domain.as_str(),
                window.as_str(),
                physical_node_label(physical_node_id),
            ])
            .inc_by(rows.arch_into());
    }

    pub(crate) fn register_parametrizer(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        physical_node_id: Option<&ClusterNodeName>,
    ) {
        let physical_node = physical_node_label(physical_node_id);
        self.series.prometheus.branches.with_label_values(&[
            domain.as_str(),
            parametrizer.as_str(),
            physical_node,
        ]);
        for reason in BranchEvictionReason::iter() {
            self.series
                .prometheus
                .branch_evictions_total
                .with_label_values(&[
                    domain.as_str(),
                    parametrizer.as_str(),
                    physical_node,
                    reason.as_ref(),
                ]);
        }
    }

    /// Records the partition epoch `parametrizer` executes in on this node.
    pub(crate) fn set_parametrizer_partition_epoch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        physical_node_id: Option<&ClusterNodeName>,
        number: PartitionEpochNumber,
    ) {
        let number = i64::try_from(number.get())
            .assured("an epoch advances once per committed partition count change, below 2^63");
        self.series
            .prometheus
            .parametrizer_partition_epoch
            .with_label_values(&[
                domain.as_str(),
                parametrizer.as_str(),
                physical_node_label(physical_node_id),
            ])
            .set(number);
    }

    /// Changes the keys this node's units of `parametrizer` still have to move by `delta`.
    pub(crate) fn add_parametrizer_partition_keys_pending(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        physical_node_id: Option<&ClusterNodeName>,
        delta: i64,
    ) {
        self.series
            .prometheus
            .parametrizer_partition_keys_pending
            .with_label_values(&[
                domain.as_str(),
                parametrizer.as_str(),
                physical_node_label(physical_node_id),
            ])
            .add(delta);
    }

    /// Counts `keys` of `parametrizer` a unit on this node claimed.
    pub(crate) fn observe_parametrizer_partition_keys_claimed(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        physical_node_id: Option<&ClusterNodeName>,
        keys: u64,
    ) {
        self.series
            .prometheus
            .parametrizer_partition_keys_claimed_total
            .with_label_values(&[
                domain.as_str(),
                parametrizer.as_str(),
                physical_node_label(physical_node_id),
            ])
            .inc_by(keys);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs or retires the exact retained task or branch \
                      lifetime"
        )
    )]
    pub(crate) fn observe_branch_created(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
        fingerprint: Option<BranchKeyFingerprint>,
    ) {
        let physical_node = physical_node_label(physical_node_id);
        let scope = self
            .series
            .intern_live_branch_scope(domain, parametrizer, physical_node_id);
        let metric_key = LiveBranchMetricKey { scope, fingerprint };
        match self.series.branch_references.entry(metric_key) {
            Entry::Occupied(mut entry) => {
                let references = entry.get_mut();
                references.count = references
                    .count
                    .checked_add(1)
                    .assured("the references counted here are branch parts held in memory");
                references.eviction_reason = None;
            }
            Entry::Vacant(entry) => {
                let held_bytes = if fingerprint.is_some() {
                    branch_reference_entry_bytes()
                } else {
                    0
                };
                let owner =
                    NodeUnitRef::new(NodeRef::new(ModelKind::Parametrizer, parametrizer), unit);
                let memory = self.series.accounts.of_unit(domain, &owner);
                entry.insert(BranchReferences {
                    count: 1,
                    eviction_reason: None,
                    _held: memory.line(HeldMemoryHolder::Branches).hold(held_bytes),
                });
                self.series
                    .prometheus
                    .branches
                    .with_label_values(&[domain.as_str(), parametrizer.as_str(), physical_node])
                    .inc();
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs or retires the exact retained task or branch \
                      lifetime"
        )
    )]
    pub(crate) fn observe_branch_removed(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        physical_node_id: Option<&ClusterNodeName>,
        fingerprint: Option<BranchKeyFingerprint>,
        reason: BranchEvictionReason,
    ) {
        let physical_node = physical_node_label(physical_node_id);
        let scope = self
            .series
            .intern_live_branch_scope(domain, parametrizer, physical_node_id);
        let metric_key = LiveBranchMetricKey { scope, fingerprint };
        let (removed_key, record_eviction) = match self.series.branch_references.entry(metric_key) {
            Entry::Occupied(mut entry) if entry.get().count > 1 => {
                let references = entry.get_mut();
                references.count -= 1;
                let record_eviction = references.eviction_reason.is_none();
                if record_eviction {
                    references.eviction_reason = Some(reason);
                }
                (false, record_eviction)
            }
            Entry::Occupied(entry) => {
                let references = entry.remove();
                (true, references.eviction_reason.is_none())
            }
            Entry::Vacant(_) => return,
        };
        if removed_key {
            self.series
                .prometheus
                .branches
                .with_label_values(&[domain.as_str(), parametrizer.as_str(), physical_node])
                .dec();
        }
        if record_eviction {
            self.series
                .prometheus
                .branch_evictions_total
                .with_label_values(&[
                    domain.as_str(),
                    parametrizer.as_str(),
                    physical_node,
                    reason.as_ref(),
                ])
                .inc();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "entry-point route startup installs one retained gauge handle for its \
                      lifetime"
        )
    )]
    pub(crate) fn install_entrypoint_branches(
        &self,
        key: EntrypointBranchMetricKey,
        physical_node_id: Option<ClusterNodeName>,
    ) -> EntrypointBranchMetricHandle {
        let retained = Arc::new(AtomicU64::new(0));
        self.series
            .entrypoint_branches
            .insert(key.clone(), retained.clone());
        let target_kind = key.target_kind.as_str().to_ascii_uppercase();
        let partition = partition_label(key.unit);
        let instance = instance_label(key.unit);
        let gauge = self
            .series
            .prometheus
            .entrypoint_branches
            .with_label_values(&[
                key.domain.as_str(),
                target_kind.as_str(),
                key.target.as_str(),
                physical_node_label(physical_node_id.as_ref()),
                key.relay.as_str(),
                partition.as_ref(),
                instance.as_ref(),
            ]);
        gauge.set(0);
        EntrypointBranchMetricHandle {
            series: self.series.clone(),
            key,
            physical_node_id,
            retained,
            gauge,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs or retires the exact retained task or branch \
                      lifetime"
        )
    )]
    pub(crate) fn observe_branch_detached(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        physical_node_id: Option<&ClusterNodeName>,
        fingerprint: Option<BranchKeyFingerprint>,
    ) {
        let physical_node = physical_node_label(physical_node_id);
        let scope = self
            .series
            .intern_live_branch_scope(domain, parametrizer, physical_node_id);
        let metric_key = LiveBranchMetricKey { scope, fingerprint };
        let removed_key = match self.series.branch_references.entry(metric_key) {
            Entry::Occupied(mut entry) if entry.get().count > 1 => {
                entry.get_mut().count -= 1;
                false
            }
            Entry::Occupied(entry) => {
                entry.remove();
                true
            }
            Entry::Vacant(_) => return,
        };
        if removed_key {
            self.series
                .prometheus
                .branches
                .with_label_values(&[domain.as_str(), parametrizer.as_str(), physical_node])
                .dec();
        }
    }

    pub fn register_global_node(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        node: &ModelName,
        physical_node_id: Option<&ClusterNodeName>,
    ) {
        self.register_counter(MetricKey::node_without_stream(
            domain,
            kind,
            node,
            physical_node_id,
            "sent",
            MESSAGES_TOTAL,
        ));
        self.register_counter(MetricKey::node_without_stream(
            domain,
            kind,
            node,
            physical_node_id,
            "received",
            MESSAGES_TOTAL,
        ));
    }

    pub fn register_global_node_unit(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        node: &ModelName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
    ) {
        for direction in ["sent", "received"] {
            let mut key = MetricKey::node_without_stream(
                domain,
                kind,
                node,
                physical_node_id,
                direction,
                MESSAGES_TOTAL,
            );
            key.unit = unit;
            self.register_counter(key);
        }
    }

    /// Registers the received-messages series of one unit of a relay this node owns, so it is
    /// exposed at zero before the unit's owner records its first batch.
    pub fn register_global_stream(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
    ) {
        self.register_counter(MetricKey::relay(
            domain,
            relay,
            unit,
            physical_node_id,
            "received",
            MESSAGES_TOTAL,
        ));
    }

    /// Withdraws every series one unit of a relay recorded on this node, as its owner ends. The
    /// relay's other units keep theirs.
    pub(crate) fn remove_relay_unit(&self, domain: &DomainName, relay: &RelayName, unit: Unit) {
        let counter_keys = self
            .series
            .counters
            .iter()
            .filter(|entry| entry.key().belongs_to_relay_unit(domain, relay, unit))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in counter_keys {
            self.series.counters.remove(&key);
            self.series.prometheus.remove(&key);
        }
        let histogram_keys = self
            .series
            .histograms
            .iter()
            .filter(|entry| entry.key().belongs_to_relay_unit(domain, relay, unit))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in histogram_keys {
            self.series.histograms.remove(&key);
            self.series.prometheus.remove(&key);
        }
        self.series
            .branch_counters
            .retain(|key, _| !key.key.belongs_to_relay_unit(domain, relay, unit));
        self.series
            .branch_histograms
            .retain(|key, _| !key.key.belongs_to_relay_unit(domain, relay, unit));
    }

    /// End one intake's metric lifetime after its final checkpoint has selected its bytes.
    /// Siblings keep both their retained series and their pre-resolved handles.
    ///
    /// `quiesce` is the entity of the quiesce the unit still has on this node. It outlasts the
    /// unit's copies and writes its series through the children it resolved once, so these stay
    /// until [`Self::remove_ingestor_quiesce`], or a later end of the unit, withdraws them.
    pub(crate) fn remove_ingestor_unit(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node: Option<&ClusterNodeName>,
        quiesce: Option<nervix_models::IngestorEntityKind>,
    ) {
        let target = ModelName::from(ingestor);
        let belongs = |key: &MetricKey| key_matches_unit(key, domain, "INGESTOR", &target, unit);
        let counters = self
            .series
            .counters
            .iter()
            .filter(|entry| belongs(entry.key()))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in counters {
            self.series.counters.remove(&key);
            self.series.prometheus.remove(&key);
        }
        let histograms = self
            .series
            .histograms
            .iter()
            .filter(|entry| belongs(entry.key()))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in histograms {
            self.series.histograms.remove(&key);
            self.series.prometheus.remove(&key);
        }
        self.series
            .branch_counters
            .retain(|key, _| !belongs(&key.key));
        self.series
            .branch_histograms
            .retain(|key, _| !belongs(&key.key));
        let entity = nervix_models::DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor),
            unit,
        );
        // The registration below names the unit's entity, and an earlier withdrawal can have taken
        // it while the quiesce went on. So a quiesce's series are looked for under every entity.
        for kind in nervix_models::IngestorEntityKind::all() {
            if quiesce != Some(kind) {
                self.remove_ingestor_quiesce(domain, ingestor, unit, physical_node, kind);
            }
        }
        for kind in self.remove_ingestor_read_metrics(&entity, physical_node) {
            let connector = kind.connector().to_string();
            let instance = instance_label(unit);
            let labels = [
                domain.as_str(),
                ingestor.as_str(),
                physical_node_label(physical_node),
                instance.as_ref(),
                connector.as_str(),
                kind.entity_keyword(),
            ];
            let prometheus = &self.series.prometheus;
            for counter in [
                &prometheus.ingestor_unfolding_refused_total,
                &prometheus.ingestor_transport_redeliveries_total,
                &prometheus.ingestor_decode_rejections_total,
                &prometheus.ingestor_oversized_payloads_total,
                &prometheus.ingestor_header_values_dropped_total,
                &prometheus.ingestor_rate_limit_paused_total,
                &prometheus.ingestor_rate_limit_returned_total,
                &prometheus.ingestor_rate_limit_throttled_total,
                &prometheus.ingestor_rate_limit_rejected_total,
                &prometheus.ingestor_rate_limit_program_rejections_total,
            ] {
                counter
                    .remove_label_values(&labels)
                    .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
            }
            prometheus
                .ingestor_rate_limit_pause_seconds_total
                .remove_label_values(&labels)
                .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
        }
    }

    /// Withdraw the series of one unit's quiesce of `kind` once that quiesce has ended for good.
    pub(crate) fn remove_ingestor_quiesce(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        physical_node: Option<&ClusterNodeName>,
        kind: nervix_models::IngestorEntityKind,
    ) {
        let connector = kind.connector().to_string();
        let instance = instance_label(unit);
        let labels = [
            domain.as_str(),
            ingestor.as_str(),
            physical_node_label(physical_node),
            instance.as_ref(),
            connector.as_str(),
            kind.entity_keyword(),
        ];
        let prometheus = &self.series.prometheus;
        for gauge in [
            &prometheus.ingestor_quiesce_buffered_records,
            &prometheus.ingestor_quiesce_buffered_bytes,
        ] {
            gauge
                .remove_label_values(&labels)
                .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
        }
        for counter in [
            &prometheus.ingestor_quiesce_dropped_total,
            &prometheus.ingestor_quiesce_rejected_total,
        ] {
            counter
                .remove_label_values(&labels)
                .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
        }
    }

    /// Withdraw a frozen layout before its disjoint prepared unit checkpoints are installed.
    /// `quiesces` holds the entity of the quiesce of each unit that still has one on this node,
    /// whose series stay as [`Self::remove_ingestor_unit`] leaves them.
    pub(crate) fn remove_ingestor_metrics(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        physical_node: Option<&ClusterNodeName>,
        quiesces: &BTreeMap<Unit, nervix_models::IngestorEntityKind>,
    ) {
        let target = ModelName::from(ingestor);
        let units = self
            .series
            .counters
            .iter()
            .map(|entry| entry.key().clone())
            .chain(
                self.series
                    .histograms
                    .iter()
                    .map(|entry| entry.key().clone()),
            )
            .filter(|key| key_matches_unit(key, domain, "INGESTOR", &target, key.unit))
            .map(|key| key.unit)
            .chain(self.ingestor_read_units(domain, ingestor, physical_node))
            .collect::<BTreeSet<_>>();
        for unit in units {
            let quiesce = quiesces.get(&unit).copied();
            self.remove_ingestor_unit(domain, ingestor, unit, physical_node, quiesce);
        }
    }

    pub fn prometheus_text(&self) -> String {
        self.series.prometheus.text(Vec::new())
    }

    /// [`Self::prometheus_text`] with what this node read for the scrape it answers: the memories
    /// of its server, what its graphs hold in them, and what is planned for the units it runs.
    pub(crate) fn prometheus_text_with_memory(
        &self,
        physical: &PhysicalMemorySeries<'_>,
        measured: &MeasuredMemorySeries<'_>,
        planned: &PlannedMemorySeries<'_>,
    ) -> String {
        let mut families = physical.families();
        families.append(&mut measured.families());
        families.append(&mut planned.families());
        self.series.prometheus.text(families)
    }

    /// Composition installs an independent observation collector on the node's shared registry.
    pub(crate) fn register_collector(
        &self,
        collector: Box<dyn Collector>,
    ) -> prometheus::Result<()> {
        self.series.prometheus.registry.register(collector)
    }

    pub(crate) fn record_restore_staging(&self, observation: RestoreStagingObservation) {
        self.series.prometheus.restore_staging.record(observation);
    }

    /// One pass of a control-plane maintenance loop.
    pub(crate) fn record_maintenance_pass(&self, maintenance: MaintenanceLoop) {
        self.series.prometheus.maintenance.record_pass(maintenance);
    }

    /// One change to the recorded node loss verdicts that this node's loss judge proposed, and
    /// how consensus answered it.
    pub(crate) fn record_node_loss_proposal(
        &self,
        ruling: NodeLossRuling,
        outcome: NodeLossProposalOutcome,
    ) {
        self.series.prometheus.node_loss.record(ruling, outcome);
    }

    /// Bytes restore staging maintenance reclaimed outside a whole sweep.
    pub(crate) fn record_restore_staging_reclaimed(&self, bytes: u64) {
        self.series
            .prometheus
            .restore_staging
            .record_reclaimed(bytes);
    }

    /// The staged bytes of the restore archives this node retains.
    pub(crate) fn record_restore_archive_bytes(&self, bytes: u64) {
        self.series
            .prometheus
            .restore_staging
            .record_archive_bytes(bytes);
    }

    /// The families the traffic of this node's client listeners is recorded into.
    pub(crate) fn client_traffic(&self) -> &ClientTrafficMetrics {
        &self.series.prometheus.client_traffic
    }

    pub(crate) fn record_command_execution_refusal(
        &self,
        refusal: &nervix_consensus::CommandExecutionAdmissionError,
    ) {
        self.series.prometheus.command_execution.record(refusal);
    }

    /// Give this node's exposition the transport, execution and consensus state its
    /// interconnection series are read from. A node installs its own once, during startup.
    pub fn install_node_observations(&self, observations: NodeObservations) {
        self.series.prometheus.interconnection.install(observations);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub fn snapshot_global_unit(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        target: &ModelName,
        unit: Unit,
    ) -> RuntimeMetricsSnapshot {
        self.snapshot_global_selected(domain, kind, target, |candidate| candidate == unit)
    }

    pub(crate) fn snapshot_global_units(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        target: &ModelName,
        units: &BTreeSet<Unit>,
    ) -> RuntimeMetricsSnapshot {
        self.snapshot_global_selected(domain, kind, target, |unit| units.contains(&unit))
    }

    fn snapshot_global_selected(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        target: &ModelName,
        includes_unit: impl Fn(Unit) -> bool,
    ) -> RuntimeMetricsSnapshot {
        let target_kind = kind.as_str().to_ascii_uppercase();
        let mut counters = self
            .series
            .counters
            .iter()
            .filter(|entry| {
                includes_unit(entry.key().unit)
                    && key_matches_unit(entry.key(), domain, &target_kind, target, entry.key().unit)
            })
            .map(|entry| entry.value().to_snapshot(entry.key().clone()))
            .collect::<Vec<_>>();
        counters.sort_by(|left, right| left.key.cmp(&right.key));
        let mut histograms = self
            .series
            .histograms
            .iter()
            .filter(|entry| {
                includes_unit(entry.key().unit)
                    && key_matches_unit(entry.key(), domain, &target_kind, target, entry.key().unit)
                    && entry.value().was_observed()
            })
            .map(|entry| entry.value().to_snapshot(entry.key().clone()))
            .collect::<Vec<_>>();
        histograms.sort_by(|left, right| left.key.cmp(&right.key));
        RuntimeMetricsSnapshot {
            counters,
            histograms,
        }
    }

    pub fn snapshot_branch_target(
        &self,
        branch: BranchKeyFingerprint,
        domain: &DomainName,
        kind: ModelKind,
        target: &ModelName,
        physical_node_id: &ClusterNodeName,
    ) -> RuntimeMetricsSnapshot {
        let target_kind = kind.as_str().to_ascii_uppercase();
        let mut counters = self
            .series
            .branch_counters
            .iter()
            .filter(|entry| {
                entry.key().branch == branch
                    && key_matches_target(
                        &entry.key().key,
                        domain,
                        &target_kind,
                        target,
                        physical_node_id,
                    )
            })
            .map(|entry| entry.value().series.to_snapshot((*entry.key().key).clone()))
            .collect::<Vec<_>>();
        counters.sort_by(|left, right| left.key.cmp(&right.key));
        let mut histograms = self
            .series
            .branch_histograms
            .iter()
            .filter(|entry| {
                entry.key().branch == branch
                    && entry.value().series.was_observed()
                    && key_matches_target(
                        &entry.key().key,
                        domain,
                        &target_kind,
                        target,
                        physical_node_id,
                    )
            })
            .map(|entry| entry.value().series.to_snapshot((*entry.key().key).clone()))
            .collect::<Vec<_>>();
        histograms.sort_by(|left, right| left.key.cmp(&right.key));
        RuntimeMetricsSnapshot {
            counters,
            histograms,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub fn apply_global_unit_snapshot(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        target: &ModelName,
        unit: Unit,
        snapshot: RuntimeMetricsSnapshot,
    ) {
        let target_kind = kind.as_str().to_ascii_uppercase();
        let counter_keys = self
            .series
            .counters
            .iter()
            .filter(|entry| key_matches_unit(entry.key(), domain, &target_kind, target, unit))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in counter_keys {
            self.series.counters.remove(&key);
        }
        let histogram_keys = self
            .series
            .histograms
            .iter()
            .filter(|entry| key_matches_unit(entry.key(), domain, &target_kind, target, unit))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in histogram_keys {
            self.series.histograms.remove(&key);
        }

        for counter in snapshot.counters {
            let Ok(key) = MetricKey::try_from(counter.key.clone()) else {
                continue;
            };
            self.series
                .counters
                .insert(key, Arc::new(CounterSeries::from_snapshot(&counter)));
        }
        for histogram in snapshot.histograms {
            let Ok(key) = MetricKey::try_from(histogram.key.clone()) else {
                continue;
            };
            self.series
                .histograms
                .insert(key, Arc::new(HistogramSeries::from_snapshot(&histogram)));
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub fn has_global_unit_measurements(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        target: impl Into<ModelName>,
        unit: Unit,
    ) -> bool {
        let target = target.into();
        let target_kind = kind.as_str().to_ascii_uppercase();
        self.series.counters.iter().any(|entry| {
            let key = entry.key();
            key.domain == domain.as_str()
                && key.target_kind == target_kind
                && key.target == target.as_str()
                && key.unit == unit
                && key.relay != "-"
                && entry.value().value.load(AtomicOrdering::Relaxed) > 0
        }) || self.series.histograms.iter().any(|entry| {
            let key = entry.key();
            key.domain == domain.as_str()
                && key.target_kind == target_kind
                && key.target == target.as_str()
                && key.unit == unit
                && key.relay != "-"
                && entry.value().was_observed()
        })
    }

    /// Recovers stored series while keeping the recorders resolved by the current execution.
    pub(crate) fn restore_missing_global_series(&self, snapshot: RuntimeMetricsSnapshot) {
        for counter in snapshot.counters {
            let Ok(key) = MetricKey::try_from(counter.key.clone()) else {
                continue;
            };
            let series = Arc::new(CounterSeries::from_snapshot(&counter));
            if let Entry::Vacant(entry) = self.series.counters.entry(key) {
                entry.insert(series);
            }
        }
        for histogram in snapshot.histograms {
            let Ok(key) = MetricKey::try_from(histogram.key.clone()) else {
                continue;
            };
            let series = Arc::new(HistogramSeries::from_snapshot(&histogram));
            if let Entry::Vacant(entry) = self.series.histograms.entry(key) {
                entry.insert(series);
            }
        }
    }

    pub fn apply_global_snapshot(&self, snapshot: RuntimeMetricsSnapshot) {
        for counter in snapshot.counters {
            let Ok(key) = MetricKey::try_from(counter.key.clone()) else {
                continue;
            };
            self.series.counters.remove(&key);
            self.series
                .counters
                .insert(key, Arc::new(CounterSeries::from_snapshot(&counter)));
        }
        for histogram in snapshot.histograms {
            let Ok(key) = MetricKey::try_from(histogram.key.clone()) else {
                continue;
            };
            self.series.histograms.remove(&key);
            self.series
                .histograms
                .insert(key, Arc::new(HistogramSeries::from_snapshot(&histogram)));
        }
    }

    pub fn apply_branch_target_snapshot(
        &self,
        branch: BranchKeyFingerprint,
        domain: &DomainName,
        kind: ModelKind,
        target: &ModelName,
        physical_node_id: &ClusterNodeName,
        snapshot: RuntimeMetricsSnapshot,
    ) {
        let target_kind = kind.as_str().to_ascii_uppercase();
        let counter_keys = self
            .series
            .branch_counters
            .iter()
            .filter(|entry| {
                entry.key().branch == branch
                    && key_matches_target(
                        &entry.key().key,
                        domain,
                        &target_kind,
                        target,
                        physical_node_id,
                    )
            })
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in counter_keys {
            self.series.branch_counters.remove(&key);
        }
        let histogram_keys = self
            .series
            .branch_histograms
            .iter()
            .filter(|entry| {
                entry.key().branch == branch
                    && key_matches_target(
                        &entry.key().key,
                        domain,
                        &target_kind,
                        target,
                        physical_node_id,
                    )
            })
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in histogram_keys {
            self.series.branch_histograms.remove(&key);
        }

        let node = NodeRef::new(kind, target);
        for counter in snapshot.counters {
            let Ok(key) = MetricKey::try_from(counter.key.clone()) else {
                continue;
            };
            let owner = NodeUnitRef::new(node.clone(), key.unit);
            let recorded = self.recorded_branch(domain, &owner, branch);
            let shared = self.series.intern_key(key);
            let held = recorded.memory.hold(branch_counter_entry_bytes());
            self.series.branch_counters.insert(
                BranchMetricKey {
                    branch,
                    key: shared,
                },
                BranchCounterEntry {
                    series: Arc::new(CounterSeries::from_snapshot(&counter)),
                    _held: held,
                },
            );
        }
        for histogram in snapshot.histograms {
            let Ok(key) = MetricKey::try_from(histogram.key.clone()) else {
                continue;
            };
            let owner = NodeUnitRef::new(node.clone(), key.unit);
            let recorded = self.recorded_branch(domain, &owner, branch);
            let shared = self.series.intern_key(key);
            let held = recorded.memory.hold(branch_histogram_entry_bytes());
            self.series.branch_histograms.insert(
                BranchMetricKey {
                    branch,
                    key: shared,
                },
                BranchHistogramEntry {
                    series: Arc::new(HistogramSeries::from_snapshot_with_held(
                        &histogram,
                        Some(recorded.memory.hold(0)),
                    )),
                    _held: held,
                },
            );
        }
    }

    pub fn describe_global_target(
        &self,
        domain: &DomainName,
        kind: &str,
        target: impl Into<ModelName>,
    ) -> Vec<String> {
        let target = target.into();
        let mut lines = self.describe_global_matching(kind, |key| {
            key.domain == domain.as_str()
                && key.target_kind == kind
                && key.target == target.as_str()
        });
        self.append_entrypoint_branch_describe_lines(&mut lines, domain, kind, &target, None);
        lines
    }

    #[cfg(test)]
    pub(crate) fn describe_global_unit(
        &self,
        domain: &DomainName,
        kind: &str,
        target: &ModelName,
        unit: Unit,
    ) -> Vec<String> {
        let mut lines = self.describe_global_matching(kind, |key| {
            key_matches_unit(key, domain, kind, target, unit)
        });
        let units = BTreeSet::from([unit]);
        self.append_entrypoint_branch_describe_lines(
            &mut lines,
            domain,
            kind,
            target,
            Some(&units),
        );
        lines
    }

    pub(crate) fn describe_global_units(
        &self,
        domain: &DomainName,
        kind: &str,
        target: &ModelName,
        units: &BTreeSet<Unit>,
    ) -> Vec<String> {
        let mut lines = self.describe_global_matching(kind, |key| {
            units.contains(&key.unit) && key_matches_unit(key, domain, kind, target, key.unit)
        });
        self.append_entrypoint_branch_describe_lines(&mut lines, domain, kind, target, Some(units));
        lines
    }

    fn append_entrypoint_branch_describe_lines(
        &self,
        lines: &mut Vec<String>,
        domain: &DomainName,
        kind: &str,
        target: &ModelName,
        units: Option<&BTreeSet<Unit>>,
    ) {
        let mut entries = self
            .series
            .entrypoint_branches
            .iter()
            .filter(|entry| {
                let key = entry.key();
                key.domain == *domain
                    && key.target_kind.as_str().eq_ignore_ascii_case(kind)
                    && key.target == *target
                    && match units {
                        Some(units) => units.contains(&key.unit),
                        None => true,
                    }
            })
            .map(|entry| {
                (
                    entry.key().clone(),
                    entry.value().load(AtomicOrdering::Relaxed),
                )
            })
            .collect::<Vec<_>>();
        if entries.is_empty() {
            return;
        }
        entries.sort_by(|left, right| {
            left.0
                .relay
                .cmp(&right.0.relay)
                .then_with(|| left.0.unit.cmp(&right.0.unit))
        });
        if lines.is_empty() {
            lines.push("metrics:".to_string());
        }
        lines.push("  entrypoint_branches:".to_string());
        for (key, count) in entries {
            lines.push(format!(
                "    nervix_entrypoint_branches relay={}{} retained_branches={count}",
                key.relay.as_str(),
                partition_field(key.unit),
            ));
        }
    }

    fn describe_global_matching(
        &self,
        kind: &str,
        include: impl Fn(&MetricKey) -> bool,
    ) -> Vec<String> {
        let mut lines = Vec::new();
        let mut counters = self
            .series
            .counters
            .iter()
            .filter(|entry| include(entry.key()))
            .map(|entry| (entry.key().clone(), entry.value().summary()))
            .collect::<Vec<_>>();
        counters.sort_by(|left, right| left.0.cmp(&right.0));
        let mut histograms = self
            .series
            .histograms
            .iter()
            .filter(|entry| include(entry.key()) && entry.value().was_observed())
            .map(|entry| (entry.key().clone(), entry.value().summary()))
            .collect::<Vec<_>>();
        histograms.sort_by(|left, right| left.0.cmp(&right.0));
        if kind.eq_ignore_ascii_case("RELAY") {
            counters.clear();
            histograms.retain(|(key, _)| key.is_relay_buffer_len());
        }
        if counters.is_empty() && histograms.is_empty() {
            return lines;
        }
        lines.push("metrics:".to_string());
        let mut incoming_counters = Vec::new();
        let mut outgoing_counters = Vec::new();
        let mut other_counters = Vec::new();
        for item in counters {
            let direction = item.0.direction.as_str();
            if direction == "received" {
                incoming_counters.push(item);
            } else if direction == "sent" {
                outgoing_counters.push(item);
            } else {
                other_counters.push(item);
            }
        }
        let mut incoming_histograms = Vec::new();
        let mut outgoing_histograms = Vec::new();
        let mut buffer_histograms = Vec::new();
        let mut other_histograms = Vec::new();
        for item in histograms {
            if item.0.is_relay_buffer_len() {
                buffer_histograms.push(item);
                continue;
            }
            let direction = item.0.direction.as_str();
            if direction == "received" {
                incoming_histograms.push(item);
            } else if direction == "sent" {
                outgoing_histograms.push(item);
            } else {
                other_histograms.push(item);
            }
        }
        if !incoming_counters.is_empty() || !incoming_histograms.is_empty() {
            lines.push("  incoming_edges:".to_string());
            for (key, summary) in incoming_counters {
                lines.push(format_counter_metric_line("    ", &key, &summary));
            }
            for (key, summary) in incoming_histograms {
                lines.push(format_histogram_metric_line("    ", &key, &summary));
            }
        }
        if !outgoing_counters.is_empty() || !outgoing_histograms.is_empty() {
            lines.push("  outgoing_edges:".to_string());
            for (key, summary) in outgoing_counters {
                lines.push(format_counter_metric_line("    ", &key, &summary));
            }
            for (key, summary) in outgoing_histograms {
                lines.push(format_histogram_metric_line("    ", &key, &summary));
            }
        }
        if !buffer_histograms.is_empty() {
            lines.push("  relay_buffers:".to_string());
            for (key, summary) in buffer_histograms {
                lines.push(format_histogram_metric_line("    ", &key, &summary));
            }
        }
        if !other_counters.is_empty() || !other_histograms.is_empty() {
            lines.push("  other:".to_string());
            for (key, summary) in other_counters {
                lines.push(format_counter_metric_line("    ", &key, &summary));
            }
            for (key, summary) in other_histograms {
                lines.push(format_histogram_metric_line("    ", &key, &summary));
            }
        }
        lines
    }

    pub fn describe_domain_statistics(&self, domain: &DomainName) -> Vec<String> {
        let mut input_output =
            self.aggregate_domain_counters(domain, DomainMetricScope::InputOutput);
        let mut processed = self.aggregate_domain_counters(domain, DomainMetricScope::Processed);
        let mut input_output_histograms =
            self.aggregate_domain_histograms(domain, DomainMetricScope::InputOutput);
        let mut processed_histograms =
            self.aggregate_domain_histograms(domain, DomainMetricScope::Processed);
        if input_output.is_empty()
            && processed.is_empty()
            && input_output_histograms.is_empty()
            && processed_histograms.is_empty()
        {
            return Vec::new();
        }

        input_output.sort_by(|left, right| left.0.cmp(&right.0));
        processed.sort_by(|left, right| left.0.cmp(&right.0));
        input_output_histograms.sort_by(|left, right| left.0.cmp(&right.0));
        processed_histograms.sort_by(|left, right| left.0.cmp(&right.0));

        let mut lines = vec!["metrics:".to_string()];
        if !input_output.is_empty() || !input_output_histograms.is_empty() {
            lines.push("  input_output:".to_string());
            for (key, summary) in input_output {
                lines.push(format_aggregated_counter_metric_line(
                    "    ", &key, &summary,
                ));
            }
            for (key, summary) in input_output_histograms {
                lines.push(format_histogram_metric_line("    ", &key, &summary));
            }
        }
        if !processed.is_empty() || !processed_histograms.is_empty() {
            lines.push("  processed:".to_string());
            for (key, summary) in processed {
                lines.push(format_aggregated_counter_metric_line(
                    "    ", &key, &summary,
                ));
            }
            for (key, summary) in processed_histograms {
                lines.push(format_histogram_metric_line("    ", &key, &summary));
            }
        }
        lines
    }

    pub fn dataflow_domain_statistics(&self, domain: &DomainName) -> DataflowStatistics {
        self.dataflow_statistics_for_global_keys(|key| key.domain == domain.as_str())
    }

    pub fn dataflow_node_statistics(
        &self,
        domain: &DomainName,
        kind: &str,
        target: &ModelName,
    ) -> DataflowStatistics {
        self.dataflow_statistics_for_global_keys(|key| {
            key.domain == domain.as_str()
                && key.target_kind == kind
                && key.target == target.as_str()
        })
    }

    pub fn dataflow_edge_statistics(
        &self,
        domain: &DomainName,
        metric: &DataflowMetricRef,
    ) -> DataflowStatistics {
        self.dataflow_statistics_for_global_keys(|key| {
            key.matches_dataflow_metric_ref(domain, metric)
        })
    }

    /// How full the branches of `relay` are, and how its senders wait, as `waits` says for each of
    /// its units.
    pub fn dataflow_relay_statistics(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        waits: &[RelayUnitWaits],
    ) -> DataflowStatistics {
        let mut statistics = self.dataflow_statistics_for_global_keys(|key| {
            key.domain == domain.as_str()
                && key.target_kind == "RELAY"
                && key.target == relay.as_str()
                && key.is_relay_buffer_len()
        });
        for unit in waits {
            add_dataflow_statistics(&mut statistics, relay_wait_statistics(unit));
        }
        statistics
    }

    pub fn dataflow_branch_statistics(
        &self,
        domain: &DomainName,
        kind: &str,
        target: &ModelName,
    ) -> Vec<DataflowBranchStatistics> {
        self.dataflow_statistics_by_branch(|key| {
            key.domain == domain.as_str()
                && key.target_kind == kind
                && key.target == target.as_str()
        })
    }

    pub fn dataflow_edge_branch_statistics(
        &self,
        domain: &DomainName,
        metric: &DataflowMetricRef,
    ) -> Vec<DataflowBranchStatistics> {
        self.dataflow_statistics_by_branch(|key| key.matches_dataflow_metric_ref(domain, metric))
    }

    /// The statistics of every branch whose series `include` selects, in fingerprint
    /// order. Each branch is named by the fingerprint of its key, because these statistics reach
    /// sessions and a branch's key fields may be `SENSITIVE`.
    fn dataflow_statistics_by_branch(
        &self,
        include: impl Fn(&MetricKey) -> bool,
    ) -> Vec<DataflowBranchStatistics> {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "the node's metric store keeps series per branch; move each branch's series into its parts in https://app.clickup.com/t/1k5v1m77bnr"
            )
        )]
        let mut branches = BTreeMap::<BranchKeyFingerprint, DataflowStatistics>::new();
        for entry in self.series.branch_counters.iter() {
            let series = entry.key();
            if !include(&series.key) {
                continue;
            }
            let Some(statistics) =
                counter_dataflow_statistics(&series.key, &entry.value().series.summary())
            else {
                continue;
            };
            add_dataflow_statistics(branches.entry(series.branch).or_default(), statistics);
        }
        for entry in self.series.branch_histograms.iter() {
            if !entry.value().series.was_observed() {
                continue;
            }
            let series = entry.key();
            if !include(&series.key) {
                continue;
            }
            let Some(statistics) =
                histogram_dataflow_statistics(&series.key, &entry.value().series.summary())
            else {
                continue;
            };
            add_dataflow_statistics(branches.entry(series.branch).or_default(), statistics);
        }
        branches
            .into_iter()
            .map(|(branch, statistics)| DataflowBranchStatistics {
                branch: branch.to_string(),
                statistics,
            })
            .collect()
    }

    fn dataflow_statistics_for_global_keys(
        &self,
        include: impl Fn(&MetricKey) -> bool,
    ) -> DataflowStatistics {
        let mut statistics = DataflowStatistics::default();
        for entry in self.series.counters.iter() {
            if !include(entry.key()) {
                continue;
            }
            if let Some(counter_statistics) =
                counter_dataflow_statistics(entry.key(), &entry.value().summary())
            {
                add_dataflow_statistics(&mut statistics, counter_statistics);
            }
        }
        for entry in self.series.histograms.iter() {
            if !entry.value().was_observed() {
                continue;
            }
            if !include(entry.key()) {
                continue;
            }
            if let Some(histogram_statistics) =
                histogram_dataflow_statistics(entry.key(), &entry.value().summary())
            {
                add_dataflow_statistics(&mut statistics, histogram_statistics);
            }
        }
        statistics
    }

    fn aggregate_domain_counters(
        &self,
        domain: &DomainName,
        scope: DomainMetricScope,
    ) -> Vec<(MetricKey, AggregatedCounterSummary)> {
        let mut counters = Vec::<(MetricKey, AggregatedCounterSummary)>::new();
        for entry in self.series.counters.iter() {
            let key = entry.key();
            if key.domain != domain.as_str() || !scope.includes_target_kind(&key.target_kind) {
                continue;
            }
            let aggregate_key = MetricKey {
                domain: key.domain.clone(),
                target_kind: DOMAIN_TARGET_KIND.to_string(),
                target: scope.target().to_string(),
                physical_node_id: key.physical_node_id.clone(),
                relay: key.relay.clone(),
                peer_kind: String::new(),
                peer: String::new(),
                direction: key.direction.clone(),
                // A domain aggregate covers every unit of the targets it sums.
                unit: Unit::SINGLE,
                metric: key.metric,
            };
            if let Some((_, summary)) = counters
                .iter_mut()
                .find(|(existing_key, _)| existing_key == &aggregate_key)
            {
                summary.add(entry.value().summary());
            } else {
                let mut summary = AggregatedCounterSummary::default();
                summary.add(entry.value().summary());
                counters.push((aggregate_key, summary));
            }
        }
        counters
    }

    fn aggregate_domain_histograms(
        &self,
        domain: &DomainName,
        scope: DomainMetricScope,
    ) -> Vec<(MetricKey, HistogramSummary)> {
        let mut histograms = Vec::<(MetricKey, AggregatedRollingHistograms)>::new();
        for entry in self.series.histograms.iter() {
            if !entry.value().was_observed() {
                continue;
            }
            let key = entry.key();
            if key.domain != domain.as_str() || !scope.includes_target_kind(&key.target_kind) {
                continue;
            }
            let aggregate_key = MetricKey {
                domain: key.domain.clone(),
                target_kind: DOMAIN_TARGET_KIND.to_string(),
                target: scope.target().to_string(),
                physical_node_id: key.physical_node_id.clone(),
                relay: key.relay.clone(),
                peer_kind: String::new(),
                peer: String::new(),
                direction: key.direction.clone(),
                // A domain aggregate covers every unit of the targets it sums.
                unit: Unit::SINGLE,
                metric: key.metric,
            };
            if let Some((_, summary)) = histograms
                .iter_mut()
                .find(|(existing_key, _)| existing_key == &aggregate_key)
            {
                summary.add_series(entry.value());
            } else {
                let mut summary =
                    AggregatedRollingHistograms::new(internal_buckets_for_metric(key.metric));
                summary.add_series(entry.value());
                histograms.push((aggregate_key, summary));
            }
        }
        histograms
            .into_iter()
            .map(|(key, summary)| (key, summary.summary()))
            .collect()
    }

    fn register_counter(&self, key: MetricKey) {
        drop(self.resolve_global_counter(key));
    }
}

/// Identifies one parametrized ingestor or reingestor route's retained-branch gauge on this node.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct EntrypointBranchMetricKey {
    pub(crate) domain: DomainName,
    pub(crate) target_kind: ModelKind,
    pub(crate) target: ModelName,
    pub(crate) unit: Unit,
    pub(crate) relay: RelayName,
}

/// Retained handle for one parametrized ingestor or reingestor route's branch-count gauge.
///
/// Installed once at route lifecycle setup so recurring updates only store into the retained
/// atomic counter and Prometheus gauge, and dropping the handle withdraws the series unless a
/// newer route has already replaced the same key.
pub(crate) struct EntrypointBranchMetricHandle {
    series: Arc<MetricSeries>,
    key: EntrypointBranchMetricKey,
    physical_node_id: Option<ClusterNodeName>,
    retained: Arc<AtomicU64>,
    gauge: IntGauge,
}

impl EntrypointBranchMetricHandle {
    pub(crate) fn set(&self, count: usize) {
        let stored = u64::try_from(count).assured("retained branch count fits in u64");
        self.retained.store(stored, AtomicOrdering::Relaxed);
        let value = i64::try_from(count).assured("retained branch count fits in Prometheus i64");
        self.gauge.set(value);
    }
}

impl Drop for EntrypointBranchMetricHandle {
    fn drop(&mut self) {
        let removed = self
            .series
            .entrypoint_branches
            .remove_if(&self.key, |_, current| Arc::ptr_eq(current, &self.retained));
        if removed.is_some() {
            let target_kind = self.key.target_kind.as_str().to_ascii_uppercase();
            let partition = partition_label(self.key.unit);
            let instance = instance_label(self.key.unit);
            self.series
                .prometheus
                .entrypoint_branches
                .remove_label_values(&[
                    self.key.domain.as_str(),
                    target_kind.as_str(),
                    self.key.target.as_str(),
                    physical_node_label(self.physical_node_id.as_ref()),
                    self.key.relay.as_str(),
                    partition.as_ref(),
                    instance.as_ref(),
                ])
                .discarded(WITHDRAWN_SERIES_MAY_NOT_EXIST);
        }
    }
}

impl From<MetricKey> for MetricSnapshotKey {
    fn from(key: MetricKey) -> Self {
        Self {
            domain: key.domain,
            target_kind: key.target_kind,
            target: key.target,
            physical_node_id: key.physical_node_id,
            relay: key.relay,
            peer_kind: key.peer_kind,
            peer: key.peer,
            direction: key.direction,
            unit: key.unit,
            metric: key.metric.to_string(),
        }
    }
}

impl TryFrom<MetricSnapshotKey> for MetricKey {
    type Error = ();

    fn try_from(key: MetricSnapshotKey) -> Result<Self, Self::Error> {
        Ok(Self {
            domain: key.domain,
            target_kind: key.target_kind,
            target: key.target,
            physical_node_id: key.physical_node_id,
            relay: key.relay,
            peer_kind: key.peer_kind,
            peer: key.peer,
            direction: key.direction,
            unit: key.unit,
            metric: metric_name_to_static(&key.metric).ok_or(())?,
        })
    }
}

#[derive(Debug, Clone, Copy)]
enum DomainMetricScope {
    InputOutput,
    Processed,
}

impl DomainMetricScope {
    fn target(self) -> &'static str {
        match self {
            Self::InputOutput => DOMAIN_INPUT_OUTPUT_TARGET,
            Self::Processed => DOMAIN_PROCESSED_TARGET,
        }
    }

    fn includes_target_kind(self, target_kind: &str) -> bool {
        match self {
            Self::InputOutput => target_kind == "INGESTOR" || target_kind == "EMITTER",
            Self::Processed => target_kind != "RELAY" && target_kind != DOMAIN_TARGET_KIND,
        }
    }
}

impl Eq for MetricSnapshotKey {}

impl PartialOrd for MetricSnapshotKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MetricSnapshotKey {
    fn cmp(&self, other: &Self) -> Ordering {
        (
            &self.domain,
            &self.target_kind,
            &self.target,
            &self.physical_node_id,
            &self.relay,
            &self.peer_kind,
            &self.peer,
            &self.direction,
            &self.unit,
            &self.metric,
        )
            .cmp(&(
                &other.domain,
                &other.target_kind,
                &other.target,
                &other.physical_node_id,
                &other.relay,
                &other.peer_kind,
                &other.peer,
                &other.direction,
                &other.unit,
                &other.metric,
            ))
    }
}

fn with_metric(key: &MetricKey, metric: &'static str) -> MetricKey {
    let mut key = key.clone();
    key.metric = metric;
    key
}

fn key_matches_unit(
    key: &MetricKey,
    domain: &DomainName,
    kind: &str,
    target: &ModelName,
    unit: Unit,
) -> bool {
    key.domain == domain.as_str()
        && key.target_kind == kind
        && key.target == target.as_str()
        && key.unit == unit
}

fn key_matches_target(
    key: &MetricKey,
    domain: &DomainName,
    target_kind: &str,
    target: &ModelName,
    physical_node_id: &ClusterNodeName,
) -> bool {
    key.domain == domain.as_str()
        && key.target_kind == target_kind
        && key.target == target.as_str()
        && key.physical_node_id.as_ref() == Some(physical_node_id)
}

fn metric_name_to_static(metric: &str) -> Option<&'static str> {
    match metric {
        MESSAGES_TOTAL => Some(MESSAGES_TOTAL),
        BATCHES_TOTAL => Some(BATCHES_TOTAL),
        BYTES_TOTAL => Some(BYTES_TOTAL),
        MESSAGES_PER_BATCH => Some(MESSAGES_PER_BATCH),
        DELIVERY_LATENCY_SECONDS => Some(DELIVERY_LATENCY_SECONDS),
        RELAY_BUFFER_LEN => Some(RELAY_BUFFER_LEN),
        _ => None,
    }
}

fn internal_buckets_for_metric(metric: &str) -> &'static [f64] {
    match metric {
        DELIVERY_LATENCY_SECONDS => INTERNAL_LATENCY_BUCKETS,
        RELAY_BUFFER_LEN => RELAY_BUFFER_LEN_BUCKETS,
        _ => INTERNAL_MESSAGE_BATCH_BUCKETS,
    }
}

fn started_at_from_elapsed(elapsed_seconds: f64) -> Instant {
    let elapsed_seconds = if elapsed_seconds.is_finite() && elapsed_seconds >= 0.0 {
        elapsed_seconds
    } else {
        0.0
    };
    Instant::now()
        .checked_sub(std::time::Duration::from_secs_f64(elapsed_seconds))
        .unwrap_or_else(Instant::now)
}

fn instant_from_series_elapsed(series_started_at: Instant, elapsed_seconds: f64) -> Instant {
    let elapsed_seconds = if elapsed_seconds.is_finite() && elapsed_seconds >= 0.0 {
        elapsed_seconds
    } else {
        0.0
    };
    series_started_at
        .checked_add(std::time::Duration::from_secs_f64(elapsed_seconds))
        .unwrap_or(series_started_at)
}

/// The wall clock as Unix seconds, or `None` when it cannot be expressed as Unix nanoseconds.
fn current_wall_unix_seconds() -> Option<f64> {
    let nanos: f64 = current_wall_unix_nanos()?.approx_into();
    Some(nanos / 1_000_000_000.0)
}

/// The wall clock as Unix nanoseconds, or `None` when it cannot be expressed as one.
///
/// A host clock set before 1970, or past the year 2262, has no `i64` nanosecond reading. Rates and
/// ages derived from it are simply not reported for as long as that holds.
///
/// Shuttle does not model elapsed wall time, so under `feature = "shuttle"` this returns a fixed
/// timestamp rather than reading the OS clock; otherwise a 10-second wall-clock bucket crossing
/// mid-DFS changes the number of held-memory atomic updates between executions and breaks
/// deterministic replay.
#[cfg(feature = "shuttle")]
fn current_wall_unix_nanos() -> Option<i64> {
    Some(1_700_000_000_000_000_000)
}

#[cfg(not(feature = "shuttle"))]
fn current_wall_unix_nanos() -> Option<i64> {
    let duration = nervix_primitives::time::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?;
    i64::try_from(duration.as_nanos()).ok()
}

/// The wall-clock reading of a monotonic `instant`, or `None` when the wall clock has none.
///
/// The conversion inherits [`current_wall_unix_nanos`]'s range, and it also declines an instant so
/// far in the past that its offset does not fit. Both mean the same thing to the caller: this
/// sample carries no wall-clock timestamp.
#[cfg(feature = "shuttle")]
fn wall_unix_nanos_from_instant(_instant: Instant) -> Option<i64> {
    current_wall_unix_nanos()
}

#[cfg(not(feature = "shuttle"))]
fn wall_unix_nanos_from_instant(instant: Instant) -> Option<i64> {
    let now = current_wall_unix_nanos()?;
    let elapsed = i64::try_from(instant.elapsed().as_nanos()).ok()?;
    now.checked_sub(elapsed)
}

/// The monotonic instant a wall-clock reading corresponds to, or `None` when it has none.
///
/// It has none when the wall clock is out of range, and when the reading is older than the process
/// itself, which is what a persisted timestamp restored on a freshly started node looks like.
fn instant_from_wall_unix_nanos(wall_unix_nanos: i64) -> Option<Instant> {
    let now = current_wall_unix_nanos()?;
    let elapsed = now.checked_sub(wall_unix_nanos)?;
    if elapsed <= 0 {
        return Some(Instant::now());
    }
    let elapsed = u64::try_from(elapsed).ok()?;
    Instant::now().checked_sub(Duration::from_nanos(elapsed))
}

fn wall_rate(value: u64, started_at: Instant) -> f64 {
    let elapsed = started_at.elapsed().as_secs_f64();
    if elapsed <= 0.0 {
        0.0
    } else {
        value.approx_into::<f64>() / elapsed
    }
}

fn observe_domain_timestamp(
    started_at_nanos: &AtomicI64,
    last_at_nanos: &AtomicI64,
    timestamp: Timestamp,
) {
    let timestamp = timestamp.unix_nanos();
    if timestamp == NO_DOMAIN_TIMESTAMP {
        return;
    }
    fetch_min_or_empty(started_at_nanos, timestamp);
    fetch_max_or_empty(last_at_nanos, timestamp);
}

fn fetch_min_or_empty(target: &AtomicI64, value: i64) {
    let mut current = target.load(AtomicOrdering::Relaxed);
    loop {
        let next = if current == NO_DOMAIN_TIMESTAMP {
            value
        } else {
            current.min(value)
        };
        if next == current {
            return;
        }
        match target.compare_exchange_weak(
            current,
            next,
            AtomicOrdering::Relaxed,
            AtomicOrdering::Relaxed,
        ) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

fn fetch_max_or_empty(target: &AtomicI64, value: i64) {
    let mut current = target.load(AtomicOrdering::Relaxed);
    loop {
        let next = if current == NO_DOMAIN_TIMESTAMP {
            value
        } else {
            current.max(value)
        };
        if next == current {
            return;
        }
        match target.compare_exchange_weak(
            current,
            next,
            AtomicOrdering::Relaxed,
            AtomicOrdering::Relaxed,
        ) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

fn optional_domain_timestamp(value: &AtomicI64) -> Option<i64> {
    let value = value.load(AtomicOrdering::Relaxed);
    (value != NO_DOMAIN_TIMESTAMP).then_some(value)
}

fn optional_histogram_capacity(value: &AtomicU64) -> Option<u64> {
    let value = value.load(AtomicOrdering::Relaxed);
    (value != NO_HISTOGRAM_CAPACITY).then_some(value)
}

/// The per-second rate `value` was observed at on a domain clock, or `None` when there is no rate
/// to report yet.
///
/// A domain clock that has not moved, or has moved backwards because a paced domain restarted, has
/// no elapsed span to divide by. The metric is left unreported rather than shown as zero, which
/// would read as a domain that stopped.
fn domain_rate(value: u64, started_at_nanos: &AtomicI64, last_at_nanos: &AtomicI64) -> Option<f64> {
    let started_at_nanos = started_at_nanos.load(AtomicOrdering::Relaxed);
    let last_at_nanos = last_at_nanos.load(AtomicOrdering::Relaxed);
    if started_at_nanos == NO_DOMAIN_TIMESTAMP || last_at_nanos == NO_DOMAIN_TIMESTAMP {
        return None;
    }
    let elapsed_nanos = last_at_nanos.checked_sub(started_at_nanos)?;
    let elapsed = Duration::from_nanos(u64::try_from(elapsed_nanos).ok()?).as_secs_f64();
    if elapsed <= 0.0 {
        return None;
    }
    Some(value.approx_into::<f64>() / elapsed)
}

fn ema_value_bits(value: Option<f64>) -> u64 {
    match value {
        Some(value) => value.to_bits(),
        None => NO_EMA_VALUE_BITS,
    }
}

fn load_ema_value(value_bits: &AtomicU64) -> Option<f64> {
    let bits = value_bits.load(AtomicOrdering::Relaxed);
    if bits == NO_EMA_VALUE_BITS {
        None
    } else {
        Some(f64::from_bits(bits))
    }
}

fn observe_ema_sample(value_bits: &AtomicU64, sample: f64, elapsed_seconds: f64, tau_seconds: f64) {
    let mut current_bits = value_bits.load(AtomicOrdering::Relaxed);
    loop {
        let next = if current_bits == NO_EMA_VALUE_BITS {
            sample
        } else {
            let current = f64::from_bits(current_bits);
            let alpha = time_decay_alpha(elapsed_seconds, tau_seconds);
            current + alpha * (sample - current)
        };
        match value_bits.compare_exchange_weak(
            current_bits,
            next.to_bits(),
            AtomicOrdering::Relaxed,
            AtomicOrdering::Relaxed,
        ) {
            Ok(_) => return,
            Err(observed) => current_bits = observed,
        }
    }
}

fn decay_factor(elapsed_seconds: f64, tau_seconds: f64) -> f64 {
    if elapsed_seconds <= 0.0 || tau_seconds <= 0.0 {
        return 1.0;
    }
    (-elapsed_seconds / tau_seconds).exp()
}

fn time_decay_alpha(elapsed_seconds: f64, tau_seconds: f64) -> f64 {
    1.0 - decay_factor(elapsed_seconds, tau_seconds)
}

fn rate_decay_tau_seconds(window: Duration) -> f64 {
    window.as_secs_f64() / RATE_DECAY_TAU_FRACTION
}

/// Scales a sample into the fixed-point unit the HDR histograms record in.
///
/// Returns `None` for a sample that has no such unit: a non-finite observation, or one whose
/// scaled magnitude leaves the `u64` range. Neither belongs in a histogram, so the caller drops
/// it rather than recording a saturated stand-in.
fn scaled_histogram_value(value: f64) -> Option<u64> {
    (value * HISTOGRAM_VALUE_SCALE)
        .round()
        .max(0.0)
        .checked_approx_into()
}

fn unscale_histogram_value(value: u64) -> f64 {
    value.approx_into::<f64>() / HISTOGRAM_VALUE_SCALE
}

fn hdr_histogram_to_snapshot(histogram: &HdrHistogram<u64>) -> Vec<HdrRecordedValueSnapshot> {
    histogram
        .iter_recorded()
        .map(|value| HdrRecordedValueSnapshot {
            value: value.value_iterated_to(),
            count: value.count_at_value(),
        })
        .collect()
}

fn bucket_start(timestamp_nanos: i64, step: Duration) -> i64 {
    let step_nanos = duration_nanos_i64(step);
    timestamp_nanos - timestamp_nanos.rem_euclid(step_nanos)
}

fn oldest_bucket_start(current_start: i64, window: Duration, step: Duration) -> Option<i64> {
    let window_nanos = duration_nanos_i64(window);
    let step_nanos = duration_nanos_i64(step);
    current_start.checked_sub(window_nanos.checked_sub(step_nanos)?)
}

fn duration_nanos_i64(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos()).assured(
        "every caller passes a rolling-window constant of minutes, far inside the i64 nanosecond \
         range",
    )
}

fn format_counter_metric_line(prefix: &str, key: &MetricKey, summary: &CounterSummary) -> String {
    format!(
        "{prefix}{} {} relay={}{} physical_node={} total={} wall_rate_per_sec={} \
         domain_rate_per_sec={} wall_rate_ema_1m_per_sec={} wall_rate_ema_15m_per_sec={} \
         domain_rate_ema_1m_per_sec={} domain_rate_ema_15m_per_sec={}",
        key.metric,
        key.direction,
        empty_as_dash(&key.relay),
        partition_field(key.unit),
        physical_node_label(key.physical_node_id.as_ref()),
        summary.value,
        format_number(summary.wall_rate_per_sec),
        format_optional(summary.domain_rate_per_sec),
        format_optional(summary.rolling.wall_1m_per_sec),
        format_optional(summary.rolling.wall_15m_per_sec),
        format_optional(summary.rolling.domain_1m_per_sec),
        format_optional(summary.rolling.domain_15m_per_sec)
    )
}

fn counter_dataflow_statistics(
    key: &MetricKey,
    summary: &CounterSummary,
) -> Option<DataflowStatistics> {
    let rate = summary
        .rolling
        .wall_1m_per_sec
        .unwrap_or(summary.wall_rate_per_sec);
    match key.metric {
        MESSAGES_TOTAL => Some(DataflowStatistics {
            messages_per_second: rate,
            messages_total: summary.value,
            ..DataflowStatistics::default()
        }),
        BYTES_TOTAL => Some(DataflowStatistics {
            bytes_per_second: rate,
            bytes_total: summary.value,
            ..DataflowStatistics::default()
        }),
        BATCHES_TOTAL => Some(DataflowStatistics {
            batches_per_second: rate,
            batches_total: summary.value,
            ..DataflowStatistics::default()
        }),
        _ => None,
    }
}

fn histogram_dataflow_statistics(
    key: &MetricKey,
    summary: &HistogramSummary,
) -> Option<DataflowStatistics> {
    match key.metric {
        RELAY_BUFFER_LEN => {
            let wall_1m = &summary.rolling_histograms.wall_1m;
            let wall_15m = &summary.rolling_histograms.wall_15m;
            Some(DataflowStatistics {
                relay_buffer_capacity: summary.capacity,
                relay_buffer_len_p50: wall_1m.p50.or(wall_15m.p50),
                relay_buffer_len_p90: wall_1m.p90.or(wall_15m.p90),
                relay_buffer_len_p99: wall_1m.p99.or(wall_15m.p99),
                ..DataflowStatistics::default()
            })
        }
        _ => None,
    }
}

fn add_dataflow_statistics(target: &mut DataflowStatistics, source: DataflowStatistics) {
    target.messages_per_second += source.messages_per_second;
    target.bytes_per_second += source.bytes_per_second;
    target.batches_per_second += source.batches_per_second;
    const OBSERVED_TOTALS: &str = "both totals count dataflow this cluster already observed";

    target.messages_total = target
        .messages_total
        .checked_add(source.messages_total)
        .assured(OBSERVED_TOTALS);
    target.bytes_total = target
        .bytes_total
        .checked_add(source.bytes_total)
        .assured(OBSERVED_TOTALS);
    target.batches_total = target
        .batches_total
        .checked_add(source.batches_total)
        .assured(OBSERVED_TOTALS);
    target.relay_buffer_capacity =
        max_optional_u64(target.relay_buffer_capacity, source.relay_buffer_capacity);
    target.relay_buffer_len_p50 =
        max_optional_f64(target.relay_buffer_len_p50, source.relay_buffer_len_p50);
    target.relay_buffer_len_p90 =
        max_optional_f64(target.relay_buffer_len_p90, source.relay_buffer_len_p90);
    target.relay_buffer_len_p99 =
        max_optional_f64(target.relay_buffer_len_p99, source.relay_buffer_len_p99);
    target.relay_waiting_senders =
        add_optional_u64(target.relay_waiting_senders, source.relay_waiting_senders);
    target.relay_wait_seconds_p50 =
        max_optional_f64(target.relay_wait_seconds_p50, source.relay_wait_seconds_p50);
    target.relay_wait_seconds_p90 =
        max_optional_f64(target.relay_wait_seconds_p90, source.relay_wait_seconds_p90);
    target.relay_wait_seconds_p99 =
        max_optional_f64(target.relay_wait_seconds_p99, source.relay_wait_seconds_p99);
}

/// How senders wait for one unit of a relay, as the dataflow graph shows it: the latest minute, or
/// the latest fifteen while nobody sent in that minute.
fn relay_wait_statistics(waits: &RelayUnitWaits) -> DataflowStatistics {
    let waited = waits.last_minute.or(waits.last_fifteen_minutes);
    DataflowStatistics {
        relay_waiting_senders: Some(waits.waiting),
        relay_wait_seconds_p50: waited.map(|waited| waited.p50),
        relay_wait_seconds_p90: waited.map(|waited| waited.p90),
        relay_wait_seconds_p99: waited.map(|waited| waited.p99),
        ..DataflowStatistics::default()
    }
}

fn format_aggregated_counter_metric_line(
    prefix: &str,
    key: &MetricKey,
    summary: &AggregatedCounterSummary,
) -> String {
    format!(
        "{prefix}{} {} relay={} physical_node={} total={} wall_rate_per_sec={} \
         domain_rate_per_sec={} wall_rate_ema_1m_per_sec={} wall_rate_ema_15m_per_sec={} \
         domain_rate_ema_1m_per_sec={} domain_rate_ema_15m_per_sec={}",
        key.metric,
        key.direction,
        empty_as_dash(&key.relay),
        physical_node_label(key.physical_node_id.as_ref()),
        summary.value,
        format_number(summary.wall_rate_per_sec),
        format_optional(summary.domain_rate_per_sec),
        format_optional(summary.rolling.wall_1m_per_sec),
        format_optional(summary.rolling.wall_15m_per_sec),
        format_optional(summary.rolling.domain_1m_per_sec),
        format_optional(summary.rolling.domain_15m_per_sec)
    )
}

fn format_histogram_metric_line(
    prefix: &str,
    key: &MetricKey,
    summary: &HistogramSummary,
) -> String {
    let capacity = match summary.capacity {
        Some(capacity) => format!(" capacity={capacity}"),
        None => String::new(),
    };
    format!(
        "{prefix}{} {} relay={}{} physical_node={}{} p50_1m={} p90_1m={} p99_1m={} p50_15m={} \
         p90_15m={} p99_15m={} domain_p50_1m={} domain_p90_1m={} domain_p99_1m={} \
         domain_p50_15m={} domain_p90_15m={} domain_p99_15m={}",
        key.metric,
        key.direction,
        empty_as_dash(&key.relay),
        partition_field(key.unit),
        physical_node_label(key.physical_node_id.as_ref()),
        capacity,
        format_histogram_optional(summary.rolling_histograms.wall_1m.p50),
        format_histogram_optional(summary.rolling_histograms.wall_1m.p90),
        format_histogram_optional(summary.rolling_histograms.wall_1m.p99),
        format_histogram_optional(summary.rolling_histograms.wall_15m.p50),
        format_histogram_optional(summary.rolling_histograms.wall_15m.p90),
        format_histogram_optional(summary.rolling_histograms.wall_15m.p99),
        format_histogram_optional(
            summary
                .rolling_histograms
                .domain_1m
                .as_ref()
                .and_then(|summary| summary.p50)
        ),
        format_histogram_optional(
            summary
                .rolling_histograms
                .domain_1m
                .as_ref()
                .and_then(|summary| summary.p90)
        ),
        format_histogram_optional(
            summary
                .rolling_histograms
                .domain_1m
                .as_ref()
                .and_then(|summary| summary.p99)
        ),
        format_histogram_optional(
            summary
                .rolling_histograms
                .domain_15m
                .as_ref()
                .and_then(|summary| summary.p50)
        ),
        format_histogram_optional(
            summary
                .rolling_histograms
                .domain_15m
                .as_ref()
                .and_then(|summary| summary.p90)
        ),
        format_histogram_optional(
            summary
                .rolling_histograms
                .domain_15m
                .as_ref()
                .and_then(|summary| summary.p99)
        )
    )
}

fn prometheus_label_values(key: &MetricKey) -> [Cow<'_, str>; 10] {
    [
        Cow::Borrowed(key.domain.as_str()),
        Cow::Borrowed(key.target_kind.as_str()),
        Cow::Borrowed(key.target.as_str()),
        Cow::Borrowed(physical_node_label(key.physical_node_id.as_ref())),
        Cow::Borrowed(key.direction.as_str()),
        Cow::Borrowed(empty_as_dash(&key.relay)),
        Cow::Borrowed(empty_as_dash(&key.peer_kind)),
        Cow::Borrowed(empty_as_dash(&key.peer)),
        partition_label(key.unit),
        instance_label(key.unit),
    ]
}

/// The labels of a series that renders itself, sorted by name as the registry renders the labels of
/// every family.
fn exported_labels(key: &MetricKey) -> Vec<LabelPair> {
    let mut labels = Vec::with_capacity(PROMETHEUS_LABELS.len());
    for (name, value) in PROMETHEUS_LABELS.iter().zip(prometheus_label_values(key)) {
        let mut label = LabelPair::default();
        label.set_name((*name).to_owned());
        label.set_value(value.into_owned());
        labels.push(label);
    }
    labels.sort_by(|left, right| left.name().cmp(right.name()));
    labels
}

/// How the partition a series belongs to is spelled as a label value: the index of a relay
/// partition, and the same `-` absent marker as the other optional labels for every series of a
/// target that is not divided into partitions.
fn partition_label(unit: Unit) -> Cow<'static, str> {
    match unit.kind() {
        nervix_models::UnitKind::Partition(partition) => Cow::Owned(partition.to_string()),
        nervix_models::UnitKind::Single | nervix_models::UnitKind::Instance(_) => {
            Cow::Borrowed("-")
        }
    }
}

fn instance_label(unit: Unit) -> Cow<'static, str> {
    match unit.kind() {
        nervix_models::UnitKind::Instance(index) => Cow::Owned(index.to_string()),
        nervix_models::UnitKind::Single | nervix_models::UnitKind::Partition(_) => {
            Cow::Borrowed("-")
        }
    }
}

/// The ` partition=p` field a `DESCRIBE` metric line carries for a series of one relay partition,
/// and nothing for a series of a target that is not divided into partitions.
fn partition_field(unit: Unit) -> String {
    match unit.kind() {
        nervix_models::UnitKind::Partition(partition) => format!(" partition={partition}"),
        nervix_models::UnitKind::Instance(index) => format!(" instance={index}"),
        nervix_models::UnitKind::Single => String::new(),
    }
}

fn empty_as_dash(value: &str) -> &str {
    if value.is_empty() { "-" } else { value }
}

/// How the owning cluster node is spelled as a label value. A metric observed on a node that owns
/// nothing placed still carries the label, and it uses the same `-` absent marker as the other
/// optional labels.
fn physical_node_label(physical_node_id: Option<&ClusterNodeName>) -> &str {
    match physical_node_id {
        Some(physical_node_id) => physical_node_id.as_str(),
        None => "-",
    }
}

fn format_optional(value: Option<f64>) -> String {
    match value {
        Some(value) => format_number(value),
        None => "-".to_string(),
    }
}

fn add_optional_metric(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left + right),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

fn add_optional_u64(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(
            left.checked_add(right)
                .assured("both count senders that this process runs now"),
        ),
        (one, None) | (None, one) => one,
    }
}

fn max_optional_f64(left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

fn max_optional_u64(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

fn format_histogram_optional(value: Option<f64>) -> String {
    match value {
        Some(value) => format_histogram_number(value),
        None => "-".to_string(),
    }
}

fn format_histogram_number(value: f64) -> String {
    let rounded = if value.abs() >= 1.0 {
        (value * HISTOGRAM_DISPLAY_DECIMAL_SCALE).round() / HISTOGRAM_DISPLAY_DECIMAL_SCALE
    } else {
        value
    };
    let rendered = format_number(rounded);
    if rendered.contains('.') || rendered == "-" {
        rendered
    } else {
        format!("{rendered}.0")
    }
}

fn format_number(value: f64) -> String {
    if value == 0.0 {
        return "0".to_string();
    }
    let rendered = format!("{value:.6}");
    rendered
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_string()
}

/// The series of one client ingestor on this node: its attached producers, the batches and bytes
/// they have outstanding, the batches holding a slot of its acknowledgement window, and the
/// batches it answered.
pub(crate) struct ClientIngestorSeries {
    producers: IntGauge,
    forwarded_producers: IntGauge,
    outstanding_batches: IntGauge,
    outstanding_bytes: IntGauge,
    admitted_batches: IntGauge,
    /// Every bounded outcome child is resolved before the endpoint accepts its first batch.
    submissions: ClientSubmissionCounters,
}

#[derive(PartialEq, Eq, Hash)]
struct ClientSubmissionMetricKey {
    class: &'static str,
    cause: &'static str,
}

impl From<&nervix_models::ClientSubmissionOutcome> for ClientSubmissionMetricKey {
    fn from(outcome: &nervix_models::ClientSubmissionOutcome) -> Self {
        use nervix_models::{ClientRowResult, ClientSubmissionOutcome};
        if let ClientSubmissionOutcome::Rows(rows) = outcome {
            // This counter continues to count batches. A failed row gives the batch its
            // processing failure label; otherwise interruption, throttling or not-taken rows
            // decide the cause in that precedence order.
            let failure = rows.incomplete.iter().find_map(|row| match row.result {
                ClientRowResult::Failed { failure, .. } => Some(failure),
                ClientRowResult::Interrupted
                | ClientRowResult::Throttled { .. }
                | ClientRowResult::NotTaken => None,
            });
            if let Some(failure) = failure {
                return Self {
                    class: "processing_failed",
                    cause: (&failure).into(),
                };
            }
            if rows
                .incomplete
                .iter()
                .any(|row| matches!(row.result, ClientRowResult::Interrupted))
            {
                return Self {
                    class: "outcome_unknown",
                    cause: "interrupted",
                };
            }
            if rows
                .incomplete
                .iter()
                .any(|row| matches!(row.result, ClientRowResult::Throttled { .. }))
            {
                return Self {
                    class: "row_outcomes",
                    cause: "throttled",
                };
            }
            return Self {
                class: "row_outcomes",
                cause: "not_taken",
            };
        }
        Self {
            class: outcome.class_label(),
            cause: outcome.cause_label(),
        }
    }
}

struct ClientSubmissionCounters {
    children: ahash::HashMap<ClientSubmissionMetricKey, IntCounter>,
}

impl ClientSubmissionCounters {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "metric handle installation, inventory snapshots and teardown run outside \
                      record observation"
        )
    )]
    fn new(vector: &IntCounterVec, domain: &DomainName, ingestor: &IngestorName) -> Self {
        use nervix_models::{
            ClientBatchDefect, ClientOutcomeUncertainty, ClientProcessingFailure,
            ClientSubmissionOutcome, ClientSubmissionRefusal,
        };
        let mut outcomes = vec![ClientSubmissionOutcome::Completed];
        for refusal in [
            ClientSubmissionRefusal::InvalidBatch(ClientBatchDefect::Malformed),
            ClientSubmissionRefusal::Suspended,
            ClientSubmissionRefusal::Busy,
            ClientSubmissionRefusal::Draining,
            ClientSubmissionRefusal::ProducerEnded,
            ClientSubmissionRefusal::CreditExceeded,
        ] {
            outcomes.push(ClientSubmissionOutcome::NotAdmitted(refusal));
        }
        for uncertainty in ClientOutcomeUncertainty::iter() {
            outcomes.push(ClientSubmissionOutcome::OutcomeUnknown(uncertainty));
        }
        let mut children = ahash::HashMap::default();
        let keys = outcomes
            .iter()
            .map(ClientSubmissionMetricKey::from)
            .chain(
                ClientProcessingFailure::iter().map(|failure| ClientSubmissionMetricKey {
                    class: "processing_failed",
                    cause: (&failure).into(),
                }),
            )
            .chain([
                ClientSubmissionMetricKey {
                    class: "outcome_unknown",
                    cause: "interrupted",
                },
                ClientSubmissionMetricKey {
                    class: "row_outcomes",
                    cause: "throttled",
                },
                ClientSubmissionMetricKey {
                    class: "row_outcomes",
                    cause: "not_taken",
                },
            ]);
        for key in keys {
            let child = vector.with_label_values(&[
                domain.as_str(),
                ingestor.as_str(),
                key.class,
                key.cause,
            ]);
            children.insert(key, child);
        }
        Self { children }
    }
}

impl ClientIngestorSeries {
    /// Counts one batch the ingestor answered with `outcome`.
    pub(crate) fn count(&self, outcome: &nervix_models::ClientSubmissionOutcome) {
        let key = ClientSubmissionMetricKey::from(outcome);
        self.submissions
            .children
            .get(&key)
            .assured("every public outcome's metric child is bound at endpoint startup")
            .inc();
    }

    pub(crate) fn set(&self, gauges: crate::runtime::ClientIngestorGauges) {
        self.producers.set(
            i64::try_from(gauges.producers)
                .assured("every attached producer occupies memory, so the count fits in i64"),
        );
        self.forwarded_producers.set(
            i64::try_from(gauges.forwarded_producers)
                .assured("every attached producer occupies memory, so the count fits in i64"),
        );
        self.outstanding_batches.set(
            i64::try_from(gauges.outstanding_batches)
                .assured("every outstanding batch occupies memory, so the count fits in i64"),
        );
        self.outstanding_bytes
            .set(i64::try_from(gauges.outstanding_bytes).assured(
                "outstanding bytes are held in memory, reserved in Data through their batches' \
                 credit, so they fit in i64",
            ));
        self.admitted_batches
            .set(i64::try_from(gauges.admitted_batches).assured(
                "every admitted batch holds its ACK root in memory, so the count fits in i64",
            ));
    }
}

/// Public metrics for one volatile client emitter delivery owner. Gauges describe only current
/// in-memory work; counters retain outcomes across endpoint restarts on the same node.
#[derive(Clone)]
pub(crate) struct ClientEmitterSeries {
    consumers: IntGauge,
    forwarded_consumers: IntGauge,
    forwarded_retained_batches: IntGauge,
    forwarded_retained_bytes: IntGauge,
    retained_batches: IntGauge,
    retained_bytes: IntGauge,
    incomplete_batches: IntGauge,
    retries: IntCounter,
    acks: IntCounter,
    rejections: IntCounter,
}

impl ClientEmitterSeries {
    pub(crate) fn reset_gauges(&self) {
        self.consumers.set(0);
        self.forwarded_consumers.set(0);
        self.forwarded_retained_batches.set(0);
        self.forwarded_retained_bytes.set(0);
        self.retained_batches.set(0);
        self.retained_bytes.set(0);
        self.incomplete_batches.set(0);
    }

    pub(crate) fn attach(&self, forwarded: bool) {
        self.consumers.inc();
        if forwarded {
            self.forwarded_consumers.inc();
        }
    }

    pub(crate) fn detach(&self, forwarded: bool) {
        self.consumers.dec();
        if forwarded {
            self.forwarded_consumers.dec();
        }
    }

    pub(crate) fn retain(&self, bytes: usize) {
        self.retained_batches.inc();
        self.retained_bytes.add(
            i64::try_from(bytes)
                .assured("a retained IPC payload is held in memory, so its length fits in i64"),
        );
    }

    pub(crate) fn release(&self, bytes: usize) {
        self.retained_batches.dec();
        self.retained_bytes.sub(
            i64::try_from(bytes)
                .assured("a retained IPC payload is held in memory, so its length fits in i64"),
        );
    }

    pub(crate) fn assign(&self, bytes: usize, forwarded: bool) {
        self.incomplete_batches.inc();
        if forwarded {
            self.forwarded_retained_batches.inc();
            self.forwarded_retained_bytes.add(
                i64::try_from(bytes).assured(
                    "a forwarded IPC payload is held in memory, so its length fits in i64",
                ),
            );
        }
    }

    pub(crate) fn unassign(&self, bytes: usize, forwarded: bool) {
        self.incomplete_batches.dec();
        if forwarded {
            self.forwarded_retained_batches.dec();
            self.forwarded_retained_bytes.sub(
                i64::try_from(bytes).assured(
                    "a forwarded IPC payload is held in memory, so its length fits in i64",
                ),
            );
        }
    }

    pub(crate) fn retry(&self) {
        self.retries.inc();
    }
    pub(crate) fn ack(&self) {
        self.acks.inc();
    }
    pub(crate) fn reject(&self) {
        self.rejections.inc();
    }

    pub(crate) fn describe_lines(&self) -> Vec<String> {
        vec![
            format!("consumers: {}", self.consumers.get()),
            format!("forwarded consumers: {}", self.forwarded_consumers.get()),
            format!(
                "forwarded retained batches: {}",
                self.forwarded_retained_batches.get()
            ),
            format!(
                "forwarded retained bytes: {}",
                self.forwarded_retained_bytes.get()
            ),
            format!("retained batches: {}", self.retained_batches.get()),
            format!("retained bytes: {}", self.retained_bytes.get()),
            format!(
                "incomplete application batches: {}",
                self.incomplete_batches.get()
            ),
            format!("retries: {}", self.retries.get()),
            format!("application ACKs: {}", self.acks.get()),
            format!("application rejections: {}", self.rejections.get()),
        ]
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn bolero_instance_layouts_preserve_complete_metric_history() {
        use nervix_arbitrary::{Arbitrary, Domain};
        bolero::check!()
            .with_iterations(256)
            .with_max_len(2048)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let mut snapshot = RuntimeMetricsSnapshot::generated(&mut arbitrary);
                for (index, series) in snapshot.counters.iter_mut().enumerate() {
                    series.key.unit = Unit::try_instance(
                        arbitrary
                            .entropy()
                            .boundary_biased(0..=Unit::MAX_INSTANCE_INDEX),
                    )
                    .assured("the fixture index fits the execution-unit range");
                    series.key.metric = format!("counter_{index}");
                }
                for (index, series) in snapshot.histograms.iter_mut().enumerate() {
                    series.key.unit = Unit::try_instance(
                        arbitrary
                            .entropy()
                            .boundary_biased(0..=Unit::MAX_INSTANCE_INDEX),
                    )
                    .assured("the fixture index fits the execution-unit range");
                    series.key.metric = format!("histogram_{index}");
                }
                snapshot
                    .counters
                    .sort_by(|left, right| left.key.cmp(&right.key));
                snapshot
                    .histograms
                    .sort_by(|left, right| left.key.cmp(&right.key));
                let expected = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot)
                    .assured("the bounded current metric history encodes")
                    .to_vec();
                for count in [arbitrary.entropy().boundary_biased(1..=5), 1, 4, 2, 5] {
                    let count = NonZeroU64::new(count).assured("the generated layout is positive");
                    let slices = (0..count.get())
                        .map(|index| snapshot.clone().select_instances(index, count));
                    snapshot = RuntimeMetricsSnapshot::merge_disjoint(slices)
                        .assured("each complete series has exactly one checkpoint owner");
                    let actual = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot)
                        .assured("the joined metric history encodes");
                    assert_eq!(
                        actual.as_slice(),
                        expected.as_slice(),
                        "instance and physical-node labels, counter values, all floating-point \
                         bits, rates, times and histogram buckets survive every layout"
                    );
                }
                if !snapshot.counters.is_empty() || !snapshot.histograms.is_empty() {
                    assert!(
                        RuntimeMetricsSnapshot::merge_disjoint([snapshot.clone(), snapshot])
                            .is_err(),
                        "a repeated history is refused instead of double counted"
                    );
                }
            });
    }
    use super::*;

    #[test]
    fn retained_client_outcome_children_cover_every_public_cause_and_batch_defect() {
        use nervix_models::{
            ClientBatchDefect, ClientOutcomeUncertainty, ClientProcessingFailure,
            ClientSubmissionOutcome, ClientSubmissionRefusal,
        };

        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("retained").assured("the domain is valid");
        let ingestor = IngestorName::parse("source").assured("the ingestor is valid");
        let series = metrics.client_ingestor_series(&domain, &ingestor);
        let mut outcomes = vec![ClientSubmissionOutcome::Completed];
        for defect in ClientBatchDefect::iter() {
            outcomes.push(ClientSubmissionOutcome::NotAdmitted(
                ClientSubmissionRefusal::InvalidBatch(defect),
            ));
        }
        for refusal in [
            ClientSubmissionRefusal::Suspended,
            ClientSubmissionRefusal::Busy,
            ClientSubmissionRefusal::Draining,
            ClientSubmissionRefusal::ProducerEnded,
            ClientSubmissionRefusal::CreditExceeded,
        ] {
            outcomes.push(ClientSubmissionOutcome::NotAdmitted(refusal));
        }
        use nervix_models::{ClientRowOutcome, ClientRowResult, ClientSubmissionRows};
        let single_row = |result| {
            ClientSubmissionOutcome::Rows(Box::new(ClientSubmissionRows {
                row_count: std::num::NonZeroU32::MIN,
                incomplete: vec![ClientRowOutcome { row: 0, result }],
            }))
        };
        outcomes.extend(
            ClientProcessingFailure::iter()
                .map(|failure| single_row(ClientRowResult::failed(failure))),
        );
        outcomes.push(single_row(ClientRowResult::Interrupted));
        outcomes.push(single_row(ClientRowResult::Throttled {
            retry_after: nervix_models::DurationValue::from_nanoseconds(1_000_000),
        }));
        outcomes.push(single_row(ClientRowResult::NotTaken));
        for uncertainty in ClientOutcomeUncertainty::iter() {
            outcomes.push(ClientSubmissionOutcome::OutcomeUnknown(uncertainty));
        }
        let mut expected = ahash::HashMap::<ClientSubmissionMetricKey, u64>::default();
        for outcome in outcomes {
            series.count(&outcome);
            *expected
                .entry(ClientSubmissionMetricKey::from(&outcome))
                .or_default() += 1;
        }
        assert_eq!(series.submissions.children.len(), expected.len());
        for (key, count) in expected {
            assert_eq!(
                series
                    .submissions
                    .children
                    .get(&key)
                    .assured("every public cause has a retained metric")
                    .get(),
                count
            );
        }
    }

    #[test]
    fn retained_quiesce_children_keep_gauges_and_outcomes_in_the_registered_series() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("retained").assured("the domain is valid");
        let ingestor = IngestorName::parse("source").assured("the ingestor is valid");
        let children = metrics.register_ingestor_quiesce(
            &domain,
            &ingestor,
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
        );
        metrics.set_ingestor_quiesce_buffered(&children, 2, 13);
        metrics.increment_ingestor_quiesce_dropped(&children, 3);
        metrics.increment_ingestor_quiesce_rejected(&children, 5);
        assert_eq!(children.series.buffered_records.get(), 2);
        assert_eq!(children.series.buffered_bytes.get(), 13);
        assert_eq!(children.series.dropped.get(), 3);
        assert_eq!(children.series.rejected.get(), 5);
        metrics.set_ingestor_quiesce_buffered(&children, 0, 0);
        assert_eq!(children.series.buffered_records.get(), 0);
        assert_eq!(children.series.buffered_bytes.get(), 0);
        assert_eq!(children.series.dropped.get(), 3);
        assert_eq!(children.series.rejected.get(), 5);
    }

    fn record_value_at(
        histogram: &mut TimeRollingHistogram,
        value: f64,
        now_nanos: i64,
        window: Duration,
        step: Duration,
        config: HistogramConfig,
    ) {
        let samples = HistogramSamples::one(value)
            .expect("a finite, non-negative test value has recorded units");
        histogram.record_at(samples, now_nanos, window, step, config);
    }

    fn assert_histogram_percentile_near(actual: Option<f64>, expected: f64) {
        let Some(actual) = actual else {
            panic!("expected histogram percentile near {expected}, got None");
        };
        let tolerance = (expected.abs() * 0.01).max(1.0 / HISTOGRAM_VALUE_SCALE);
        assert!(
            (actual - expected).abs() <= tolerance,
            "expected histogram percentile near {expected} within {tolerance}, got {actual}"
        );
    }

    fn has_graph_prometheus_samples(rendered: &str) -> bool {
        rendered.lines().any(|line| {
            !line.starts_with('#')
                && (line.starts_with("nervix_messages_total{")
                    || line.starts_with("nervix_batches_total{")
                    || line.starts_with("nervix_bytes_total{")
                    || line.starts_with("nervix_messages_per_batch_")
                    || line.starts_with("nervix_delivery_latency_seconds_")
                    || line.starts_with("nervix_relay_buffer_len_"))
        })
    }

    /// The fingerprint the runtime names the branch keyed by one tenant with.
    fn tenant_branch(tenant: &str) -> BranchKeyFingerprint {
        BranchKeyFingerprint::of_canonical_text(&format!(r#"{{"tenant":"{tenant}"}}"#))
    }

    fn branch_relay_batch_metrics(
        metrics: &RuntimeMetrics,
        domain: &DomainName,
        relay: &RelayName,
        physical_node_id: &ClusterNodeName,
        branch: BranchKeyFingerprint,
    ) -> BatchMetricsHandle {
        let owner = NodeUnitRef::new(NodeRef::new(ModelKind::Relay, relay), Unit::SINGLE);
        metrics.resolve_batch_metrics(
            MetricKey::relay(
                domain,
                relay,
                Unit::SINGLE,
                Some(physical_node_id),
                "received",
                MESSAGES_TOTAL,
            ),
            RecordingScope::Branch(&metrics.recorded_branch(domain, &owner, branch)),
        )
    }

    #[test]
    fn local_summary_reports_rates_and_percentiles() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let node = ModelName::parse("dedupe").expect("valid identifier");
        let relay = RelayName::parse("input").expect("valid identifier");
        let physical_node = ClusterNodeName::parse("node-1").expect("valid name");
        let input_metrics = metrics.resolve_node_input_metrics(
            &domain,
            ModelKind::Deduplicator,
            &node,
            &relay,
            Some(&physical_node),
            None,
        );
        input_metrics.observe_delivery(&DeliveryObservation {
            messages: 3,
            bytes: 128,
            delivered_at: Timestamp::from_unix_nanos(1_250_000_000),
            ingested_at: &[1_000_000_000; 3],
        });

        let rendered = metrics.describe_global_target(&domain, "DEDUPLICATOR", &node);
        assert!(rendered.iter().any(|line| line.contains("metrics:")));
        assert!(
            rendered
                .iter()
                .any(|line| line.contains("wall_rate_per_sec="))
        );
        let histogram_line = rendered
            .iter()
            .find(|line| line.contains("delivery_latency_seconds"))
            .expect("delivery latency histogram should be rendered");
        assert!(histogram_line.contains("p90_1m=0.25"));
        assert!(histogram_line.contains("p90_15m=0.25"));
        assert!(!histogram_line.contains("count="));
        assert!(!histogram_line.contains("sum="));
        assert!(!histogram_line.contains("wall_rate_per_sec="));
        assert!(!histogram_line.contains("domain_rate_per_sec="));
    }

    #[test]
    fn dataflow_statistics_include_domain_node_and_branch_counters() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let node = ModelName::parse("dedupe").expect("valid identifier");
        let relay = RelayName::parse("input").expect("valid identifier");
        let physical_node = ClusterNodeName::parse("node-1").expect("valid name");
        metrics
            .resolve_node_input_metrics(
                &domain,
                ModelKind::Deduplicator,
                &node,
                &relay,
                Some(&physical_node),
                None,
            )
            .observe_batch(3, 128, None);
        let owner = NodeUnitRef::new(NodeRef::new(ModelKind::Deduplicator, &node), Unit::SINGLE);
        metrics
            .resolve_batch_metrics(
                MetricKey::node(
                    &domain,
                    ModelKind::Deduplicator,
                    &node,
                    Some(&physical_node),
                    &relay,
                    "received",
                    MESSAGES_TOTAL,
                ),
                RecordingScope::Branch(&metrics.recorded_branch(
                    &domain,
                    &owner,
                    tenant_branch("alpha"),
                )),
            )
            .observe(2, 64, None);

        let domain_statistics = metrics.dataflow_domain_statistics(&domain);
        assert_eq!(domain_statistics.messages_total, 3);
        assert_eq!(domain_statistics.bytes_total, 128);
        assert_eq!(domain_statistics.batches_total, 1);

        let node_statistics = metrics.dataflow_node_statistics(&domain, "DEDUPLICATOR", &node);
        assert_eq!(node_statistics.messages_total, 3);
        assert_eq!(node_statistics.bytes_total, 128);
        assert_eq!(node_statistics.batches_total, 1);

        let branch_statistics = metrics.dataflow_branch_statistics(&domain, "DEDUPLICATOR", &node);
        assert_eq!(branch_statistics.len(), 1);
        assert_eq!(
            branch_statistics[0].branch,
            tenant_branch("alpha").to_string()
        );
        assert_eq!(branch_statistics[0].statistics.messages_total, 2);
        assert_eq!(branch_statistics[0].statistics.bytes_total, 64);
        assert_eq!(branch_statistics[0].statistics.batches_total, 1);

        let edge_metric =
            DataflowMetricRef::new("DEDUPLICATOR", "dedupe", "received", Some("input"));
        let edge_statistics = metrics.dataflow_edge_statistics(&domain, &edge_metric);
        assert_eq!(edge_statistics.messages_total, 3);
        assert_eq!(edge_statistics.bytes_total, 128);
        assert_eq!(edge_statistics.batches_total, 1);
        let edge_branch_statistics = metrics.dataflow_edge_branch_statistics(&domain, &edge_metric);
        assert_eq!(edge_branch_statistics.len(), 1);
        assert_eq!(
            edge_branch_statistics[0].branch,
            tenant_branch("alpha").to_string()
        );
    }

    #[test]
    fn client_to_ingestor_edge_statistics_do_not_create_batches() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let ingestor = IngestorName::parse("ing").expect("valid identifier");
        let physical_node = ClusterNodeName::parse("node-1").expect("valid name");
        metrics
            .resolve_global_node_message_metrics(
                &domain,
                ModelKind::Ingestor,
                &ModelName::from(&ingestor),
                Some(&physical_node),
                "received",
            )
            .observe(2, 34, None);
        metrics
            .resolve_unit_branch_message_metrics(
                &domain,
                &NodeUnitRef::new(
                    nervix_models::NodeRef::new(ModelKind::Ingestor, &ingestor),
                    Unit::SINGLE,
                ),
                Some(&physical_node),
                "received",
                tenant_branch("alpha"),
            )
            .observe(2, 34, None);

        let edge_metric = DataflowMetricRef::new("INGESTOR", "ing", "received", None::<String>);
        let statistics = metrics.dataflow_edge_statistics(&domain, &edge_metric);
        assert_eq!(statistics.messages_total, 2);
        assert_eq!(statistics.bytes_total, 34);
        assert_eq!(statistics.batches_total, 0);
        let branch_statistics = metrics.dataflow_edge_branch_statistics(&domain, &edge_metric);
        assert_eq!(branch_statistics.len(), 1);
        assert_eq!(branch_statistics[0].statistics.batches_total, 0);
    }

    #[test]
    fn histogram_percentiles_render_as_decimal_estimates() {
        assert_eq!(format_histogram_number(1.0), "1.0");
        assert_eq!(format_histogram_number(1.003), "1.0");
        assert_eq!(format_histogram_number(10.047), "10.0");
        assert_eq!(format_histogram_number(0.25), "0.25");
        assert_eq!(format_histogram_number(12.5), "12.5");
    }

    #[test]
    fn internal_histogram_storage_is_bounded_for_branch_cardinality() {
        const MAX_INTERNAL_BUCKET_BYTES: usize = 64 * 1024;

        let messages = HistogramConfig::for_buckets(MESSAGE_BATCH_BUCKETS).new_histogram();
        assert!(
            messages
                .distinct_values()
                .checked_mul(std::mem::size_of::<u64>())
                .assured("a histogram's distinct value count is bounded by its configured buckets")
                <= MAX_INTERNAL_BUCKET_BYTES,
            "messages_per_batch histogram count storage is too large: {} values",
            messages.distinct_values()
        );

        let relay_buffer = HistogramConfig::for_buckets(RELAY_BUFFER_LEN_BUCKETS).new_histogram();
        assert!(
            relay_buffer
                .distinct_values()
                .checked_mul(std::mem::size_of::<u64>())
                .assured("a histogram's distinct value count is bounded by its configured buckets")
                <= MAX_INTERNAL_BUCKET_BYTES,
            "relay_buffer_len histogram count storage is too large: {} values",
            relay_buffer.distinct_values()
        );
    }

    #[test]
    fn messages_per_batch_percentiles_follow_observed_values_not_bucket_boundaries() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let node = ModelName::parse("dedupe").expect("valid identifier");
        let relay = RelayName::parse("events").expect("valid identifier");
        let physical_node = ClusterNodeName::parse("node-1").expect("valid name");
        let input_metrics = metrics.resolve_node_input_metrics(
            &domain,
            ModelKind::Deduplicator,
            &node,
            &relay,
            Some(&physical_node),
            None,
        );

        for _ in 0..100 {
            input_metrics.observe_batch(2, 64, None);
        }
        input_metrics.observe_batch(500, 64, None);

        let rendered = metrics.describe_global_target(&domain, "DEDUPLICATOR", &node);
        let line = rendered
            .iter()
            .find(|line| line.contains("messages_per_batch received relay=events"))
            .expect("messages_per_batch should be rendered");
        assert!(line.contains("p50_1m=2.0"), "{line}");
        assert!(line.contains("p90_1m=2.0"), "{line}");
        assert!(line.contains("p99_1m=2.0"), "{line}");
    }

    #[test]
    fn messages_per_batch_percentiles_preserve_batches_through_65536_messages() {
        let window = Duration::from_secs(60);
        let step = Duration::from_secs(10);
        let config = HistogramConfig::for_buckets(INTERNAL_MESSAGE_BATCH_BUCKETS);
        let mut histogram = TimeRollingHistogram::new();
        record_value_at(&mut histogram, 65_536.0, 0, window, step, config);

        let summary = histogram.summary_at(1_000_000_000, window, step, config);
        assert_histogram_percentile_near(summary.p50, 65_536.0);
        assert_histogram_percentile_near(summary.p90, 65_536.0);
        assert_histogram_percentile_near(summary.p99, 65_536.0);
    }

    #[test]
    fn relay_buffer_len_reports_capacity_and_dataflow_statistics() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        let physical_node = ClusterNodeName::parse("node-1").expect("valid name");
        let relay_metrics = metrics.resolve_relay_metrics(
            &domain,
            &relay,
            Unit::SINGLE,
            Some(&physical_node),
            "concrete",
            None,
        );
        relay_metrics.observe_buffer(2, 3);
        relay_metrics.observe_batch(2, 64, None, Instant::now());

        let rendered = metrics.describe_global_target(&domain, "RELAY", &relay);
        let line = rendered
            .iter()
            .find(|line| line.contains("relay_buffer_len concrete relay=events"))
            .expect("relay buffer length should be rendered");
        assert!(
            !rendered
                .iter()
                .any(|line| line.contains("messages_total received relay=events")),
            "{rendered:?}"
        );
        assert!(
            !rendered
                .iter()
                .any(|line| line.contains("messages_per_batch received relay=events")),
            "{rendered:?}"
        );
        assert!(line.contains("capacity=3"), "{line}");
        assert!(line.contains("p50_1m=2.0"), "{line}");
        assert!(line.contains("p90_1m=2.0"), "{line}");
        assert!(line.contains("domain_p90_1m=-"), "{line}");

        let statistics = metrics.dataflow_relay_statistics(&domain, &relay, &[]);
        assert_eq!(statistics.relay_buffer_capacity, Some(3));
        assert_histogram_percentile_near(statistics.relay_buffer_len_p50, 2.0);
        assert_histogram_percentile_near(statistics.relay_buffer_len_p90, 2.0);
        assert_histogram_percentile_near(statistics.relay_buffer_len_p99, 2.0);
    }

    #[test]
    fn dataflow_statistics_of_a_relay_add_its_waiting_senders_and_keep_the_longest_waits() {
        use nervix_interconnect::RelayWaitPercentiles;

        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        let unknown = metrics.dataflow_relay_statistics(&domain, &relay, &[]);
        assert_eq!(unknown.relay_waiting_senders, None);
        assert_eq!(unknown.relay_wait_seconds_p99, None);

        let waited = |p50, p90, p99| Some(RelayWaitPercentiles { p50, p90, p99 });
        let busy = RelayUnitWaits {
            unit: Unit::partition(0),
            waiting: 2,
            last_minute: waited(0.0, 0.5, 4.0),
            last_fifteen_minutes: waited(0.0, 9.0, 90.0),
        };
        // Nobody sent into this partition for a minute, so its latest waits are older.
        let quiet = RelayUnitWaits {
            unit: Unit::partition(1),
            waiting: 1,
            last_minute: None,
            last_fifteen_minutes: waited(0.0, 2.0, 3.0),
        };
        let untouched = RelayUnitWaits {
            unit: Unit::partition(2),
            waiting: 0,
            last_minute: None,
            last_fifteen_minutes: None,
        };
        let statistics =
            metrics.dataflow_relay_statistics(&domain, &relay, &[busy, quiet, untouched]);
        assert_eq!(statistics.relay_waiting_senders, Some(3));
        assert_eq!(statistics.relay_wait_seconds_p50, Some(0.0));
        assert_eq!(statistics.relay_wait_seconds_p90, Some(2.0));
        assert_eq!(statistics.relay_wait_seconds_p99, Some(4.0));
        assert_eq!(statistics.relay_buffer_capacity, None);
    }

    #[test]
    fn rolling_histogram_percentiles_expire_by_window_bucket_age() {
        let window = Duration::from_secs(60);
        let step = Duration::from_secs(10);
        let config = HistogramConfig::for_buckets(MESSAGE_BATCH_BUCKETS);
        let mut histogram = TimeRollingHistogram::new();
        record_value_at(&mut histogram, 10.0, 0, window, step, config);
        record_value_at(&mut histogram, 20.0, 0, window, step, config);

        let present = histogram.summary_at(59 * 1_000_000_000, window, step, config);
        assert_histogram_percentile_near(present.p50, 10.0);
        assert_histogram_percentile_near(present.p90, 20.0);

        let expired = histogram.summary_at(70 * 1_000_000_000, window, step, config);
        assert_eq!(expired.p50, None);
        assert_eq!(expired.p90, None);
        assert_eq!(expired.p99, None);
    }

    #[test]
    fn rolling_histogram_uses_observed_values_not_prometheus_bucket_boundaries() {
        let window = Duration::from_secs(60);
        let step = Duration::from_secs(10);
        let config = HistogramConfig::for_buckets(MESSAGE_BATCH_BUCKETS);
        let mut histogram = TimeRollingHistogram::new();
        for _ in 0..100 {
            record_value_at(&mut histogram, 2.0, 0, window, step, config);
        }
        record_value_at(&mut histogram, 500.0, 0, window, step, config);

        let summary = histogram.summary_at(1_000_000_000, window, step, config);
        assert_histogram_percentile_near(summary.p50, 2.0);
        assert_histogram_percentile_near(summary.p90, 2.0);
        assert_histogram_percentile_near(summary.p99, 2.0);
    }

    #[test]
    fn an_observation_past_the_bucket_ladder_lands_in_the_top_bucket() {
        // LATENCY_BUCKETS tops out at 30 seconds. A request slower than that is exactly the
        // observation a latency percentile exists to expose, so it has to be counted at the
        // maximum rather than dropped for being out of range.
        let window = Duration::from_secs(60);
        let step = Duration::from_secs(10);
        let config = HistogramConfig::for_buckets(LATENCY_BUCKETS);
        let mut histogram = TimeRollingHistogram::new();
        for _ in 0..90 {
            record_value_at(&mut histogram, 0.001, 0, window, step, config);
        }
        for _ in 0..10 {
            record_value_at(&mut histogram, 3_600.0, 0, window, step, config);
        }

        let summary = histogram.summary_at(1_000_000_000, window, step, config);
        assert_histogram_percentile_near(summary.p50, 0.001);
        assert!(
            summary.p99.is_some_and(|p99| p99 >= 30.0),
            "the slowest observation must reach the top bucket, got {:?}",
            summary.p99
        );
    }

    #[test]
    fn describe_renders_expired_one_minute_histogram_percentiles_as_absent() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let node = ModelName::parse("dedupe").expect("valid identifier");
        let relay = RelayName::parse("events").expect("valid identifier");
        let key = MetricKey::node(
            &domain,
            ModelKind::Deduplicator,
            &node,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            &relay,
            "received",
            MESSAGES_PER_BATCH,
        );
        let histogram = HistogramSeries::new(MESSAGE_BATCH_BUCKETS);
        let now_wall = current_wall_unix_nanos().expect("wall clock should be available");
        let old = now_wall - 2 * 60 * 1_000_000_000;
        {
            let mut rolling = histogram.rolling_histograms.lock();
            let config = rolling.config;
            record_value_at(
                &mut rolling.wall_1m,
                10.0,
                old,
                ONE_MINUTE,
                WALL_HISTOGRAM_1M_STEP,
                config,
            );
            record_value_at(
                &mut rolling.wall_15m,
                10.0,
                old,
                FIFTEEN_MINUTES,
                WALL_HISTOGRAM_15M_STEP,
                config,
            );
            histogram.observed.store(true, AtomicOrdering::Relaxed);
        }
        metrics.series.histograms.insert(key, Arc::new(histogram));

        let rendered = metrics.describe_global_target(&domain, "DEDUPLICATOR", &node);
        let line = rendered
            .iter()
            .find(|line| line.contains("messages_per_batch received relay=events"))
            .expect("messages_per_batch should be rendered");
        assert!(line.contains("p50_1m=-"), "{line}");
        assert!(line.contains("p90_1m=-"), "{line}");
        assert!(line.contains("p99_1m=-"), "{line}");
        assert!(line.contains("p50_15m=10.0"), "{line}");
    }

    #[test]
    fn wall_ema_rate_decays_when_no_new_samples_arrive() {
        let now = Instant::now();
        let last = now
            .checked_sub(std::time::Duration::from_secs(5 * 60))
            .expect("old instant should be representable");
        let ema = WallEma::new();
        ema.value_bits
            .store(100.0_f64.to_bits(), AtomicOrdering::Relaxed);
        ema.last_elapsed_nanos.store(0, AtomicOrdering::Relaxed);

        let decayed = ema
            .value_at(now, last, rate_decay_tau_seconds(ONE_MINUTE))
            .expect("ema with value and timestamp should summarize");
        assert!(decayed < 1.0, "expected old EMA to decay, got {decayed}");
    }

    #[test]
    fn one_minute_rate_ema_is_nearly_zero_after_one_minute_without_activity() {
        let now = Instant::now();
        let last = now
            .checked_sub(std::time::Duration::from_secs(60))
            .expect("old instant should be representable");
        let ema = WallEma::new();
        ema.value_bits
            .store(100.0_f64.to_bits(), AtomicOrdering::Relaxed);
        ema.last_elapsed_nanos.store(0, AtomicOrdering::Relaxed);

        let decayed = ema
            .value_at(now, last, rate_decay_tau_seconds(ONE_MINUTE))
            .expect("ema with value and timestamp should summarize");
        assert!(
            decayed < 1.0,
            "expected 1m EMA to be nearly zero after 1m of inactivity, got {decayed}"
        );
    }

    #[test]
    fn one_minute_rate_ema_reacts_to_short_rate_changes() {
        let ema = WallEma::new();
        ema.value_bits
            .store(10.0_f64.to_bits(), AtomicOrdering::Relaxed);
        observe_ema_sample(
            &ema.value_bits,
            100.0,
            5.0,
            rate_decay_tau_seconds(ONE_MINUTE),
        );

        let value = load_ema_value(&ema.value_bits).expect("sampled EMA should have a value");
        assert!(
            value >= 80.0,
            "expected 1m EMA to move most of the way toward a 5s rate change, got {value}"
        );
    }

    #[test]
    fn wall_ema_snapshot_restore_preserves_downtime_age() {
        let now_wall = current_wall_unix_nanos().expect("wall clock should be available");
        let five_minutes = 5_i64 * 60 * 1_000_000_000;
        let snapshot = WallEmaSnapshot {
            value: Some(100.0),
            last_elapsed_seconds: Some(0.0),
            last_at_wall_nanos: Some(now_wall - five_minutes),
        };

        let base_started_at = Instant::now();
        let last_at = WallEma::snapshot_last_at(&snapshot, base_started_at);
        let started_at = last_at
            .filter(|last_at| *last_at < base_started_at)
            .unwrap_or(base_started_at);
        let restored = WallEma::from_snapshot(&snapshot, started_at, last_at);
        let decayed = restored
            .value_at(
                Instant::now(),
                started_at,
                rate_decay_tau_seconds(ONE_MINUTE),
            )
            .expect("restored EMA should summarize");
        assert!(
            decayed < 1.0,
            "expected restored old EMA to include downtime decay, got {decayed}"
        );
    }

    #[test]
    fn wall_histogram_snapshot_restore_preserves_downtime_age() {
        let now_wall = current_wall_unix_nanos().expect("wall clock should be available");
        let five_minutes = 5_i64 * 60 * 1_000_000_000;
        let old = now_wall - five_minutes;
        let config = HistogramConfig::for_buckets(MESSAGE_BATCH_BUCKETS);
        let mut histogram = config.new_histogram();
        let _ = histogram.record(
            scaled_histogram_value(10.0).expect("ten seconds has a scaled histogram value"),
        );
        let snapshot = WallRollingHistogramSnapshot {
            buckets: vec![RollingHistogramBucketSnapshot {
                start_at_nanos: bucket_start(old, WALL_HISTOGRAM_1M_STEP),
                values: hdr_histogram_to_snapshot(&histogram),
            }],
        };

        let restored = TimeRollingHistogram::from_snapshot(&snapshot.buckets, config);
        let summary = restored.summary_at(now_wall, ONE_MINUTE, WALL_HISTOGRAM_1M_STEP, config);
        assert_eq!(summary.p50, None);
        assert_eq!(summary.p90, None);
        assert_eq!(summary.p99, None);
    }

    #[test]
    fn compact_histogram_transitions_from_single_to_sparse_to_dense_with_exact_percentiles() {
        let config = HistogramConfig::for_buckets(INTERNAL_MESSAGE_BATCH_BUCKETS);
        let mut compact = CompactHistogram::Empty;
        let mut reference = config.new_histogram();

        // Single value: no heap allocation.
        for _ in 0..5 {
            compact.record_n(1_000, 1, config);
            reference.record(1_000).expect("in bounds");
        }
        assert!(matches!(compact, CompactHistogram::Single { .. }));
        assert_eq!(compact.heap_bytes(), 0);

        // Sparse values up to the promotion threshold.
        for index in 2..=u64::try_from(SPARSE_HISTOGRAM_MAX_VALUES).expect("fits u64") {
            let value = index * 1_000;
            compact.record_n(value, index, config);
            reference.record_n(value, index).expect("in bounds");
        }
        assert!(matches!(compact, CompactHistogram::Sparse(_)));
        assert!(compact.heap_bytes() <= 2048);

        let mut sparse_merged = config.new_histogram();
        compact.add_to_hdr(&mut sparse_merged);
        assert_eq!(
            HistogramPercentileSummary::from_histogram(&sparse_merged).p50,
            HistogramPercentileSummary::from_histogram(&reference).p50
        );
        assert_eq!(
            HistogramPercentileSummary::from_histogram(&sparse_merged).p99,
            HistogramPercentileSummary::from_histogram(&reference).p99
        );

        // One more distinct value promotes to dense HdrHistogram.
        let extra = (u64::try_from(SPARSE_HISTOGRAM_MAX_VALUES).expect("fits u64") + 1) * 1_000;
        compact.record_n(extra, 1, config);
        reference.record(extra).expect("in bounds");
        assert!(matches!(compact, CompactHistogram::Dense(_)));

        let mut dense_merged = config.new_histogram();
        compact.add_to_hdr(&mut dense_merged);
        assert_eq!(
            HistogramPercentileSummary::from_histogram(&dense_merged).p50,
            HistogramPercentileSummary::from_histogram(&reference).p50
        );
        assert_eq!(
            HistogramPercentileSummary::from_histogram(&dense_merged).p90,
            HistogramPercentileSummary::from_histogram(&reference).p90
        );
        assert_eq!(
            HistogramPercentileSummary::from_histogram(&dense_merged).p99,
            HistogramPercentileSummary::from_histogram(&reference).p99
        );

        // Snapshot round-trip preserves counts and percentiles.
        let snapshot = compact.to_snapshot();
        let restored = CompactHistogram::from_snapshot(&snapshot, config);
        let mut restored_merged = config.new_histogram();
        restored.add_to_hdr(&mut restored_merged);
        assert_eq!(
            HistogramPercentileSummary::from_histogram(&restored_merged).p99,
            HistogramPercentileSummary::from_histogram(&reference).p99
        );
    }

    #[test]
    fn branch_metric_series_report_on_branches_holder_and_drop_to_zero_on_removal() {
        let held = HeldMemory::new();
        let metrics = RuntimeMetrics::counting_in(MemoryAccounts::of_node(&held));
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("orders").expect("valid identifier");
        let physical = ClusterNodeName::parse("node-1").expect("valid name");
        let branch = tenant_branch("c-1");

        assert_eq!(held.report().bytes_of(HeldMemoryHolder::Branches), Some(0));
        assert_eq!(held.report().total_bytes, 0);

        let handle = metrics.resolve_relay_metrics(
            &domain,
            &relay,
            Unit::partition(0),
            Some(&physical),
            "concrete",
            Some(branch),
        );
        let created_bytes = held
            .report()
            .bytes_of(HeldMemoryHolder::Branches)
            .expect("branches line present");
        assert!(created_bytes > 0);
        assert_eq!(held.report().total_bytes, created_bytes);

        handle.observe_batch(
            1,
            160,
            Some(Timestamp::from_unix_nanos(1_000_000_000)),
            Instant::now(),
        );
        handle.observe_buffer(1, 16);
        let observed_bytes = held
            .report()
            .bytes_of(HeldMemoryHolder::Branches)
            .expect("branches line present");
        assert!(observed_bytes > created_bytes);
        assert_eq!(held.report().total_bytes, observed_bytes);

        drop(handle);
        metrics.remove_relay_branch(
            &domain,
            &relay,
            Unit::partition(0),
            Some(&physical),
            "concrete",
            branch,
        );
        assert_eq!(held.report().bytes_of(HeldMemoryHolder::Branches), Some(0));
        assert_eq!(held.report().total_bytes, 0);
    }

    #[test]
    fn prometheus_export_uses_shared_labels_and_raw_counts() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        metrics
            .resolve_relay_metrics(
                &domain,
                &relay,
                Unit::SINGLE,
                Some(&ClusterNodeName::parse("node-1").expect("valid name")),
                "concrete",
                None,
            )
            .observe_batch(2, 64, None, Instant::now());

        let rendered = metrics.prometheus_text();
        assert!(rendered.contains("nervix_messages_total"));
        assert!(rendered.contains("domain=\"main\""));
        assert!(rendered.contains("target_kind=\"RELAY\""));
        assert!(rendered.contains("relay=\"events\""));
        assert!(rendered.contains("physical_node_id=\"node-1\""));
        assert!(rendered.contains(" 2"));
    }

    #[test]
    fn client_emitter_metrics_track_live_work_and_monotonic_application_results() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let emitter = EmitterName::parse("output").expect("valid emitter");
        let series = metrics.client_emitter_series(&domain, &emitter);
        series.reset_gauges();
        series.attach(false);
        series.attach(true);
        series.retain(512);
        series.assign(512, true);
        series.retry();
        series.ack();
        series.reject();
        let rendered = metrics.prometheus_text();
        for (name, expected) in [
            ("consumers", 2.0),
            ("forwarded_consumers", 1.0),
            ("forwarded_retained_batches", 1.0),
            ("forwarded_retained_bytes", 512.0),
            ("retained_batches", 1.0),
            ("retained_bytes", 512.0),
            ("incomplete_batches", 1.0),
            ("retries_total", 1.0),
            ("acks_total", 1.0),
            ("rejections_total", 1.0),
        ] {
            let metric = format!("nervix_client_emitter_{name}");
            assert_eq!(
                prometheus_sample(&rendered, &metric, "domain=\"main\",emitter=\"output\""),
                Some(expected),
                "{metric}"
            );
        }
        series.unassign(512, true);
        series.release(512);
        series.detach(true);
        series.detach(false);
        series.reset_gauges();
        assert!(
            series
                .describe_lines()
                .iter()
                .any(|line| line == "retained batches: 0")
        );
        assert!(
            series
                .describe_lines()
                .iter()
                .any(|line| line == "application ACKs: 1")
        );
    }

    #[test]
    fn relinquishing_an_ingestor_instance_preserves_its_siblings_live_handles() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("instances").expect("valid domain");
        let source = IngestorName::parse("source").expect("valid ingestor");
        let target = ModelName::from(&source);
        let relay = RelayName::parse("events").expect("valid relay");
        let physical = ClusterNodeName::parse("node-1").expect("valid node");
        let quiesce =
            nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint);
        let children = [
            Unit::FIRST_INSTANCE,
            Unit::try_instance(1).assured("the fixture index fits the execution-unit range"),
        ]
        .map(|unit| {
            metrics.register_ingestor_quiesce(&domain, &source, unit, Some(&physical), quiesce);
            metrics.resolve_node_batch_metrics(NodeBatchMetricsSpec {
                domain: &domain,
                kind: ModelKind::Ingestor,
                node: &target,
                relay: &relay,
                unit,
                physical_node_id: Some(&physical),
                direction: "sent",
                branch: None,
            })
        });
        children[0].observe(2, 20, None);
        children[1].observe(3, 30, None);
        for (index, expected) in [(0, 2), (1, 3)] {
            let lines = metrics.describe_global_unit(
                &domain,
                "INGESTOR",
                &target,
                Unit::try_instance(index)
                    .assured("the fixture index fits the execution-unit range"),
            );
            let messages = lines
                .iter()
                .filter(|line| line.trim_start().starts_with("messages_total "))
                .collect::<Vec<_>>();
            assert_eq!(messages.len(), 1, "one instance is inspected at a time");
            assert!(messages[0].contains(&format!("instance={index}")));
            assert!(messages[0].contains(&format!("total={expected}")));
        }
        let ended =
            Unit::try_instance(1).assured("the fixture index fits the execution-unit range");
        metrics.remove_ingestor_unit(&domain, &source, ended, Some(&physical), Some(quiesce));
        children[0].observe(5, 50, None);
        let retained = metrics.snapshot_global_unit(
            &domain,
            ModelKind::Ingestor,
            &target,
            Unit::FIRST_INSTANCE,
        );
        assert_eq!(
            retained
                .counters
                .iter()
                .find(|counter| counter.key.metric == "messages_total")
                .expect("the sibling remains published")
                .value,
            7
        );
        let paused_instances = || {
            let mut instances = Vec::new();
            for line in metrics.prometheus_text().lines() {
                if line.starts_with("nervix_ingestor_quiesce_buffered_records{") {
                    instances.push(line.contains("instance=\"1\""));
                }
            }
            instances.sort_unstable();
            instances
        };
        assert_eq!(
            paused_instances(),
            [false, true],
            "the quiesce the ended unit still has keeps its series"
        );
        metrics.remove_ingestor_unit(&domain, &source, ended, Some(&physical), None);
        assert_eq!(
            paused_instances(),
            [false],
            "they leave with the unit, whose sibling keeps its own"
        );
    }

    #[test]
    fn relinquishing_relay_ownership_removes_its_local_metrics() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        let relay_metrics = metrics.resolve_relay_metrics(
            &domain,
            &relay,
            Unit::SINGLE,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            "concrete",
            Some(tenant_branch("acme")),
        );
        relay_metrics.observe_batch(2, 64, None, Instant::now());
        relay_metrics.observe_buffer(1, 2);

        metrics.remove_relay_unit(&domain, &relay, Unit::SINGLE);

        assert!(
            metrics
                .series
                .counters
                .iter()
                .all(|entry| entry.key().target != relay.as_str())
        );
        assert!(
            metrics
                .series
                .histograms
                .iter()
                .all(|entry| entry.key().target != relay.as_str())
        );
        assert!(
            metrics
                .series
                .branch_counters
                .iter()
                .all(|entry| entry.key().key.target != relay.as_str())
        );
        assert!(
            metrics
                .series
                .branch_histograms
                .iter()
                .all(|entry| entry.key().key.target != relay.as_str())
        );
        assert!(!metrics.prometheus_text().contains("target=\"events\""));
    }

    #[test]
    fn partition_series_carry_their_partition_and_end_with_their_owner() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        let node = ClusterNodeName::parse("node-1").expect("valid name");
        for unit in [Unit::partition(0), Unit::partition(3)] {
            let partition =
                metrics.resolve_relay_metrics(&domain, &relay, unit, Some(&node), "concrete", None);
            partition.observe_batch(2, 64, None, Instant::now());
            // A relay's DESCRIBE lists its buffer series, which each partition's owner observes.
            partition.observe_buffer(1, 2);
        }

        let rendered = metrics.prometheus_text();
        let received = |partition: &str| {
            rendered.lines().any(|line| {
                line.starts_with("nervix_messages_total{")
                    && line.contains("target=\"events\"")
                    && line.contains(&format!("partition=\"{partition}\""))
                    && line.ends_with(" 2")
            })
        };
        assert!(
            received("0"),
            "partition 0 records its own series: {rendered}"
        );
        assert!(
            received("3"),
            "partition 3 records its own series: {rendered}"
        );
        let described = metrics.describe_global_target(&domain, "RELAY", &relay);
        assert!(
            described
                .iter()
                .any(|line| line.contains("relay=events partition=3 physical_node=node-1")),
            "a DESCRIBE line names its partition: {described:?}"
        );

        metrics.remove_relay_unit(&domain, &relay, Unit::partition(0));
        let rendered = metrics.prometheus_text();
        assert!(!rendered.contains("partition=\"0\""), "{rendered}");
        assert!(
            rendered.contains("partition=\"3\""),
            "the other partition keeps its series"
        );
    }

    #[test]
    fn a_series_of_a_target_without_partitions_labels_its_partition_absent() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        let node = ClusterNodeName::parse("node-1").expect("valid name");
        let owner = metrics.resolve_relay_metrics(
            &domain,
            &relay,
            Unit::SINGLE,
            Some(&node),
            "concrete",
            None,
        );
        owner.observe_batch(1, 8, None, Instant::now());
        owner.observe_buffer(1, 2);

        let rendered = metrics.prometheus_text();
        assert!(
            rendered
                .lines()
                .filter(|line| line.starts_with("nervix_messages_total{"))
                .all(|line| line.contains("partition=\"-\"")),
            "{rendered}"
        );
        let described = metrics.describe_global_target(&domain, "RELAY", &relay);
        assert!(
            described
                .iter()
                .any(|line| line.contains("relay=events physical_node=node-1")),
            "the owner's buffer series is described: {described:?}"
        );
        assert!(
            described.iter().all(|line| !line.contains("partition=")),
            "{described:?}"
        );
    }

    #[test]
    fn branch_lifecycle_metrics_count_concrete_keys_once_per_node() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let parametrizer = ParametrizerName::parse("by_tenant").expect("valid identifier");
        let fingerprint = tenant_branch("acme");
        let has_sample = |rendered: &str, metric: &str, label_fragments: &[&str], value: u64| {
            let expected_suffix = format!(" {value}");
            rendered.lines().any(|line| {
                line.starts_with(metric)
                    && label_fragments
                        .iter()
                        .all(|fragment| line.contains(fragment))
                    && line.ends_with(&expected_suffix)
            })
        };

        metrics.register_parametrizer(
            &domain,
            &parametrizer,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
        );
        metrics.observe_branch_created(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            Some(fingerprint),
        );
        metrics.observe_branch_created(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            Some(fingerprint),
        );

        let rendered = metrics.prometheus_text();
        assert!(has_sample(
            &rendered,
            "nervix_branches",
            &[
                "parametrizer=\"by_tenant\"",
                "domain=\"main\"",
                "physical_node_id=\"node-1\"",
            ],
            1,
        ));
        assert!(!rendered.contains(&fingerprint.to_string()));

        metrics.observe_branch_removed(
            &domain,
            &parametrizer,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            Some(fingerprint),
            BranchEvictionReason::Lru,
        );
        let rendered = metrics.prometheus_text();
        assert!(has_sample(
            &rendered,
            "nervix_branches",
            &[
                "parametrizer=\"by_tenant\"",
                "domain=\"main\"",
                "physical_node_id=\"node-1\"",
            ],
            1,
        ));
        assert!(has_sample(
            &rendered,
            "nervix_branch_evictions_total",
            &[
                "parametrizer=\"by_tenant\"",
                "domain=\"main\"",
                "physical_node_id=\"node-1\"",
                "reason=\"lru\"",
            ],
            1,
        ));

        metrics.observe_branch_removed(
            &domain,
            &parametrizer,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            Some(fingerprint),
            BranchEvictionReason::Ttl,
        );

        let rendered = metrics.prometheus_text();
        assert!(has_sample(
            &rendered,
            "nervix_branches",
            &[
                "parametrizer=\"by_tenant\"",
                "domain=\"main\"",
                "physical_node_id=\"node-1\"",
            ],
            0,
        ));
        assert!(has_sample(
            &rendered,
            "nervix_branch_evictions_total",
            &[
                "parametrizer=\"by_tenant\"",
                "domain=\"main\"",
                "physical_node_id=\"node-1\"",
                "reason=\"lru\"",
            ],
            1,
        ));
        assert!(has_sample(
            &rendered,
            "nervix_branch_evictions_total",
            &[
                "parametrizer=\"by_tenant\"",
                "domain=\"main\"",
                "physical_node_id=\"node-1\"",
                "reason=\"ttl\"",
            ],
            0,
        ));
    }

    #[test]
    fn prometheus_export_includes_jemalloc_metrics() {
        let metrics = RuntimeMetrics::default();

        let rendered = metrics.prometheus_text();

        assert!(rendered.contains("nervix_jemalloc_active_bytes"));
        assert!(rendered.contains("nervix_jemalloc_allocated_bytes"));
        assert!(rendered.contains("nervix_jemalloc_resident_bytes"));
    }

    #[test]
    fn prometheus_histograms_are_not_internal_snapshot_storage() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let node = ModelName::parse("dedupe").expect("valid identifier");
        let relay = RelayName::parse("events").expect("valid identifier");
        metrics
            .resolve_node_input_metrics(
                &domain,
                ModelKind::Deduplicator,
                &node,
                &relay,
                Some(&ClusterNodeName::parse("node-1").expect("valid name")),
                None,
            )
            .observe_batch(3, 96, None);

        let prometheus = metrics.prometheus_text();
        assert!(prometheus.contains("nervix_messages_per_batch_bucket"));
        assert!(prometheus.contains("nervix_messages_per_batch_count"));

        let snapshot =
            metrics.snapshot_global_unit(&domain, ModelKind::Deduplicator, &node, Unit::SINGLE);
        let histogram = snapshot
            .histograms
            .iter()
            .find(|histogram| histogram.key.metric == MESSAGES_PER_BATCH)
            .expect("messages_per_batch internal histogram should be snapshotted");
        assert!(histogram.rolling_histograms.is_some());
        assert!(histogram.bucket_counts.is_empty());
        assert_eq!(histogram.count, 0);
        assert_eq!(histogram.sum, 0.0);

        let restored = RuntimeMetrics::default();
        restored.apply_global_unit_snapshot(
            &domain,
            ModelKind::Deduplicator,
            &node,
            Unit::SINGLE,
            snapshot,
        );
        assert!(
            !restored
                .prometheus_text()
                .contains("nervix_messages_per_batch_count")
        );
        let restored_lines = restored.describe_global_target(&domain, "DEDUPLICATOR", &node);
        assert!(
            restored_lines
                .iter()
                .any(|line| line.contains("messages_per_batch received relay=events"))
        );
    }

    #[test]
    fn resolved_unobserved_histograms_are_not_exported() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let node = ModelName::parse("dedupe").expect("valid identifier");
        let relay = RelayName::parse("events").expect("valid identifier");

        let _handle = metrics.resolve_node_input_metrics(
            &domain,
            ModelKind::Deduplicator,
            &node,
            &relay,
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            None,
        );

        let prometheus = metrics.prometheus_text();
        assert!(!prometheus.contains("nervix_messages_per_batch_count"));
        assert!(!prometheus.contains("nervix_delivery_latency_seconds_count"));
    }

    #[test]
    fn prometheus_export_uses_global_metrics_only() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        branch_relay_batch_metrics(
            &metrics,
            &domain,
            &relay,
            &ClusterNodeName::parse("node-1").expect("valid name"),
            tenant_branch("acme"),
        )
        .observe(9, 128, None);

        let rendered = metrics.prometheus_text();
        assert!(!rendered.contains(&tenant_branch("acme").to_string()));
        assert!(!has_graph_prometheus_samples(&rendered));
    }

    #[test]
    fn global_snapshot_uses_global_metrics_only() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        let physical_node = ClusterNodeName::parse("node-1").expect("valid name");
        branch_relay_batch_metrics(
            &metrics,
            &domain,
            &relay,
            &physical_node,
            tenant_branch("acme"),
        )
        .observe(9, 128, None);
        metrics
            .resolve_relay_metrics(
                &domain,
                &relay,
                Unit::SINGLE,
                Some(&physical_node),
                "concrete",
                None,
            )
            .observe_batch(2, 64, None, Instant::now());

        let snapshot = metrics.snapshot_global_unit(
            &domain,
            ModelKind::Relay,
            &ModelName::from(&relay),
            Unit::SINGLE,
        );
        assert_eq!(snapshot.counters.len(), 3);
        assert!(
            snapshot
                .counters
                .iter()
                .any(|counter| { counter.key.metric == MESSAGES_TOTAL && counter.value == 2 })
        );
        assert!(snapshot.counters.iter().all(|counter| counter.value != 9));
    }

    #[test]
    fn branch_snapshot_roundtrips_separately_from_global_metrics() {
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("main").expect("valid domain");
        let relay = RelayName::parse("events").expect("valid identifier");
        let physical_node = ClusterNodeName::parse("node-1").expect("valid name");
        branch_relay_batch_metrics(
            &metrics,
            &domain,
            &relay,
            &physical_node,
            tenant_branch("acme"),
        )
        .observe(9, 128, None);
        metrics
            .resolve_relay_metrics(
                &domain,
                &relay,
                Unit::SINGLE,
                Some(&physical_node),
                "concrete",
                None,
            )
            .observe_batch(2, 64, None, Instant::now());

        let snapshot = metrics.snapshot_branch_target(
            tenant_branch("acme"),
            &domain,
            ModelKind::Relay,
            &ModelName::from(&relay),
            &ClusterNodeName::parse("node-1").expect("valid name"),
        );
        assert_eq!(snapshot.counters.len(), 3);
        assert!(
            snapshot
                .counters
                .iter()
                .any(|counter| { counter.key.metric == MESSAGES_TOTAL && counter.value == 9 })
        );

        let restored = RuntimeMetrics::default();
        restored.apply_branch_target_snapshot(
            tenant_branch("acme"),
            &domain,
            ModelKind::Relay,
            &ModelName::from(&relay),
            &ClusterNodeName::parse("node-1").expect("valid name"),
            snapshot,
        );
        assert!(!has_graph_prometheus_samples(&restored.prometheus_text()));
        let restored_branch = restored.snapshot_branch_target(
            tenant_branch("acme"),
            &domain,
            ModelKind::Relay,
            &ModelName::from(&relay),
            &ClusterNodeName::parse("node-1").expect("valid name"),
        );
        assert!(
            restored_branch
                .counters
                .iter()
                .any(|counter| { counter.key.metric == MESSAGES_TOTAL && counter.value == 9 })
        );
    }

    fn recorded_values(histogram: &HdrHistogram<u64>) -> Vec<(u64, u64)> {
        histogram
            .iter_recorded()
            .map(|value| (value.value_iterated_to(), value.count_at_value()))
            .collect()
    }

    fn deduplicator_input(
        metrics: &RuntimeMetrics,
        branch: Option<BranchKeyFingerprint>,
    ) -> NodeInputMetricsHandle {
        metrics.resolve_node_input_metrics(
            &DomainName::parse("main").expect("valid domain"),
            ModelKind::Deduplicator,
            &ModelName::parse("dedupe").expect("valid identifier"),
            &RelayName::parse("events").expect("valid identifier"),
            Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            branch,
        )
    }

    fn delivery_latency_line(metrics: &RuntimeMetrics) -> Option<String> {
        metrics
            .describe_global_target(
                &DomainName::parse("main").expect("valid domain"),
                "DEDUPLICATOR",
                ModelName::parse("dedupe").expect("valid identifier"),
            )
            .into_iter()
            .find(|line| line.contains("delivery_latency_seconds received relay=events"))
    }

    fn prometheus_sample(rendered: &str, series: &str, fragment: &str) -> Option<f64> {
        rendered
            .lines()
            .find(|line| line.starts_with(series) && line.contains(fragment))
            .and_then(|line| line.rsplit(' ').next())
            .and_then(|value| value.parse().ok())
    }

    #[test]
    fn a_batch_of_latencies_fills_the_buckets_recording_each_latency_would() {
        let config =
            HistogramConfig::for_buckets(internal_buckets_for_metric(DELIVERY_LATENCY_SECONDS));
        let layout = config.delivery_latency_layout();
        let now = 0_i64;
        let mut instants = vec![i64::MIN, -i64::MAX, 1];
        for millis in 0..=31_000_i64 {
            for remainder in [0, 1, 499_999, 500_001, 999_999] {
                instants.push(now - (millis * 1_000_000 + remainder));
            }
        }

        let mut one_at_a_time_compact = CompactHistogram::Empty;
        for elapsed in elapsed_nanos(now, &instants) {
            let seconds = Duration::from_nanos(elapsed).as_secs_f64();
            HistogramSamples::one(seconds)
                .expect("an elapsed time has recorded units")
                .record_into(&mut one_at_a_time_compact, config);
        }
        let mut per_batch_compact = CompactHistogram::Empty;
        let batch = ElapsedHistogram::new(&layout, now, &instants);
        HistogramSamples::Elapsed(&batch).record_into(&mut per_batch_compact, config);

        let mut one_at_a_time = config.new_histogram();
        one_at_a_time_compact.add_to_hdr(&mut one_at_a_time);
        let mut per_batch = config.new_histogram();
        per_batch_compact.add_to_hdr(&mut per_batch);

        assert_eq!(batch.total(), one_at_a_time.len());
        assert_eq!(recorded_values(&per_batch), recorded_values(&one_at_a_time));
    }

    #[test]
    fn a_delivered_batch_records_each_series_once_with_its_latest_watermark() {
        let metrics = RuntimeMetrics::default();
        let input = deduplicator_input(&metrics, Some(tenant_branch("acme")));

        input.observe_delivery(&DeliveryObservation {
            messages: 4,
            bytes: 64,
            delivered_at: Timestamp::from_unix_nanos(10_000_000_000),
            ingested_at: &[9_900_000_000, 7_500_000_000, 10_500_000_000, 10_000_000_000],
        });

        let line = delivery_latency_line(&metrics).expect("delivery latency should be rendered");
        assert!(line.contains(" p50_1m=0.1 "), "{line}");
        assert!(line.contains(" p90_1m=2.5 "), "{line}");
        assert!(line.contains(" domain_p50_1m=0.1 "), "{line}");
        assert!(line.contains(" domain_p99_15m=2.5"), "{line}");

        let rendered = metrics.prometheus_text();
        let count = prometheus_sample(&rendered, "nervix_delivery_latency_seconds_count", "dedupe");
        assert_eq!(count, Some(3.0), "{rendered}");
        let zero = prometheus_sample(
            &rendered,
            "nervix_delivery_latency_seconds_bucket",
            "le=\"0.001\"",
        );
        assert_eq!(zero, Some(1.0), "{rendered}");
        let tenth = prometheus_sample(
            &rendered,
            "nervix_delivery_latency_seconds_bucket",
            "le=\"0.1\"",
        );
        assert_eq!(tenth, Some(2.0), "{rendered}");
        let five = prometheus_sample(
            &rendered,
            "nervix_delivery_latency_seconds_bucket",
            "le=\"5\"",
        );
        assert_eq!(five, Some(3.0), "{rendered}");
        let sum = prometheus_sample(&rendered, "nervix_delivery_latency_seconds_sum", "dedupe")
            .expect("the latency sum is exported");
        assert!((sum - 2.6).abs() < 1e-9, "{rendered}");

        let node_id = ClusterNodeName::parse("node-1").expect("valid name");
        let domain = DomainName::parse("main").expect("valid domain");
        let node = ModelName::parse("dedupe").expect("valid identifier");
        let branch = metrics.snapshot_branch_target(
            tenant_branch("acme"),
            &domain,
            ModelKind::Deduplicator,
            &node,
            &node_id,
        );
        let global =
            metrics.snapshot_global_unit(&domain, ModelKind::Deduplicator, &node, Unit::SINGLE);
        for snapshot in [branch, global] {
            let latency = snapshot
                .histograms
                .iter()
                .find(|histogram| histogram.key.metric == DELIVERY_LATENCY_SECONDS)
                .expect("each latency series records the batch");
            assert_eq!(latency.domain_started_at_nanos, Some(10_500_000_000));
            assert_eq!(latency.domain_last_at_nanos, Some(10_500_000_000));
            let messages = snapshot
                .counters
                .iter()
                .find(|counter| counter.key.metric == MESSAGES_TOTAL)
                .expect("each traffic series records the batch");
            assert_eq!(messages.value, 4);
            assert_eq!(messages.domain_last_at_nanos, Some(10_500_000_000));
        }
    }

    #[test]
    fn a_batch_ingested_after_its_delivery_records_traffic_but_no_latency() {
        let metrics = RuntimeMetrics::default();
        let input = deduplicator_input(&metrics, None);

        input.observe_delivery(&DeliveryObservation {
            messages: 2,
            bytes: 32,
            delivered_at: Timestamp::from_unix_nanos(1_000),
            ingested_at: &[1_001, 2_000],
        });

        assert_eq!(delivery_latency_line(&metrics), None);
        let rendered = metrics.prometheus_text();
        assert!(
            !rendered.contains("nervix_delivery_latency_seconds_count"),
            "{rendered}"
        );
        let messages = prometheus_sample(&rendered, "nervix_messages_total", "dedupe");
        assert_eq!(messages, Some(2.0), "{rendered}");
    }

    #[test]
    fn an_older_batch_leaves_the_latency_domain_time_at_the_latest_watermark() {
        let metrics = RuntimeMetrics::default();
        let input = deduplicator_input(&metrics, None);

        input.observe_delivery(&DeliveryObservation {
            messages: 1,
            bytes: 16,
            delivered_at: Timestamp::from_unix_nanos(60_000_000_000),
            ingested_at: &[59_900_000_000],
        });
        input.observe_delivery(&DeliveryObservation {
            messages: 1,
            bytes: 16,
            delivered_at: Timestamp::from_unix_nanos(60_000_000_000),
            ingested_at: &[15_000_000_000],
        });

        let snapshot = metrics.snapshot_global_unit(
            &DomainName::parse("main").expect("valid domain"),
            ModelKind::Deduplicator,
            &ModelName::parse("dedupe").expect("valid identifier"),
            Unit::SINGLE,
        );
        let latency = snapshot
            .histograms
            .iter()
            .find(|histogram| histogram.key.metric == DELIVERY_LATENCY_SECONDS)
            .expect("the latency series records both batches");
        assert_eq!(latency.domain_started_at_nanos, Some(15_000_000_000));
        assert_eq!(latency.domain_last_at_nanos, Some(59_900_000_000));
        let line = delivery_latency_line(&metrics).expect("delivery latency should be rendered");
        assert!(line.contains(" p99_1m=30.1 "), "{line}");
        assert!(line.contains(" domain_p99_1m=0.1 "), "{line}");
    }
}
