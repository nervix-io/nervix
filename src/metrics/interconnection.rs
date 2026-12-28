//! The interconnection series a node exposes: its transport pools, the execution admission every
//! variable-size operation passes through, its consensus retention and command history, the reactor
//! delay they all share, and how many nodes run with timings that differ from the leader's.
//!
//! Layer: engines and infrastructure, with the same edge inside it the parent module declares.
//!
//! - **Owns.** The metric families that describe a node's own interconnection, the bounded
//!   dimensions they are labelled by, and the timer that samples how late this node's reactor is
//!   polling work that is already runnable.
//! - **Depends on.** The transport, execution and consensus snapshots it reads at scrape time, and
//!   the prerequisite records the cluster's gossip publishes.
//! - **Must not know.** Which peer, domain, branch or operation identity produced a value. Every
//!   label value here comes from an enumeration fixed at compile time, so no payload can widen a
//!   series, and the exporting node is the node the values belong to.
//!
//! Levels are read from the state that owns them each time the endpoint is scraped, rather than
//! mirrored into a counter that a missed decrement could desynchronise. Only events that leave no
//! standing state behind — a connection that failed, a stream that reset, a request that finished
//! — are counted as they happen.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "interconnect metric registration and exposition observe retained transport \
                  counters"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_consensus::{CommandExecutionHistory, Observer};
use nervix_execution::{Executor, MemoryBudgetSnapshot};
use nervix_interconnect::{
    ConnectionDirection, ConnectionFailureReason, PoolClass, RelayAdmissionOutcome,
    RelayGrantRefusal, RequestOutcome, RequestSubquota, StreamResetReason, TransferDirection,
    Transport, TransportSnapshot,
};
use nervix_models::{CommandExecutionReference, Timestamp, WaitingOperation};
use nervix_primitives::{
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicU64, Ordering},
        blocking::RwLock,
        watch,
    },
    time::{Instant, MissedTickBehavior, interval},
};
use prometheus::{
    CounterVec, GaugeVec, Opts,
    core::{Collector, Desc},
    proto::{Counter, Gauge, LabelPair, Metric, MetricFamily, MetricType},
};
use strum::IntoEnumIterator as _;

use crate::{cluster::PrerequisitesView, runtime::state_memory::StateMemoryObservations};

/// How often the reactor delay probe asks to be woken. Short enough that one blocked poll is
/// visible in a scrape interval, long enough that the probe itself is not the load.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the metrics chapter defines the scheduler-delay series over a timer woken every \
                  250 milliseconds"
    )
)]
const SCHEDULER_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "one SI second contains one billion nanoseconds")
)]
const NANOS_PER_SECOND: f64 = 1_000_000_000.0;

/// The live node state the interconnection series are read from.
///
/// One node installs this once, when its transport, its executor, its consensus observer and its
/// cluster membership all exist. Until then the collector reports nothing, because there is
/// nothing yet to report.
#[derive(Clone)]
pub struct NodeObservations {
    inner: Arc<NodeObservationsInner>,
}

struct NodeObservationsInner {
    executor: Executor,
    state_memory: StateMemoryObservations,
    transport: Transport,
    consensus: Observer,
    /// The waiting operations this node runs itself, which no committed record shows.
    running_operations: watch::Receiver<BTreeMap<CommandExecutionReference, WaitingOperation>>,
    prerequisites: PrerequisitesView,
    scheduler: SchedulerDelay,
}

impl NodeObservations {
    pub(crate) fn new(
        executor: Executor,
        state_memory: StateMemoryObservations,
        transport: Transport,
        consensus: Observer,
        running_operations: watch::Receiver<BTreeMap<CommandExecutionReference, WaitingOperation>>,
        prerequisites: PrerequisitesView,
    ) -> Self {
        Self {
            inner: Arc::new(NodeObservationsInner {
                executor,
                state_memory,
                transport,
                consensus,
                running_operations,
                prerequisites,
                scheduler: SchedulerDelay::default(),
            }),
        }
    }

    /// How many live nodes run with timings that differ from the leader's, or `None` while this
    /// node knows no leader, or no record that leader published, to compare them with.
    fn drifting_nodes(&self) -> Option<usize> {
        let leader = self.inner.consensus.current_leader_now()?;
        let drift = self.inner.prerequisites.timing_drift(&leader)?;
        Some(drift.len())
    }

    /// Sample how late this node's reactor is until the node shuts down.
    ///
    /// A timer that asks to be woken every [`SCHEDULER_SAMPLE_INTERVAL`] is woken later than that
    /// exactly when something else held an async worker past its yield point. The excess is
    /// therefore the delay every other task on that worker paid, which is what an operator reads
    /// when a control answer arrives late while a bulk transfer is running.
    pub async fn sample_scheduler_delay(self, shutdown: CancellationToken) {
        let mut ticks = nervix_primitives::declare_timer!(
            measurement,
            "Measures how late the reactor wakes a timer",
            interval(SCHEDULER_SAMPLE_INTERVAL)
        );
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ticks.tick().await;
        let mut expected_at = Instant::now();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                _ = shutdown.cancelled() => break,
                _ = ticks.tick() => {}
            }
            let woken_at = Instant::now();
            let due_at = match expected_at.checked_add(SCHEDULER_SAMPLE_INTERVAL) {
                Some(due_at) => due_at,
                None => break,
            };
            self.inner
                .scheduler
                .observe(woken_at.saturating_duration_since(due_at));
            expected_at = woken_at;
        }
    }
}

/// How late this node's reactor has been polling work that was already runnable.
#[derive(Debug, Default)]
struct SchedulerDelay {
    observations: AtomicU64,
    total_nanos: AtomicU64,
    peak_nanos: AtomicU64,
}

impl SchedulerDelay {
    fn observe(&self, delay: Duration) {
        let delay_nanos = u64::try_from(delay.as_nanos())
            .assured("a probe woken 584 years late has outlived the node it was measuring");
        self.observations.fetch_add(1, Ordering::AcqRel);
        self.total_nanos.fetch_add(delay_nanos, Ordering::AcqRel);
        self.peak_nanos.fetch_max(delay_nanos, Ordering::AcqRel);
    }

    fn read(&self) -> SchedulerDelaySnapshot {
        SchedulerDelaySnapshot {
            observations: self.observations.load(Ordering::Acquire),
            total: Duration::from_nanos(self.total_nanos.load(Ordering::Acquire)),
            peak: Duration::from_nanos(self.peak_nanos.load(Ordering::Acquire)),
        }
    }
}

struct SchedulerDelaySnapshot {
    observations: u64,
    total: Duration,
    peak: Duration,
}

/// The Prometheus collector that turns those snapshots into this node's interconnection series.
pub(crate) struct InterconnectionCollector {
    /// Installed once, when the node's transport, executor and consensus observer exist. Read on
    /// every scrape, which is why it is a lock rather than a construction argument.
    sources: RwLock<Option<NodeObservations>>,
    descs: Vec<Desc>,
}

/// The descriptor Prometheus registers one series under.
///
/// A metric vector is built only to take the descriptor off it, because that is the constructor
/// Prometheus offers for a descriptor with no constant labels.
fn describe(series: &SeriesSpec) -> Desc {
    let options = Opts::new(series.name, series.help);
    let naming = "the series names, help text and label names are constants that satisfy \
                  Prometheus naming rules";
    let vector: Box<dyn Collector> = match series.kind {
        SeriesKind::Counter => Box::new(CounterVec::new(options, series.labels).assured(naming)),
        SeriesKind::Gauge => Box::new(GaugeVec::new(options, series.labels).assured(naming)),
    };
    let descs = vector.desc();
    let desc = descs
        .first()
        .assured("a metric vector declares exactly one descriptor");
    (*desc).clone()
}

/// One series this collector declares, named, described and typed once.
struct SeriesSpec {
    name: &'static str,
    help: &'static str,
    kind: SeriesKind,
    labels: &'static [&'static str],
}

/// The two kinds of series this collector has: a level that can fall again, and a total that only
/// rises. Declaring only these two is what lets a sample take its shape from the family it is
/// added to, so a family can never hold a sample of the wrong kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeriesKind {
    Gauge,
    Counter,
}

impl SeriesKind {
    fn metric_type(self) -> MetricType {
        match self {
            Self::Gauge => MetricType::GAUGE,
            Self::Counter => MetricType::COUNTER,
        }
    }
}

const CLASS: &[&str] = &["class"];
const CLASS_DIRECTION: &[&str] = &["class", "direction"];
const CLASS_REASON: &[&str] = &["class", "reason"];
const DIRECTION_OPERATION: &[&str] = &["direction", "operation"];
const DIRECTION_REASON: &[&str] = &["direction", "reason"];
const OPERATION: &[&str] = &["operation"];
const OPERATION_OUTCOME: &[&str] = &["operation", "outcome"];
const OUTCOME: &[&str] = &["outcome"];
const SEMAPHORE: &[&str] = &["semaphore"];
const HOLDER: &[&str] = &["holder"];
const KIND: &[&str] = &["kind"];
const EXTRA: &[&str] = &["extra"];
const GRAPH_NODE: &[&str] = &["domain", "kind", "node"];
const NO_LABELS: &[&str] = &[];

/// Every series this collector exposes, in the order it produces them.
const SERIES: &[SeriesSpec] = &[
    SeriesSpec {
        name: "nervix_interconnect_connections",
        help: "Physical interconnect connections this node currently holds.",
        kind: SeriesKind::Gauge,
        labels: CLASS_DIRECTION,
    },
    SeriesSpec {
        name: "nervix_interconnect_streams",
        help: "HTTP/2 stream slots leased on this node's outbound interconnect connections.",
        kind: SeriesKind::Gauge,
        labels: CLASS,
    },
    SeriesSpec {
        name: "nervix_interconnect_pending_operations",
        help: "Interconnect requests admitted by this node and not yet resolved.",
        kind: SeriesKind::Gauge,
        labels: DIRECTION_OPERATION,
    },
    SeriesSpec {
        name: "nervix_interconnect_relay_channels",
        help: "Logical relay channels with unresolved work on this node.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_interconnect_relay_attempts",
        help: "Relay attempts whose outcome this node has not retired yet.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_interconnect_relay_grants",
        help: "Relay transfer grants this node has issued and not yet spent.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_interconnect_unresolved_outcome_age_seconds",
        help: "Age of the oldest relay outcome this node has not acknowledged.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_interconnect_relay_channel_watermarks",
        help: "Relay channel watermarks this node retains for the channels its peers opened.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_interconnect_connections_established_total",
        help: "Interconnect connections this node has established.",
        kind: SeriesKind::Counter,
        labels: CLASS,
    },
    SeriesSpec {
        name: "nervix_interconnect_connection_failures_total",
        help: "Interconnect connections that failed to establish or ended, by cause.",
        kind: SeriesKind::Counter,
        labels: CLASS_REASON,
    },
    SeriesSpec {
        name: "nervix_interconnect_stream_resets_total",
        help: "Interconnect streams that ended without delivering a result, by cause.",
        kind: SeriesKind::Counter,
        labels: CLASS_REASON,
    },
    SeriesSpec {
        name: "nervix_interconnect_requests_total",
        help: "Typed interconnect requests answered at once that this node completed, by reserved \
               subquota.",
        kind: SeriesKind::Counter,
        labels: OPERATION_OUTCOME,
    },
    SeriesSpec {
        name: "nervix_interconnect_request_seconds_total",
        help: "Round-trip time of typed interconnect requests answered at once. The liveness \
               subquota is the peer health probe.",
        kind: SeriesKind::Counter,
        labels: OPERATION,
    },
    SeriesSpec {
        name: "nervix_interconnect_held_requests_total",
        help: "Typed interconnect requests this node completed whose answer the answering node \
               may hold until it changes, by reserved subquota.",
        kind: SeriesKind::Counter,
        labels: OPERATION_OUTCOME,
    },
    SeriesSpec {
        name: "nervix_interconnect_held_request_seconds_total",
        help: "Time typed interconnect requests whose answer may be held waited for it, the hold \
               included.",
        kind: SeriesKind::Counter,
        labels: OPERATION,
    },
    SeriesSpec {
        name: "nervix_interconnect_relay_grant_refusals_total",
        help: "Relay grants refused, by direction and reason: inbound grants this node refused \
               its peers, and outbound refusals its peers answered this node's deliveries with.",
        kind: SeriesKind::Counter,
        labels: DIRECTION_REASON,
    },
    SeriesSpec {
        name: "nervix_interconnect_relay_admissions_total",
        help: "Relay attempts this node resolved, by how they left its unresolved set.",
        kind: SeriesKind::Counter,
        labels: OUTCOME,
    },
    SeriesSpec {
        name: "nervix_interconnect_relay_admission_wait_seconds_total",
        help: "Time relay attempts spent between an accepted reservation and their resolution.",
        kind: SeriesKind::Counter,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_interconnect_bulk_bytes_total",
        help: "Bytes carried by streamed interconnect bodies.",
        kind: SeriesKind::Counter,
        labels: CLASS_DIRECTION,
    },
    SeriesSpec {
        name: "nervix_execution_operation_limit_bytes",
        help: "Resolved byte ceiling for one execution operation on this node.",
        kind: SeriesKind::Gauge,
        labels: OPERATION,
    },
    SeriesSpec {
        name: "nervix_execution_resident_replication_batches",
        help: "Resolved number of resident replication batches admitted on this node.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_execution_memory_capacity_bytes",
        help: "Transient interconnection memory reserved for one execution class.",
        kind: SeriesKind::Gauge,
        labels: CLASS,
    },
    SeriesSpec {
        name: "nervix_execution_memory_reserved_bytes",
        help: "Transient interconnection memory one execution class is currently holding.",
        kind: SeriesKind::Gauge,
        labels: CLASS,
    },
    SeriesSpec {
        name: "nervix_execution_memory_reservations_total",
        help: "Memory charges one execution class has granted.",
        kind: SeriesKind::Counter,
        labels: CLASS,
    },
    SeriesSpec {
        name: "nervix_execution_memory_rejections_total",
        help: "Memory charges one execution class refused outright.",
        kind: SeriesKind::Counter,
        labels: CLASS,
    },
    SeriesSpec {
        name: "nervix_data_limit_bytes",
        help: "Data: the limit on the node's total for every request without an extra.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_data_extra_bytes",
        help: "How far one extra lets its kind of accepted work take the node's total past Data.",
        kind: SeriesKind::Gauge,
        labels: EXTRA,
    },
    SeriesSpec {
        name: "nervix_data_extra_used_bytes",
        help: "The part of the node's total above Data that one extra stands for now.",
        kind: SeriesKind::Gauge,
        labels: EXTRA,
    },
    SeriesSpec {
        name: "nervix_data_extra_grants_total",
        help: "Grants one extra let past Data, each taking part of its room until it ended.",
        kind: SeriesKind::Counter,
        labels: EXTRA,
    },
    SeriesSpec {
        name: "nervix_data_requests_waiting",
        help: "Requests of one kind waiting for room in the node's total now, holding nothing.",
        kind: SeriesKind::Gauge,
        labels: KIND,
    },
    SeriesSpec {
        name: "nervix_data_waits_total",
        help: "Requests of one kind granted room in the node's total after waiting for it.",
        kind: SeriesKind::Counter,
        labels: KIND,
    },
    SeriesSpec {
        name: "nervix_data_wait_seconds_total",
        help: "Time the requests of one kind granted after a wait spent waiting for room.",
        kind: SeriesKind::Counter,
        labels: KIND,
    },
    SeriesSpec {
        name: "nervix_data_reservations_total",
        help: "Requests the node's total granted, at once or after a wait.",
        kind: SeriesKind::Counter,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_data_rejections_total",
        help: "Requests the node's total refused at once as larger than their kind may ever hold.",
        kind: SeriesKind::Counter,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_execution_permits",
        help: "Jobs one CPU semaphore lets run on the blocking pool at once.",
        kind: SeriesKind::Gauge,
        labels: SEMAPHORE,
    },
    SeriesSpec {
        name: "nervix_execution_permit_jobs_running",
        help: "Permits of one CPU semaphore held now, by running jobs or by jobs granted one \
               their task has not taken yet.",
        kind: SeriesKind::Gauge,
        labels: SEMAPHORE,
    },
    SeriesSpec {
        name: "nervix_execution_permit_jobs_waiting",
        help: "Jobs waiting for a permit of one CPU semaphore whose permits are all held, rather \
               than being refused.",
        kind: SeriesKind::Gauge,
        labels: SEMAPHORE,
    },
    SeriesSpec {
        name: "nervix_execution_permit_jobs_total",
        help: "Jobs one CPU semaphore has granted a permit.",
        kind: SeriesKind::Counter,
        labels: SEMAPHORE,
    },
    SeriesSpec {
        name: "nervix_execution_permit_jobs_completed_total",
        help: "Jobs that have given back a permit of one CPU semaphore.",
        kind: SeriesKind::Counter,
        labels: SEMAPHORE,
    },
    SeriesSpec {
        name: "nervix_execution_permit_wait_seconds_total",
        help: "Time admitted jobs spent waiting for a permit of one CPU semaphore.",
        kind: SeriesKind::Counter,
        labels: SEMAPHORE,
    },
    SeriesSpec {
        name: "nervix_execution_permit_work_seconds_total",
        help: "Time jobs spent running while they held a permit of one CPU semaphore.",
        kind: SeriesKind::Counter,
        labels: SEMAPHORE,
    },
    SeriesSpec {
        name: "nervix_held_memory_bytes",
        help: "Bytes this node's graphs hold, in motion and at rest, with every buffer that \
               batches share counted once.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_held_memory_by_holder_bytes",
        help: "Bytes the holders of one kind hold on this node now. A batch that two kinds hold \
               counts in both, so the series need not add up to nervix_held_memory_bytes.",
        kind: SeriesKind::Gauge,
        labels: HOLDER,
    },
    SeriesSpec {
        name: "nervix_graph_node_private_state_bytes",
        help: "Private resident state of a graph node on this server.",
        kind: SeriesKind::Gauge,
        labels: GRAPH_NODE,
    },
    SeriesSpec {
        name: "nervix_graph_node_shared_state_input_bytes",
        help: "Full backing bytes of the distinct Arrow input allocations held as state by a \
               graph node on this server.",
        kind: SeriesKind::Gauge,
        labels: GRAPH_NODE,
    },
    SeriesSpec {
        name: "nervix_node_scheduler_delay_seconds_total",
        help: "Total delay this node's reactor added to work that was already runnable.",
        kind: SeriesKind::Counter,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_node_scheduler_delay_peak_seconds",
        help: "The longest single reactor delay this node has observed.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_node_scheduler_samples_total",
        help: "Reactor delay samples this node has taken.",
        kind: SeriesKind::Counter,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_consensus_log_last_index",
        help: "The highest Raft index this node's log holds.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_consensus_log_snapshot_index",
        help: "The highest Raft index this node's current snapshot covers.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_consensus_log_purged_index",
        help: "The highest Raft index this node has removed from its log.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_consensus_log_retained_bytes",
        help: "Encoded bytes held by this node's current Raft log entries.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_consensus_snapshot_pinned_generations",
        help: "Snapshot generations an outgoing transfer is holding against deletion.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_consensus_snapshot_pinned_readers",
        help: "Readers those snapshot pins are held for.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_consensus_snapshot_unreferenced_generations",
        help: "Snapshot generations waiting for the next durable batch to delete them.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_command_execution_records",
        help: "Command executions retained in this node's applied consensus state.",
        kind: SeriesKind::Gauge,
        labels: &["state"],
    },
    SeriesSpec {
        name: "nervix_command_execution_retry_fence_timestamp_seconds",
        help: "Durable command retry fence in Unix seconds, when established.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
    SeriesSpec {
        name: "nervix_waiting_operations",
        help: "Requests for an operation that still wait, in this node's applied consensus state.",
        kind: SeriesKind::Gauge,
        labels: &["domain", "kind"],
    },
    SeriesSpec {
        name: "nervix_waiting_operations_oldest_seconds",
        help: "How long the oldest request that still waits has waited, on this node's clock.",
        kind: SeriesKind::Gauge,
        labels: &["domain", "kind"],
    },
    SeriesSpec {
        name: "nervix_cluster_timing_drift_nodes",
        help: "Live nodes whose timing prerequisites differ from the leader's, or -1 while no \
               leader record is known.",
        kind: SeriesKind::Gauge,
        labels: NO_LABELS,
    },
];

impl InterconnectionCollector {
    pub(crate) fn new() -> Self {
        let mut descs = Vec::with_capacity(SERIES.len());
        for series in SERIES {
            descs.push(describe(series));
        }
        Self {
            sources: RwLock::new(None),
            descs,
        }
    }

    /// Give the collector the node state it reports. A node installs its own once.
    pub(crate) fn install(&self, observations: NodeObservations) {
        *self.sources.write() = Some(observations);
    }

    fn families(&self, sources: &NodeObservations) -> Vec<MetricFamily> {
        let transport = sources.inner.transport.snapshot();
        let executor = sources.inner.executor.snapshot();
        let log = sources.inner.consensus.raft_log_retention();
        let snapshots = sources.inner.consensus.snapshot_retention();
        let history = sources.inner.consensus.command_execution_history();
        let mut waiting = sources.inner.consensus.waiting_operations();
        for operation in sources.inner.running_operations.borrow().values() {
            waiting.push(operation.clone());
        }
        let scheduler = sources.inner.scheduler.read();
        let drifting_nodes = sources.drifting_nodes();

        let (held, graphs) = sources
            .inner
            .state_memory
            .sample(sources.inner.executor.held_memory());
        let mut families = Families::new();
        transport_families(&mut families, &transport);
        execution_families(&mut families, &executor);
        held_memory_families(&mut families, &held);
        graph_state_families(&mut families, &graphs);
        scheduler_families(&mut families, &scheduler);
        consensus_families(&mut families, &log, &snapshots);
        command_execution_families(&mut families, &history);
        let observed_at = super::current_wall_unix_nanos().map(Timestamp::from_unix_nanos);
        waiting_operation_families(&mut families, &waiting, observed_at);
        cluster_families(&mut families, drifting_nodes);
        families.finish()
    }
}

impl std::fmt::Debug for InterconnectionCollector {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InterconnectionCollector")
            .field("installed", &self.sources.read().is_some())
            .finish_non_exhaustive()
    }
}

/// A registry entry over the shared collector, so a node can install its sources after the
/// registry the series are exported through has already been built.
pub(crate) struct InterconnectionCollectorHandle {
    pub(crate) collector: Arc<InterconnectionCollector>,
}

impl Collector for InterconnectionCollectorHandle {
    fn desc(&self) -> Vec<&Desc> {
        self.collector.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.collector.collect()
    }
}

impl Collector for InterconnectionCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let sources = self.sources.read().clone();
        let Some(sources) = sources else {
            return Vec::new();
        };
        self.families(&sources)
    }
}

/// The families a scrape produces, filled in the order [`SERIES`] declares them.
struct Families {
    built: Vec<MetricFamily>,
}

impl Families {
    fn new() -> Self {
        Self {
            built: Vec::with_capacity(SERIES.len()),
        }
    }

    /// Start the next declared series. Callers add samples to it before starting another, so the
    /// produced order matches the declared order and every family is produced exactly once, which
    /// [`produces_every_declared_series_once`] checks. The lookup walks the declared table, whose
    /// length is fixed at compile time and which is only read while a scrape is being answered.
    fn open(&mut self, name: &'static str) -> OpenFamily<'_> {
        let spec = SERIES
            .iter()
            .find(|series| series.name == name)
            .assured("every family opened here is declared in this module's series table");
        let mut family = MetricFamily::new();
        family.set_name(spec.name.to_string());
        family.set_help(spec.help.to_string());
        family.set_field_type(spec.kind.metric_type());
        self.built.push(family);
        OpenFamily {
            family: self
                .built
                .last_mut()
                .verified("the family was pushed on the line above"),
            kind: spec.kind,
        }
    }

    fn finish(self) -> Vec<MetricFamily> {
        self.built
    }
}

/// The family currently being filled, and the kind every sample added to it takes.
struct OpenFamily<'a> {
    family: &'a mut MetricFamily,
    kind: SeriesKind,
}

impl OpenFamily<'_> {
    fn sample(&mut self, labels: &[(&str, &str)], value: f64) {
        let mut metric = Metric::new();
        let mut pairs = Vec::with_capacity(labels.len());
        for (name, label_value) in labels {
            let mut pair = LabelPair::new();
            pair.set_name((*name).to_string());
            pair.set_value((*label_value).to_string());
            pairs.push(pair);
        }
        metric.set_label(pairs);
        match self.kind {
            SeriesKind::Counter => {
                let mut counter = Counter::new();
                counter.set_value(value);
                metric.set_counter(counter);
            }
            SeriesKind::Gauge => {
                let mut gauge = Gauge::new();
                gauge.set_value(value);
                metric.set_gauge(gauge);
            }
        }
        self.family.mut_metric().push(metric);
    }
}

fn transport_families(families: &mut Families, transport: &TransportSnapshot) {
    let mut connections = families.open("nervix_interconnect_connections");
    for direction in ConnectionDirection::iter() {
        for class in PoolClass::ALL {
            let held = transport.connections[direction.index()][class.index()];
            connections.sample(
                &[("class", class.as_ref()), ("direction", direction.as_ref())],
                held.approx_into(),
            );
        }
    }

    let mut streams = families.open("nervix_interconnect_streams");
    for class in PoolClass::ALL {
        let leased = transport.leased_streams[class.index()];
        streams.sample(&[("class", class.as_ref())], leased.approx_into());
    }

    let mut pending = families.open("nervix_interconnect_pending_operations");
    for direction in ConnectionDirection::iter() {
        for operation in RequestSubquota::iter() {
            let held = transport.pending_operations[direction.index()][operation.index()];
            pending.sample(
                &[
                    ("direction", direction.as_ref()),
                    ("operation", operation.as_ref()),
                ],
                held.approx_into(),
            );
        }
    }

    let mut channels = families.open("nervix_interconnect_relay_channels");
    channels.sample(&[], transport.relay_channels.approx_into());
    let mut attempts = families.open("nervix_interconnect_relay_attempts");
    attempts.sample(&[], transport.relay_attempts.approx_into());
    let mut grants = families.open("nervix_interconnect_relay_grants");
    grants.sample(&[], transport.relay_grants.approx_into());
    let mut outcome_age = families.open("nervix_interconnect_unresolved_outcome_age_seconds");
    outcome_age.sample(&[], transport.oldest_unresolved_outcome.as_secs_f64());
    let mut watermarks = families.open("nervix_interconnect_relay_channel_watermarks");
    watermarks.sample(&[], transport.relay_channel_watermarks.approx_into());

    let counters = &transport.counters;
    let mut established = families.open("nervix_interconnect_connections_established_total");
    for class in PoolClass::ALL {
        let count = counters.connections_established[class.index()];
        established.sample(&[("class", class.as_ref())], count.approx_into());
    }

    let mut failures = families.open("nervix_interconnect_connection_failures_total");
    for class in PoolClass::ALL {
        for reason in ConnectionFailureReason::iter() {
            let count = counters.connection_failures[class.index()][reason.index()];
            failures.sample(
                &[("class", class.as_ref()), ("reason", reason.as_ref())],
                count.approx_into(),
            );
        }
    }

    let mut resets = families.open("nervix_interconnect_stream_resets_total");
    for class in PoolClass::ALL {
        for reason in StreamResetReason::iter() {
            let count = counters.stream_resets[class.index()][reason.index()];
            resets.sample(
                &[("class", class.as_ref()), ("reason", reason.as_ref())],
                count.approx_into(),
            );
        }
    }

    let mut requests = families.open("nervix_interconnect_requests_total");
    for outcome in RequestOutcome::iter() {
        for operation in RequestSubquota::iter() {
            let count = counters.requests[outcome.index()][operation.index()];
            requests.sample(
                &[
                    ("operation", operation.as_ref()),
                    ("outcome", outcome.as_ref()),
                ],
                count.approx_into(),
            );
        }
    }

    let mut request_time = families.open("nervix_interconnect_request_seconds_total");
    for operation in RequestSubquota::iter() {
        let elapsed = counters.request_time[operation.index()];
        request_time.sample(&[("operation", operation.as_ref())], elapsed.as_secs_f64());
    }

    let mut held_requests = families.open("nervix_interconnect_held_requests_total");
    for outcome in RequestOutcome::iter() {
        for operation in RequestSubquota::iter() {
            let count = counters.held_requests[outcome.index()][operation.index()];
            held_requests.sample(
                &[
                    ("operation", operation.as_ref()),
                    ("outcome", outcome.as_ref()),
                ],
                count.approx_into(),
            );
        }
    }

    let mut held_time = families.open("nervix_interconnect_held_request_seconds_total");
    for operation in RequestSubquota::iter() {
        let elapsed = counters.held_request_time[operation.index()];
        held_time.sample(&[("operation", operation.as_ref())], elapsed.as_secs_f64());
    }

    let mut grant_refusals = families.open("nervix_interconnect_relay_grant_refusals_total");
    for direction in ConnectionDirection::iter() {
        for refusal in RelayGrantRefusal::iter() {
            let count = counters.relay_grant_refusals[direction.index()][refusal.index()];
            grant_refusals.sample(
                &[
                    ("direction", direction.as_ref()),
                    ("reason", refusal.as_ref()),
                ],
                count.approx_into(),
            );
        }
    }

    let mut admissions = families.open("nervix_interconnect_relay_admissions_total");
    for outcome in RelayAdmissionOutcome::iter() {
        let count = counters.relay_outcomes[outcome.index()];
        admissions.sample(&[("outcome", outcome.as_ref())], count.approx_into());
    }

    let mut admission_wait =
        families.open("nervix_interconnect_relay_admission_wait_seconds_total");
    admission_wait.sample(&[], counters.relay_admission_wait.as_secs_f64());

    let mut bulk = families.open("nervix_interconnect_bulk_bytes_total");
    for class in PoolClass::ALL {
        for direction in TransferDirection::iter() {
            let bytes = counters.bulk_bytes[class.index()][direction.index()];
            bulk.sample(
                &[("class", class.as_ref()), ("direction", direction.as_ref())],
                bytes.approx_into(),
            );
        }
    }
}

/// One execution class and the snapshot the executor reports for it.
struct MemoryClassSample {
    class: &'static str,
    budget: MemoryBudgetSnapshot,
}

/// The node's held memory: the total, and one series for each kind of holder.
/// Data and the extras, what each extra stands for above Data, and the requests that wait for room
/// in the node's total. The total itself is `nervix_held_memory_bytes`.
fn data_families(families: &mut Families, data: &nervix_execution::DataSnapshot) {
    let mut limit = families.open("nervix_data_limit_bytes");
    limit.sample(&[], data.limits.data.as_u64().approx_into());
    let mut extras = families.open("nervix_data_extra_bytes");
    for extra in nervix_execution::DataExtra::ALL {
        extras.sample(
            &[("extra", extra.as_str())],
            data.limits.extra(extra).as_u64().approx_into(),
        );
    }
    let mut used = families.open("nervix_data_extra_used_bytes");
    for extra in nervix_execution::DataExtra::ALL {
        used.sample(
            &[("extra", extra.as_str())],
            data.extra_used(extra).approx_into(),
        );
    }
    let mut grants = families.open("nervix_data_extra_grants_total");
    for extra in nervix_execution::DataExtra::ALL {
        grants.sample(
            &[("extra", extra.as_str())],
            data.extra_grants_of(extra).approx_into(),
        );
    }
    let mut waiting = families.open("nervix_data_requests_waiting");
    for kind in nervix_execution::DataKind::ALL {
        waiting.sample(
            &[("kind", kind.as_str())],
            data.waiting_of(kind).approx_into(),
        );
    }
    let mut waits = families.open("nervix_data_waits_total");
    for kind in nervix_execution::DataKind::ALL {
        waits.sample(
            &[("kind", kind.as_str())],
            data.waits_of(kind).approx_into(),
        );
    }
    let mut waited = families.open("nervix_data_wait_seconds_total");
    for kind in nervix_execution::DataKind::ALL {
        waited.sample(
            &[("kind", kind.as_str())],
            data.waited_of(kind).as_secs_f64(),
        );
    }
    let mut granted = families.open("nervix_data_reservations_total");
    granted.sample(&[], data.granted.approx_into());
    let mut refused = families.open("nervix_data_rejections_total");
    refused.sample(&[], data.refused.approx_into());
}

fn held_memory_families(families: &mut Families, held: &nervix_models::HeldMemoryReport) {
    let mut total = families.open("nervix_held_memory_bytes");
    total.sample(&[], held.total_bytes.approx_into());
    let mut lines = families.open("nervix_held_memory_by_holder_bytes");
    for line in &held.lines {
        lines.sample(
            &[("holder", line.holder.as_str())],
            line.bytes.approx_into(),
        );
    }
}

fn graph_state_families(
    families: &mut Families,
    graphs: &std::collections::BTreeMap<
        nervix_models::DomainNodeRef,
        nervix_models::ResidentStateMemory,
    >,
) {
    let mut private = families.open("nervix_graph_node_private_state_bytes");
    for (node, memory) in graphs {
        private.sample(
            &graph_state_labels(node),
            memory.private_bytes.approx_into(),
        );
    }
    let mut shared = families.open("nervix_graph_node_shared_state_input_bytes");
    for (node, memory) in graphs {
        shared.sample(
            &graph_state_labels(node),
            memory.shared_input_bytes.approx_into(),
        );
    }
}

fn graph_state_labels(node: &nervix_models::DomainNodeRef) -> [(&'static str, &str); 3] {
    [
        ("domain", node.domain.as_str()),
        ("kind", node.kind().as_str()),
        ("node", node.identifier().as_str()),
    ]
}

fn execution_families(families: &mut Families, executor: &nervix_execution::ExecutorSnapshot) {
    let memory = [
        MemoryClassSample {
            class: "management",
            budget: executor.management_memory,
        },
        MemoryClassSample {
            class: "commands",
            budget: executor.commands_memory,
        },
        MemoryClassSample {
            class: "state_read",
            budget: executor.state_read_memory,
        },
        MemoryClassSample {
            class: "state_read_cache",
            budget: executor.state_read_cache_memory,
        },
        MemoryClassSample {
            class: "bulk",
            budget: executor.bulk_memory,
        },
        MemoryClassSample {
            class: "bulk_window",
            budget: executor.bulk_window_memory,
        },
        MemoryClassSample {
            class: "restore_metadata",
            budget: executor.restore_metadata_memory,
        },
        MemoryClassSample {
            class: "credentials",
            budget: executor.credentials_memory,
        },
    ];
    let mut limits = families.open("nervix_execution_operation_limit_bytes");
    for (operation, bytes) in [
        ("relay_encoded", executor.limits.relay_encoded_bytes),
        ("relay_decoded", executor.limits.relay_decoded_bytes),
        ("relay_scratch", executor.limits.relay_scratch_bytes),
        ("bulk_chunk", executor.limits.bulk_chunk_bytes),
    ] {
        limits.sample(&[("operation", operation)], bytes.as_u64().approx_into());
    }
    let mut resident = families.open("nervix_execution_resident_replication_batches");
    resident.sample(
        &[],
        f64::from(executor.limits.resident_replication_batches.get()),
    );
    let mut capacity = families.open("nervix_execution_memory_capacity_bytes");
    for entry in &memory {
        capacity.sample(
            &[("class", entry.class)],
            entry.budget.capacity_bytes.approx_into(),
        );
    }
    let mut reserved = families.open("nervix_execution_memory_reserved_bytes");
    for entry in &memory {
        reserved.sample(
            &[("class", entry.class)],
            entry.budget.reserved_bytes.approx_into(),
        );
    }
    let mut reservations = families.open("nervix_execution_memory_reservations_total");
    for entry in &memory {
        reservations.sample(
            &[("class", entry.class)],
            entry.budget.granted.approx_into(),
        );
    }
    let mut rejections = families.open("nervix_execution_memory_rejections_total");
    for entry in &memory {
        rejections.sample(
            &[("class", entry.class)],
            entry.budget.refused.approx_into(),
        );
    }
    data_families(families, &executor.data);

    let semaphores = executor.semaphores();
    let mut permits = families.open("nervix_execution_permits");
    for (semaphore, state) in &semaphores {
        permits.sample(
            &[("semaphore", semaphore.as_str())],
            state.permits.approx_into(),
        );
    }
    let mut permit_running = families.open("nervix_execution_permit_jobs_running");
    for (semaphore, state) in &semaphores {
        permit_running.sample(
            &[("semaphore", semaphore.as_str())],
            state.running.approx_into(),
        );
    }
    let mut permit_waiting = families.open("nervix_execution_permit_jobs_waiting");
    for (semaphore, state) in &semaphores {
        permit_waiting.sample(
            &[("semaphore", semaphore.as_str())],
            state.waiting.approx_into(),
        );
    }
    let mut permit_admitted = families.open("nervix_execution_permit_jobs_total");
    for (semaphore, state) in &semaphores {
        permit_admitted.sample(
            &[("semaphore", semaphore.as_str())],
            state.admitted.approx_into(),
        );
    }
    let mut permit_completed = families.open("nervix_execution_permit_jobs_completed_total");
    for (semaphore, state) in &semaphores {
        permit_completed.sample(
            &[("semaphore", semaphore.as_str())],
            state.completed.approx_into(),
        );
    }
    let mut permit_waited = families.open("nervix_execution_permit_wait_seconds_total");
    for (semaphore, state) in &semaphores {
        permit_waited.sample(
            &[("semaphore", semaphore.as_str())],
            state.waited.as_secs_f64(),
        );
    }
    let mut permit_worked = families.open("nervix_execution_permit_work_seconds_total");
    for (semaphore, state) in &semaphores {
        permit_worked.sample(
            &[("semaphore", semaphore.as_str())],
            state.worked.as_secs_f64(),
        );
    }
}

fn scheduler_families(families: &mut Families, scheduler: &SchedulerDelaySnapshot) {
    let mut total = families.open("nervix_node_scheduler_delay_seconds_total");
    total.sample(&[], scheduler.total.as_secs_f64());
    let mut peak = families.open("nervix_node_scheduler_delay_peak_seconds");
    peak.sample(&[], scheduler.peak.as_secs_f64());
    let mut samples = families.open("nervix_node_scheduler_samples_total");
    samples.sample(&[], scheduler.observations.approx_into());
}

fn consensus_families(
    families: &mut Families,
    log: &nervix_consensus::RaftLogRetention,
    snapshots: &nervix_consensus::SnapshotRetention,
) {
    let mut last_index = families.open("nervix_consensus_log_last_index");
    last_index.sample(&[], optional_index(log.last_log_index));
    let mut snapshot_index = families.open("nervix_consensus_log_snapshot_index");
    snapshot_index.sample(&[], optional_index(log.snapshot_index));
    let mut purged_index = families.open("nervix_consensus_log_purged_index");
    purged_index.sample(&[], optional_index(log.purged_index));
    let mut retained = families.open("nervix_consensus_log_retained_bytes");
    retained.sample(&[], log.retained_bytes.approx_into());
    let mut pinned = families.open("nervix_consensus_snapshot_pinned_generations");
    pinned.sample(&[], snapshots.pinned_generations.approx_into());
    let mut readers = families.open("nervix_consensus_snapshot_pinned_readers");
    readers.sample(&[], snapshots.pinned_readers.approx_into());
    let mut unreferenced = families.open("nervix_consensus_snapshot_unreferenced_generations");
    unreferenced.sample(&[], snapshots.unreferenced_generations.approx_into());
}

fn command_execution_families(families: &mut Families, history: &CommandExecutionHistory) {
    let mut records = families.open("nervix_command_execution_records");
    records.sample(&[("state", "applying")], history.applying.approx_into());
    records.sample(&[("state", "finished")], history.finished.approx_into());
    records.sample(&[("state", "expired")], history.expired.approx_into());
    let mut fence = families.open("nervix_command_execution_retry_fence_timestamp_seconds");
    if let Some(timestamp) = history.retry_fence {
        let nanos: f64 = timestamp.unix_nanos().approx_into();
        fence.sample(&[], nanos / NANOS_PER_SECOND);
    }
}

/// How many requests of each kind wait on each domain, and for how long the oldest has waited. A
/// domain without a waiting request has no series.
fn waiting_operation_families(
    families: &mut Families,
    waiting: &[WaitingOperation],
    observed_at: Option<Timestamp>,
) {
    let mut oldest = BTreeMap::new();
    for operation in waiting {
        let entry = oldest
            .entry((operation.domain.as_str(), operation.kind.as_str()))
            .or_insert((0_u64, operation.since));
        entry.0 = entry
            .0
            .checked_add(1)
            .assured("the count never exceeds the listed operations");
        entry.1 = entry.1.min(operation.since);
    }
    let mut counts = families.open("nervix_waiting_operations");
    for ((domain, kind), (count, _)) in &oldest {
        counts.sample(
            &[("domain", domain), ("kind", kind)],
            (*count).approx_into(),
        );
    }
    let mut ages = families.open("nervix_waiting_operations_oldest_seconds");
    // A wall clock with no reading gives no age, and the count above still stands.
    let Some(observed_at) = observed_at else {
        return;
    };
    for ((domain, kind), (_, since)) in &oldest {
        // A request made on another node's clock can lie ahead of this node's: it has not waited.
        let age = observed_at.duration_since(*since).unwrap_or_default();
        ages.sample(&[("domain", domain), ("kind", kind)], age.as_secs_f64());
    }
}

/// A Raft position that does not exist yet reports as `-1`, which no real index can take, rather
/// than as a zero that would read as a position the node actually holds.
fn optional_index(index: Option<u64>) -> f64 {
    match index {
        Some(index) => index.approx_into(),
        None => -1.0,
    }
}

fn cluster_families(families: &mut Families, drifting_nodes: Option<usize>) {
    let mut drifting = families.open("nervix_cluster_timing_drift_nodes");
    drifting.sample(&[], optional_count(drifting_nodes));
}

/// A count nothing can be compared for yet reports as `-1`, which no real count can take, rather
/// than as a zero that would claim every node agrees.
fn optional_count(count: Option<usize>) -> f64 {
    match count {
        Some(count) => count.approx_into(),
        None => -1.0,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use nervix_consensus::{RaftLogRetention, SnapshotRetention};
    use nervix_execution::Executor;
    use nervix_interconnect::{TransportCounters, TransportSnapshot};
    use strum::EnumCount as _;

    use super::*;

    fn idle_transport() -> TransportSnapshot {
        TransportSnapshot {
            counters: TransportCounters {
                connections_established: [0; PoolClass::COUNT],
                connection_failures: [[0; ConnectionFailureReason::COUNT]; PoolClass::COUNT],
                stream_resets: [[0; StreamResetReason::COUNT]; PoolClass::COUNT],
                requests: [[0; RequestSubquota::COUNT]; RequestOutcome::COUNT],
                request_time: [Duration::ZERO; RequestSubquota::COUNT],
                held_requests: [[0; RequestSubquota::COUNT]; RequestOutcome::COUNT],
                held_request_time: [Duration::ZERO; RequestSubquota::COUNT],
                relay_outcomes: [0; RelayAdmissionOutcome::COUNT],
                relay_admission_wait: Duration::ZERO,
                relay_grant_refusals: [[0; RelayGrantRefusal::COUNT]; ConnectionDirection::COUNT],
                bulk_bytes: [[0; TransferDirection::COUNT]; PoolClass::COUNT],
            },
            connections: [[0; PoolClass::COUNT]; ConnectionDirection::COUNT],
            leased_streams: [0; PoolClass::COUNT],
            pending_operations: [[0; RequestSubquota::COUNT]; ConnectionDirection::COUNT],
            relay_channels: 0,
            relay_attempts: 0,
            relay_grants: 0,
            relay_channel_watermarks: 0,
            oldest_unresolved_outcome: Duration::ZERO,
        }
    }

    fn idle_families() -> Vec<MetricFamily> {
        let idle_executor = Executor::default();
        let executor = idle_executor.snapshot();
        let held = idle_executor.held_memory().report();
        let log = RaftLogRetention {
            purged_index: None,
            snapshot_index: None,
            last_log_index: None,
            retained_bytes: 0,
        };
        let snapshots = SnapshotRetention {
            active_generation: None,
            pinned_generations: 0,
            pinned_readers: 0,
            obsolete_generations: 0,
            unreferenced_generations: 0,
        };
        let scheduler = SchedulerDelaySnapshot {
            observations: 0,
            total: Duration::ZERO,
            peak: Duration::ZERO,
        };
        let mut families = Families::new();
        transport_families(&mut families, &idle_transport());
        execution_families(&mut families, &executor);
        held_memory_families(&mut families, &held);
        graph_state_families(&mut families, &Default::default());
        scheduler_families(&mut families, &scheduler);
        consensus_families(&mut families, &log, &snapshots);
        command_execution_families(&mut families, &CommandExecutionHistory::default());
        waiting_operation_families(&mut families, &[], Some(Timestamp::from_unix_nanos(0)));
        cluster_families(&mut families, None);
        families.finish()
    }

    #[test]
    fn every_declared_series_has_a_distinct_name() {
        let mut names = BTreeSet::new();
        for series in SERIES {
            assert!(
                names.insert(series.name),
                "series '{}' is declared twice",
                series.name
            );
        }
    }

    #[test]
    fn produces_every_declared_series_once() {
        let families = idle_families();
        let produced: Vec<&str> = families.iter().map(|family| family.name()).collect();
        let declared: Vec<&str> = SERIES.iter().map(|series| series.name).collect();
        assert_eq!(produced, declared);
    }

    #[test]
    fn every_sample_carries_exactly_its_declared_labels() {
        for family in idle_families() {
            let spec = SERIES
                .iter()
                .find(|series| series.name == family.name())
                .expect("every produced family is declared");
            for metric in family.get_metric() {
                let carried: Vec<&str> = metric
                    .get_label()
                    .iter()
                    .map(|label| label.name())
                    .collect();
                assert_eq!(
                    carried, spec.labels,
                    "series '{}' produced a sample with unexpected labels",
                    spec.name
                );
            }
        }
    }

    #[test]
    fn an_uninstalled_collector_reports_nothing() {
        let collector = InterconnectionCollector::new();
        assert_eq!(collector.desc().len(), SERIES.len());
        assert!(collector.collect().is_empty());
    }

    #[test]
    fn history_projection_preserves_each_state_and_the_fractional_fence() {
        let history = CommandExecutionHistory {
            applying: 2,
            finished: 3,
            expired: 4,
            retry_fence: Some(nervix_models::Timestamp::from_unix_nanos(
                1_700_000_000_125_000_000,
            )),
        };
        let mut families = Families::new();
        command_execution_families(&mut families, &history);
        let families = families.finish();
        let values = families[0]
            .get_metric()
            .iter()
            .map(|metric| (metric.get_label()[0].value(), metric.get_gauge().value()))
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            vec![("applying", 2.0), ("finished", 3.0), ("expired", 4.0)]
        );
        assert_eq!(
            families[1].get_metric()[0].get_gauge().value(),
            1_700_000_000.125
        );
    }

    #[test]
    fn waiting_operations_report_their_count_and_the_oldest_wait_per_domain_and_kind() {
        let waiting = |domain: &str, since: i64| WaitingOperation {
            id: None,
            kind: nervix_models::WaitingOperationKind::Stop,
            domain: nervix_models::DomainName::parse(domain)
                .assured("the literal follows the name rule"),
            since: Timestamp::from_unix_nanos(since),
            limit: None,
        };
        let operations = [
            waiting("a", 7_000_000_000),
            waiting("a", 4_000_000_000),
            waiting("b", 99_000_000_000),
        ];
        let mut families = Families::new();
        waiting_operation_families(
            &mut families,
            &operations,
            Some(Timestamp::from_unix_nanos(10_000_000_000)),
        );
        let families = families.finish();
        let values = |family: &MetricFamily| {
            family
                .get_metric()
                .iter()
                .map(|metric| {
                    (
                        metric.get_label()[0].value().to_string(),
                        metric.get_label()[1].value().to_string(),
                        metric.get_gauge().value(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let stop = |domain: &str, value: f64| (domain.to_string(), "stop".to_string(), value);
        assert_eq!(values(&families[0]), vec![stop("a", 2.0), stop("b", 1.0)]);
        assert_eq!(
            values(&families[1]),
            vec![stop("a", 6.0), stop("b", 0.0)],
            "a request of a clock ahead of this node's has not waited"
        );
    }

    #[test]
    fn a_history_without_a_durable_fence_exports_only_the_record_counts() {
        let mut families = Families::new();
        command_execution_families(&mut families, &CommandExecutionHistory::default());
        let families = families.finish();
        assert_eq!(families[0].get_metric().len(), 3);
        assert!(families[1].get_metric().is_empty());
    }
}
