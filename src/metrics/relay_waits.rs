//! Layer: engines and infrastructure.
//! Owns: `nervix_relay_wait_seconds` and `nervix_relay_waiting_senders`: how long the senders of one
//! relay unit waited on this node and how many wait there now, the guard that counts one sender
//! while it waits, and the collector that renders the units in use.
//! Depends on: a relay's metric identity, the parent's rolling histograms, the answer one node gives
//! another about its waits, Prometheus and the primitive synchronization boundary.
//! Must not know: what a sender waits for, what it sends, or which branch it sends for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "records supplied relay wait observations")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_interconnect::{RelayUnitWaits, RelayWaitPercentiles};
use nervix_models::{ClusterNodeName, DomainName, RelayName, Unit};
use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    sync::{
        Arc, StdArc, StdWeak,
        atomic::{AtomicU64, Ordering},
        blocking::Mutex,
    },
    time::Instant,
};
use prometheus::{
    Opts, Registry,
    core::{Collector, Desc},
    proto::{Bucket, Gauge, Histogram, Metric, MetricFamily, MetricType},
};

use super::{
    FIFTEEN_MINUTES, HistogramConfig, HistogramPercentileSummary, HistogramSamples, MetricKey,
    ONE_MINUTE, PROMETHEUS_LABELS, RuntimeMetrics, TimeRollingHistogram, WALL_HISTOGRAM_1M_STEP,
    WALL_HISTOGRAM_15M_STEP, duration_nanos_i64, exported_labels, format_histogram_optional,
    partition_field,
};

const WAIT_SECONDS: &str = "relay_wait_seconds";
const WAIT_SECONDS_HELP: &str = "How long senders waited for their place in a relay. A send that \
                                 found its place free counts as zero.";
const WAITING_SENDERS: &str = "relay_waiting_senders";
const WAITING_SENDERS_HELP: &str = "Senders that wait for their place in a relay now.";

/// The direction of the series that are about a relay itself and not about an edge of it.
const RELAY_ITSELF: &str = "concrete";

/// The upper boundaries of the waits. The family has one more before them, `0`, which holds exactly
/// the sends that found their place free.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the exported relay-wait histogram publishes these bucket boundaries as its \
                  series schema: a sender waits for as long as a reader stands still, so they go \
                  on to an hour, past every delay a healthy relay has"
    )
)]
const WAIT_BUCKETS: [f64; 13] = [
    0.001,
    0.005,
    0.01,
    0.05,
    0.1,
    0.5,
    1.0,
    5.0,
    30.0,
    120.0,
    600.0,
    3600.0,
    f64::INFINITY,
];

/// The waits of every relay unit this node sends to or owns. Whoever sends finds the unit's series
/// once and the collector reads them at a scrape.
#[derive(Debug)]
pub(super) struct RelayWaitMetrics {
    /// Only the relay unit on this node and the senders that wait keep its series alive.
    units: DashMap<MetricKey, StdWeak<RelayWaits>>,
    wait_seconds: Desc,
    waiting_senders: Desc,
}

impl RelayWaitMetrics {
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "registers the families' collector once per node")
    )]
    pub(super) fn register(registry: &Registry) -> Arc<Self> {
        let metrics = Arc::new(Self {
            units: DashMap::default(),
            wait_seconds: Self::descriptor(WAIT_SECONDS, WAIT_SECONDS_HELP),
            waiting_senders: Self::descriptor(WAITING_SENDERS, WAITING_SENDERS_HELP),
        });
        registry
            .register(Box::new(RelayWaitCollector {
                metrics: metrics.clone(),
            }))
            .assured("the relay wait families register once per node");
        metrics
    }

    fn descriptor(name: &str, help: &str) -> Desc {
        let opts = Opts::new(name, help).namespace("nervix");
        Desc::new(
            opts.fq_name(),
            opts.help.clone(),
            PROMETHEUS_LABELS
                .iter()
                .map(|label| (*label).to_owned())
                .collect(),
            Default::default(),
        )
        .assured("the relay wait families' names, helps and label names are fixed identifiers")
    }

    /// The series `key` names, shared by every holder that resolves them while one of them is alive.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds a relay unit's retained wait series once")
    )]
    fn resolve(metrics: &Arc<Self>, key: MetricKey) -> StdArc<RelayWaits> {
        match metrics.units.entry(key.clone()) {
            Entry::Occupied(mut entry) => {
                if let Some(waits) = entry.get().upgrade() {
                    return waits;
                }
                let waits = RelayWaits::new(metrics.clone(), key);
                entry.insert(StdArc::downgrade(&waits));
                waits
            }
            Entry::Vacant(entry) => {
                let waits = RelayWaits::new(metrics.clone(), key);
                entry.insert(StdArc::downgrade(&waits));
                waits
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "withdraws the exact final holder's series")
    )]
    fn retire(&self, key: &MetricKey, identity: *const RelayWaits) {
        if let Entry::Occupied(entry) = self.units.entry(key.clone())
            && std::ptr::eq(entry.get().as_ptr(), identity)
        {
            entry.remove();
        }
    }

    /// The units in use among those that `include` chooses by their key.
    ///
    /// They are taken out of the map before anybody reads them: one whose last other holder drops
    /// meanwhile retires through the map, which must not still be locked by this iteration then.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "lists retained waits for a scrape or a description"
        )
    )]
    fn in_use(&self, include: impl Fn(&MetricKey) -> bool) -> Vec<StdArc<RelayWaits>> {
        let mut live = Vec::new();
        for entry in self.units.iter() {
            if include(entry.key())
                && let Some(waits) = entry.value().upgrade()
            {
                live.push(waits);
            }
        }
        live
    }

    /// Both families over every unit in use.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "renders retained waits at a scrape")
    )]
    fn families(&self) -> Vec<MetricFamily> {
        let live = self.in_use(|_| true);
        let mut waiting_senders = Vec::with_capacity(live.len());
        let mut wait_seconds = Vec::with_capacity(live.len());
        for waits in &live {
            waiting_senders.push(waits.render_waiting());
            wait_seconds.push(waits.render_waited());
        }
        vec![
            Self::family(&self.waiting_senders, MetricType::GAUGE, waiting_senders),
            Self::family(&self.wait_seconds, MetricType::HISTOGRAM, wait_seconds),
        ]
    }

    fn family(descriptor: &Desc, kind: MetricType, metrics: Vec<Metric>) -> MetricFamily {
        let mut family = MetricFamily::default();
        family.set_name(descriptor.fq_name.clone());
        family.set_help(descriptor.help.clone());
        family.set_field_type(kind);
        family.set_metric(metrics);
        family
    }
}

#[derive(Debug)]
struct RelayWaitCollector {
    metrics: Arc<RelayWaitMetrics>,
}

impl Collector for RelayWaitCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.metrics.waiting_senders, &self.metrics.wait_seconds]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.metrics.families()
    }
}

/// How long the senders of one relay unit waited on this node, and how many wait there now.
///
/// A holder keeps it in a standard `Arc`, because the families' map has only a weak reference to it:
/// the unit's series leave with the last holder.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one retained relay wait series",
        bound = "fixed rolling histogram buckets and one ended wait or the free sends of one \
                 step; no guard crosses await",
        reason = "the relay unit retains this series instead of discovering it for each batch"
    )
)]
pub(crate) struct RelayWaits {
    metrics: Arc<RelayWaitMetrics>,
    key: MetricKey,
    /// The steps of the recent windows count from here.
    opened_at: Instant,
    waiting: AtomicU64,
    /// The sends that found their place free. The usual send counts here and nowhere else.
    free: AtomicU64,
    /// The step in which the free sends came that the recent windows do not hold yet. It changes
    /// only while `recent` is locked.
    step: AtomicU64,
    /// The waits that ended, by the first boundary each of them does not exceed.
    ended: [AtomicU64; WAIT_BUCKETS.len()],
    ended_nanos: AtomicU64,
    recent: Mutex<RecentWaits>,
}

impl RelayWaits {
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "opens a relay unit's retained wait series once")
    )]
    fn new(metrics: Arc<RelayWaitMetrics>, key: MetricKey) -> StdArc<Self> {
        StdArc::new(Self {
            metrics,
            key,
            opened_at: Instant::now(),
            waiting: AtomicU64::new(0),
            free: AtomicU64::new(0),
            step: AtomicU64::new(0),
            ended: std::array::from_fn(|_| AtomicU64::new(0)),
            ended_nanos: AtomicU64::new(0),
            recent: Mutex::new(RecentWaits::new()),
        })
    }

    /// Counts a send that found its place free. `now` is a reading its caller took for something
    /// else: it only tells whether the windows' step is over.
    pub(crate) fn found_free(&self, now: Instant) {
        let step = self.step_at(now);
        if step > self.step.load(Ordering::Relaxed) {
            self.fold_free(&mut self.recent.lock(), step);
        }
        self.free.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a sender that has to wait from now on, until what this gives back is dropped.
    pub(crate) fn begin(waits: StdArc<Self>) -> SenderWait {
        waits.waiting.fetch_add(1, Ordering::Relaxed);
        SenderWait {
            waits,
            since: Instant::now(),
        }
    }

    /// Records a wait that began at `since` and ends `now`, and then counts its sender no longer.
    fn end(&self, since: Instant, now: Instant) {
        let waited = now.saturating_duration_since(since);
        let seconds = waited.as_secs_f64();
        let samples = HistogramSamples::one(seconds)
            .assured("a wait is no longer than this process runs, which the recorded units hold");
        {
            let mut recent = self.recent.lock();
            let at_nanos = self.fold_free(&mut recent, self.step_at(now));
            recent.record(samples, at_nanos);
        }
        let boundary = WAIT_BUCKETS.partition_point(|boundary| *boundary < seconds);
        self.ended[boundary].fetch_add(1, Ordering::Relaxed);
        self.ended_nanos.fetch_add(
            u64::try_from(waited.as_nanos())
                .assured("a wait is no longer than this process runs, far below 584 years"),
            Ordering::Relaxed,
        );
        self.waiting.fetch_sub(1, Ordering::Relaxed);
    }

    /// Puts the free sends that the recent windows do not hold yet into the step they came in, and
    /// goes on to `step`, unless a later reading of the clock was here first. Gives back where the
    /// step that is current then starts: whatever the windows are given next belongs there, for
    /// they never open an earlier step again.
    fn fold_free(&self, recent: &mut RecentWaits, step: u64) -> i64 {
        let free = self.free.load(Ordering::Relaxed);
        let came_in = self.step.load(Ordering::Relaxed);
        let fresh = free
            .checked_sub(recent.free)
            .verified("the windows hold only free sends this counter counted before");
        if fresh > 0 {
            recent.record(HistogramSamples::Zeros(fresh), Self::start_of(came_in));
            recent.free = free;
        }
        let current = step.max(came_in);
        self.step.store(current, Ordering::Relaxed);
        Self::start_of(current)
    }

    /// How this unit's senders wait `now` and waited lately, for an answer to an observer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "reads one retained series for a description")
    )]
    fn reading_at(&self, now: Instant) -> RelayUnitWaits {
        let waiting = self.waiting.load(Ordering::Relaxed);
        let mut recent = self.recent.lock();
        let at_nanos = self.fold_free(&mut recent, self.step_at(now));
        RelayUnitWaits {
            unit: self.key.unit,
            waiting,
            last_minute: percentiles(recent.last_minute(at_nanos)),
            last_fifteen_minutes: percentiles(recent.last_fifteen_minutes(at_nanos)),
        }
    }

    #[cfg(test)]
    pub(crate) fn counted(&self) -> CountedSends {
        let mut waited = 0;
        for ended in &self.ended {
            waited += ended.load(Ordering::Relaxed);
        }
        CountedSends {
            waiting: self.waiting.load(Ordering::Relaxed),
            free: self.free.load(Ordering::Relaxed),
            waited,
        }
    }

    /// The ten-second step of the recent windows that holds `now`.
    ///
    /// Shuttle does not model elapsed time. A step that ends while an execution runs would lock the
    /// windows once more than the recorded schedule does, so there the first one never ends.
    fn step_at(&self, now: Instant) -> u64 {
        if cfg!(feature = "shuttle") {
            return 0;
        }
        now.saturating_duration_since(self.opened_at).as_secs() / WALL_HISTOGRAM_1M_STEP.as_secs()
    }

    fn start_of(step: u64) -> i64 {
        let seconds = step
            .checked_mul(WALL_HISTOGRAM_1M_STEP.as_secs())
            .verified("a step is the quotient of a number of seconds by this same length");
        duration_nanos_i64(std::time::Duration::from_secs(seconds))
    }

    fn render_waiting(&self) -> Metric {
        let waiting = self.waiting.load(Ordering::Relaxed);
        let mut gauge = Gauge::default();
        gauge.set_value(waiting.approx_into());
        let mut metric = Metric::default();
        metric.set_label(exported_labels(&self.key));
        metric.set_gauge(gauge);
        metric
    }

    fn render_waited(&self) -> Metric {
        const COUNTED: &str = "a process counts far fewer than u64::MAX sends";

        let mut count = self.free.load(Ordering::Relaxed);
        let mut buckets = vec![bucket(0.0, count)];
        for (boundary, ended) in WAIT_BUCKETS.iter().zip(&self.ended) {
            count = count
                .checked_add(ended.load(Ordering::Relaxed))
                .assured(COUNTED);
            // The encoder adds the last one, which holds every sample, by itself.
            if boundary.is_finite() {
                buckets.push(bucket(*boundary, count));
            }
        }
        let waited = std::time::Duration::from_nanos(self.ended_nanos.load(Ordering::Relaxed));
        let mut histogram = Histogram::default();
        histogram.set_bucket(buckets);
        histogram.set_sample_count(count);
        histogram.set_sample_sum(waited.as_secs_f64());
        let mut metric = Metric::default();
        metric.set_label(exported_labels(&self.key));
        metric.set_histogram(histogram);
        metric
    }
}

impl Drop for RelayWaits {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the last holder of a relay unit's series withdraws them once"
        )
    )]
    fn drop(&mut self) {
        self.metrics.retire(&self.key, std::ptr::from_ref(self));
    }
}

fn bucket(upper_bound: f64, count: u64) -> Bucket {
    let mut bucket = Bucket::default();
    bucket.set_upper_bound(upper_bound);
    bucket.set_cumulative_count(count);
    bucket
}

fn percentiles(summary: HistogramPercentileSummary) -> Option<RelayWaitPercentiles> {
    let HistogramPercentileSummary { p50, p90, p99 } = summary;
    Some(RelayWaitPercentiles {
        p50: p50?,
        p90: p90?,
        p99: p99?,
    })
}

/// The waits of the last minute and the last fifteen minutes, free sends among them as zero.
#[derive(Debug)]
struct RecentWaits {
    config: HistogramConfig,
    /// How many free sends the windows were given so far.
    free: u64,
    wall_1m: TimeRollingHistogram,
    wall_15m: TimeRollingHistogram,
}

impl RecentWaits {
    fn new() -> Self {
        Self {
            config: HistogramConfig::for_buckets(&WAIT_BUCKETS),
            free: 0,
            wall_1m: TimeRollingHistogram::new(),
            wall_15m: TimeRollingHistogram::new(),
        }
    }

    fn record(&mut self, samples: HistogramSamples<'_>, at_nanos: i64) {
        self.wall_1m.record_at(
            samples,
            at_nanos,
            ONE_MINUTE,
            WALL_HISTOGRAM_1M_STEP,
            self.config,
        );
        self.wall_15m.record_at(
            samples,
            at_nanos,
            FIFTEEN_MINUTES,
            WALL_HISTOGRAM_15M_STEP,
            self.config,
        );
    }

    fn last_minute(&self, now_nanos: i64) -> HistogramPercentileSummary {
        self.wall_1m
            .summary_at(now_nanos, ONE_MINUTE, WALL_HISTOGRAM_1M_STEP, self.config)
    }

    fn last_fifteen_minutes(&self, now_nanos: i64) -> HistogramPercentileSummary {
        self.wall_15m.summary_at(
            now_nanos,
            FIFTEEN_MINUTES,
            WALL_HISTOGRAM_15M_STEP,
            self.config,
        )
    }
}

/// What a unit's series counted so far.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CountedSends {
    /// The senders that wait now.
    pub(crate) waiting: u64,
    /// The sends that found their place free.
    pub(crate) free: u64,
    /// The waits that ended.
    pub(crate) waited: u64,
}

/// One sender that waits for its place in a relay. Dropping it records how long the sender waited
/// and counts it no longer, whether it got its place, gave up or was cancelled.
#[derive(Debug)]
#[must_use = "the sender counts as waiting only until this is dropped"]
pub(crate) struct SenderWait {
    waits: StdArc<RelayWaits>,
    since: Instant,
}

impl Drop for SenderWait {
    fn drop(&mut self) {
        self.waits.end(self.since, Instant::now());
    }
}

/// How senders wait for a unit of `relay` on `node`, as a description of the relay shows it.
pub(crate) fn relay_wait_line(
    relay: &RelayName,
    node: &ClusterNodeName,
    waits: &RelayUnitWaits,
) -> String {
    let RelayUnitWaits {
        unit,
        waiting,
        last_minute,
        last_fifteen_minutes,
    } = waits;
    let mut line = format!(
        "{WAIT_SECONDS} {RELAY_ITSELF} relay={relay}{} physical_node={node} \
         waiting_senders={waiting}",
        partition_field(*unit)
    );
    for (window, waited) in [("1m", last_minute), ("15m", last_fifteen_minutes)] {
        for (name, seconds) in [
            ("p50", waited.map(|waited| waited.p50)),
            ("p90", waited.map(|waited| waited.p90)),
            ("p99", waited.map(|waited| waited.p99)),
        ] {
            line.push_str(&format!(
                " {name}_{window}={}",
                format_histogram_optional(seconds)
            ));
        }
    }
    line
}

impl RuntimeMetrics {
    /// How the senders on this node wait for `unit` of `relay`. A sender resolves it once for the
    /// unit and counts through it without looking anything up.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds a relay unit's retained wait series once")
    )]
    pub(crate) fn resolve_relay_waits(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        physical_node_id: Option<&ClusterNodeName>,
    ) -> StdArc<RelayWaits> {
        RelayWaitMetrics::resolve(
            &self.series.relay_waits,
            MetricKey::relay(
                domain,
                relay,
                unit,
                physical_node_id,
                RELAY_ITSELF,
                WAIT_SECONDS,
            ),
        )
    }

    /// How the senders on this node wait for each unit of `relay` now and waited lately, in order of
    /// unit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "reads retained waits for a description")
    )]
    pub(crate) fn relay_unit_waits(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> Vec<RelayUnitWaits> {
        let of_relay =
            |key: &MetricKey| key.domain == domain.as_str() && key.target == relay.as_str();
        let now = Instant::now();
        let mut units = Vec::new();
        for waits in self.series.relay_waits.in_use(of_relay) {
            units.push(waits.reading_at(now));
        }
        units.sort_unstable_by_key(|waits| waits.unit);
        units
    }
}

#[cfg(test)]
#[path = "relay_waits_tests.rs"]
mod tests;
