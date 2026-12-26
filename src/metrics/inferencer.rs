//! Layer: engines and infrastructure.
//! Owns: unit-scoped inference state and session series, retained recorders and their exact
//! withdrawal.
//! Depends on: vocabulary labels, Prometheus and the primitive synchronization boundary.
//! Must not know: tensors, publication, persistence or graph decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "records supplied inference state observations")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(observer, reason = "registers and inspects unit series")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_models::{ClusterNodeName, DomainName, ModelKind, ModelName, Unit};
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
    Gauge, GaugeVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    core::{Collector, Desc},
    proto::{LabelPair, Metric, MetricFamily, MetricType},
};

use super::{MetricKey, PROMETHEUS_LABELS, RuntimeMetrics, prometheus_label_values};

const STATE_BYTES: &str = "inferencer_state_bytes";
const SESSIONS: &str = "inferencer_sessions";
const SESSION_BYTES: &str = "inferencer_session_bytes";
const SESSION_BYTES_HELP: &str = "Native memory of the loaded model sessions the branches of an \
                                  inference unit run, each session once: the model, its graph and \
                                  kernels and the pool of working memory it keeps.";
const RUN_BYTES: &str = "inferencer_run_bytes";
const SNAPSHOT_FAILURES: &str = "inferencer_snapshot_failures_total";
const RESTORED_BRANCHES: &str = "inferencer_restored_branches_total";
const RESET_BRANCHES: &str = "inferencer_reset_branches_total";

#[derive(Debug)]
pub(super) struct InferencerStateMetricSeries {
    bytes: GaugeVec,
    sessions: IntGaugeVec,
    /// Rendered from the live units when the registry is gathered, by
    /// [`InferencerSessionBytesCollector`]: a session that several units run grows with the runs
    /// of any of them, and each unit reads what it holds now.
    session_bytes: Desc,
    run_bytes: IntGaugeVec,
    failures: IntCounterVec,
    restored: IntCounterVec,
    reset: IntCounterVec,
    /// Only live units and their retained reporting handles keep a child alive.
    children: DashMap<MetricKey, StdWeak<Children>>,
}

#[derive(Debug)]
struct Children {
    group: Arc<InferencerStateMetricSeries>,
    identity: StdWeak<Children>,
    key: MetricKey,
    bytes: Gauge,
    sessions: IntGauge,
    run_bytes: IntGauge,
    failures: IntCounter,
    restored: IntCounter,
    reset: IntCounter,
    last_warning: Mutex<Option<Instant>>,
    /// The loaded sessions the unit's branches run, by the address of the count each shares, which
    /// stays that session's for as long as the entry holds it. A session counts once in the unit's
    /// figures however many of its branches run it.
    sessions_in_use: DashMap<usize, SessionUsers>,
}

/// The branches of one unit that run one loaded session, and what the session holds.
#[derive(Debug)]
struct SessionUsers {
    branches: u64,
    count: StdArc<InferencerSessionCount>,
}

/// A weak reference is needed only inside this owner to withdraw children at their last lease.
#[derive(Clone, Debug)]
pub(crate) struct InferencerStateMetrics(StdArc<Children>);

/// One active state session's logical native tensor footprint, counted once over its lifetime.
#[derive(Debug)]
pub(crate) struct InferencerBranchBytes {
    metrics: InferencerStateMetrics,
    bytes: u64,
}

/// What one loaded model session holds now, which the figures of every unit whose branches run
/// the session read. Its owner raises it as the session's pool grows; it never falls while the
/// session lives.
#[derive(Debug)]
pub(crate) struct InferencerSessionCount(AtomicU64);

/// One branch's use of the loaded session it runs, which counts the session once in its unit's
/// figures for as long as one of the unit's branches runs it.
#[derive(Debug)]
pub(crate) struct InferencerSessionUse {
    metrics: InferencerStateMetrics,
    session: usize,
}

/// The working memory one model run is admitted with, counted in its unit's figures while it runs.
#[derive(Debug)]
pub(crate) struct InferencerRunBytes {
    metrics: InferencerStateMetrics,
    bytes: i64,
}

/// The loaded model sessions one unit's branches run, each once, the native memory those sessions
/// hold, and the working memory of the unit's runs in progress. The figures are read one after the
/// other while sessions and runs come and go, so they are not one cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InferencerSessionTotals {
    pub(crate) sessions: u64,
    pub(crate) bytes: u64,
    pub(crate) run_bytes: u64,
}

impl InferencerStateMetricSeries {
    pub(super) fn register(registry: &Registry) -> Arc<Self> {
        let bytes = GaugeVec::new(
            Opts::new(
                STATE_BYTES,
                "Declared native tensor bytes held by active inference branches.",
            )
            .namespace("nervix"),
            PROMETHEUS_LABELS,
        )
        .assured("constant inference metric names and labels are valid");
        registry
            .register(Box::new(bytes.clone()))
            .assured("inference state bytes register once");
        let session_bytes = Opts::new(SESSION_BYTES, SESSION_BYTES_HELP).namespace("nervix");
        let session_bytes = Desc::new(
            session_bytes.fq_name(),
            session_bytes.help.clone(),
            PROMETHEUS_LABELS
                .iter()
                .map(|label| (*label).to_owned())
                .collect(),
            Default::default(),
        )
        .assured("constant inference metric names and labels are valid");
        let series = Arc::new(Self {
            bytes,
            sessions: gauge(
                registry,
                SESSIONS,
                "Loaded model sessions the branches of an inference unit run, each session once.",
            ),
            session_bytes,
            run_bytes: gauge(
                registry,
                RUN_BYTES,
                "Working memory of the model runs of inference branches in progress.",
            ),
            failures: counter(
                registry,
                SNAPSHOT_FAILURES,
                "Failed inference snapshot publication or persistence attempts.",
            ),
            restored: counter(
                registry,
                RESTORED_BRANCHES,
                "Inference branches initialized from matching tensor generations.",
            ),
            reset: counter(
                registry,
                RESET_BRANCHES,
                "Inference branches initialized from INITIAL, fresh branches included.",
            ),
            children: DashMap::new(),
        });
        registry
            .register(Box::new(InferencerSessionBytesCollector {
                series: series.clone(),
            }))
            .assured("inference session bytes register once");
        series
    }

    /// The bytes every live unit's sessions hold, one sample per unit.
    fn session_bytes_family(&self) -> MetricFamily {
        let mut family = MetricFamily::default();
        family.set_name(self.session_bytes.fq_name.clone());
        family.set_help(self.session_bytes.help.clone());
        family.set_field_type(MetricType::GAUGE);
        // The live units are taken out of the map before anything is rendered: a unit whose last
        // other holder drops while it is being rendered retires through the map, which must not
        // still be locked by this iteration then.
        let mut live = Vec::new();
        for entry in self.children.iter() {
            if let Some(children) = entry.value().upgrade() {
                live.push(children);
            }
        }
        let mut metrics = Vec::with_capacity(live.len());
        for children in &live {
            let mut labels = Vec::with_capacity(PROMETHEUS_LABELS.len());
            for (name, value) in PROMETHEUS_LABELS
                .iter()
                .zip(prometheus_label_values(&children.key))
            {
                let mut label = LabelPair::default();
                label.set_name((*name).to_owned());
                label.set_value(value.into_owned());
                labels.push(label);
            }
            // Sorted by name, as every family of the registry renders its labels.
            labels.sort_by(|left, right| left.name().cmp(right.name()));
            let mut gauge = prometheus::proto::Gauge::default();
            gauge.set_value(children.session_bytes().approx_into());
            let mut metric = Metric::default();
            metric.set_label(labels);
            metric.set_gauge(gauge);
            metrics.push(metric);
        }
        family.set_metric(metrics);
        family
    }

    /// The identity under which a unit's families are registered.
    fn key(
        domain: &DomainName,
        name: &ModelName,
        unit: Unit,
        physical_node: Option<&ClusterNodeName>,
    ) -> MetricKey {
        let mut key = MetricKey::node_without_stream(
            domain,
            ModelKind::Inferencer,
            name,
            physical_node,
            "state",
            STATE_BYTES,
        );
        key.unit = unit;
        key
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds a unit's retained metric children once")
    )]
    fn resolve(group: &Arc<Self>, key: MetricKey) -> InferencerStateMetrics {
        let labels = prometheus_label_values(&key).map(|label| label.into_owned());
        match group.children.entry(key.clone()) {
            Entry::Occupied(mut entry) => {
                if let Some(children) = entry.get().upgrade() {
                    return InferencerStateMetrics(children);
                }
                // A last-drop destructor can be waiting for this entry. Withdraw its labels
                // before registering a replacement; that destructor will compare identities.
                group.remove_labels(&labels);
                let children = Self::create_children(group, key, labels);
                entry.insert(StdArc::downgrade(&children));
                InferencerStateMetrics(children)
            }
            Entry::Vacant(entry) => {
                let children = Self::create_children(group, key, labels);
                entry.insert(StdArc::downgrade(&children));
                InferencerStateMetrics(children)
            }
        }
    }

    fn create_children(
        group: &Arc<Self>,
        key: MetricKey,
        labels: [String; 10],
    ) -> StdArc<Children> {
        StdArc::new_cyclic(|identity| Children {
            group: group.clone(),
            identity: identity.clone(),
            key,
            bytes: group.bytes.with_label_values(&labels),
            sessions: group.sessions.with_label_values(&labels),
            run_bytes: group.run_bytes.with_label_values(&labels),
            failures: group.failures.with_label_values(&labels),
            restored: group.restored.with_label_values(&labels),
            reset: group.reset.with_label_values(&labels),
            last_warning: Mutex::new(None),
            sessions_in_use: DashMap::new(),
        })
    }

    fn remove_labels(&self, labels: &[String; 10]) {
        self.bytes
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
        self.sessions
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
        self.run_bytes
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
        self.failures
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
        self.restored
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
        self.reset
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "withdraws the exact final unit recorder")
    )]
    fn retire(&self, key: &MetricKey, identity: &StdWeak<Children>) {
        if let Entry::Occupied(entry) = self.children.entry(key.clone())
            && StdWeak::ptr_eq(entry.get(), identity)
        {
            self.remove_labels(&prometheus_label_values(key).map(|label| label.into_owned()));
            entry.remove();
        }
    }
}

fn gauge(registry: &Registry, name: &str, help: &str) -> IntGaugeVec {
    let gauge = IntGaugeVec::new(Opts::new(name, help).namespace("nervix"), PROMETHEUS_LABELS)
        .assured("constant inference metric names and labels are valid");
    registry
        .register(Box::new(gauge.clone()))
        .assured("each inference family registers once");
    gauge
}

fn counter(registry: &Registry, name: &str, help: &str) -> IntCounterVec {
    let counter = IntCounterVec::new(Opts::new(name, help).namespace("nervix"), PROMETHEUS_LABELS)
        .assured("constant inference metric names and labels are valid");
    registry
        .register(Box::new(counter.clone()))
        .assured("each inference family registers once");
    counter
}

impl RuntimeMetrics {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "resolves inference recorders at unit and branch startup"
        )
    )]
    pub(crate) fn inferencer_state_metrics(
        &self,
        domain: &DomainName,
        name: &ModelName,
        unit: Unit,
        physical_node: Option<&ClusterNodeName>,
    ) -> InferencerStateMetrics {
        let key = InferencerStateMetricSeries::key(domain, name, unit, physical_node);
        InferencerStateMetricSeries::resolve(&self.series.inferencer, key)
    }

    /// The loaded model sessions the unit's branches run on this node. A unit no task of which runs
    /// here runs none. Reading registers no series.
    pub(crate) fn inferencer_session_totals(
        &self,
        domain: &DomainName,
        name: &ModelName,
        unit: Unit,
        physical_node: Option<&ClusterNodeName>,
    ) -> InferencerSessionTotals {
        let key = InferencerStateMetricSeries::key(domain, name, unit, physical_node);
        // The map's guard ends with this statement. The recorder can be the unit's last one by the
        // time it is dropped, and withdrawing the unit's series takes the same shard.
        let recorder = match self.series.inferencer.children.get(&key) {
            Some(children) => children.upgrade(),
            None => None,
        };
        match recorder {
            Some(children) => InferencerStateMetrics(children).session_totals(),
            None => InferencerSessionTotals {
                sessions: 0,
                bytes: 0,
                run_bytes: 0,
            },
        }
    }
}

impl InferencerStateMetrics {
    pub(crate) fn track_branch(&self, bytes: u64) -> InferencerBranchBytes {
        self.0.bytes.add(bytes.approx_into());
        InferencerBranchBytes {
            metrics: self.clone(),
            bytes,
        }
    }

    /// Count, for as long as the returned use lives, that one of the unit's branches runs the
    /// loaded session whose count is `count`. The unit counts the session once however many of its
    /// branches run it, and reads what the session holds whenever its figures are read.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a branch counts the session it binds once, when its first batch binds it, \
                      and keeps the use for every later batch",
            key = "one loaded model session in one unit's figures",
            bound = "one keyed entry; no guard survives the call"
        )
    )]
    pub(crate) fn use_session(
        &self,
        count: &StdArc<InferencerSessionCount>,
    ) -> InferencerSessionUse {
        let session = StdArc::as_ptr(count).addr();
        match self.0.sessions_in_use.entry(session) {
            Entry::Occupied(mut users) => {
                let users = users.get_mut();
                users.branches = users
                    .branches
                    .checked_add(1)
                    .assured("a unit never runs 2^64 branches");
            }
            Entry::Vacant(users) => {
                users.insert(SessionUsers {
                    branches: 1,
                    count: StdArc::clone(count),
                });
                self.0.sessions.inc();
            }
        }
        InferencerSessionUse {
            metrics: self.clone(),
            session,
        }
    }

    /// Count `bytes` of working memory for one model run of the unit while the returned figure
    /// lives.
    pub(crate) fn track_run(&self, bytes: u64) -> InferencerRunBytes {
        let bytes = gauge_bytes(bytes);
        self.0.run_bytes.add(bytes);
        InferencerRunBytes {
            metrics: self.clone(),
            bytes,
        }
    }

    pub(crate) fn session_totals(&self) -> InferencerSessionTotals {
        let count = |gauge: &IntGauge| {
            u64::try_from(gauge.get()).assured("a figure only takes back what it added")
        };
        InferencerSessionTotals {
            sessions: count(&self.0.sessions),
            bytes: self.0.session_bytes(),
            run_bytes: count(&self.0.run_bytes),
        }
    }

    pub(crate) fn initialized(&self, restored: bool) {
        if restored {
            self.0.restored.inc();
        } else {
            self.0.reset.inc();
        }
    }

    /// Count every failed attempt; only its warning is limited to the configured cadence.
    pub(crate) fn snapshot_failed(&self, at: Instant, cadence: Duration) -> bool {
        self.0.failures.inc();
        let mut previous = self.0.last_warning.lock();
        if let Some(previous) = *previous {
            match at.checked_duration_since(previous) {
                Some(elapsed) if elapsed >= cadence => {}
                _ => return false,
            }
        }
        *previous = Some(at);
        true
    }
}

impl Drop for InferencerBranchBytes {
    fn drop(&mut self) {
        self.metrics.0.bytes.sub(self.bytes.approx_into());
    }
}

fn gauge_bytes(bytes: u64) -> i64 {
    i64::try_from(bytes).assured("one process never holds 2^63 bytes")
}

impl InferencerSessionCount {
    /// A session that holds `bytes` when it is loaded.
    pub(crate) fn new(bytes: u64) -> Self {
        Self(AtomicU64::new(bytes))
    }

    /// Count `bytes` more, which the session's pool took.
    pub(crate) fn add(&self, bytes: u64) {
        // A standalone figure: it orders nothing else, and a reader takes whatever it finds.
        self.0.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

impl Drop for InferencerSessionUse {
    fn drop(&mut self) {
        // The last of the unit's branches that run the session takes it out of the unit's figures,
        // under the shard lock a joining branch counts itself under.
        let last = self
            .metrics
            .0
            .sessions_in_use
            .remove_if_mut(&self.session, |_, users| {
                users.branches = users
                    .branches
                    .checked_sub(1)
                    .assured("a use takes back only the branch it added");
                users.branches == 0
            });
        if last.is_some() {
            self.metrics.0.sessions.dec();
        }
    }
}

impl Drop for InferencerRunBytes {
    fn drop(&mut self) {
        self.metrics.0.run_bytes.sub(self.bytes);
    }
}

impl InferencerBranchBytes {
    pub(crate) fn recorder(&self) -> InferencerStateMetrics {
        self.metrics.clone()
    }
}

impl Children {
    /// What the sessions the unit's branches run hold now, each session once.
    fn session_bytes(&self) -> u64 {
        let mut bytes = 0_u64;
        for users in self.sessions_in_use.iter() {
            bytes = bytes
                .checked_add(users.count.bytes())
                .assured("one process never holds 2^64 bytes");
        }
        bytes
    }
}

impl Drop for Children {
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "retires only this unit's final metric identity")
    )]
    fn drop(&mut self) {
        self.group.retire(&self.key, &self.identity);
    }
}

/// Renders `nervix_inferencer_session_bytes` from the units that are live when the registry is
/// gathered.
#[derive(Debug)]
struct InferencerSessionBytesCollector {
    series: Arc<InferencerStateMetricSeries>,
}

impl Collector for InferencerSessionBytesCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.series.session_bytes]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        vec![self.series.session_bytes_family()]
    }
}

#[cfg(test)]
#[path = "inferencer/tests.rs"]
mod tests;
