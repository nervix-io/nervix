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
    sync::{Arc, StdArc, StdWeak, blocking::Mutex},
    time::Instant,
};
use prometheus::{
    Gauge, GaugeVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
};

use super::{MetricKey, PROMETHEUS_LABELS, RuntimeMetrics, prometheus_label_values};

const STATE_BYTES: &str = "inferencer_state_bytes";
const SESSIONS: &str = "inferencer_sessions";
const SESSION_BYTES: &str = "inferencer_session_bytes";
const SNAPSHOT_FAILURES: &str = "inferencer_snapshot_failures_total";
const RESTORED_BRANCHES: &str = "inferencer_restored_branches_total";
const RESET_BRANCHES: &str = "inferencer_reset_branches_total";

#[derive(Debug)]
pub(super) struct InferencerStateMetricSeries {
    bytes: GaugeVec,
    sessions: IntGaugeVec,
    session_bytes: IntGaugeVec,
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
    session_bytes: IntGauge,
    failures: IntCounter,
    restored: IntCounter,
    reset: IntCounter,
    last_warning: Mutex<Option<Instant>>,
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

/// One loaded model session and the native memory it holds, counted in its unit's figures until the
/// session ends.
#[derive(Debug)]
pub(crate) struct InferencerSessionBytes {
    metrics: InferencerStateMetrics,
    bytes: i64,
}

/// The model sessions one unit's branches have loaded, and the native memory they hold together.
/// The two are read one after the other while sessions come and go, so they are not one cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InferencerSessionTotals {
    pub(crate) sessions: u64,
    pub(crate) bytes: u64,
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
        Arc::new(Self {
            bytes,
            sessions: gauge(
                registry,
                SESSIONS,
                "Model sessions loaded by active inference branches.",
            ),
            session_bytes: gauge(
                registry,
                SESSION_BYTES,
                "Native memory held by the loaded model sessions of inference branches: their \
                 models and the working memory they retain.",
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
        })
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
            session_bytes: group.session_bytes.with_label_values(&labels),
            failures: group.failures.with_label_values(&labels),
            restored: group.restored.with_label_values(&labels),
            reset: group.reset.with_label_values(&labels),
            last_warning: Mutex::new(None),
        })
    }

    fn remove_labels(&self, labels: &[String; 10]) {
        self.bytes
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
        self.sessions
            .remove_label_values(labels)
            .assured("the current unit owns its registered labels");
        self.session_bytes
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

    /// The model sessions the unit's branches have loaded on this node. A unit no task of which runs
    /// here has loaded none. Reading registers no series.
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

    /// Count one loaded model session that holds `bytes` of native memory.
    pub(crate) fn track_session(&self, bytes: u64) -> InferencerSessionBytes {
        let bytes = InferencerSessionBytes::gauge_bytes(bytes);
        self.0.sessions.inc();
        self.0.session_bytes.add(bytes);
        InferencerSessionBytes {
            metrics: self.clone(),
            bytes,
        }
    }

    pub(crate) fn session_totals(&self) -> InferencerSessionTotals {
        let count = |gauge: &IntGauge| {
            u64::try_from(gauge.get()).assured("a session only takes back what it added")
        };
        InferencerSessionTotals {
            sessions: count(&self.0.sessions),
            bytes: count(&self.0.session_bytes),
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

impl InferencerSessionBytes {
    fn gauge_bytes(bytes: u64) -> i64 {
        i64::try_from(bytes).assured("one process never holds 2^63 bytes")
    }

    /// Replace what the session is counted to hold with `bytes`.
    pub(crate) fn set(&mut self, bytes: u64) {
        let bytes = Self::gauge_bytes(bytes);
        let grown = bytes
            .checked_sub(self.bytes)
            .assured("both counts lie between zero and the largest signed count");
        self.metrics.0.session_bytes.add(grown);
        self.bytes = bytes;
    }
}

impl Drop for InferencerSessionBytes {
    fn drop(&mut self) {
        self.metrics.0.session_bytes.sub(self.bytes);
        self.metrics.0.sessions.dec();
    }
}

impl InferencerBranchBytes {
    pub(crate) fn recorder(&self) -> InferencerStateMetrics {
        self.metrics.clone()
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

#[cfg(test)]
#[path = "inferencer/tests.rs"]
mod tests;
