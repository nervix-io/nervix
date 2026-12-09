//! Prometheus projection of the node's published storage keys and of its key-source checks.
//!
//! Layer: edges.
//! - **Owns.** The `nervix_storage_keys_*` families, their fixed label sets, and the counts and
//!   adoption time the reload loop records.
//! - **Depends on.** The published key provider's state and summary, and the shared registry.
//! - **Must not know.** Key names, secrets, documents, files or how a replacement is adopted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns storage key metric exposition")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_primitives::{
    publication::ArcSwapOption,
    sync::{
        Arc, StdArc,
        atomic::{AtomicU64, Ordering},
    },
};
use nervix_storage_keys::{ProviderState, StorageKeys, Unavailability};
use prometheus::{
    core::{Collector, Desc},
    proto::{Counter, Gauge, LabelPair, Metric, MetricFamily, MetricType},
};

/// Every state the provider reports, one sample each.
const STATES: [&str; 4] = ["no_source", "adopted", "kept", "unavailable"];

/// Every class a failed check reports.
const FAILURE_CLASSES: [Unavailability; 3] = [
    Unavailability::InvalidMaterial,
    Unavailability::SourceUnreachable,
    Unavailability::AccessDenied,
];

const FAMILIES: [(&str, &str, &[&str]); 5] = [
    (
        "nervix_storage_keys_state",
        "What the node's storage key source provides: no source, an adopted document, an adopted \
         document kept after a refused replacement, or nothing because the source is unavailable.",
        &["state"],
    ),
    (
        "nervix_storage_keys_entries",
        "Keys of each kind the adopted key document defines.",
        &["kind"],
    ),
    (
        "nervix_storage_keys_generations",
        "Generations of the adopted key document, by whether their secret is available.",
        &["availability"],
    ),
    (
        "nervix_storage_keys_reload_failures_total",
        "Key-source checks that did not adopt a replacement, by failure class.",
        &["class"],
    ),
    (
        "nervix_storage_keys_last_adoption_timestamp_seconds",
        "Wall-clock time the node last adopted a key document, as Unix seconds; absent until one \
         is adopted.",
        &[],
    ),
];

/// What the reload loop records beside the published provider.
#[derive(Debug, Clone, Default)]
pub(crate) struct StorageKeyObservations(Arc<ObservationState>);

#[derive(Debug, Default)]
struct ObservationState {
    invalid_material: AtomicU64,
    source_unreachable: AtomicU64,
    access_denied: AtomicU64,
    last_adoption_unix_seconds: ArcSwapOption<f64>,
}

impl StorageKeyObservations {
    fn failures(&self, class: Unavailability) -> Option<&AtomicU64> {
        match class {
            Unavailability::InvalidMaterial => Some(&self.0.invalid_material),
            Unavailability::SourceUnreachable => Some(&self.0.source_unreachable),
            Unavailability::AccessDenied => Some(&self.0.access_denied),
            Unavailability::NoKeySource | Unavailability::NotConfigured => None,
        }
    }

    /// Count one check that did not adopt a replacement.
    pub(crate) fn record_failure(&self, class: Unavailability) {
        if let Some(counter) = self.failures(class) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record that a document was adopted now.
    pub(crate) fn record_adoption(&self) {
        let now = super::current_wall_unix_seconds();
        self.0
            .last_adoption_unix_seconds
            .store(now.map(StdArc::new));
    }
}

struct StorageKeysCollector {
    keys: StorageKeys,
    observations: StorageKeyObservations,
    descs: Vec<Desc>,
}

pub(super) fn collector(
    keys: StorageKeys,
    observations: StorageKeyObservations,
) -> Box<dyn Collector> {
    let descs = FAMILIES
        .iter()
        .map(|(name, help, labels)| {
            Desc::new(
                (*name).to_string(),
                (*help).to_string(),
                labels.iter().map(|label| (*label).to_string()).collect(),
                // Prometheus fixes this argument's map type; the descriptor has no constant labels.
                Default::default(),
            )
            .assured("storage key family and label declarations satisfy Prometheus rules")
        })
        .collect();
    Box::new(StorageKeysCollector {
        keys,
        observations,
        descs,
    })
}

fn family(index: usize, kind: MetricType) -> MetricFamily {
    let (name, help, _) = FAMILIES[index];
    let mut family = MetricFamily::default();
    family.set_name(name.to_string());
    family.set_help(help.to_string());
    family.set_field_type(kind);
    family
}

fn sample(family: &mut MetricFamily, label: Option<(&str, &str)>, value: f64) {
    let mut metric = Metric::default();
    if let Some((name, value)) = label {
        let mut pair = LabelPair::default();
        pair.set_name(name.to_string());
        pair.set_value(value.to_string());
        metric.set_label(vec![pair]);
    }
    if family.get_field_type() == MetricType::COUNTER {
        let mut counter = Counter::default();
        counter.set_value(value);
        metric.set_counter(counter);
    } else {
        let mut gauge = Gauge::default();
        gauge.set_value(value);
        metric.set_gauge(gauge);
    }
    family.mut_metric().push(metric);
}

impl Collector for StorageKeysCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let lease = self.keys.lease();
        let state_name = match &*lease {
            ProviderState::NoSource => "no_source",
            ProviderState::Adopted { refused: None, .. } => "adopted",
            ProviderState::Adopted {
                refused: Some(_), ..
            } => "kept",
            ProviderState::Unavailable(_) => "unavailable",
        };
        let mut state = family(0, MetricType::GAUGE);
        for name in STATES {
            let value = if name == state_name { 1.0 } else { 0.0 };
            sample(&mut state, Some(("state", name)), value);
        }
        let summary = match &*lease {
            ProviderState::Adopted { keys, .. } => keys.summary(),
            ProviderState::NoSource | ProviderState::Unavailable(_) => {
                nervix_storage_keys::Summary::default()
            }
        };
        let mut entries = family(1, MetricType::GAUGE);
        for (kind, count) in [
            ("single", summary.single),
            ("dictionary", summary.dictionary),
            ("root", summary.roots),
        ] {
            sample(&mut entries, Some(("kind", kind)), count.approx_into());
        }
        let mut generations = family(2, MetricType::GAUGE);
        let available = summary
            .generations
            .checked_sub(summary.unavailable_generations)
            .assured("unavailable generations are a subset of all generations");
        sample(
            &mut generations,
            Some(("availability", "available")),
            available.approx_into(),
        );
        sample(
            &mut generations,
            Some(("availability", "unavailable")),
            summary.unavailable_generations.approx_into(),
        );
        let mut failures = family(3, MetricType::COUNTER);
        for class in FAILURE_CLASSES {
            let count = self
                .observations
                .failures(class)
                .assured("every reported class has a counter")
                .load(Ordering::Relaxed);
            sample(
                &mut failures,
                Some(("class", class.as_ref())),
                count.approx_into(),
            );
        }
        let mut output = vec![state, entries, generations, failures];
        if let Some(seconds) = self.observations.0.last_adoption_unix_seconds.load_full() {
            let mut adopted = family(4, MetricType::GAUGE);
            sample(&mut adopted, None, *seconds);
            output.push(adopted);
        }
        output
    }
}
