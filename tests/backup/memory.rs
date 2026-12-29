//! Sampling every node's public executor memory gauges while a CLI backup or restore runs.
//!
//! Layer: test harness.
//! - **Owns.** The sampler, the sampled per-node peaks, capacities and refusal counts, and the
//!   measurement evidence a scenario prints.
//! - **Depends on.** Each node's public metrics endpoint and the harness allocator's statistics.
//! - **Must not know.** How the server reserves or releases memory.

use nervix_primitives::task::AbortOnDropHandle;

use super::*;

/// How often a sampler reads every node's gauges.
const SAMPLE_INTERVAL: Duration = Duration::from_millis(20);

/// Samples each node's graph memory and the harness process's heap around an operation.
pub(crate) struct MemorySampler {
    stop: CancellationToken,
    sampler: AbortOnDropHandle<SampledMemory>,
}

/// What a sampler observed. Peaks are sampled observations, not continuous maxima; process heap
/// figures include every in-process node, fixture and harness allocation.
pub(crate) struct SampledMemory {
    pub(crate) held_peaks: BTreeMap<String, f64>,
    pub(crate) initial_held: BTreeMap<String, f64>,
    ceilings: BTreeMap<String, f64>,
    baseline_refusals: BTreeMap<String, f64>,
    final_refusals: BTreeMap<String, f64>,
    initial_heap: u64,
    peak_heap: u64,
    initial_resident: u64,
    peak_resident: u64,
    samples: u64,
}

impl MemorySampler {
    /// Starts sampling every node of the scenario's cluster, and returns once the first sample of
    /// every node is taken.
    pub(crate) async fn start(world: &ScenarioWorld) -> Self {
        let mut urls = Vec::new();
        for node in world.cluster().node_ids() {
            let url = world
                .cluster()
                .observability_metrics_url(&node)
                .assured("a measured node exposes metrics");
            urls.push((node, url));
        }
        let (ready, started) = nervix_primitives::sync::oneshot::channel();
        let stop = CancellationToken::new();
        let sampled_stop = stop.clone();
        let initial_usage = nervix_server::memory_pressure::jemalloc_memory_usage()
            .assured("the harness allocator exposes statistics");
        let sampler = AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
            let client = reqwest::Client::new();
            let mut sampled = SampledMemory {
                held_peaks: BTreeMap::new(),
                initial_held: BTreeMap::new(),
                ceilings: BTreeMap::new(),
                baseline_refusals: BTreeMap::new(),
                final_refusals: BTreeMap::new(),
                initial_heap: initial_usage.allocated,
                peak_heap: initial_usage.allocated,
                initial_resident: initial_usage.resident,
                peak_resident: initial_usage.resident,
                samples: 0,
            };
            let mut ready = Some(ready);
            loop {
                nervix_primitives::task::consume_budget().await;
                for (node, url) in &urls {
                    nervix_primitives::task::consume_budget().await;
                    let response = client
                        .get(url)
                        .send()
                        .await
                        .assured("a measured node's metrics remain reachable");
                    let body = response.text().await.assured("metrics decode as text");
                    sampled.record(node, &body);
                }
                let usage = nervix_server::memory_pressure::jemalloc_memory_usage()
                    .assured("allocator statistics remain available");
                sampled.peak_heap = sampled.peak_heap.max(usage.allocated);
                sampled.peak_resident = sampled.peak_resident.max(usage.resident);
                sampled.samples = sampled
                    .samples
                    .checked_add(1)
                    .assured("one operation has a bounded sample count");
                if let Some(sender) = ready.take() {
                    sender
                        .send(())
                        .assured("the measurement caller waits for its baseline");
                }
                nervix_primitives::select! {
                    () = sampled_stop.cancelled() => break,
                    () = nervix_primitives::time::sleep(SAMPLE_INTERVAL) => {}
                }
            }
            sampled
        }));
        started
            .await
            .assured("every measured node was sampled before the operation starts");
        Self { stop, sampler }
    }

    /// Stops sampling and returns what was observed.
    pub(crate) async fn finish(self) -> SampledMemory {
        self.stop.cancel();
        self.sampler.await.assured("the memory sampler finishes")
    }
}

impl SampledMemory {
    /// Records the node's total graph memory, its Data and extras, and its admission refusals.
    fn record(&mut self, node: &str, body: &str) {
        let mut ceiling = 0.0;
        for line in body.lines() {
            let Some((metric, value)) = line.rsplit_once(' ') else {
                continue;
            };
            let value = || {
                value
                    .parse::<f64>()
                    .assured("the sampled metric is numeric")
            };
            match metric {
                "nervix_held_memory_bytes" => {
                    let held = value();
                    self.initial_held.entry(node.to_string()).or_insert(held);
                    let peak = self.held_peaks.entry(node.to_string()).or_default();
                    *peak = peak.max(held);
                }
                "nervix_data_limit_bytes" => ceiling += value(),
                "nervix_data_rejections_total" => {
                    let refused = value();
                    self.baseline_refusals
                        .entry(node.to_string())
                        .or_insert(refused);
                    self.final_refusals.insert(node.to_string(), refused);
                }
                extra if extra.starts_with("nervix_data_extra_bytes{") => ceiling += value(),
                _ => {}
            }
        }
        assert!(ceiling > 0.0, "node '{node}' reports Data and its extras");
        self.ceilings.insert(node.to_string(), ceiling);
    }

    pub(crate) fn assert_no_data_refusal(&self, operation: &str) {
        assert_eq!(self.baseline_refusals.len(), self.held_peaks.len());
        assert_eq!(self.baseline_refusals, self.final_refusals, "{operation}");
    }

    pub(crate) fn assert_within_graph_memory(&self) {
        assert!(!self.held_peaks.is_empty(), "every node was sampled");
        for (node, peak) in &self.held_peaks {
            let ceiling = self
                .ceilings
                .get(node)
                .assured("every sampled node reports Data and its extras");
            assert!(
                peak <= ceiling,
                "node '{node}' held {peak} bytes against its {ceiling}-byte graph limit"
            );
        }
    }

    /// The measurement evidence of an operation over an archive of `archive_bytes` that took
    /// `elapsed`.
    pub(crate) fn evidence(
        &self,
        world: &ScenarioWorld,
        archive_bytes: u64,
        elapsed: Duration,
    ) -> serde_json::Value {
        serde_json::json!({
            "test_id": world.test_id, "nodes": self.held_peaks.len(), "archive_bytes": archive_bytes,
            "milliseconds": elapsed.as_millis(), "sample_interval_milliseconds": SAMPLE_INTERVAL.as_millis(), "samples": self.samples,
            "held_memory_before_bytes": self.initial_held, "sampled_held_memory_peaks_bytes": self.held_peaks,
            "graph_memory_ceilings_bytes": self.ceilings,
            "harness_heap_before_bytes": self.initial_heap, "harness_heap_peak_bytes": self.peak_heap,
            "harness_allocator_resident_before_bytes": self.initial_resident, "harness_allocator_resident_peak_bytes": self.peak_resident,
            "heap_scope": "every in-process cluster and harness allocation; allocator resident excludes mappings outside jemalloc"
        })
    }
}
