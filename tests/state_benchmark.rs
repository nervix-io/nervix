//! Timed requests for the opt-in cluster benchmarks of stateful processors.
//!
//! Layer: benchmark harness, outside the product layer order.
//! - **Owns.** The acknowledged request sample and its latency and throughput report.
//! - **Depends on.** The scenario cluster's single-attempt HTTP publisher and monotonic time.
//! - **Must not know.** The model's or guest's implementation, state storage or the cluster's
//!   schedule.

use std::{io, time::Duration};

use cucumber::when;
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::time::Instant;

use crate::{ScenarioWorld, common::cluster::AcknowledgedHttpPublisher, expand_placeholders};

const INFERENCE_INPUT: &str = r#"{"vector":[1.0,0.0]}"#;
const GUEST_INPUT: &str = r#"{"tenant":"alpha","sequence":1}"#;
const REQUEST_DEADLINE: Duration = Duration::from_secs(15);

/// How many requests a case sends, and how many of them wait for their acknowledgement at a time.
struct RequestLoad {
    concurrency: usize,
    warmup: u32,
    count: u32,
}

#[when(
    expr = "inference case {string} is timed at {int} concurrent requests after {int} warmup \
            requests for {int} measured requests to host {string} path {string}"
)]
async fn measure_inference_requests(
    world: &mut ScenarioWorld,
    case: String,
    concurrency: usize,
    warmup: u32,
    count: u32,
    host: String,
    path: String,
) {
    let load = RequestLoad {
        concurrency,
        warmup,
        count,
    };
    let publisher = benchmark_publisher(world, &host, &path);
    let report = load.measure(&publisher, INFERENCE_INPUT, case).await;

    // Publish once after all concurrent work finishes. Its later timestamp lets the materialized
    // relay expose the final score even if the measured requests arrived in a different order.
    publisher
        .publish_once(INFERENCE_INPUT)
        .await
        .verified("the final score request received a completed graph acknowledgement");
    println!("INFERENCE_BENCHMARK {report}");
}

#[when(
    expr = "guest case {string} is timed at {int} concurrent requests after {int} warmup requests \
            for {int} measured requests to host {string} path {string}"
)]
async fn measure_guest_requests(
    world: &mut ScenarioWorld,
    case: String,
    concurrency: usize,
    warmup: u32,
    count: u32,
    host: String,
    path: String,
) {
    let load = RequestLoad {
        concurrency,
        warmup,
        count,
    };
    let publisher = benchmark_publisher(world, &host, &path);
    let report = load.measure(&publisher, GUEST_INPUT, case).await;
    println!("GUEST_BENCHMARK {report}");
}

fn benchmark_publisher(world: &ScenarioWorld, host: &str, path: &str) -> AcknowledgedHttpPublisher {
    let host = expand_placeholders(world, host);
    let path = expand_placeholders(world, path);
    world
        .cluster()
        .acknowledged_http_publisher("node-1", &host, &path, REQUEST_DEADLINE)
}

impl RequestLoad {
    /// Sends the warmup requests and then the measured ones, and reports the measured ones.
    async fn measure(
        &self,
        publisher: &AcknowledgedHttpPublisher,
        input: &str,
        case: String,
    ) -> serde_json::Value {
        assert!((1..=64).contains(&self.concurrency));
        assert!((1..=100_000).contains(&self.warmup));
        assert!((1..=100_000).contains(&self.count));
        self.sample(publisher, input, self.warmup)
            .await
            .verified("each warmup request received a completed graph acknowledgement");
        let start = Instant::now();
        let mut latencies = self
            .sample(publisher, input, self.count)
            .await
            .verified("each measured request received a completed graph acknowledgement");
        let elapsed = start.elapsed();
        latencies.sort_unstable();
        serde_json::json!({
            "case": case,
            "concurrency": self.concurrency,
            "warmup_requests": self.warmup,
            "measured_requests": self.count,
            "elapsed_seconds": elapsed.as_secs_f64(),
            "rows_per_second": f64::from(self.count) / elapsed.as_secs_f64(),
            "p50_ms": percentile_ms(&latencies, 50),
            "p95_ms": percentile_ms(&latencies, 95),
            "p99_ms": percentile_ms(&latencies, 99),
        })
    }

    async fn sample(
        &self,
        publisher: &AcknowledgedHttpPublisher,
        input: &str,
        count: u32,
    ) -> io::Result<Vec<Duration>> {
        let requests = stream::iter(0..count).map(|_| time_acknowledgement(publisher, input));
        requests
            .buffer_unordered(self.concurrency)
            .try_collect()
            .await
    }
}

async fn time_acknowledgement(
    publisher: &AcknowledgedHttpPublisher,
    input: &str,
) -> io::Result<Duration> {
    let start = Instant::now();
    publisher.publish_once(input).await?;
    Ok(start.elapsed())
}

fn percentile_ms(sorted: &[Duration], percentile: usize) -> f64 {
    let weighted = sorted
        .len()
        .checked_mul(percentile)
        .assured("the benchmark caps the sample count and asks for percentiles up to 99");
    let rank = weighted
        .div_ceil(100)
        .checked_sub(1)
        .assured("the sample count and requested percentile are positive");
    sorted[rank].as_secs_f64() * 1_000.0
}
