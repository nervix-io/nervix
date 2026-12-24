//! Timed requests for the opt-in cluster benchmarks of stateful processors.
//!
//! Layer: benchmark harness, outside the product layer order.
//! - **Owns.** The acknowledged request sample and its latency and throughput report.
//! - **Depends on.** The scenario cluster's single-attempt HTTP publisher and monotonic time.
//! - **Must not know.** The model's or guest's implementation, state storage or the cluster's
//!   schedule.

use std::{io, time::Duration};

use cucumber::when;
use futures_util::{StreamExt as _, TryStreamExt as _, future, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::time::Instant;

use crate::{ScenarioWorld, common::cluster::AcknowledgedHttpPublisher, expand_placeholders};

const INFERENCE_INPUT: &str = r#"{"vector":[1.0,0.0]}"#;
const REQUEST_DEADLINE: Duration = Duration::from_secs(15);

/// How many requests a case sends, and how many of them wait for their acknowledgement at a time.
struct RequestLoad {
    concurrency: u32,
    warmup: u32,
    count: u32,
}

/// Which branches the requests of a case reach.
enum RequestBranches {
    /// Every request carries this one input.
    Shared(&'static str),
    /// Each request that waits at the same time as others reaches a branch of its own, so every
    /// branch gets one message at a time.
    OnePerSender,
}

#[when(
    expr = "inference case {string} is timed at {int} concurrent requests after {int} warmup \
            requests for {int} measured requests to host {string} path {string}"
)]
async fn measure_inference_requests(
    world: &mut ScenarioWorld,
    case: String,
    concurrency: u32,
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
    let report = load
        .measure(&publisher, RequestBranches::Shared(INFERENCE_INPUT), case)
        .await;

    // Publish once after all concurrent work finishes. Its later timestamp lets the materialized
    // relay expose the final score even if the measured requests arrived in a different order.
    publisher
        .publish_once(INFERENCE_INPUT)
        .await
        .verified("the final score request received a completed graph acknowledgement");
    println!("INFERENCE_BENCHMARK {report}");
}

#[when(
    expr = "guest case {string} is timed on {int} branches at a time after {int} warmup requests \
            for {int} measured requests to host {string} path {string}"
)]
async fn measure_guest_requests(
    world: &mut ScenarioWorld,
    case: String,
    branches: u32,
    warmup: u32,
    count: u32,
    host: String,
    path: String,
) {
    let load = RequestLoad {
        concurrency: branches,
        warmup,
        count,
    };
    let publisher = benchmark_publisher(world, &host, &path);
    let report = load
        .measure(&publisher, RequestBranches::OnePerSender, case)
        .await;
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
        branches: RequestBranches,
        case: String,
    ) -> serde_json::Value {
        assert!((1..=64).contains(&self.concurrency));
        assert!((1..=100_000).contains(&self.warmup));
        assert!((1..=100_000).contains(&self.count));
        self.sample(publisher, &branches, self.warmup)
            .await
            .verified("each warmup request received a completed graph acknowledgement");
        let start = Instant::now();
        let mut latencies = self
            .sample(publisher, &branches, self.count)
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
        branches: &RequestBranches,
        count: u32,
    ) -> io::Result<Vec<Duration>> {
        match branches {
            RequestBranches::Shared(input) => {
                let concurrency = usize::try_from(self.concurrency)
                    .assured("the benchmark caps how many requests wait at a time");
                stream::iter(0..count)
                    .map(|_| time_acknowledgement(publisher, input))
                    .buffer_unordered(concurrency)
                    .try_collect()
                    .await
            }
            RequestBranches::OnePerSender => self.sample_each_branch(publisher, count).await,
        }
    }

    /// Splits `count` requests evenly between as many senders as requests wait at a time. Each
    /// sender keeps to one branch and sends its next request once the previous one was answered.
    async fn sample_each_branch(
        &self,
        publisher: &AcknowledgedHttpPublisher,
        count: u32,
    ) -> io::Result<Vec<Duration>> {
        assert!(
            count.is_multiple_of(self.concurrency),
            "{count} requests split evenly between {} branches",
            self.concurrency
        );
        let share = count / self.concurrency;
        let senders = (0..self.concurrency).map(|sender| async move {
            let input = format!(r#"{{"tenant":"tenant-{sender}","sequence":1}}"#);
            let mut latencies = Vec::new();
            for _ in 0..share {
                nervix_primitives::task::consume_budget().await;
                latencies.push(time_acknowledgement(publisher, &input).await?);
            }
            Ok::<_, io::Error>(latencies)
        });
        Ok(future::try_join_all(senders).await?.concat())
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
