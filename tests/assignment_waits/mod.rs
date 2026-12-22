//! Public proofs of how an ingestor unit waits for the partitions the cluster commits for it,
//! outside the product layer order.
//!
//! Layer: test harness.
//! - **Owns.** A scenario's hold of the partition topology the leader observed before the leader
//!   publishes it, its wait until the cluster committed what the leader observed of a topic, a
//!   cluster-wide count read throughout a window in which nothing may grow it, and a change of a
//!   Pulsar topic's partition count through the broker's admin API.
//! - **Depends on.** The scenario's cluster and its fault controls, the committed schedule, the
//!   dependency broker's admin API and the nodes' observability endpoints.
//! - **Must not know.** How the leader observes partitions, how a unit waits, or any connector's
//!   private state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public scenario boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use cucumber::{gherkin::Step, given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_models::{DomainName, IngestorName};
use nervix_primitives::time::Instant;

use super::{
    ScenarioWorld, docstring, expand_placeholders, parse_duration_text, running_leader_node,
};
use crate::common::{cluster::node_name, dependencies::PULSAR_ADMIN_ADDR};

/// How long a scenario waits for the leader to reach the hold of the topology it observed: one
/// watch of the domain's sources, which starts within a watcher supervision pass.
const OBSERVATION_HOLD_BUDGET: Duration = Duration::from_secs(60);

/// How often a count read throughout a window is read: far more often than the window is long.
const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

fn scenario_domain(world: &ScenarioWorld, domain: &str) -> DomainName {
    let domain = expand_placeholders(world, domain);
    DomainName::try_from(domain.as_str()).expect("the scenario names a valid domain")
}

#[given(expr = "the leader holds the partition topology it observes for domain {string}")]
async fn given_leader_holds_observed_partitions(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    world.fault_injection.hold_partition_observation(domain);
}

#[then(expr = "the leader holds the partition topology it observed for domain {string}")]
async fn then_leader_holds_observed_partitions(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    let held = nervix_primitives::time::timeout(
        OBSERVATION_HOLD_BUDGET,
        world
            .fault_injection
            .wait_for_partition_observation_hold(&domain),
    )
    .await;
    assert!(
        held.is_ok(),
        "the leader did not observe the partitions of domain '{}' within \
         {OBSERVATION_HOLD_BUDGET:?}",
        domain.as_str()
    );
}

#[when(expr = "the leader publishes the partition topology it observed for domain {string}")]
async fn when_leader_publishes_observed_partitions(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    world.fault_injection.release_partition_observation(&domain);
}

/// Waits until the cluster committed what the leader observed of the topic `ingestor` reads as
/// `epoch`: zero for the first observation, and one more for each that differs from the one before
/// it. An ingestor a statement holds reports no observation of its own, so the committed schedule
/// is what tells that the leader published one meanwhile.
#[then(
    expr = "within {string} the partitions the leader observed for ingestor {string} are \
            committed as epoch {int}"
)]
async fn then_observed_partitions_are_committed(
    world: &mut ScenarioWorld,
    duration: String,
    ingestor: String,
    epoch: u64,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let domain = scenario_domain(world, &world.domain);
    let ingestor = IngestorName::try_from(expand_placeholders(world, &ingestor).as_str())
        .expect("the scenario names a valid ingestor");
    let leader = running_leader_node(world).await;
    let observer = world
        .fault_injection
        .consensus_observer(&node_name(&leader));
    let deadline = Instant::now() + duration;
    loop {
        nervix_primitives::task::consume_budget().await;
        let schedule = observer.current_schedule().await;
        let observed = match schedule.domain(&domain) {
            Some(scheduled) => scheduled.schedule.partition_topology.sources.get(&ingestor),
            None => None,
        };
        if observed.is_some_and(|observed| observed.epoch == epoch) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the cluster did not commit observation epoch {epoch} of ingestor '{ingestor}' within \
             {duration:?}; it holds {observed:?}"
        );
        nervix_primitives::time::sleep(SAMPLE_INTERVAL).await;
    }
}

#[then(
    expr = "the committed partition topology for ingestor {string} stays at epoch {int} \
            throughout {string}"
)]
async fn then_committed_partition_epoch_stays_fixed(
    world: &mut ScenarioWorld,
    ingestor: String,
    epoch: u64,
    duration: String,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let domain = scenario_domain(world, &world.domain);
    let ingestor = IngestorName::try_from(expand_placeholders(world, &ingestor).as_str())
        .expect("the scenario names a valid ingestor");
    let leader = running_leader_node(world).await;
    let observer = world
        .fault_injection
        .consensus_observer(&node_name(&leader));
    let mut schedule_changes = observer.subscribe_schedule();
    let window = async {
        loop {
            nervix_primitives::task::consume_budget().await;
            schedule_changes.mark_unchanged();
            let schedule = observer.current_schedule().await;
            let committed = schedule
                .domain(&domain)
                .and_then(|scheduled| scheduled.schedule.partition_topology.sources.get(&ingestor));
            assert_eq!(
                committed.map(|observation| observation.epoch),
                Some(epoch),
                "the committed topology for '{ingestor}' changed while a transaction was paused"
            );
            schedule_changes
                .changed()
                .await
                .expect("the scenario leader keeps publishing schedule revisions");
        }
    };
    let _elapsed = nervix_primitives::time::timeout(duration, window).await;
}

/// Reads, on every node, the samples the step's labels select throughout `duration`, from now: each
/// read must find at least one such series, and together they must total exactly `expected`. A count
/// that must not grow while a unit waits is read this way, from the moment the wait began, for a
/// window long enough that a recheck on a timer would have grown it many times. A count that strays
/// is still read to the window's end, so the failure states how far it went, and how fast.
#[then(expr = "cluster observability metric {string} with labels totals {int} throughout {string}")]
async fn then_cluster_observability_metric_with_labels_totals_throughout(
    world: &mut ScenarioWorld,
    metric_name: String,
    expected: i64,
    duration: String,
    #[step] step: &Step,
) {
    let window = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let metric_name = expand_placeholders(world, &metric_name);
    let mut labels = Vec::new();
    for line in docstring(step).lines() {
        let line = line.trim();
        if !line.is_empty() {
            labels.push(expand_placeholders(world, line));
        }
    }
    let expected: f64 = expected.approx_into();
    let window_start = Instant::now();
    let window_end = window_start + window;
    let mut first_stray = None;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut series = 0_usize;
        let mut total = 0.0;
        let mut observed = BTreeMap::new();
        for node in world.cluster().node_ids() {
            nervix_primitives::task::consume_budget().await;
            let samples = match world
                .cluster()
                .matching_observability_samples(&node, &metric_name, &labels)
                .await
            {
                Ok(samples) => samples,
                Err(error) => panic!("node '{node}' did not report '{metric_name}': {error}"),
            };
            series = series
                .checked_add(samples.series)
                .assured("a cluster exposes fewer series than a usize counts");
            total += samples.total;
            observed.insert(node, (samples.series, samples.total));
        }
        assert!(
            series > 0,
            "metric '{metric_name}' with labels {labels:?} has no series; by node: {observed:?}"
        );
        if first_stray.is_none() && (total - expected).abs() >= f64::EPSILON {
            first_stray = Some((window_start.elapsed(), total));
        }
        let remaining = window_end.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            if let Some((after, strayed)) = first_stray {
                panic!(
                    "metric '{metric_name}' with labels {labels:?} totalled {strayed} {after:?} \
                     into a {window:?} window and {total} at its end instead of {expected} \
                     throughout; (series, total) by node at the end: {observed:?}"
                );
            }
            return;
        }
        nervix_primitives::time::sleep(SAMPLE_INTERVAL.min(remaining)).await;
    }
}

/// Raises the partition count of a partitioned topic in the `public/default` namespace through the
/// broker's admin API, which adds partition topics and never removes one, and reads the count back.
#[when(expr = "Pulsar topic {string} partition count is changed to {int}")]
async fn when_pulsar_topic_partition_count_changes(
    world: &mut ScenarioWorld,
    topic: String,
    partitions: u16,
) {
    let topic = expand_placeholders(world, &topic);
    let admin = world
        .dependencies
        .endpoints()
        .get(PULSAR_ADMIN_ADDR)
        .assured("the Pulsar fixture publishes its admin address");
    let mut url = url::Url::parse(admin).assured("the admin address is a URL");
    url.path_segments_mut()
        .assured("the admin URL has a host")
        .clear()
        .extend([
            "admin",
            "v2",
            "persistent",
            "public",
            "default",
            &topic,
            "partitions",
        ]);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .assured("the fixture client has a bounded request");
    client
        .post(url.clone())
        .json(&partitions)
        .send()
        .await
        .assured("the partition change reaches the broker")
        .error_for_status()
        .assured("the broker raises the topic's partition count");
    let observed: serde_json::Value = client
        .get(url)
        .send()
        .await
        .assured("the broker answers its partition metadata")
        .error_for_status()
        .assured("the topic metadata exists")
        .json()
        .await
        .assured("the admin reply is JSON");
    assert_eq!(observed["partitions"].as_u64(), Some(u64::from(partitions)));
}
