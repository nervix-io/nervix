//! Native-partition publishing, a leader's observation and publication of grown topics, and relay
//! and quiesce observations for inherited-partition scenarios.
//!
//! Outside the layer order: a scenario harness.
//! - **Owns.** Explicit native-partition events, a scenario's hold of the leader before it observes
//!   a domain's topics, its refusal of every commit of a partition topology, and the relay hops and
//!   ingestor quiesce cycles the nodes report.
//! - **Depends on.** The scenario world, its fault controls, the broker publishing fixture and
//!   public metrics.
//! - **Must not know.** Runtime routing, registry plans or connector internals.

use std::{collections::BTreeMap, time::Duration};

use cucumber::{given, then, when};
use meticulous::ResultExt as _;
use nervix_models::DomainName;
use nervix_primitives::time::Instant;

use super::{ScenarioWorld, expand_placeholders, parse_duration_text};

/// How long a scenario waits for the leader's watcher to come back to its broker: one watch of the
/// domain's sources, or one failed publication of them, on a loaded host.
const OBSERVATION_PASS_BUDGET: Duration = Duration::from_secs(60);

/// How often the quiesce cycles are read while none may be added.
const QUIESCE_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

fn scenario_domain(world: &ScenarioWorld, domain: &str) -> DomainName {
    let domain = expand_placeholders(world, domain);
    DomainName::try_from(domain.as_str()).expect("the scenario names a valid domain")
}

/// How often each running node suspended a ready ingestor instance of `domain` because its intake
/// was quiesced: once for each entity gate or ownership handoff that paused the instance.
async fn quiesce_cycles(world: &ScenarioWorld, domain: &DomainName) -> BTreeMap<String, f64> {
    let labels = [
        format!("domain=\"{}\"", domain.as_str()),
        "cause=\"quiesce\"".to_string(),
    ];
    let mut cycles = BTreeMap::new();
    for node in world.cluster().node_ids() {
        nervix_primitives::task::consume_budget().await;
        let counted = world
            .cluster()
            .sum_declared_observability_metric(&node, "nervix_ingestor_suspends_total", &labels)
            .await
            .unwrap_or_else(|error| panic!("node '{node}' did not report its quiesces: {error}"));
        // A node that never ran an instance of the domain declares no such family.
        cycles.insert(node, counted.unwrap_or(0.0));
    }
    cycles
}

#[when(expr = "the leader is held before it next observes the topics of domain {string}")]
async fn hold_observation_pass(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    world
        .fault_injection
        .hold_partition_observation_pass(domain.clone());
    let held = nervix_primitives::time::timeout(
        OBSERVATION_PASS_BUDGET,
        world
            .fault_injection
            .wait_for_partition_observation_pass_hold(&domain),
    )
    .await;
    assert!(
        held.is_ok(),
        "the leader did not return to the topics of domain '{}' within {OBSERVATION_PASS_BUDGET:?}",
        domain.as_str()
    );
}

#[when(expr = "the leader observes the topics of domain {string}")]
fn release_observation_pass(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    world
        .fault_injection
        .release_partition_observation_pass(&domain);
}

#[given(expr = "the leader refuses every partition topology commit of domain {string}")]
fn refuse_topology_commits(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    world
        .fault_injection
        .refuse_partition_topology_commits(domain);
}

#[when(expr = "the leader accepts partition topology commits of domain {string} again")]
fn accept_topology_commits(world: &mut ScenarioWorld, domain: String) {
    let domain = scenario_domain(world, &domain);
    world
        .fault_injection
        .accept_partition_topology_commits(&domain);
}

#[then(expr = "each node's ingestor quiesce cycles in domain {string} are saved as {string}")]
async fn save_quiesce_cycles(world: &mut ScenarioWorld, domain: String, name: String) {
    let domain = scenario_domain(world, &domain);
    for (node, cycles) in quiesce_cycles(world, &domain).await {
        nervix_primitives::task::consume_budget().await;
        world
            .placeholders
            .insert(format!("{name}.{node}"), cycles.to_string());
    }
}

/// The cycles every running node saved as `name`.
fn saved_quiesce_cycles(world: &ScenarioWorld, name: &str) -> BTreeMap<String, f64> {
    let mut saved = BTreeMap::new();
    for node in world.cluster().node_ids() {
        let cycles: f64 = world.placeholders[&format!("{name}.{node}")]
            .parse()
            .assured("the step that saved the cycles wrote a number");
        saved.insert(node, cycles);
    }
    saved
}

/// A publication pauses every instance it replaces once, wherever the instance runs, so the nodes
/// are counted together.
#[then(
    expr = "the nodes added {int} ingestor quiesce cycles in domain {string} to those saved as \
            {string}"
)]
async fn quiesce_cycles_grew_by(
    world: &mut ScenarioWorld,
    added: u32,
    domain: String,
    name: String,
) {
    let domain = scenario_domain(world, &domain);
    let saved = saved_quiesce_cycles(world, &name);
    let current = quiesce_cycles(world, &domain).await;
    let expected = saved.values().sum::<f64>() + f64::from(added);
    assert_eq!(
        current.values().sum::<f64>(),
        expected,
        "the nodes add {added} cycles together; by node before: {saved:?}, now: {current:?}"
    );
}

/// Reads every node's quiesce cycles throughout `duration`, from now, and requires that no node
/// adds one to those it saved as `name`. A cycle that appears is still read to the window's end, so
/// the failure states how far the count went.
#[then(
    expr = "for {string} no node adds an ingestor quiesce cycle in domain {string} to those saved \
            as {string}"
)]
async fn quiesce_cycles_stay(
    world: &mut ScenarioWorld,
    duration: String,
    domain: String,
    name: String,
) {
    let window = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let domain = scenario_domain(world, &domain);
    let saved = saved_quiesce_cycles(world, &name);
    let started = Instant::now();
    let mut first_added = None;
    loop {
        nervix_primitives::task::consume_budget().await;
        let current = quiesce_cycles(world, &domain).await;
        if first_added.is_none() && current != saved {
            first_added = Some(started.elapsed());
        }
        let remaining = window.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            if let Some(after) = first_added {
                panic!(
                    "a node paused ingestors of domain '{}' again {after:?} into a {window:?} \
                     window; cycles by node before: {saved:?}, at its end: {current:?}",
                    domain.as_str()
                );
            }
            return;
        }
        nervix_primitives::time::sleep(QUIESCE_SAMPLE_INTERVAL.min(remaining)).await;
    }
}

#[when(expr = "each of the {int} partitions of {word} topic {string} receives one distinct event")]
async fn publish_every_partition(
    world: &mut ScenarioWorld,
    count: u32,
    broker: String,
    topic: String,
) {
    let topic = expand_placeholders(world, &topic);
    for partition in 0..count {
        let payload = format!("{{\"tenant\":\"tenant-{partition}\",\"seq\":{partition}}}");
        match broker.as_str() {
            "Kafka" => {
                world
                    .cluster()
                    .publish_kafka_partition(
                        &topic,
                        i32::try_from(partition).assured("the fixture partition fits i32"),
                        &payload,
                    )
                    .await
            }
            "Pulsar" => {
                world
                    .cluster()
                    .publish_pulsar(&format!("{topic}-partition-{partition}"), &payload)
                    .await
            }
            _ => panic!("the inherited-partition fixture declares Kafka or Pulsar"),
        }
        .assured("the broker confirms this partition's event");
    }
}

#[then(expr = "the cluster reports at least {int} admitted relay hops")]
async fn admitted_relay_hops(world: &mut ScenarioWorld, minimum: u32) {
    let mut observed = Vec::new();
    let outcome = nervix_primitives::time::timeout(Duration::from_secs(30), async {
        loop {
            observed.clear();
            for node in world.cluster().node_ids() {
                observed.push(
                    world
                        .cluster()
                        .sum_observability_metric(
                            &node,
                            "nervix_interconnect_relay_admissions_total",
                            &["outcome=\"admitted\"".to_string()],
                        )
                        .await
                        .assured("the node exposes its relay admission counter"),
                );
            }
            if observed.iter().sum::<f64>() >= f64::from(minimum) {
                break;
            }
            nervix_primitives::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        outcome.is_ok(),
        "relay admissions did not reach {minimum}: {observed:?}"
    );
}
