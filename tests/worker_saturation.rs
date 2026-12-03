//! Steps that hold every worker of one class on the cluster's nodes, and the public witness that
//! the work it could not take waited for a worker.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Saturating CPU worker classes, observing their waiting jobs and reading the
//!   connector semaphore during public scenarios.
//! - **Depends on.** The fault injector's execution controls, executor snapshots and node metrics.
//! - **Must not know.** Which product work runs on a class, or how a node sizes its capacity.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "holds worker classes full and reads their public counts"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use cucumber::{then, when};
use nervix_execution::{ConnectorBlockingSnapshot, CpuClass, Executor};
use nervix_primitives::time::Instant;

use crate::{ScenarioWorld, expand_placeholders};

/// The public count of jobs waiting for a worker of a class whose workers are all busy.
const WAITING: &str = "nervix_execution_jobs_waiting";

/// The public count of jobs a class or semaphore holds a place for while they run.
const RUNNING: &str = "nervix_execution_jobs_running";

/// How often a wait for a waiting job reads the nodes' counts again.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// How long holding one node's class may take: it waits only for the jobs already running on the
/// class to leave its workers.
const SATURATION_BUDGET: Duration = Duration::from_secs(60);

/// The waiting jobs a step last saw on each class a scenario holds full on a node.
#[derive(Debug, Default)]
pub(crate) struct SaturatedClasses {
    waiting: BTreeMap<SaturatedClass, f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SaturatedClass {
    node_id: String,
    class: &'static str,
}

/// The worker class a step spells. The step's own pattern admits only these names.
fn worker_class(name: &str) -> CpuClass {
    match name {
        "control" => CpuClass::Control,
        "credentials" => CpuClass::Credentials,
        "data" => CpuClass::Data,
        "extension" => CpuClass::Extension,
        "bulk" => CpuClass::Bulk,
        other => panic!("no worker class is spelled '{other}'"),
    }
}

fn node_executor(world: &ScenarioWorld, node_id: &str) -> Executor {
    let node_id = expand_placeholders(world, node_id);
    world
        .fault_injection
        .executor_on(&crate::common::cluster::node_name(&node_id))
}

#[then(
    regex = r#"^within "([^"]+)" node "([^"]+)" sees (exactly|at least) (\d+) connector calls (running|waiting|completed|submitted)$"#
)]
async fn then_connector_call_count(
    world: &mut ScenarioWorld,
    duration: String,
    node_id: String,
    relation: String,
    expected: u64,
    stage: String,
) {
    let executor = node_executor(world, &node_id);
    let budget = crate::parse_duration_text(&duration).expect("the step names a valid duration");
    let deadline = Instant::now() + budget;
    loop {
        nervix_primitives::task::consume_budget().await;
        let snapshot = executor.connector_blocking();
        let ConnectorBlockingSnapshot {
            active,
            waiting,
            submitted,
            completed,
            ..
        } = snapshot;
        let count = match stage.as_str() {
            "running" => u64::try_from(active).expect("the active count fits u64"),
            "waiting" => u64::try_from(waiting).expect("the waiting count fits u64"),
            "completed" => completed,
            "submitted" => submitted,
            _ => unreachable!("the step names a valid stage"),
        };
        if count == expected || (count > expected && relation == "at least") {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "'{node_id}' did not see {relation} {expected} connector calls {stage} within \
             {budget:?}: {snapshot:?}"
        );
        nervix_primitives::time::sleep(POLL_INTERVAL).await;
    }
}

#[then(expr = "node {string} saves the number of connector calls as placeholder {string}")]
fn then_save_connector_call_count(world: &mut ScenarioWorld, node_id: String, name: String) {
    let count = node_executor(world, &node_id)
        .connector_blocking()
        .submitted;
    world.placeholders.insert(name, count.to_string());
}

#[then(expr = "node {string} still has the number of connector calls in placeholder {string}")]
fn then_connector_call_count_is_unchanged(
    world: &mut ScenarioWorld,
    node_id: String,
    name: String,
) {
    let expected = world.placeholders[&name]
        .parse::<u64>()
        .expect("the earlier step saved a count");
    assert_eq!(
        node_executor(world, &node_id)
            .connector_blocking()
            .submitted,
        expected
    );
}

/// Hold every worker of the class on every node, so the next job a node is handed for that class
/// waits for a worker.
#[when(regex = r"^(control|credentials|data|extension|bulk) execution is saturated on every node$")]
async fn when_execution_is_saturated_on_every_node(world: &mut ScenarioWorld, class: String) {
    let class = worker_class(&class);
    for node_id in world.cluster().node_ids() {
        nervix_primitives::task::consume_budget().await;
        saturate(world, node_id, class).await;
    }
}

/// Hold every worker of the class on one node.
#[when(
    regex = r#"^(control|credentials|data|extension|bulk) execution on node "([^"]+)" is saturated$"#
)]
async fn when_execution_on_node_is_saturated(
    world: &mut ScenarioWorld,
    class: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    saturate(world, node_id, worker_class(&class)).await;
}

/// Give back the class's workers on every node. The work that waited for them takes the freed
/// workers in the order it asked.
#[when(regex = r"^(control|credentials|data|extension|bulk) execution is released on every node$")]
async fn when_execution_is_released_on_every_node(world: &mut ScenarioWorld, class: String) {
    let class = worker_class(&class);
    for node_id in world.cluster().node_ids() {
        world
            .fault_injection
            .release_execution_class(&crate::common::cluster::node_name(&node_id), class);
    }
}

/// A job of the class waits for a place on the node's workers: its caller found every worker of the
/// class busy and keeps the work instead of having it refused.
#[then(
    regex = r#"^within "([^"]+)" a (control|credentials|data|extension|bulk) job waits for a place on node "([^"]+)"$"#
)]
async fn then_a_job_waits_for_a_place_on_node(
    world: &mut ScenarioWorld,
    duration: String,
    class: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let class = worker_class(&class);
    let seen = wait_for_waiting_jobs(world, &duration, class, vec![node_id.clone()], 1.0).await;
    world.worker_saturation.waiting.insert(
        SaturatedClass {
            node_id,
            class: class.as_str(),
        },
        seen,
    );
}

/// One more job of the class waits for a place on the node than the last waiting step saw there.
/// Work the node runs on its own cadence may already wait in the class, so only the growth tells
/// that the work the scenario just let go of waits as well.
#[then(
    regex = r#"^within "([^"]+)" another (control|credentials|data|extension|bulk) job waits for a place on node "([^"]+)"$"#
)]
async fn then_another_job_waits_for_a_place_on_node(
    world: &mut ScenarioWorld,
    duration: String,
    class: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let class = worker_class(&class);
    let key = SaturatedClass {
        node_id: node_id.clone(),
        class: class.as_str(),
    };
    let Some(before) = world.worker_saturation.waiting.get(&key).copied() else {
        panic!(
            "no earlier step saw a {} job waiting on node '{node_id}'",
            class.as_str()
        );
    };
    let seen = wait_for_waiting_jobs(world, &duration, class, vec![node_id], before + 1.0).await;
    world.worker_saturation.waiting.insert(key, seen);
}

/// A job of the class waits for a place on one of the cluster's nodes, where the scenario does not
/// fix which node runs the work.
#[then(
    regex = r#"^within "([^"]+)" a (control|credentials|data|extension|bulk) job waits for a place on some node$"#
)]
async fn then_a_job_waits_for_a_place_on_some_node(
    world: &mut ScenarioWorld,
    duration: String,
    class: String,
) {
    let nodes = world.cluster().node_ids();
    wait_for_waiting_jobs(world, &duration, worker_class(&class), nodes, 1.0).await;
}

/// The node runs `expected` jobs of operator code the node cannot bound, such as UDF calls, at the
/// same moment. The step reads the node's public count of running jobs until it reaches
/// `expected`, and reports the most it saw when it never does.
#[then(expr = "within {string} node {string} runs {int} operator-code jobs at once")]
async fn then_node_runs_operator_code_jobs_at_once(
    world: &mut ScenarioWorld,
    duration: String,
    node_id: String,
    expected: u32,
) {
    let node_id = expand_placeholders(world, &node_id);
    let budget =
        crate::parse_duration_text(&duration).expect("step duration must be a valid duration");
    let deadline = Instant::now() + budget;
    let expected = f64::from(expected);
    let mut most = 0.0_f64;
    loop {
        nervix_primitives::task::consume_budget().await;
        let running = class_count(world, &node_id, RUNNING, CpuClass::Extension).await;
        most = most.max(running);
        if running >= expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node '{node_id}' never ran {expected} operator-code jobs at once within {budget:?}; \
             it ran at most {most}"
        );
        nervix_primitives::time::sleep(POLL_INTERVAL).await;
    }
}

async fn saturate(world: &ScenarioWorld, node_id: String, class: CpuClass) {
    let fault_injection = world.fault_injection.clone();
    let node_name = crate::common::cluster::node_name(&node_id);
    nervix_primitives::time::timeout(
        SATURATION_BUDGET,
        fault_injection.occupy_execution(&node_name, class),
    )
    .await
    .unwrap_or_else(|error| {
        panic!(
            "{} execution on '{node_id}' never held all its workers: {error}",
            class.as_str()
        )
    });
}

/// Waits until one of `nodes` reports at least `at_least` jobs of the class waiting for a worker,
/// and returns the count it saw there.
async fn wait_for_waiting_jobs(
    world: &ScenarioWorld,
    duration: &str,
    class: CpuClass,
    nodes: Vec<String>,
    at_least: f64,
) -> f64 {
    let budget =
        crate::parse_duration_text(duration).expect("step duration must be a valid duration");
    let deadline = Instant::now() + budget;
    loop {
        nervix_primitives::task::consume_budget().await;
        for node_id in &nodes {
            nervix_primitives::task::consume_budget().await;
            let waiting = class_count(world, node_id, WAITING, class).await;
            if waiting >= at_least {
                return waiting;
            }
        }
        assert!(
            Instant::now() < deadline,
            "fewer than {at_least} {} jobs waited for a worker on {nodes:?} within {budget:?}",
            class.as_str()
        );
        nervix_primitives::time::sleep(POLL_INTERVAL).await;
    }
}

/// One of the class's public counts on a node.
async fn class_count(world: &ScenarioWorld, node_id: &str, metric: &str, class: CpuClass) -> f64 {
    let label = format!("class=\"{}\"", class.as_str());
    match world
        .cluster()
        .read_observability_metric(node_id, metric, &[label])
        .await
    {
        Ok(count) => count,
        Err(error) => panic!(
            "node '{node_id}' did not expose '{metric}' for its {} class: {error}",
            class.as_str()
        ),
    }
}
