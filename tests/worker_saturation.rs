//! Steps that hold every permit of one CPU semaphore on the cluster's nodes, and the public witness
//! that the work it could not take waited for a place.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Saturating CPU semaphores, observing their waiting and running jobs and reading the
//!   connector semaphore during public scenarios.
//! - **Depends on.** The fault injector's execution controls, executor snapshots and node metrics.
//! - **Must not know.** Which product work runs behind a semaphore, or how a node sizes its capacity.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "holds CPU semaphores full and reads their public counts"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use cucumber::{then, when};
use nervix_execution::{ConnectorBlockingSnapshot, CpuSemaphore, Executor};
use nervix_primitives::time::Instant;

use crate::{ScenarioWorld, expand_placeholders};

/// The public count of jobs waiting for a permit of a CPU semaphore whose permits are all held.
const PERMIT_WAITING: &str = "nervix_execution_permit_jobs_waiting";

/// The public count of jobs holding a permit of a CPU semaphore while they run.
const PERMIT_RUNNING: &str = "nervix_execution_permit_jobs_running";

/// How often a wait for a waiting job reads the nodes' counts again.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// How long holding one node's semaphore may take: it waits only for the jobs already running
/// behind the semaphore to give their permits back.
const SATURATION_BUDGET: Duration = Duration::from_secs(60);

/// The waiting jobs a step last saw on each semaphore a scenario holds full on a node.
#[derive(Debug, Default)]
pub(crate) struct SaturatedSemaphores {
    waiting: BTreeMap<SaturatedSemaphore, f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SaturatedSemaphore {
    node_id: String,
    place: &'static str,
}

/// The CPU semaphore a step spells. The step's own pattern admits only these names.
fn cpu_place(name: &str) -> CpuSemaphore {
    match name {
        "data-path" => CpuSemaphore::DataPath,
        "password" => CpuSemaphore::Password,
        "control" => CpuSemaphore::Control,
        other => panic!("no CPU semaphore is spelled '{other}'"),
    }
}

/// The public count of the semaphore's waiting jobs, and the label that selects the semaphore.
fn waiting_series(semaphore: CpuSemaphore) -> (&'static str, String) {
    (
        PERMIT_WAITING,
        format!("semaphore=\"{}\"", semaphore.as_str()),
    )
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

/// Waits for connector calls wherever they run, for a scenario whose ingestors the scheduler spread
/// over the cluster's nodes.
#[then(expr = "within {string} the nodes together see at least {int} connector calls running")]
async fn then_nodes_together_see_connector_calls_running(
    world: &mut ScenarioWorld,
    duration: String,
    expected: usize,
) {
    let mut executors = Vec::new();
    for node_id in world.cluster().node_ids() {
        executors.push(node_executor(world, &node_id));
    }
    let budget = crate::parse_duration_text(&duration).expect("the step names a valid duration");
    let deadline = Instant::now() + budget;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut running = 0;
        for executor in &executors {
            running += executor.connector_blocking().active;
        }
        if running >= expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the nodes together saw {running} of at least {expected} connector calls running \
             within {budget:?}"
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

/// Bounds the connector calls a node submitted since an earlier step saved their number. A wait
/// whose calls each answer an event submits a few, and one that repeats a call submits more the
/// longer it lasts.
#[then(
    expr = "node {string} submitted at most {int} connector calls since it saved placeholder \
            {string}"
)]
fn then_connector_calls_since_saved_are_bounded(
    world: &mut ScenarioWorld,
    node_id: String,
    bound: u64,
    name: String,
) {
    let saved = world.placeholders[&name]
        .parse::<u64>()
        .expect("the earlier step saved a count");
    let node_id = expand_placeholders(world, &node_id);
    let submitted = node_executor(world, &node_id)
        .connector_blocking()
        .submitted
        .checked_sub(saved)
        .expect("a node's count of submitted connector calls never falls");
    assert!(
        submitted <= bound,
        "'{node_id}' submitted {submitted} connector calls since it saved '{name}', more than \
         {bound}"
    );
}

/// Hold every permit of the semaphore on every node, so the next job a node is handed for that
/// semaphore waits for one.
#[when(regex = r"^(data-path|password|control) execution is saturated on every node$")]
async fn when_execution_is_saturated_on_every_node(world: &mut ScenarioWorld, place: String) {
    let place = cpu_place(&place);
    for node_id in world.cluster().node_ids() {
        nervix_primitives::task::consume_budget().await;
        saturate(world, node_id, place).await;
    }
}

/// Hold every permit of the semaphore on one node.
#[when(regex = r#"^(data-path|password|control) execution on node "([^"]+)" is saturated$"#)]
async fn when_execution_on_node_is_saturated(
    world: &mut ScenarioWorld,
    place: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    saturate(world, node_id, cpu_place(&place)).await;
}

/// Give back the semaphore's permits on every node. The work that waited for them takes the freed
/// permits in the order it asked.
#[when(regex = r"^(data-path|password|control) execution is released on every node$")]
async fn when_execution_is_released_on_every_node(world: &mut ScenarioWorld, place: String) {
    let place = cpu_place(&place);
    for node_id in world.cluster().node_ids() {
        let node = crate::common::cluster::node_name(&node_id);
        world.fault_injection.release_semaphore(&node, place);
    }
}

/// A job behind the semaphore waits for a place on the node: its caller found every permit held,
/// and keeps the work instead of having it refused.
#[then(
    regex = r#"^within "([^"]+)" a (data-path|password|control) job waits for a place on node "([^"]+)"$"#
)]
async fn then_a_job_waits_for_a_place_on_node(
    world: &mut ScenarioWorld,
    duration: String,
    place: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let place = cpu_place(&place);
    let seen = wait_for_waiting_jobs(world, &duration, place, vec![node_id.clone()], 1.0).await;
    world.worker_saturation.waiting.insert(
        SaturatedSemaphore {
            node_id,
            place: place.as_str(),
        },
        seen,
    );
}

/// One more job behind the semaphore waits for a place on the node than the last waiting step
/// saw there. Work the node runs on its own cadence may already wait there, so only the growth
/// tells that the work the scenario just let go of waits as well.
#[then(
    regex = r#"^within "([^"]+)" another (data-path|password|control) job waits for a place on node "([^"]+)"$"#
)]
async fn then_another_job_waits_for_a_place_on_node(
    world: &mut ScenarioWorld,
    duration: String,
    place: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let place = cpu_place(&place);
    let key = SaturatedSemaphore {
        node_id: node_id.clone(),
        place: place.as_str(),
    };
    let Some(before) = world.worker_saturation.waiting.get(&key).copied() else {
        panic!(
            "no earlier step saw a {} job waiting on node '{node_id}'",
            place.as_str()
        );
    };
    let seen = wait_for_waiting_jobs(world, &duration, place, vec![node_id], before + 1.0).await;
    world.worker_saturation.waiting.insert(key, seen);
}

/// A job behind the semaphore waits for a place on one of the cluster's nodes, where the
/// scenario does not fix which node runs the work.
#[then(
    regex = r#"^within "([^"]+)" a (data-path|password|control) job waits for a place on some node$"#
)]
async fn then_a_job_waits_for_a_place_on_some_node(
    world: &mut ScenarioWorld,
    duration: String,
    place: String,
) {
    let nodes = world.cluster().node_ids();
    wait_for_waiting_jobs(world, &duration, cpu_place(&place), nodes, 1.0).await;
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
    let label = format!("semaphore=\"{}\"", CpuSemaphore::DataPath.as_str());
    loop {
        nervix_primitives::task::consume_budget().await;
        let running = public_count(world, &node_id, PERMIT_RUNNING, &label).await;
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

async fn saturate(world: &ScenarioWorld, node_id: String, place: CpuSemaphore) {
    let fault_injection = world.fault_injection.clone();
    let node_name = crate::common::cluster::node_name(&node_id);
    let occupied = fault_injection.occupy_semaphore(&node_name, place);
    nervix_primitives::time::timeout(SATURATION_BUDGET, occupied)
        .await
        .unwrap_or_else(|error| {
            panic!(
                "{} execution on '{node_id}' never held all its places: {error}",
                place.as_str()
            )
        });
}

/// Waits until one of `nodes` reports at least `at_least` jobs of the place waiting for it, and
/// returns the count it saw there.
async fn wait_for_waiting_jobs(
    world: &ScenarioWorld,
    duration: &str,
    place: CpuSemaphore,
    nodes: Vec<String>,
    at_least: f64,
) -> f64 {
    let budget =
        crate::parse_duration_text(duration).expect("step duration must be a valid duration");
    let deadline = Instant::now() + budget;
    let (metric, label) = waiting_series(place);
    loop {
        nervix_primitives::task::consume_budget().await;
        for node_id in &nodes {
            nervix_primitives::task::consume_budget().await;
            let waiting = public_count(world, node_id, metric, &label).await;
            if waiting >= at_least {
                return waiting;
            }
        }
        assert!(
            Instant::now() < deadline,
            "fewer than {at_least} {} jobs waited for a place on {nodes:?} within {budget:?}",
            place.as_str()
        );
        nervix_primitives::time::sleep(POLL_INTERVAL).await;
    }
}

/// One public count of a node, selected by `label`.
async fn public_count(world: &ScenarioWorld, node_id: &str, metric: &str, label: &str) -> f64 {
    match world
        .cluster()
        .read_observability_metric(node_id, metric, &[label.to_string()])
        .await
    {
        Ok(count) => count,
        Err(error) => panic!("node '{node_id}' did not expose '{metric}{{{label}}}': {error}"),
    }
}
