//! Steps that hold every worker of one class, or every permit of one CPU semaphore, on the
//! cluster's nodes, and the public witness that the work it could not take waited for a place.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Saturating CPU worker classes and CPU semaphores, observing their waiting and running
//!   jobs and reading the connector semaphore during public scenarios.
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
use nervix_execution::{ConnectorBlockingSnapshot, CpuClass, CpuSemaphore, Executor};
use nervix_primitives::time::Instant;

use crate::{ScenarioWorld, expand_placeholders};

/// The public count of jobs waiting for a worker of a class whose workers are all busy.
const WAITING: &str = "nervix_execution_jobs_waiting";

/// The public count of jobs waiting for a permit of a CPU semaphore whose permits are all held.
const PERMIT_WAITING: &str = "nervix_execution_permit_jobs_waiting";

/// The public count of jobs holding a permit of a CPU semaphore while they run.
const PERMIT_RUNNING: &str = "nervix_execution_permit_jobs_running";

/// How often a wait for a waiting job reads the nodes' counts again.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// How long holding one node's class may take: it waits only for the jobs already running on the
/// class to leave its workers.
const SATURATION_BUDGET: Duration = Duration::from_secs(60);

/// The waiting jobs a step last saw on each class or semaphore a scenario holds full on a node.
#[derive(Debug, Default)]
pub(crate) struct SaturatedClasses {
    waiting: BTreeMap<SaturatedClass, f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SaturatedClass {
    node_id: String,
    place: &'static str,
}

/// Where the jobs a step names run: a worker class, or behind a CPU semaphore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CpuPlace {
    Class(CpuClass),
    Semaphore(CpuSemaphore),
}

impl CpuPlace {
    fn as_str(self) -> &'static str {
        match self {
            Self::Class(class) => class.as_str(),
            Self::Semaphore(semaphore) => semaphore.as_str(),
        }
    }

    /// The public count of the place's waiting jobs, and the label that selects the place.
    fn waiting_series(self) -> (&'static str, String) {
        match self {
            Self::Class(class) => (WAITING, format!("class=\"{}\"", class.as_str())),
            Self::Semaphore(semaphore) => (
                PERMIT_WAITING,
                format!("semaphore=\"{}\"", semaphore.as_str()),
            ),
        }
    }
}

/// The worker class or CPU semaphore a step spells. The step's own pattern admits only these
/// names.
fn cpu_place(name: &str) -> CpuPlace {
    match name {
        "control" => CpuPlace::Class(CpuClass::Control),
        "data" => CpuPlace::Class(CpuClass::Data),
        "bulk" => CpuPlace::Class(CpuClass::Bulk),
        "data-path" => CpuPlace::Semaphore(CpuSemaphore::DataPath),
        "password" => CpuPlace::Semaphore(CpuSemaphore::Password),
        other => panic!("no worker class or CPU semaphore is spelled '{other}'"),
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

/// Hold every worker of the class, or every permit of the semaphore, on every node, so the next
/// job a node is handed for that place waits for it.
#[when(regex = r"^(control|data|bulk|data-path|password) execution is saturated on every node$")]
async fn when_execution_is_saturated_on_every_node(world: &mut ScenarioWorld, place: String) {
    let place = cpu_place(&place);
    for node_id in world.cluster().node_ids() {
        nervix_primitives::task::consume_budget().await;
        saturate(world, node_id, place).await;
    }
}

/// Hold every worker of the class, or every permit of the semaphore, on one node.
#[when(
    regex = r#"^(control|data|bulk|data-path|password) execution on node "([^"]+)" is saturated$"#
)]
async fn when_execution_on_node_is_saturated(
    world: &mut ScenarioWorld,
    place: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    saturate(world, node_id, cpu_place(&place)).await;
}

/// Give back the class's workers, or the semaphore's permits, on every node. The work that waited
/// for them takes the freed places in the order it asked.
#[when(regex = r"^(control|data|bulk|data-path|password) execution is released on every node$")]
async fn when_execution_is_released_on_every_node(world: &mut ScenarioWorld, place: String) {
    let place = cpu_place(&place);
    for node_id in world.cluster().node_ids() {
        let node = crate::common::cluster::node_name(&node_id);
        match place {
            CpuPlace::Class(class) => world.fault_injection.release_execution_class(&node, class),
            CpuPlace::Semaphore(semaphore) => {
                world.fault_injection.release_semaphore(&node, semaphore)
            }
        }
    }
}

/// A job of the class or semaphore waits for a place on the node: its caller found every worker
/// busy, or every permit held, and keeps the work instead of having it refused.
#[then(
    regex = r#"^within "([^"]+)" a (control|data|bulk|data-path|password) job waits for a place on node "([^"]+)"$"#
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
        SaturatedClass {
            node_id,
            place: place.as_str(),
        },
        seen,
    );
}

/// One more job of the class or semaphore waits for a place on the node than the last waiting step
/// saw there. Work the node runs on its own cadence may already wait there, so only the growth
/// tells that the work the scenario just let go of waits as well.
#[then(
    regex = r#"^within "([^"]+)" another (control|data|bulk|data-path|password) job waits for a place on node "([^"]+)"$"#
)]
async fn then_another_job_waits_for_a_place_on_node(
    world: &mut ScenarioWorld,
    duration: String,
    place: String,
    node_id: String,
) {
    let node_id = expand_placeholders(world, &node_id);
    let place = cpu_place(&place);
    let key = SaturatedClass {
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

/// A job of the class or semaphore waits for a place on one of the cluster's nodes, where the
/// scenario does not fix which node runs the work.
#[then(
    regex = r#"^within "([^"]+)" a (control|data|bulk|data-path|password) job waits for a place on some node$"#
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

async fn saturate(world: &ScenarioWorld, node_id: String, place: CpuPlace) {
    let fault_injection = world.fault_injection.clone();
    let node_name = crate::common::cluster::node_name(&node_id);
    let occupied = async {
        match place {
            CpuPlace::Class(class) => fault_injection.occupy_execution(&node_name, class).await,
            CpuPlace::Semaphore(semaphore) => {
                fault_injection
                    .occupy_semaphore(&node_name, semaphore)
                    .await
            }
        }
    };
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
    place: CpuPlace,
    nodes: Vec<String>,
    at_least: f64,
) -> f64 {
    let budget =
        crate::parse_duration_text(duration).expect("step duration must be a valid duration");
    let deadline = Instant::now() + budget;
    let (metric, label) = place.waiting_series();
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
