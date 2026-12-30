//! Runtime teardown tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests for how long stopping one domain's execution may take when its tasks
//!   take long to finish their work, and for the tasks a stopping runtime waits for after it.
//! - **Depends on.** The runtime lifecycle and its test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use ahash::HashMap;
use arrow_array::{ArrayRef, Int64Array};
use fjall::Database;
use nervix_execution::{CapacityWaits, Executor};
use nervix_models::{
    DiscardedWorkKind, DomainName, DomainNodeRef, DomainNodeUnitRef, EmitterName, GeneratorName,
    ModelKind, NodeRef, ParseAsType, ReingestorName, RelayName, SchemaFingerprint, StopEnding,
    StopRequestId, Timestamp,
};
use nervix_primitives::{
    sync::{StdArc, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::runtime_schema::{RuntimeValue, test_runtime_row};

/// How long a check waits for a task or a worker to reach the state it names.
const REACHED_WITHIN: Duration = Duration::from_secs(60);

/// How many tasks of one kind each check leaves running past the stop. More than one is what
/// tells tasks waited for together from tasks waited for in turn.
const SLOW_TASKS: u32 = 5;

/// How long a slow task takes to finish the work in its hands once its domain stops: far longer
/// than any limit a task once had of its own.
const SLOW_STOP: Duration = Duration::from_secs(10 * 60);

/// A task that finishes the work in its hands `SLOW_STOP` after its domain's stop, as a generator
/// waiting on a slow peer does, and records that it finished.
fn slow_task(
    mut stopped: watch::Receiver<bool>,
    finished: &Arc<nervix_primitives::sync::atomic::AtomicU32>,
) -> JoinHandle<()> {
    let finished = finished.clone();
    nervix_primitives::task::spawn(async move {
        stopped
            .wait_for(|stopped| *stopped)
            .await
            .expect("the domain signals its stop before it drops the sender");
        nervix_primitives::time::sleep(SLOW_STOP).await;
        finished.fetch_add(1, nervix_primitives::sync::atomic::Ordering::AcqRel);
    })
}

/// A task that never ends on its own, as one an enforced stop ends.
fn unresponsive_task() -> JoinHandle<()> {
    nervix_primitives::task::spawn(std::future::pending::<()>())
}

/// A domain execution that holds no task, for a check to add the tasks it stops.
fn idle_execution(domain: &DomainName) -> DomainExecution {
    let (shutdown, _) = watch::channel(false);
    DomainExecution {
        mqtt_ingestor_clients: HashMap::default(),
        revision: test_execution_revision(domain, Vec::new()),
        start_version: 0,
        domain_clock: test_domain_clock(domain),
        shutdown,
        routing: DomainRouting::new(DomainRoutingSnapshot::default()),

        parametrized_entrypoints: HashMap::default(),
        endpoint_routes: HashMap::default(),
        node_tasks: HashMap::default(),
        units_run_on_since: None,
        units_rest_since: None,
        emitter_tasks: HashMap::default(),
        generator_tasks: HashMap::default(),
        reingestor_tasks: HashMap::default(),
        placement_tasks: HashMap::default(),
        relay_state_tasks: BTreeMap::default(),
        relay_owner_tasks: BTreeMap::default(),
        tasks: Vec::new(),
    }
}

/// How long stopping `execution` takes on the paused clock, which advances only while every task
/// of the test waits.
async fn stop_duration(
    runtime: &Runtime,
    domain: &DomainName,
    execution: DomainExecution,
) -> Duration {
    let started = Instant::now();
    runtime
        .stop_domain_execution(domain, execution, runtime.emitter_finish_deadline())
        .await;
    started.elapsed()
}

/// An emitter task that reports the deadline its stop signal holds once its domain signals the stop,
/// which is what an emitter task reads when teardown ends its loop.
fn deadline_reporting_emitter(
    execution: &DomainExecution,
    report: oneshot::Sender<Option<Instant>>,
) -> ScheduledEmitterTask {
    let (commands, _) = mpsc::channel(1);
    let (stop_signal, stop_rx) = watch::channel(None);
    let mut stopped = execution.shutdown.subscribe();
    let task = nervix_primitives::task::spawn(async move {
        stopped
            .wait_for(|stopped| *stopped)
            .await
            .expect("the domain signals its stop before it drops the sender");
        let deadline = *stop_rx.borrow();
        report
            .send(deadline)
            .expect("the check waits for the deadline the emitter read");
    });
    ScheduledEmitterTask {
        client_stop: nervix_connector::ClientReceiveStop::default(),
        cut_report: Arc::default(),
        commands,
        flush_policy: watch::channel(FlushPolicy::Immediate).0,
        stop_signal,
        task,
        discard: super::emitter_supervision::emitter_discard_channel().0,
    }
}

/// A domain execution with one emitter task that reports the finish deadline it read when its
/// domain stopped.
fn execution_with_deadline_reporting_emitter(
    domain: &DomainName,
) -> (DomainExecution, oneshot::Receiver<Option<Instant>>) {
    let mut execution = idle_execution(domain);
    let (report, reported) = oneshot::channel();
    let emitter = named::<EmitterName>("published");
    let task = deadline_reporting_emitter(&execution, report);
    execution.emitter_tasks.insert(
        NodeUnitRef::new(NodeRef::new(ModelKind::Emitter, &emitter), Unit::SINGLE),
        task,
    );
    (execution, reported)
}

#[nervix_primitives::test(start_paused = true)]
async fn a_stopping_execution_gives_each_emitter_its_finish_deadline_before_its_stop() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let (execution, reported) = execution_with_deadline_reporting_emitter(&domain);
    let finish_by = Instant::now() + Duration::from_secs(7);

    runtime
        .stop_domain_execution(&domain, execution, finish_by)
        .await;

    assert_eq!(
        reported
            .await
            .expect("the emitter task reports what it read"),
        Some(finish_by),
        "an emitter that the stop ends must already hold the deadline it finishes its emitter by"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_stopping_runtime_gives_its_emitters_the_domain_drain_timeout() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let (execution, reported) = execution_with_deadline_reporting_emitter(&domain);
    runtime.inner.executions.insert(domain.clone(), execution);
    let started = Instant::now();

    runtime.shutdown().await;

    assert_eq!(
        reported
            .await
            .expect("the emitter task reports what it read"),
        Some(started + runtime.domain_drain_timeout()),
        "an emitter's finish has the domain drain timeout, as a stop command gives it"
    );
}

/// The emitters of every domain share one deadline, so a node tells every domain to end before it
/// waits for one. Each of the two emitters here ends only once the other domain was told to, as an
/// emitter whose destination does not answer would take the other's time.
#[nervix_primitives::test(start_paused = true)]
async fn a_stopping_node_tells_every_domain_to_end_before_it_waits_for_one() {
    for stop in [
        ExecutionsStop::Save,
        ExecutionsStop::TerminalTeardown { limit: None },
    ] {
        let runtime = Runtime::default();
        let domains = [domain("first"), domain("second")];
        let mut executions = domains.each_ref().map(idle_execution);
        let stops = executions
            .each_ref()
            .map(|execution| execution.shutdown.subscribe());
        for (execution, mut other_stop) in executions.iter_mut().zip(stops.into_iter().rev()) {
            let mut emitter = unresponsive_emitter();
            emitter.task.abort();
            emitter.task = nervix_primitives::task::spawn(async move {
                other_stop
                    .wait_for(|stopped| *stopped)
                    .await
                    .expect("the other domain signals its stop before it drops the sender");
            });
            execution.emitter_tasks.insert(
                NodeUnitRef::new(
                    NodeRef::new(ModelKind::Emitter, named::<EmitterName>("published")),
                    Unit::SINGLE,
                ),
                emitter,
            );
        }
        for (domain, execution) in domains.iter().zip(executions) {
            runtime.inner.executions.insert(domain.clone(), execution);
        }

        let stopping = runtime.stop_domain_executions(runtime.emitter_finish_deadline(), stop);
        timeout(REACHED_WITHIN, stopping)
            .await
            .expect("no domain waits for the end of another");
    }
}

/// Whoever starts a domain again goes on from the state its units leave, so what falls due in a unit
/// from now on is left to its next task, whether the node saves what it holds or only ends.
#[nervix_primitives::test]
async fn a_stopping_node_has_its_units_leave_what_falls_due_in_their_state() {
    for stop in [
        ExecutionsStop::Save,
        ExecutionsStop::TerminalTeardown { limit: None },
    ] {
        let runtime = Runtime::default();
        let domain = domain("stopping");
        let window = NodeUnitRef::new(
            NodeRef::new(
                ModelKind::WindowProcessor,
                named::<nervix_models::ModelName>("totals"),
            ),
            Unit::SINGLE,
        );
        let (commands, _unanswered) = mpsc::channel(1);
        let ended = nervix_primitives::task::spawn(async {});
        let mut execution = idle_execution(&domain);
        execution.node_tasks.insert(
            window.clone(),
            scheduled_unit_without_reads(commands, ended),
        );
        runtime.inner.executions.insert(domain, execution);

        let endings = runtime.tell_executions_to_stop(runtime.emitter_finish_deadline(), stop);

        let [ending] = endings.as_slice() else {
            panic!("the node runs one domain");
        };
        let told = ending
            .execution
            .node_tasks
            .get(&window)
            .expect("the execution keeps its units until each has ended")
            .current_course();
        assert_eq!(told, UnitCourse::Rests, "{stop:?}");
        runtime.finish_stopping_executions(endings, stop).await;
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn generators_that_take_long_to_stop_are_waited_for_together_until_they_finish() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut execution = idle_execution(&domain);
    let finished = Arc::new(nervix_primitives::sync::atomic::AtomicU32::new(0));
    for index in 0..SLOW_TASKS {
        let generator = named::<GeneratorName>(&format!("produce_{index}"));
        execution.generator_tasks.insert(
            NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator), Unit::SINGLE),
            GeneratorTask::standing_for(slow_task(execution.shutdown.subscribe(), &finished)),
        );
    }

    let elapsed = stop_duration(&runtime, &domain, execution).await;

    assert_eq!(
        elapsed, SLOW_STOP,
        "{SLOW_TASKS} slow generators are waited for together, however long they take"
    );
    assert_eq!(
        finished.load(nervix_primitives::sync::atomic::Ordering::Acquire),
        SLOW_TASKS,
        "every generator finished the work in its hands"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn reingestor_tasks_that_take_long_to_stop_are_waited_for_together_until_they_finish() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut execution = idle_execution(&domain);
    let finished = Arc::new(nervix_primitives::sync::atomic::AtomicU32::new(0));
    for index in 0..SLOW_TASKS {
        let reingestor = named::<ReingestorName>(&format!("reroute_{index}"));
        execution.reingestor_tasks.insert(
            NodeRef::new(ModelKind::Reingestor, &reingestor),
            vec![
                ReingestorTask::standing_for(slow_task(execution.shutdown.subscribe(), &finished)),
                ReingestorTask::standing_for(slow_task(execution.shutdown.subscribe(), &finished)),
            ],
        );
    }

    let elapsed = stop_duration(&runtime, &domain, execution).await;

    assert_eq!(
        elapsed, SLOW_STOP,
        "every task of {SLOW_TASKS} slow reingestors is waited for together"
    );
    assert_eq!(
        finished.load(nervix_primitives::sync::atomic::Ordering::Acquire),
        SLOW_TASKS * 2,
        "every reingestor task finished the work in its hands"
    );
}

/// A domain told to stop only once another one has ended would run on until then, taking in what
/// other nodes send it.
#[nervix_primitives::test(start_paused = true)]
async fn a_stopping_runtime_tells_every_domain_to_stop_before_it_waits_for_any() {
    let runtime = Runtime::default();
    let finished = Arc::new(nervix_primitives::sync::atomic::AtomicU32::new(0));
    for index in 0..SLOW_TASKS {
        let domain = domain(&format!("domain_{index}"));
        let mut execution = idle_execution(&domain);
        let generator = named::<GeneratorName>("produce");
        execution.generator_tasks.insert(
            NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator), Unit::SINGLE),
            GeneratorTask::standing_for(slow_task(execution.shutdown.subscribe(), &finished)),
        );
        runtime.inner.executions.insert(domain, execution);
    }
    let started = Instant::now();

    runtime.shutdown().await;

    assert_eq!(
        started.elapsed(),
        SLOW_STOP,
        "{SLOW_TASKS} domains whose generators end slowly end together"
    );
    assert_eq!(
        finished.load(nervix_primitives::sync::atomic::Ordering::Acquire),
        SLOW_TASKS,
        "every domain's generator finished the work in its hands"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn an_enforced_stop_ends_tasks_that_would_never_end_at_once() {
    let mut tasks = Vec::new();
    for index in 0..SLOW_TASKS {
        tasks.push(StoppingTask {
            owner: named::<IngestorName>(&format!("produce_{index}")),
            task: unresponsive_task(),
        });
    }
    let started = Instant::now();

    Runtime::await_shutdown_tasks_together(
        tasks,
        TaskStopWait::Now,
        &domain("default"),
        "generator",
    )
    .await;

    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "an enforced stop waits for none of its tasks"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn ingestor_units_that_take_long_to_stop_are_waited_for_together_until_they_finish() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let finished = Arc::new(nervix_primitives::sync::atomic::AtomicU32::new(0));
    for index in 0..SLOW_TASKS {
        let ingestor = named::<IngestorName>(&format!("source_{index}"));
        let (shutdown, stopping) = watch::channel(false);
        runtime.inner.ingestors.insert(
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor),
                Unit::SINGLE,
            ),
            IngestorRuntime {
                shutdown: StdArc::new(shutdown),
                cut: CancellationToken::new(),
                parametrized: Vec::new(),
                tasks: vec![slow_task(stopping, &finished)],
                endpoint_intake: None,
                domain_offsets: None,
            },
        );
    }
    let started = Instant::now();

    runtime
        .stop_domain_ingestors(&domain, RouteStop::Finish, runtime.graceful_task_stop())
        .await;

    assert_eq!(
        started.elapsed(),
        SLOW_STOP,
        "{SLOW_TASKS} ingestor units whose sources close slowly are waited for together"
    );
    assert_eq!(
        finished.load(nervix_primitives::sync::atomic::Ordering::Acquire),
        SLOW_TASKS,
        "every ingestor unit finished the work in its hands"
    );
}

/// What a source had in hand when its unit was stopped, and what ended it.
#[derive(Debug, PartialEq, Eq)]
enum SourceEnding {
    /// The work finished on its own.
    Finished,
    /// The unit's cut ended it. The source reads its stop signal then.
    Cut { stop_signaled: bool },
}

/// Registers a unit of the ingestor `source` of `domain` whose source has work in hand that takes
/// `SLOW_STOP` from now unless the unit's cut ends it, and returns how that work ended.
fn run_source_with_work_in_hand(
    runtime: &Runtime,
    domain: &DomainName,
) -> oneshot::Receiver<SourceEnding> {
    let (shutdown, stopping) = watch::channel(false);
    let cut = CancellationToken::new();
    let (ended, ending) = oneshot::channel();
    let in_hand = cut.clone();
    let source = nervix_primitives::task::spawn(async move {
        let finished = in_hand
            .run_until_cancelled(nervix_primitives::time::sleep(SLOW_STOP))
            .await;
        let ending = match finished {
            Some(()) => SourceEnding::Finished,
            None => SourceEnding::Cut {
                stop_signaled: *stopping.borrow(),
            },
        };
        ended
            .send(ending)
            .expect("the check reads how the work ended");
    });
    runtime.inner.ingestors.insert(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Ingestor,
                named::<IngestorName>("source"),
            ),
            Unit::SINGLE,
        ),
        IngestorRuntime {
            shutdown: StdArc::new(shutdown),
            cut,
            parametrized: Vec::new(),
            tasks: vec![source],
            endpoint_intake: None,
            domain_offsets: None,
        },
    );
    ending
}

/// An enforced stop ends what a source has in hand at once, and signals the source's stop first: a
/// source whose work the cut ends finds its stop behind it and ends, rather than going on to the
/// next work.
#[nervix_primitives::test(start_paused = true)]
async fn an_enforced_stop_cuts_what_a_source_has_in_hand_behind_its_stop() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let ending = run_source_with_work_in_hand(&runtime, &domain);
    end_test_domain_stop(
        &runtime,
        &domain,
        StopEnding::Enforced {
            by: StopRequestId::Licensing,
        },
    );
    let started = Instant::now();

    runtime
        .stop_domain_ingestors(&domain, RouteStop::Now, runtime.graceful_task_stop())
        .await;

    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "an enforced stop waits for no work a source has in hand"
    );
    assert_eq!(
        ending.await,
        Ok(SourceEnding::Cut {
            stop_signaled: true
        })
    );
}

/// Only an enforced stop of the domain cuts what a source has in hand. A stop whose drain
/// completed, the stop of one unit in a domain that runs on, as a move or an alteration makes it,
/// and a node's terminal teardown, which ends the unit's routes at once, all let it finish.
#[nervix_primitives::test(start_paused = true)]
async fn no_other_stop_cuts_what_a_source_has_in_hand() {
    for (completed_stop, route_stop) in [
        (true, RouteStop::Finish),
        (false, RouteStop::Finish),
        (false, RouteStop::Now),
    ] {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let ending = run_source_with_work_in_hand(&runtime, &domain);
        if completed_stop {
            end_test_domain_stop(&runtime, &domain, StopEnding::Completed);
        }
        let started = Instant::now();

        runtime
            .stop_domain_ingestors(&domain, route_stop, runtime.graceful_task_stop())
            .await;

        assert_eq!(
            started.elapsed(),
            SLOW_STOP,
            "the stop waits for the work the source has in hand: completed stop {completed_stop}, \
             routes {route_stop:?}"
        );
        assert_eq!(ending.await, Ok(SourceEnding::Finished));
    }
}

/// A dropped reingestor's task that ended before the drop, such as one whose domain clock failed
/// to bind, never answers it. The drop therefore waits for each task to end, which follows its
/// answer, and reads what the tasks that were still running released: waiting for one answer per
/// task would wait for the ended task forever.
#[nervix_primitives::test(start_paused = true)]
async fn a_dropped_reingestor_waits_for_its_tasks_to_end_not_for_answers_an_ended_task_never_gives()
{
    let runtime = Runtime::default();
    let domain = domain("default");
    let reingestor = NodeRef::new(ModelKind::Reingestor, named::<ReingestorName>("reroute"));
    let (signal, mut asked) = watch::channel(None);
    runtime.inner.reingestor_discards.insert(
        DomainNodeRef::new(domain.clone(), reingestor.clone()),
        signal,
    );
    let ended = ReingestorTask::standing_for(nervix_primitives::task::spawn(async {}));
    let answering = ReingestorTask::standing_for(nervix_primitives::task::spawn(async move {
        let answer = asked
            .wait_for(Option::is_some)
            .await
            .expect("the drop signals its tasks before it drops the sender")
            .clone()
            .verified("the wait above returned only once the drop carried its answer channel");
        let mut released = entity_drop::DiscardedWorkCounts::default();
        released.add(DiscardedWorkKind::UnprocessedMessages, 3);
        answer
            .send(released)
            .await
            .means_peer_left("the dropping runtime stopped reading answers");
    }));
    let started = Instant::now();

    let released = timeout(
        REACHED_WITHIN,
        runtime.discard_reingestor_tasks(
            &domain,
            &reingestor,
            vec![ended, answering],
            runtime.graceful_task_stop(),
        ),
    )
    .await
    .expect("a drop never waits for an answer an ended task cannot give");

    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "the drop waits for its tasks to end, never for a missing answer"
    );
    let mut expected = entity_drop::DiscardedWorkCounts::default();
    expected.add(DiscardedWorkKind::UnprocessedMessages, 3);
    assert_eq!(
        released, expected,
        "the drop reports what the task still running released"
    );
}

/// The limit of a node's termination in the checks of terminal teardown: longer than a slow task
/// takes to finish, so a task that finishes in time is never ended.
const TERMINATION_LIMIT: Duration = Duration::from_secs(30 * 60);

/// Terminal teardown ends what no save stopped, and its tasks still finish the work in their hands,
/// as a graceful stop lets them, however long that takes within the node's termination limit: a
/// window branch publishes its rows as it stops, which ending it at once would lose.
#[nervix_primitives::test(start_paused = true)]
async fn terminal_teardown_waits_for_the_tasks_of_an_execution_no_save_stopped_until_they_finish() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut execution = idle_execution(&domain);
    let finished = Arc::new(nervix_primitives::sync::atomic::AtomicU32::new(0));
    for index in 0..SLOW_TASKS {
        let generator = named::<GeneratorName>(&format!("produce_{index}"));
        execution.generator_tasks.insert(
            NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator), Unit::SINGLE),
            GeneratorTask::standing_for(slow_task(execution.shutdown.subscribe(), &finished)),
        );
    }
    runtime.inner.executions.insert(domain.clone(), execution);
    let started = Instant::now();

    runtime.shutdown_within(started + TERMINATION_LIMIT).await;

    assert_eq!(
        started.elapsed(),
        SLOW_STOP,
        "terminal teardown waits for the tasks no save stopped until they finish"
    );
    assert_eq!(
        finished.load(nervix_primitives::sync::atomic::Ordering::Acquire),
        SLOW_TASKS,
        "every task finished the work in its hands"
    );
}

/// The limit of a node's termination is the only one its terminal teardown has: a task still
/// running when it passes, such as a branch whose checkpoint waits for a replica that never
/// answers, is ended then, with the processor that holds it, rather than holding the node.
#[nervix_primitives::test(start_paused = true)]
async fn terminal_teardown_ends_the_tasks_still_running_when_the_termination_limit_passes() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut execution = idle_execution(&domain);
    for index in 0..SLOW_TASKS {
        let generator = named::<GeneratorName>(&format!("produce_{index}"));
        execution.generator_tasks.insert(
            NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator), Unit::SINGLE),
            GeneratorTask::standing_for(unresponsive_task()),
        );
    }
    runtime.inner.executions.insert(domain.clone(), execution);
    let started = Instant::now();

    timeout(
        TERMINATION_LIMIT + REACHED_WITHIN,
        runtime.shutdown_within(started + TERMINATION_LIMIT),
    )
    .await
    .expect("terminal teardown ends what is still running once the termination limit passes");

    assert_eq!(
        started.elapsed(),
        TERMINATION_LIMIT,
        "the tasks are ended when the limit of the node's termination passes, and not before"
    );
}

/// An emitter task whose stop never ends, as one whose outside system never answers its close.
fn unresponsive_emitter() -> ScheduledEmitterTask {
    let (commands, _) = mpsc::channel(1);
    ScheduledEmitterTask {
        client_stop: nervix_connector::ClientReceiveStop::default(),
        cut_report: Arc::default(),
        commands,
        flush_policy: watch::channel(FlushPolicy::Immediate).0,
        stop_signal: watch::channel(None).0,
        task: unresponsive_task(),
        discard: super::emitter_supervision::emitter_discard_channel().0,
    }
}

/// An emitter, which holds its outside system's client, is waited for as every other task of an
/// execution no save stopped is, only within the limit of the node's termination: one whose stop
/// never ends is ended when that limit passes and does not hold the node's termination open.
#[nervix_primitives::test(start_paused = true)]
async fn terminal_teardown_ends_an_emitter_still_running_when_the_termination_limit_passes() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut execution = idle_execution(&domain);
    let emitter = named::<EmitterName>("published");
    execution.emitter_tasks.insert(
        NodeUnitRef::new(NodeRef::new(ModelKind::Emitter, &emitter), Unit::SINGLE),
        unresponsive_emitter(),
    );
    runtime.inner.executions.insert(domain.clone(), execution);
    let started = Instant::now();

    timeout(
        TERMINATION_LIMIT + REACHED_WITHIN,
        runtime.shutdown_within(started + TERMINATION_LIMIT),
    )
    .await
    .expect("terminal teardown ends an emitter still running once the termination limit passes");

    assert_eq!(
        started.elapsed(),
        TERMINATION_LIMIT,
        "the emitter is ended when the limit of the node's termination passes, and not before"
    );
}

/// A task that ends once its node stops taking new work, as a relay delivery that waits for the
/// replacement of an owner that left the cluster ends once its node is stopping.
fn task_ending_once_the_intake_closes(runtime: &Runtime) -> JoinHandle<()> {
    let mut intake = runtime.inner.local_intake.subscribe();
    nervix_primitives::task::spawn(async move {
        intake
            .wait_for(|intake| *intake == LocalIntake::Closed)
            .await
            .discarded("a closed intake and an ended runtime both end the wait");
    })
}

/// Terminal teardown closes the node's intake before it stops the executions, as the save does
/// when the node has one. A relay delivery that waits for the replacement of an owner that left
/// the cluster waits only while its node runs on, so a task flushing into such a relay as it stops
/// ends as the termination begins, instead of holding it until its limit.
#[nervix_primitives::test(start_paused = true)]
async fn terminal_teardown_closes_the_intake_first_so_waits_for_departed_owners_end() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut execution = idle_execution(&domain);
    for index in 0..SLOW_TASKS {
        let generator = named::<GeneratorName>(&format!("produce_{index}"));
        execution.generator_tasks.insert(
            NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator), Unit::SINGLE),
            GeneratorTask::standing_for(task_ending_once_the_intake_closes(&runtime)),
        );
    }
    runtime.inner.executions.insert(domain.clone(), execution);
    let started = Instant::now();

    timeout(
        TERMINATION_LIMIT + REACHED_WITHIN,
        runtime.shutdown_within(started + TERMINATION_LIMIT),
    )
    .await
    .expect("terminal teardown ends within its test deadline");

    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "the tasks waiting for their node to stop taking work end as its termination begins, not \
         at its limit"
    );
    assert!(
        runtime.local_intake_is_closed(),
        "a terminating node takes no new work"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn tasks_that_end_on_their_stop_cost_the_stop_nothing() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut execution = idle_execution(&domain);
    let mut stopped = execution.shutdown.subscribe();
    for index in 0..SLOW_TASKS {
        let generator = named::<GeneratorName>(&format!("produce_{index}"));
        let mut stopped = stopped.clone();
        execution.generator_tasks.insert(
            NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator), Unit::SINGLE),
            GeneratorTask::standing_for(nervix_primitives::task::spawn(async move {
                stopped
                    .wait_for(|stopped| *stopped)
                    .await
                    .expect("the domain signals its stop before it drops the sender");
            })),
        );
    }

    let elapsed = stop_duration(&runtime, &domain, execution).await;

    assert_eq!(
        elapsed,
        Duration::ZERO,
        "generators that end on the domain's stop signal cost the stop no time"
    );
    assert!(
        *stopped.borrow_and_update(),
        "stopping the execution publishes its stop to every task"
    );
}

/// A runtime that persists its state, with one window a branch has published and not yet written.
struct PublishedWindow {
    runtime: Runtime,
    /// The waits for capacity of the runtime's work, so a test sees its last write wait.
    waits: CapacityWaits,
    placement: RuntimeStatePlacement,
    state: Arc<ReplicatedWindowProcessorState>,
    _directory: tempfile::TempDir,
}

impl PublishedWindow {
    async fn new() -> Self {
        let directory = tempfile::tempdir().expect("the test host provides a temporary directory");
        let database = Database::builder(directory.path())
            .open()
            .expect("a new directory opens as a database");
        let waits = CapacityWaits::new();
        let runtime = Runtime::with_environment(
            RuntimeEnvironment {
                db: Some(database),
                ..RuntimeEnvironment::transient(Executor::default().reporting_waits_to(&waits))
            },
            RuntimeSettings::resolve(Some(Duration::from_secs(3_600)), None)
                .expect("an hourly snapshot interval is a valid runtime setting"),
        )
        .expect("the runtime opens its state store");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::WindowProcessor {
                schema: SchemaFingerprint::from_digest([8; 32]),
            },
            kind: ModelKind::WindowProcessor,
            identifier: named("latency_window"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let state = runtime
            .replicated_window_processor_state(placement.clone())
            .expect("the window state initializes");
        let mut window = TestWindow::new(
            "SET total = SUM(input.latency)",
            &[OptionalTestField {
                name: "latency",
                ty: ParseAsType::I64,
                optional: false,
            }],
            &[OptionalTestField {
                name: "total",
                ty: ParseAsType::I64,
                optional: true,
            }],
        );
        let latencies: ArrayRef = StdArc::new(Int64Array::from(vec![10, 20]));
        let refused = window.admit(vec![latencies], &[1, 2]).await;
        assert!(refused.is_empty(), "the window admits both rows");
        state
            .replace_state(&window.state, WindowCopy::Final, WindowSavePace::Interval)
            .expect("the branch publishes its window");
        Self {
            runtime,
            waits,
            placement,
            state,
            _directory: directory,
        }
    }

    /// The revision of this window the runtime's state store holds.
    fn persisted_revision(&self) -> Option<u64> {
        let persisted = self
            .runtime
            .inner
            .state_store
            .as_ref()
            .expect("the test runtime has a state store")
            .latest_snapshot(&self.placement)
            .expect("the snapshot lookup succeeds");
        persisted.map(|snapshot| snapshot.lsm)
    }
}

/// Holds every byte of `executor`'s bulk memory until the returned charge is dropped, so a job
/// that needs room there, such as encoding a published window, waits for the test to give it back.
fn hold_bulk_memory(executor: &Executor) -> nervix_execution::Reservation {
    let free = executor
        .data_memory()
        .available_bytes(nervix_execution::DataKind::Quiesce);
    executor
        .try_reserve(nervix_execution::DataKind::Quiesce, free)
        .expect("the idle bulk class admits all its free room")
}

/// Starts the snapshot task of `window`'s branch and ends that branch the way an enforced stop
/// does: its task is dropped with everything it held, without telling its snapshot task anything. With
/// the bulk memory held, the snapshot task's last write then waits for room.
async fn end_branch_at_once(window: &PublishedWindow) {
    let (branch_stop, _) = watch::channel(false);
    let (snapshot_requests, branch_requests) = mpsc::channel(1);
    let snapshot_task = window
        .runtime
        .spawn_published_branch_state_snapshot_task(
            &branch_stop,
            PublishedBranchState::WindowProcessor(window.state.clone()),
            snapshot_requests,
            (),
            &UnitSaves::default(),
        )
        .expect("a persisting runtime starts a snapshot task");
    drop(branch_requests);
    drop(branch_stop);
    drop(snapshot_task);
    timeout(REACHED_WITHIN, window.waits.began())
        .await
        .expect("the snapshot task's write waits for bulk room");
}

/// A step of a stopping runtime reads as what the stop waits for, as the shutdown chapter lists it.
#[test]
fn every_step_of_a_stopping_runtime_names_what_it_waits_for() {
    let domain = DomainName::try_from("held").expect("an identifier-shaped domain name");
    let read_as = [
        (RuntimeStopStep::NotStopping, "not stopping"),
        (
            RuntimeStopStep::ClientIngestorEndpoints,
            "ending the client ingestor endpoints",
        ),
        (
            RuntimeStopStep::Ingestors {
                domain: domain.clone(),
            },
            "stopping the ingestors of domain 'held'",
        ),
        (
            RuntimeStopStep::Execution { domain },
            "stopping the execution of domain 'held'",
        ),
        (
            RuntimeStopStep::SnapshotWrites,
            "writing the last snapshots",
        ),
        (RuntimeStopStep::EntityGates, "ending the entity gates"),
        (
            RuntimeStopStep::RemoteAcknowledgementWatchers,
            "ending the remote acknowledgement watchers",
        ),
        (
            RuntimeStopStep::CheckpointAnnouncements,
            "ending the checkpoint announcements",
        ),
        (
            RuntimeStopStep::BlockingCleanups,
            "finishing blocking cleanups",
        ),
        (RuntimeStopStep::Stopped, "stopped"),
    ];
    for (step, text) in read_as {
        assert_eq!(step.to_string(), text);
    }
}

#[nervix_primitives::test]
async fn terminal_teardown_waits_for_registered_blocking_cleanup() {
    let runtime = Runtime::default();
    let cleanup = runtime.executor().defer_blocking_cleanup();
    let mut steps = runtime.stop_steps();
    let stopping = nervix_primitives::task::spawn(async move { runtime.shutdown().await });

    timeout(
        REACHED_WITHIN,
        steps.wait_for(|step| *step == RuntimeStopStep::BlockingCleanups),
    )
    .await
    .expect("the runtime reaches blocking cleanup")
    .expect("the stop steps stay available");
    assert!(!stopping.is_finished());

    let (finish, finished) = oneshot::channel();
    cleanup.spawn(move |_| async move {
        finished.await.expect("the test releases cleanup");
    });
    assert!(!stopping.is_finished());
    finish.send(()).expect("cleanup is waiting");

    timeout(REACHED_WITHIN, stopping)
        .await
        .expect("the runtime stops once cleanup ends")
        .expect("the stopping task does not panic");
    assert_eq!(*steps.borrow(), RuntimeStopStep::Stopped);
}

/// A window branch whose task an enforced stop ended leaves its snapshot task writing what
/// the branch published last. That task holds the runtime and its storage, so a runtime that stops
/// waits for it: here the write waits for bulk room, and the runtime finishes stopping only once
/// the room is given back and the window is on disk.
#[nervix_primitives::test]
async fn a_stopping_runtime_waits_for_the_snapshot_of_a_branch_whose_task_is_gone() {
    let window = PublishedWindow::new().await;
    let runtime = window.runtime.clone();
    let holders = hold_bulk_memory(runtime.executor());
    end_branch_at_once(&window).await;

    let stopping = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        async move { runtime.shutdown().await }
    });
    let told_to_stop = runtime.inner.state_snapshot_tasks.stopping();
    timeout(REACHED_WITHIN, told_to_stop.cancelled())
        .await
        .expect("the stopping runtime reaches its snapshot tasks");
    assert!(
        !stopping.is_finished(),
        "the runtime stopped while a snapshot task still held its storage"
    );
    assert_eq!(
        *runtime.stop_steps().borrow(),
        RuntimeStopStep::SnapshotWrites,
        "a stopping runtime says which step holds it up"
    );
    assert_eq!(window.persisted_revision(), None);

    drop(holders);
    timeout(REACHED_WITHIN, stopping)
        .await
        .expect("the runtime stops once the snapshot is written")
        .expect("the stopping task does not panic");
    assert_eq!(*runtime.stop_steps().borrow(), RuntimeStopStep::Stopped);
    assert_eq!(
        window.persisted_revision(),
        Some(1),
        "the window the branch published is on disk when the runtime has stopped"
    );
}

/// A snapshot task whose branch never tells it to stop still ends with its runtime: the stopping
/// runtime tells it to write what the branch published last, and waits for that write.
#[nervix_primitives::test]
async fn a_stopping_runtime_has_the_snapshot_task_of_a_silent_branch_write_and_end() {
    let window = PublishedWindow::new().await;
    let runtime = window.runtime.clone();
    let (branch_stop, _) = watch::channel(false);
    let (snapshot_requests, _branch_requests) = mpsc::channel(1);
    let snapshot_task = runtime
        .spawn_published_branch_state_snapshot_task(
            &branch_stop,
            PublishedBranchState::WindowProcessor(window.state.clone()),
            snapshot_requests,
            (),
            &UnitSaves::default(),
        )
        .expect("a persisting runtime starts a snapshot task");
    assert_eq!(window.persisted_revision(), None);

    timeout(REACHED_WITHIN, runtime.shutdown())
        .await
        .expect("the runtime stops without its branch's stop");

    timeout(REACHED_WITHIN, snapshot_task)
        .await
        .expect("the snapshot task has ended with its runtime")
        .expect("the snapshot task does not panic");
    assert_eq!(
        window.persisted_revision(),
        Some(1),
        "the window the branch published is on disk when the runtime has stopped"
    );
    drop(branch_stop);
}

/// How long a check gives a domain's stop to finish while the write it must wait for is held. The
/// stop must never finish while the write is held, so a longer window only strengthens the check.
const HELD_WRITE_WINDOW: Duration = Duration::from_secs(2);

/// A window branch whose task an enforced stop ended leaves its snapshot task writing what
/// the branch published last, and the stop of its domain waits for that write: a stopped domain's
/// checkpoints are what a stopped backup cut reads as soon as the stop returns. Here the write
/// waits for bulk room, so the domain stays stopping while the bulk memory is held, and the window
/// is on disk the moment its stop returns.
#[nervix_primitives::test]
async fn a_stopping_domain_waits_for_the_snapshot_of_a_branch_whose_task_is_gone() {
    let window = StdArc::new(PublishedWindow::new().await);
    let holders = hold_bulk_memory(window.runtime.executor());
    end_branch_at_once(&window).await;

    let mut stopping = nervix_primitives::task::spawn({
        let window = window.clone();
        async move {
            let domain = window.placement.domain.clone();
            let runtime = window.runtime.clone();
            runtime
                .stop_domain_execution(
                    &domain,
                    idle_execution(&domain),
                    runtime.emitter_finish_deadline(),
                )
                .await;
            window.persisted_revision()
        }
    });
    assert!(
        timeout(HELD_WRITE_WINDOW, &mut stopping).await.is_err(),
        "the domain finished stopping while its branch's last write had no bulk room"
    );

    drop(holders);
    let persisted_when_stopped = timeout(REACHED_WITHIN, stopping)
        .await
        .expect("the domain stops once its branch's last write is done")
        .expect("the stopping task does not panic");
    assert_eq!(
        persisted_when_stopped,
        Some(1),
        "the window the branch published is on disk when its domain's stop returns"
    );
}

/// A domain's stop waits only for the snapshot tasks of its own branches. Another domain's branch
/// that is still running keeps its snapshot task waiting, and the stopping domain does not wait
/// for it.
#[nervix_primitives::test]
async fn a_stopping_domain_does_not_wait_for_another_domains_snapshot_task() {
    let window = PublishedWindow::new().await;
    let runtime = window.runtime.clone();
    let (branch_stop, _) = watch::channel(false);
    let (snapshot_requests, _branch_requests) = mpsc::channel(1);
    let snapshot_task = runtime
        .spawn_published_branch_state_snapshot_task(
            &branch_stop,
            PublishedBranchState::WindowProcessor(window.state.clone()),
            snapshot_requests,
            (),
            &UnitSaves::default(),
        )
        .expect("a persisting runtime starts a snapshot task");
    let other = domain("other");

    timeout(
        REACHED_WITHIN,
        runtime.stop_domain_execution(
            &other,
            idle_execution(&other),
            runtime.emitter_finish_deadline(),
        ),
    )
    .await
    .expect("a domain stops while another domain's branch keeps running");
    assert!(
        !snapshot_task.is_finished(),
        "the running branch's snapshot task still waits for its branch"
    );
    assert_eq!(window.persisted_revision(), None);

    drop(branch_stop);
    timeout(REACHED_WITHIN, snapshot_task)
        .await
        .expect("the snapshot task writes once its branch stops")
        .expect("the snapshot task does not panic");
    assert_eq!(window.persisted_revision(), Some(1));
}

/// Where a check reads the revision of a materialized relay that the runtime's state store holds.
#[derive(Clone)]
struct RelayCheckpoints {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
}

impl RelayCheckpoints {
    /// The revision of the relay's records the runtime's state store holds.
    fn persisted_revision(&self) -> Option<u64> {
        let persisted = self
            .runtime
            .inner
            .state_store
            .as_ref()
            .expect("the test runtime has a state store")
            .latest_snapshot(&self.placement)
            .expect("the snapshot lookup succeeds");
        persisted.map(|snapshot| snapshot.lsm)
    }
}

/// A runtime that persists its state, with one materialized relay that has applied a record no
/// checkpoint holds yet.
struct AppliedRelay {
    checkpoints: RelayCheckpoints,
    /// The authoritative assignment of the relay, which its state task holds while it runs.
    state: MaterializedRelayStateOriginator,
    persistence: MaterializedRelayStatePersistence,
    _directory: tempfile::TempDir,
}

impl AppliedRelay {
    async fn new() -> Self {
        let directory = tempfile::tempdir().expect("the test host provides a temporary directory");
        let database = Database::builder(directory.path())
            .open()
            .expect("a new directory opens as a database");
        let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
            .expect("the runtime opens its state store");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([9; 32]),
            },
            kind: ModelKind::Relay,
            identifier: named("latest_orders"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let schema = test_schema(&[("status", ParseAsType::String)]);
        let mut assignment = runtime.replicated_materialized_stream_state(
            placement.clone(),
            schema.arrow_schema(),
            None,
            Vec::new(),
            None,
        );
        let mut state = assignment
            .originator
            .take()
            .expect("the node that executes the relay holds its authoritative assignment");
        runtime
            .apply_materialized_stream_records(&mut state, &None, [status_record("ready", 1)])
            .await
            .expect("the relay's assignment stays authoritative");
        Self {
            checkpoints: RelayCheckpoints { runtime, placement },
            state,
            persistence: assignment.persistence,
            _directory: directory,
        }
    }
}

/// A record of the relay ingested at `watermark`, so a record with a later one replaces it.
fn status_record(status: &str, watermark: i64) -> RuntimeRow {
    test_runtime_row([(
        "status".to_string(),
        RuntimeValue::String(status.to_string()),
    )])
    .with_ingested_at_watermarks(Timestamp::from_unix_nanos(watermark))
}

/// How long a check holds a materialized relay's last write: far longer than the rest of its
/// domain's stop takes, so a stop that did not wait for that write has finished inside the window.
const HELD_WRITE_PAST_THE_STOP: Duration = Duration::from_secs(60);

/// A materialized relay's checkpoint writer makes its last write once its domain stops, and the
/// stop waits for that write with no limit of its own, however long it takes: a stopped backup cut
/// reads the relay's checkpoint as soon as the stop returns. Here the write waits for bulk room long
/// after every task has ended, so the domain stays stopping while the bulk memory is held, and
/// the record the relay applied is on disk the moment its stop returns.
#[nervix_primitives::test]
async fn a_stopping_domain_waits_however_long_it_takes_for_a_materialized_relays_last_checkpoint() {
    let relay = AppliedRelay::new().await;
    let checkpoints = relay.checkpoints.clone();
    let domain = checkpoints.placement.domain.clone();
    let mut execution = idle_execution(&domain);
    let writer = checkpoints
        .runtime
        .spawn_materialized_stream_snapshot_task(relay.persistence.clone())
        .expect("a persisting runtime starts the relay's checkpoint writer");
    execution.placement_tasks.insert(
        NodeUnitRef::new(
            NodeRef::new(ModelKind::Relay, &checkpoints.placement.identifier),
            Unit::SINGLE,
        ),
        PlacementTasks {
            checkpoints: vec![writer],
            ..PlacementTasks::default()
        },
    );
    let holders = hold_bulk_memory(checkpoints.runtime.executor());

    let mut stopping = nervix_primitives::task::spawn({
        let checkpoints = checkpoints.clone();
        async move {
            let runtime = checkpoints.runtime.clone();
            runtime
                .stop_domain_execution(&domain, execution, runtime.emitter_finish_deadline())
                .await;
            checkpoints.persisted_revision()
        }
    });
    assert!(
        timeout(HELD_WRITE_PAST_THE_STOP, &mut stopping)
            .await
            .is_err(),
        "the domain finished stopping while its relay's last checkpoint had no bulk room"
    );

    drop(holders);
    let persisted_when_stopped = timeout(REACHED_WITHIN, stopping)
        .await
        .expect("the domain stops once its relay's last checkpoint is written")
        .expect("the stopping task does not panic");
    assert_eq!(
        persisted_when_stopped,
        Some(1),
        "the record the relay applied is on disk when its domain's stop returns"
    );
    drop(relay);
}

/// How long a check holds a materialized relay's state task as it stops. A graceful stop waits for
/// it however long it takes, so it applies what it still holds instead of being ended.
const HELD_STATE_TASK_WINDOW: Duration = Duration::from_millis(500);

/// How often a check looks for a checkpoint while it holds a relay's state task.
const CHECKPOINT_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// A relay state task that applies `record`, what the relay still delivers to it, only once its
/// domain's stop reaches it and the check opens `applying`; it reports through `told_to_stop` that
/// the stop reached it.
fn relay_state_task_applying_as_it_stops(
    runtime: &Runtime,
    mut state: MaterializedRelayStateOriginator,
    record: RuntimeRow,
    told_to_stop: oneshot::Sender<()>,
    applying: oneshot::Receiver<()>,
) -> RelayStateTask {
    let (shutdown, mut stopped) = watch::channel(false);
    let unit = state.read().placement().unit;
    let runtime = runtime.clone();
    let task = nervix_primitives::task::spawn(async move {
        stopped
            .wait_for(|stopped| *stopped)
            .await
            .expect("the domain's stop tells the state task to stop before it drops the sender");
        told_to_stop
            .send(())
            .expect("the check waits until the stop reaches the state task");
        applying
            .await
            .expect("the check lets the state task apply what it holds");
        runtime
            .apply_materialized_stream_records(&mut state, &None, [record])
            .await
            .expect("the relay's assignment stays authoritative");
    });
    let (commands, _command_rx) = mpsc::channel(1);
    RelayStateTask {
        shutdown,
        task,
        unit,
        commands,
        change_turn: crate::runtime::state_change::ChangeTurn::of_new_task(),
    }
}

/// A materialized relay's state task goes on applying what the relay delivers while its domain
/// stops, so the relay's checkpoint writer makes its last write only once that task has ended: the
/// stopped domain's checkpoint then holds the record the state task applied last, not the state the
/// relay held when the stop was published. Here the state task holds that record until the check
/// releases it, and no checkpoint is written while it does.
#[nervix_primitives::test]
async fn a_stopping_domain_writes_a_materialized_relays_last_checkpoint_once_its_state_task_has_ended()
 {
    let AppliedRelay {
        checkpoints,
        state,
        persistence,
        _directory,
    } = AppliedRelay::new().await;
    let domain = checkpoints.placement.domain.clone();
    let mut execution = idle_execution(&domain);
    let (told_to_stop, stop_reached) = oneshot::channel();
    let (apply, applying) = oneshot::channel();
    execution.relay_state_tasks.insert(
        RelayUnitRef::new(
            RelayName::from(&checkpoints.placement.identifier),
            checkpoints.placement.unit,
        ),
        relay_state_task_applying_as_it_stops(
            &checkpoints.runtime,
            state,
            status_record("shipped", 2),
            told_to_stop,
            applying,
        ),
    );
    let writer = checkpoints
        .runtime
        .spawn_materialized_stream_snapshot_task(persistence)
        .expect("a persisting runtime starts the relay's checkpoint writer");
    execution.placement_tasks.insert(
        NodeUnitRef::new(
            NodeRef::new(ModelKind::Relay, &checkpoints.placement.identifier),
            Unit::SINGLE,
        ),
        PlacementTasks {
            checkpoints: vec![writer],
            ..PlacementTasks::default()
        },
    );

    let stopping = nervix_primitives::task::spawn({
        let checkpoints = checkpoints.clone();
        async move {
            let runtime = checkpoints.runtime.clone();
            runtime
                .stop_domain_execution(&domain, execution, runtime.emitter_finish_deadline())
                .await;
            checkpoints.persisted_revision()
        }
    });
    timeout(REACHED_WITHIN, stop_reached)
        .await
        .expect("the domain's stop reaches the relay's state task")
        .expect("the state task reports that the stop reached it");
    let written_while_applying = timeout(HELD_STATE_TASK_WINDOW, async {
        while checkpoints.persisted_revision().is_none() {
            sleep(CHECKPOINT_POLL_INTERVAL).await;
        }
    })
    .await;
    assert!(
        written_while_applying.is_err(),
        "the relay's checkpoint was written while its state task was still applying what it held"
    );

    apply
        .send(())
        .expect("the state task waits for the check to release it");
    let persisted_when_stopped = timeout(REACHED_WITHIN, stopping)
        .await
        .expect("the domain stops once its relay's last checkpoint is written")
        .expect("the stopping task does not panic");
    assert_eq!(
        persisted_when_stopped,
        Some(2),
        "the relay's last checkpoint holds the record its state task applied as it stopped"
    );
}
