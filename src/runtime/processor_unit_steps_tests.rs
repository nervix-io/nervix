//! The heavy lifecycle steps a processor unit runs beside its supervisor loop.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests and Shuttle checks of a unit's two step lanes, of the input of a
//!   branch a step is changing or that a later lifetime of its key replaces, of the branches an
//!   expiry or an eviction selects or passes over, of how a removed branch is told to stop, and of a
//!   stop that finds the unit asking about the branch of a batch.
//! - **Depends on.** The production step owner, the processor dispatch path and the runtime's test
//!   fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_branches::EpochLifetimes;
use nervix_interconnect::{BranchDecisionKind, PartitionReleaseTime};
use nervix_models::{
    ModelKind, ModelName, NodeRef, ParseAsType, PartitionEpochNumber, RelayName,
    ResolvedParametrizerPartitions, WasmStateResetScope,
};
use nervix_primitives::{
    sync::{mpsc, oneshot},
    time::timeout,
};

use super::*;
use crate::{
    runtime::{
        partition_claims::{LocatedKey, UnitPartitionTransition},
        processor_partition_moves::{
            ClaimProgress, HolderKeyRequest, HolderStep, HolderStepStart, ProcessorPartitionMoves,
            ReleasedProcessorBranch, begin_holder_step, finish_forget,
        },
        test_fixtures::{holder_start, inherited_tenant_key, schedule_parametrizer},
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for something that happens at once, so a regression that leaves it waiting
/// fails the test instead of hanging it.
const WAIT: Duration = Duration::from_secs(30);

/// The time the oldest test branch last took input.
fn long_ago() -> Timestamp {
    Timestamp::from_unix_nanos(1_000_000_000)
}

/// The time the newest test branch last took input.
fn just_now() -> Timestamp {
    Timestamp::from_unix_nanos(3_600_000_000_000)
}

/// A moment shortly after [`just_now`], an hour after [`long_ago`].
fn scan_time() -> Timestamp {
    Timestamp::from_unix_nanos(3_600_500_000_000)
}

/// A branch task that takes input until it is told to stop, then ends once the test lets it or no
/// longer holds it. A unit that drops the branch without stopping it ends it too.
struct HeldBranch {
    task: ProcessorBranchTask,
    /// Each batch the branch took, in order.
    took: mpsc::Receiver<RelayRecordBatch>,
    /// Fires when the branch is told to stop, and says how.
    told_to_stop: oneshot::Receiver<ProcessorBranchStopMode>,
    /// Lets the branch end once it was told to stop.
    may_end: oneshot::Sender<()>,
}

fn held_branch() -> HeldBranch {
    let (input, mut input_rx) = mpsc::channel::<Box<ProcessorBranchInput>>(4);
    let (commands, mut command_rx) = mpsc::channel(1);
    let (took_tx, took) = mpsc::channel(4);
    let (stopping, told_to_stop) = oneshot::channel();
    let (may_end, end) = oneshot::channel();
    let task = nervix_primitives::task::spawn(async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Commands come before input, as a branch task serves them.
            nervix_primitives::select! {
                biased;
                command = command_rx.recv() => {
                    let Some(command) = command else {
                        return;
                    };
                    let ProcessorBranchCommand::Stop(mode) = command else {
                        panic!("a test branch is only ever told to stop");
                    };
                    stopping
                        .send(mode)
                        .means_peer_left("test observer of a branch's stop");
                    end.await.discarded(
                        "a stopped test branch ends once the test lets it or no longer holds it",
                    );
                    return;
                }
                input = input_rx.recv() => {
                    let Some(input) = input else {
                        return;
                    };
                    let ProcessorBranchInput { batch, work, .. } = *input;
                    drop(work);
                    took_tx
                        .send(batch)
                        .await
                        .means_peer_left("test observer of a branch's input");
                }
            }
        }
    });
    HeldBranch {
        task: ProcessorBranchTask {
            input,
            commands,
            delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            continued_copy: None,
            claimed: None,
            claim_rest: None,
            claimed_copy: None,
        },
        took,
        told_to_stop,
        may_end,
    }
}

/// A keyed junction fixture without a scheduled parametrizer. These isolated unit-step tests
/// supply batches directly and exercise the local expiry and capacity steps.
fn tenant_junction(max_branches: Option<NonZeroUsize>) -> Arc<BranchTemplate> {
    Arc::new(BranchTemplate {
        parametrizer: None,
        branch_ttl: Some(Duration::from_secs(60)),
        branch_max_branches: max_branches,
        ..junction_branch_template("route_orders", "orders")
    })
}

/// One batch of one row for the branch of `key`, and the quiesce work the unit recorded for it.
fn batch_for(
    runtime: &Runtime,
    domain: &DomainName,
    key: &Option<BranchKey>,
) -> ProcessorBranchInput {
    let (acks, _completion) = AckSet::root();
    acknowledged_batch_for(runtime, domain, key, acks)
}

/// [`batch_for`] with `acks`, through which its source learns what became of it.
fn acknowledged_batch_for(
    runtime: &Runtime,
    domain: &DomainName,
    key: &Option<BranchKey>,
    acks: AckSet,
) -> ProcessorBranchInput {
    let batch = RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        key.clone(),
        test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
        acks,
    )
    .assured("one test row forms a relay batch");
    let counters = runtime.node_quiesce_counters(
        domain,
        NodeRef::new(ModelKind::Junction, named::<ModelName>("route_orders")),
    );
    ProcessorBranchInput {
        relay: named::<RelayName>("orders"),
        batch,
        work: NodeQuiesceWorkGuard::begin(counters),
    }
}

/// A step that never ends while the test runs; dropping its lane's owner ends it.
fn endless_step() -> impl Future<Output = StepDone> + Send + 'static {
    std::future::pending()
}

#[nervix_primitives::test]
async fn each_lane_reports_its_step_once_in_the_order_the_steps_end() {
    let mut steps = UnitSteps::new();
    let (end_checkpoint, checkpoint_ends) = oneshot::channel::<()>();
    let (end_expiry, expiry_ends) = oneshot::channel::<()>();
    let (response, _checkpoint_answer) = oneshot::channel();
    steps.start_unit_step(StepReach::WholeUnit, async move {
        checkpoint_ends
            .await
            .assured("the test ends the checkpoint");
        StepDone::Checkpointed(Checkpointed {
            response,
            visited: Ok(()),
        })
    });
    steps.start_branch_step(StepReach::Branches, async move {
        expiry_ends.await.assured("the test ends the expiry");
        StepDone::Stopped(Stopped {
            cause: LeaveCause::Expired,
            branches: Vec::new(),
        })
    });
    assert!(steps.unit_step_runs() && steps.branch_step_runs());
    assert!(
        steps.pauses_input(),
        "a checkpoint holds the unit's input back"
    );

    end_expiry.send(()).assured("the expiry waits to end");
    let first = timeout(WAIT, steps.next_done())
        .await
        .assured("the expiry that ended is reported at once");
    assert!(
        matches!(first, Some(StepDone::Stopped(_))),
        "the step that ended first is reported first"
    );
    assert!(
        steps.unit_step_runs() && !steps.branch_step_runs(),
        "only the lane whose step ended frees"
    );

    end_checkpoint
        .send(())
        .assured("the checkpoint waits to end");
    let second = timeout(WAIT, steps.next_done())
        .await
        .assured("the checkpoint that ended is reported at once");
    assert!(
        matches!(second, Some(StepDone::Checkpointed(_))),
        "the checkpoint is reported once it ends"
    );
    assert!(steps.is_idle(), "every lane frees once its step reported");
}

#[nervix_primitives::test]
async fn a_reset_step_pauses_no_input_of_its_unit() {
    let mut steps = UnitSteps::new();
    steps.start_unit_step(
        StepReach::Reset(WasmStateResetScope::AllBranches),
        endless_step(),
    );

    assert_eq!(
        steps.reset_scope(),
        Some(WasmStateResetScope::AllBranches),
        "the step names the branches it replaces, whose input waits elsewhere"
    );
    assert!(!steps.pauses_input(), "a reset pauses no input of its unit");
    assert!(
        !steps.visits_whole_unit(),
        "a reset is not a visit of every branch"
    );
}

/// An expiry stops the branch it selected as a step. While the branch stops, input for it waits for
/// the step and never reaches the stopping branch, and input for a branch the expiry left keeps
/// reaching that branch. Once the step ends, its outcome removes the expired branch.
#[nervix_primitives::test]
async fn a_branch_an_expiry_stops_holds_its_input_while_its_sibling_takes_input() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .assured("the fixture installs a running unpaced clock");
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let template = tenant_junction(None);
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    let HeldBranch {
        task: alpha_task,
        took: mut alpha_took,
        told_to_stop: alpha_told_to_stop,
        may_end: alpha_may_end,
    } = held_branch();
    let HeldBranch {
        task: beta_task,
        took: mut beta_took,
        ..
    } = held_branch();
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(
        alpha.clone(),
        long_ago(),
        1,
        ProcessorBranchSlot::Live(alpha_task),
    ));
    drop(instances.insert_restored(
        beta.clone(),
        just_now(),
        2,
        ProcessorBranchSlot::Live(beta_task),
    ));
    let mut steps = UnitSteps::new();

    begin_expiry(
        &context,
        &template,
        scan_time(),
        Duration::from_secs(60),
        &mut instances,
        &mut steps,
    );
    assert!(steps.branch_step_runs(), "the expiry stops alpha as a step");
    timeout(WAIT, alpha_told_to_stop)
        .await
        .assured("the step tells alpha to stop at once")
        .assured("alpha reports being told to stop");

    let (_domain, stop) = watch::channel(false);
    let dispatch = ProcessorNodeDispatchContext {
        runtime_handle: &runtime,
        domain: &domain,
        template: &template,
        domain_clock: &domain_clock,
        course: &course_that_runs_on(),
        saves: &UnitSaves::default(),
        stop: &stop,
        tenure: &staying_unit(),
    };
    let input = batch_for(&runtime, &domain, &beta);
    let dispatched = dispatch_processor_node_input_beside_builds(
        &dispatch,
        &mut instances,
        input.relay,
        input.batch,
        input.work,
    )
    .await;
    assert!(
        matches!(dispatched, DispatchedInput::Done),
        "beta's batch reaches beta while alpha stops"
    );
    let took = timeout(WAIT, beta_took.recv())
        .await
        .assured("beta takes its batch at once")
        .assured("beta keeps running");
    assert_eq!(took.key, beta, "beta takes its own batch");

    let input = batch_for(&runtime, &domain, &alpha);
    let DispatchedInput::Held(HeldInput::Changing(held)) =
        dispatch_processor_node_input_beside_builds(
            &dispatch,
            &mut instances,
            input.relay,
            input.batch,
            input.work,
        )
        .await
    else {
        panic!("alpha's batch waits for the step stopping alpha");
    };
    assert_eq!(
        held.batch.key, alpha,
        "the batch handed back is alpha's own"
    );

    alpha_may_end.send(()).assured("alpha waits to end");
    let Some(StepDone::Stopped(stopped)) = timeout(WAIT, steps.next_done())
        .await
        .assured("the step ends once alpha has ended")
    else {
        panic!("an expiry reports the branches it stopped");
    };
    finish_branch_stops(&context, &template, &mut instances, stopped);
    assert!(
        !instances.contains_key(&alpha),
        "the expired branch leaves once it has stopped"
    );
    assert!(
        instances.get(&beta).assured("beta stays").live().is_some(),
        "the branch the expiry left keeps running"
    );
    assert!(
        alpha_took.recv().await.is_none(),
        "alpha ended without taking the batch held for it"
    );
}

/// The owner of a key's partition began a later lifetime of the key while the unit still runs the
/// key's branch of an earlier one. That branch can have a result left to send, so the unit stops it
/// as a step beside whatever else it answers. The batch of the later lifetime waits for the step,
/// and then begins the branch of its own lifetime.
#[nervix_primitives::test]
async fn a_batch_of_a_keys_next_lifetime_waits_while_the_branch_of_the_earlier_one_stops() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    schedule_parametrizer(&runtime, &domain);
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .assured("the fixture installs a running unpaced clock");
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let acme = string_branch_key("tenant", "acme");
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        acme.clone().map(|key| (key, 2)),
    );
    let template = Arc::new(BranchTemplate {
        parametrizer: Some(named("by_tenant")),
        ..junction_branch_template("route_orders", "orders")
    });
    let HeldBranch {
        task,
        mut took,
        told_to_stop,
        may_end,
    } = held_branch();
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(acme.clone(), just_now(), 1, ProcessorBranchSlot::Live(task)));
    let mut steps = UnitSteps::new();
    // No owner runs here that could answer the unit, so its node's own table tells it the lifetime
    // of a batch, as it tells a unit that is stopping.
    let (_domain, stop) = watch::channel(true);
    let course = course_that_runs_on();
    let dispatch = ProcessorNodeDispatchContext {
        runtime_handle: &runtime,
        domain: &domain,
        template: &template,
        domain_clock: &domain_clock,
        course: &course,
        saves: &UnitSaves::default(),
        stop: &stop,
        tenure: &staying_unit(),
    };

    let input = batch_for(&runtime, &domain, &acme);
    let DispatchedInput::Held(held) = dispatch_processor_node_input_beside_builds(
        &dispatch,
        &mut instances,
        input.relay,
        input.batch,
        input.work,
    )
    .await
    else {
        panic!("the batch waits for the branch of the earlier lifetime to stop");
    };
    assert!(
        matches!(held, HeldInput::Replacing(_)),
        "no step is changing the branch yet"
    );
    let input = held.park(&context, &template, &mut instances, &mut steps);
    assert!(
        steps.branch_step_runs(),
        "the unit stops the branch beside its other work"
    );
    timeout(WAIT, told_to_stop)
        .await
        .assured("the step tells the branch to stop at once")
        .assured("the branch reports being told to stop");

    let DispatchedInput::Held(held) = dispatch_processor_node_input_beside_builds(
        &dispatch,
        &mut instances,
        input.relay,
        input.batch,
        input.work,
    )
    .await
    else {
        panic!("the batch waits as long as the branch is stopping");
    };
    assert!(
        matches!(held, HeldInput::Changing(_)),
        "the step is changing the branch"
    );
    let input = held.park(&context, &template, &mut instances, &mut steps);

    may_end.send(()).assured("the branch waits to end");
    let Some(StepDone::Stopped(stopped)) = timeout(WAIT, steps.next_done())
        .await
        .assured("the step ends once the branch has ended")
    else {
        panic!("the removal of a branch reports that it stopped");
    };
    finish_branch_stops(&context, &template, &mut instances, stopped);
    assert!(
        took.recv().await.is_none(),
        "the earlier lifetime ended without taking the batch"
    );

    let dispatched = dispatch_processor_node_input_beside_builds(
        &dispatch,
        &mut instances,
        input.relay,
        input.batch,
        input.work,
    )
    .await;
    assert!(
        matches!(dispatched, DispatchedInput::Done),
        "nothing holds the batch once the branch has ended"
    );
    assert_eq!(
        instances.incarnation_of(&acme),
        Some(2),
        "the batch began the branch of its own lifetime"
    );
    assert!(
        instances
            .get(&acme)
            .assured("the unit holds the branch the batch began")
            .live()
            .is_some(),
        "the branch of the later lifetime runs"
    );
}

/// A restore continued two windows from copies that were published while their branches ran, and the
/// partition's list names one of the branches. When the partition removes both, that one may send a
/// result it left. The other had ended before its copy was read, so it is told to send nothing, and
/// it counts as lost.
#[nervix_primitives::test]
async fn a_removed_branch_that_no_list_named_is_told_to_send_nothing() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    schedule_parametrizer(&runtime, &domain);
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let template = tenant_junction(None);
    let by_tenant = named("by_tenant");
    let acme = string_branch_key("tenant", "acme");
    let globex = string_branch_key("tenant", "globex");
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &by_tenant,
        Unit::SINGLE,
        named("node-1"),
        acme.clone().map(|key| (key, 1)),
    );
    let mut listed = held_branch();
    let mut unlisted = held_branch();
    let mut instances = ProcessorBranches::new();
    listed.task.continued_copy = Some(ContinuedCopy::window());
    unlisted.task.continued_copy = Some(ContinuedCopy::window());
    for (key, task) in [(&acme, listed.task), (&globex, unlisted.task)] {
        drop(instances.insert_restored(
            key.clone(),
            just_now(),
            1,
            ProcessorBranchSlot::Live(task),
        ));
    }
    let confirmation = ListConfirmation::without_restored_branches();
    let lists = UnitBranchLists::new(&runtime, &domain, &by_tenant, None, &confirmation);
    assert!(
        lists.confirm(&instances),
        "one branch still waits for a list that names it"
    );

    let mut steps = UnitSteps::new();
    let lost = begin_owner_removals(
        &context,
        &template,
        [acme, globex],
        &mut instances,
        &mut steps,
    );
    assert_eq!(lost, 1, "the rows of the copy that no list names are lost");
    let mut told = Vec::new();
    for (told_to_stop, may_end) in [
        (listed.told_to_stop, listed.may_end),
        (unlisted.told_to_stop, unlisted.may_end),
    ] {
        nervix_primitives::task::consume_budget().await;
        let mode = timeout(WAIT, told_to_stop)
            .await
            .assured("the step stops one branch after the other")
            .assured("the branch reports being told to stop");
        told.push(mode);
        may_end.send(()).assured("the branch waits to end");
    }
    assert!(
        matches!(
            told.as_slice(),
            [
                ProcessorBranchStopMode::Evict,
                ProcessorBranchStopMode::Forget
            ]
        ),
        "the listed branch may send what it owes, the other one nothing: {told:?}"
    );
}

/// An expiry passes over a branch another step is changing and a branch a running reset reaches,
/// and stops only the idle branch neither holds.
#[nervix_primitives::test]
async fn an_expiry_passes_over_the_branches_other_steps_hold() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let template = tenant_junction(None);
    let changing = string_branch_key("tenant", "alpha");
    let resetting = string_branch_key("tenant", "beta");
    let idle = string_branch_key("tenant", "gamma");
    let resetting_branch = held_branch();
    let HeldBranch {
        task: idle_task,
        may_end: idle_may_end,
        ..
    } = held_branch();
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(
        changing.clone(),
        long_ago(),
        1,
        ProcessorBranchSlot::Changing { claimed_copy: None },
    ));
    drop(instances.insert_restored(
        resetting.clone(),
        long_ago(),
        2,
        ProcessorBranchSlot::Live(resetting_branch.task),
    ));
    drop(instances.insert_restored(
        idle.clone(),
        long_ago(),
        3,
        ProcessorBranchSlot::Live(idle_task),
    ));
    let mut steps = UnitSteps::new();
    steps.start_unit_step(
        StepReach::Reset(WasmStateResetScope::Branch(
            resetting
                .as_ref()
                .assured("the fixture key is present")
                .fingerprint(),
        )),
        endless_step(),
    );

    begin_expiry(
        &context,
        &template,
        scan_time(),
        Duration::from_secs(60),
        &mut instances,
        &mut steps,
    );
    assert!(
        instances
            .get(&idle)
            .assured("the idle branch stays until it has stopped")
            .is_changing(),
        "the expiry stops the idle branch no other step holds"
    );
    assert!(
        instances
            .get(&resetting)
            .assured("the reset's branch stays")
            .live()
            .is_some(),
        "the expiry passes over the branch the running reset reaches"
    );
    assert!(
        instances
            .get(&changing)
            .assured("the changing branch stays")
            .is_changing(),
        "the expiry passes over the branch another step changes"
    );

    idle_may_end
        .send(())
        .assured("the idle branch waits to end");
    let Some(StepDone::Stopped(stopped)) = timeout(WAIT, steps.next_done())
        .await
        .assured("the expiry ends once its branch has ended")
    else {
        panic!("an expiry reports the branches it stopped");
    };
    assert_eq!(stopped.branches.len(), 1, "the expiry stopped one branch");
    finish_branch_stops(&context, &template, &mut instances, stopped);
    assert!(!instances.contains_key(&idle), "the idle branch expired");
}

/// A unit counts no branch a step is changing toward its branch limit, and an eviction to the limit
/// stops the least recently active branches no step holds.
#[nervix_primitives::test]
async fn an_eviction_counts_and_stops_no_branch_a_step_holds() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let template = tenant_junction(NonZeroUsize::new(2));
    let changing = string_branch_key("tenant", "alpha");
    let oldest = string_branch_key("tenant", "beta");
    let newest = string_branch_key("tenant", "gamma");
    let HeldBranch {
        task: oldest_task,
        may_end: oldest_may_end,
        ..
    } = held_branch();
    let newest_branch = held_branch();
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(
        changing.clone(),
        long_ago(),
        1,
        ProcessorBranchSlot::Changing { claimed_copy: None },
    ));
    drop(instances.insert_restored(
        oldest.clone(),
        long_ago(),
        2,
        ProcessorBranchSlot::Live(oldest_task),
    ));
    assert!(
        !over_branch_limit(&template, &instances),
        "a branch a step changes does not count toward the limit"
    );
    drop(instances.insert_restored(
        newest.clone(),
        just_now(),
        3,
        ProcessorBranchSlot::Live(newest_branch.task),
    ));
    assert!(
        !over_branch_limit(&template, &instances),
        "two running branches fill a limit of two"
    );
    let extra = string_branch_key("tenant", "delta");
    let extra_branch = held_branch();
    drop(instances.insert_restored(
        extra.clone(),
        scan_time(),
        4,
        ProcessorBranchSlot::Live(extra_branch.task),
    ));
    assert!(
        over_branch_limit(&template, &instances),
        "a third running branch takes the unit over its limit"
    );

    let mut steps = UnitSteps::new();
    let max_branches = NonZeroUsize::new(2).assured("two is not zero");
    assert!(
        begin_eviction(
            &context,
            &template,
            max_branches,
            &mut instances,
            &mut steps
        ),
        "a unit over its limit starts an eviction"
    );
    assert!(
        steps.pauses_input(),
        "an eviction holds the unit's input back until it ends"
    );
    assert!(
        instances
            .get(&oldest)
            .assured("the evicted branch stays until it has stopped")
            .is_changing(),
        "the least recently active running branch is evicted"
    );
    assert!(
        !over_branch_limit(&template, &instances),
        "the branch an eviction stops no longer counts"
    );

    oldest_may_end
        .send(())
        .assured("the evicted branch waits to end");
    let Some(StepDone::Stopped(stopped)) = timeout(WAIT, steps.next_done())
        .await
        .assured("the eviction ends once its branch has ended")
    else {
        panic!("an eviction reports the branches it stopped");
    };
    finish_branch_stops(&context, &template, &mut instances, stopped);
    assert!(!instances.contains_key(&oldest), "the evicted branch left");
    assert!(instances.contains_key(&newest) && instances.contains_key(&extra));
}

/// The answer a holding unit gives a claimant's step, a `T` once it took the step.
type HolderAnswer<T> = Result<T, RemoteOperationFailure>;

/// One unit of a tenant junction whose parametrizer grows from four partitions to eight, holding
/// keys for claimants in its transition's first epoch after the initial one, with the runtime and
/// the clock of its domain.
struct Holder {
    context: ProcessorRuntimeContext,
    template: Arc<BranchTemplate>,
    clock: DomainClock,
    transition: UnitPartitionTransition,
}

impl Holder {
    /// Unit 5 of a parametrizer whose count places each key.
    fn new() -> Self {
        Self::of(Unit::partition(5), ResolvedParametrizerPartitions::Direct)
    }

    /// The unit `unit` of a parametrizer whose partitions `partitions` makes from their count.
    fn of(
        unit: Unit,
        partitions: fn(std::num::NonZeroU16) -> ResolvedParametrizerPartitions,
    ) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let clock = runtime
            .bind_domain_clock(&domain)
            .assured("the fixture installs a running unpaced clock");
        let transition = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: RelayPartitioning::of_partitions(partitions(nonzero_ext::nonzero!(8u16))),
            previous: RelayPartitioning::of_partitions(partitions(nonzero_ext::nonzero!(4u16))),
            holding: Default::default(),
            unit,
        };
        let mut template = junction_branch_template("route_orders", "orders");
        template.owner = NodeUnitRef::new(template.owner.node.clone(), unit);
        template.parametrizer = Some(named("by_tenant"));
        template.partition_transition = Some(transition.clone());
        Self {
            context: ProcessorRuntimeContext::new(runtime, domain),
            template: Arc::new(template),
            clock,
            transition,
        }
    }

    /// The moves a holder begins once it restored its branches. The tests that call this look at no
    /// key it publishes, so it registers none.
    fn moves(&self) -> ProcessorPartitionMoves {
        self.moves_of(&mut ProcessorBranches::new())
    }

    /// The moves the holder begins once it restored `restored`.
    fn moves_of(&self, restored: &mut ProcessorBranches) -> ProcessorPartitionMoves {
        // No test reads what the unit's claims report.
        let (commands, _reports) = mpsc::channel(1);
        ProcessorPartitionMoves::begin(
            &self.context.runtime_handle,
            &self.context.domain,
            &self.template,
            self.transition.clone(),
            restored,
            commands,
            4,
        )
    }

    /// A claimant's release of `key` in the holder's transition epoch, and the answer it waits
    /// for.
    fn release(
        &self,
        key: &Option<BranchKey>,
    ) -> (
        HolderKeyRequest,
        oneshot::Receiver<HolderAnswer<PartitionClaimOutcome>>,
    ) {
        self.release_at(key, PartitionReleaseTime::WorkFinished)
    }

    /// The same for a release at `time`.
    fn release_at(
        &self,
        key: &Option<BranchKey>,
        time: PartitionReleaseTime,
    ) -> (
        HolderKeyRequest,
        oneshot::Receiver<HolderAnswer<PartitionClaimOutcome>>,
    ) {
        let (reply, answer) = HolderReply::channel();
        let step = HolderStep::Release { time, reply };
        (self.request(key, step), answer)
    }

    /// A claimant's forget of `key` in the holder's transition epoch, and the answer it waits for.
    fn forget(
        &self,
        key: &Option<BranchKey>,
    ) -> (
        HolderKeyRequest,
        oneshot::Receiver<HolderAnswer<StoredRevision>>,
    ) {
        let (reply, answer) = HolderReply::channel();
        (
            self.request(
                key,
                HolderStep::Forget {
                    confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
                    reply,
                },
            ),
            answer,
        )
    }

    fn request(&self, key: &Option<BranchKey>, step: HolderStep) -> HolderKeyRequest {
        HolderKeyRequest {
            epoch: self.transition.epoch,
            claimant: Unit::partition(5),
            key: key.clone(),
            step,
        }
    }

    fn take(
        &self,
        instances: &mut ProcessorBranches,
        steps: &mut UnitSteps,
        moves: Option<&mut ProcessorPartitionMoves>,
        request: HolderKeyRequest,
    ) -> HolderStepStart {
        begin_holder_step(
            &self.context,
            &self.template,
            instances,
            steps,
            moves,
            &self.clock,
            request,
        )
    }

    /// Takes `request`, which the holder must answer at once, and returns its answer.
    fn answer_at_once<T>(
        &self,
        instances: &mut ProcessorBranches,
        steps: &mut UnitSteps,
        moves: Option<&mut ProcessorPartitionMoves>,
        request: HolderKeyRequest,
        mut answer: oneshot::Receiver<HolderAnswer<T>>,
    ) -> HolderAnswer<T> {
        let started = self.take(instances, steps, moves, request);
        assert!(
            matches!(started, HolderStepStart::Answered),
            "the step needs no branch stopped"
        );
        answer
            .try_recv()
            .assured("an answered step has sent its answer")
    }

    /// Takes a release of `key`, which must wait for a running step, as `why` says.
    fn assert_release_waits(
        &self,
        instances: &mut ProcessorBranches,
        steps: &mut UnitSteps,
        moves: &mut ProcessorPartitionMoves,
        key: &Option<BranchKey>,
        why: &str,
    ) {
        let (request, mut answer) = self.release(key);
        let started = self.take(instances, steps, Some(moves), request);
        assert!(matches!(started, HolderStepStart::Waits(_)), "{why}");
        assert!(
            answer.try_recv().is_err(),
            "a waiting step is not answered yet"
        );
    }

    /// Takes a release of `key` at rest, which never waits: the holder is not ready for it.
    fn assert_refused_at_rest(
        &self,
        instances: &mut ProcessorBranches,
        steps: &mut UnitSteps,
        moves: &mut ProcessorPartitionMoves,
        key: &Option<BranchKey>,
    ) {
        let (request, answer) = self.release_at(key, PartitionReleaseTime::AtRest);
        let refused = self.answer_at_once(instances, steps, Some(moves), request, answer);
        assert!(
            refused.is_err(),
            "a release at rest does not wait for a running step"
        );
    }
}

/// A holder answers at once every step that needs no running branch stopped: a restoring unit and
/// a unit of another epoch are not ready, a key it does not hold is not held, and a released key
/// answers with its released state. A forget of either is taken on the spot, and answered with the
/// wait for a stored list without the key. A step for a key another step is changing, a running key
/// while a step changes single branches, and any key while a checkpoint visits every branch waits
/// for that step. The unit is not ready for a step of a key whose guest state a WASM state reset is
/// replacing, whichever of the reset's steps runs.
#[nervix_primitives::test]
async fn a_holder_answers_at_once_or_waits_for_the_step_that_holds_its_key() {
    let holder = Holder::new();
    let absent = string_branch_key("tenant", "absent");
    let released = string_branch_key("tenant", "released");
    let changing = string_branch_key("tenant", "changing");
    let running = string_branch_key("tenant", "running");
    let running_branch = held_branch();
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(
        released.clone(),
        long_ago(),
        1,
        ProcessorBranchSlot::Released(ReleasedProcessorBranch {
            last_activity: long_ago(),
            incarnation: 1,
            checkpoints: Vec::new(),
            claimed_copy: None,
            start: holder_start(6),
        }),
    ));
    drop(instances.insert_restored(
        changing.clone(),
        long_ago(),
        2,
        ProcessorBranchSlot::Changing { claimed_copy: None },
    ));
    drop(instances.insert_restored(
        running.clone(),
        just_now(),
        3,
        ProcessorBranchSlot::Live(running_branch.task),
    ));
    let mut steps = UnitSteps::new();
    let mut moves = holder.moves();

    let (request, answer) = holder.release(&running);
    let restoring = holder.answer_at_once(&mut instances, &mut steps, None, request, answer);
    assert!(
        restoring.is_err(),
        "a unit still restoring its branches is not ready for a claim"
    );
    let (mut request, answer) = holder.release(&running);
    request.epoch = request.epoch.next();
    let other_epoch = holder.answer_at_once(
        &mut instances,
        &mut steps,
        Some(&mut moves),
        request,
        answer,
    );
    assert!(
        other_epoch.is_err(),
        "a unit in another epoch is not ready for a claim"
    );
    let (request, answer) = holder.release(&absent);
    let not_held = holder.answer_at_once(
        &mut instances,
        &mut steps,
        Some(&mut moves),
        request,
        answer,
    );
    assert!(
        matches!(not_held, Ok(PartitionClaimOutcome::NotHeld)),
        "a key the unit does not hold is not held"
    );
    let (request, answer) = holder.forget(&absent);
    let not_held = holder.answer_at_once(
        &mut instances,
        &mut steps,
        Some(&mut moves),
        request,
        answer,
    );
    assert!(
        not_held.is_ok(),
        "a key the unit does not hold is forgotten already"
    );
    let (request, answer) = holder.release(&released);
    let released_again = holder.answer_at_once(
        &mut instances,
        &mut steps,
        Some(&mut moves),
        request,
        answer,
    );
    let Ok(PartitionClaimOutcome::Released { start, .. }) = released_again else {
        panic!("a released key answers with its released state again");
    };
    assert_eq!(
        start,
        holder_start(6),
        "the released state names the start that released it"
    );
    let (request, answer) = holder.forget(&released);
    let forgotten = holder.answer_at_once(
        &mut instances,
        &mut steps,
        Some(&mut moves),
        request,
        answer,
    );
    assert!(forgotten.is_ok(), "a released key is forgotten on the spot");
    assert!(
        !instances.contains_key(&released),
        "a forgotten key leaves the unit"
    );

    holder.assert_release_waits(
        &mut instances,
        &mut steps,
        &mut moves,
        &changing,
        "a key another step is changing waits for that step",
    );
    holder.assert_refused_at_rest(&mut instances, &mut steps, &mut moves, &changing);
    steps.start_branch_step(StepReach::Branches, endless_step());
    holder.assert_release_waits(
        &mut instances,
        &mut steps,
        &mut moves,
        &running,
        "a running key waits while another step changes single branches",
    );
    let mut steps = UnitSteps::new();
    moves.follow_reset(Some(WasmStateResetScope::AllBranches));
    for replaced in [&running, &changing] {
        let (request, answer) = holder.release(replaced);
        let refused = holder.answer_at_once(
            &mut instances,
            &mut steps,
            Some(&mut moves),
            request,
            answer,
        );
        assert!(
            refused.is_err(),
            "a unit is not ready to release a key whose guest state a reset replaces"
        );
        holder.assert_refused_at_rest(&mut instances, &mut steps, &mut moves, replaced);
    }
    let (request, answer) = holder.release(&absent);
    let not_held = holder.answer_at_once(
        &mut instances,
        &mut steps,
        Some(&mut moves),
        request,
        answer,
    );
    assert!(
        matches!(not_held, Ok(PartitionClaimOutcome::NotHeld)),
        "a key the unit does not hold is not held during a reset either"
    );
    moves.follow_reset(None);
    let mut steps = UnitSteps::new();
    steps.start_unit_step(StepReach::WholeUnit, endless_step());
    holder.assert_release_waits(
        &mut instances,
        &mut steps,
        &mut moves,
        &absent,
        "every key waits while a checkpoint visits every branch",
    );
    holder.assert_refused_at_rest(&mut instances, &mut steps, &mut moves, &absent);
}

/// A claimant's forget of a key whose branch runs here again stops that branch as a step. The key
/// leaves once the branch has stopped, and the forget is answered then.
#[nervix_primitives::test]
async fn a_holder_forgets_a_running_key_once_its_branch_has_stopped() {
    let holder = Holder::new();
    let running = string_branch_key("tenant", "running");
    let HeldBranch {
        task,
        told_to_stop,
        may_end,
        ..
    } = held_branch();
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(
        running.clone(),
        just_now(),
        1,
        ProcessorBranchSlot::Live(task),
    ));
    let mut steps = UnitSteps::new();
    let mut moves = holder.moves();

    let (request, mut answer) = holder.forget(&running);
    let started = holder.take(&mut instances, &mut steps, Some(&mut moves), request);
    assert!(
        matches!(started, HolderStepStart::Started),
        "a running key's forget stops its branch as a step"
    );
    assert!(
        instances
            .get(&running)
            .assured("the key stays until its branch has stopped")
            .is_changing(),
        "the forget changes the key's branch"
    );
    timeout(WAIT, told_to_stop)
        .await
        .assured("the step tells the branch to stop at once")
        .assured("the branch reports being told to stop");
    assert!(
        answer.try_recv().is_err(),
        "the claimant is answered only once the branch has stopped"
    );

    may_end.send(()).assured("the branch waits to end");
    let Some(StepDone::Forgotten(forgotten)) = timeout(WAIT, steps.next_done())
        .await
        .assured("the forget ends once the branch has ended")
    else {
        panic!("a forget reports the key it forgot");
    };
    finish_forget(
        &holder.context,
        &holder.template,
        &mut instances,
        Some(&mut moves),
        forgotten,
    );
    assert!(
        !instances.contains_key(&running),
        "the forgotten key leaves the unit"
    );
    assert!(
        matches!(answer.try_recv(), Ok(Ok(_))),
        "the forget is answered with the wait for a stored list without the key"
    );
}

/// The external partition a key left can still hold older records of it. Once the unit the key left
/// has forgotten the branch that another one took over, such a record begins a new branch of the key
/// there. A claimant that missed the unit's answer asks it to forget the branch once more, and that
/// leaves the new one. It still ends the branch it means: the former one, which a timer's record can
/// have resumed here, and any branch of a key the unit has yet to locate.
#[nervix_primitives::test]
async fn a_late_forget_leaves_the_branch_an_older_record_began_since_the_claim() {
    let before = PartitionEpochNumber::FIRST;
    let epoch = before.next();
    let begun_anew = EpochLifetimes::of(epoch).first();
    let unit = Unit::partition(1);
    let key = |name: &str| inherited_tenant_key(name, 1, epoch);
    let mut instances = ProcessorBranches::new();
    for (name, incarnation, origin) in [
        ("renewed", begun_anew, epoch),
        ("resumed", 1, before),
        ("replaced", 1, before),
        ("unlocated", 1, before),
        ("draining", 2, epoch),
    ] {
        drop(instances.insert_restored(
            Some(inherited_tenant_key(name, 1, origin)),
            just_now(),
            incarnation,
            ProcessorBranchSlot::Live(held_branch().task),
        ));
    }
    let holder = Holder::of(unit, ResolvedParametrizerPartitions::Inherited);
    let install_partition = || {
        holder
            .context
            .runtime_handle
            .install_test_branch_partition_of_epoch(
                &holder.context.domain,
                &named("by_tenant"),
                unit,
                epoch,
                named("node-1"),
            )
    };
    install_partition().replace(
        1,
        [
            (key("renewed"), begun_anew),
            (key("resumed"), 1),
            (key("replaced"), 1),
        ],
    );
    let mut moves = holder.moves_of(&mut instances);
    for name in ["renewed", "resumed", "replaced", "draining"] {
        let located = moves.progress(
            &holder.context,
            &holder.template,
            &mut instances,
            &ListConfirmation::without_restored_branches(),
            ClaimProgress::Located {
                key: key(name),
                result: Ok(Some(LocatedKey::only_in(unit))),
                offer: None,
            },
        );
        assert!(
            located.install.is_none(),
            "the branch of a key found in this unit runs already"
        );
    }

    // The list the node stored last can still name the branch that was taken over. So a forget that
    // leaves the key waits for the next one, like any other.
    let assert_kept = |moves: &mut ProcessorPartitionMoves,
                       instances: &mut ProcessorBranches,
                       name: &str,
                       why: &str| {
        let kept = Some(key(name));
        let (request, answer) = holder.forget(&kept);
        let Ok(stored) = holder.answer_at_once(
            instances,
            &mut UnitSteps::new(),
            Some(moves),
            request,
            answer,
        ) else {
            panic!("a unit in the claimant's epoch takes the forget");
        };
        let slot = instances.get(&kept).assured("the key stays in the unit");
        assert!(slot.live().is_some(), "{why}");
        let mut stored = std::pin::pin!(stored.reached());
        assert_eq!(
            stored.as_mut().now_or_never(),
            None,
            "a crash could still bring back the branch that was taken over"
        );
        let ProcessorRuntimeContext {
            runtime_handle,
            domain,
            ..
        } = &holder.context;
        let revision = instances.version();
        moves.observe_stored_lifecycle(runtime_handle, domain, revision, instances);
        assert_eq!(stored.now_or_never(), Some(true));
    };

    // The partition moved to another owner, and its table has yet to reach this node. Until then
    // nothing says whose branch runs here.
    let partition = install_partition();
    assert_kept(
        &mut moves,
        &mut instances,
        "renewed",
        "a branch stays while the node does not know the table",
    );

    partition.replace(
        1,
        [
            (key("renewed"), begun_anew),
            (key("resumed"), 1),
            (key("replaced"), begun_anew),
            (inherited_tenant_key("unlocated", 1, before), 1),
            (key("draining"), 2),
        ],
    );
    partition.publish(
        2,
        [
            (key("resumed"), 1, BranchDecisionKind::Release),
            (key("draining"), 2, BranchDecisionKind::Drain),
        ],
    );
    assert_kept(
        &mut moves,
        &mut instances,
        "renewed",
        "the partition names the branch that runs here, which began since the claim",
    );
    assert_kept(
        &mut moves,
        &mut instances,
        "draining",
        "the partition has the branch that runs here until everything in motion is through",
    );
    for (name, why) in [
        ("resumed", "its partition gave this very branch away"),
        (
            "replaced",
            "its partition names a later branch than this one",
        ),
        (
            "unlocated",
            "no record has shown yet where the key belongs, here or in its partition",
        ),
    ] {
        let (request, _answer) = holder.forget(&Some(key(name)));
        let started = holder.take(
            &mut instances,
            &mut UnitSteps::new(),
            Some(&mut moves),
            request,
        );
        assert!(
            matches!(started, HolderStepStart::Started),
            "the forget ends the branch: {why}"
        );
    }
}

/// A claimant finds every copy of a key that some unit has, takes one of them and has the other
/// units forget theirs. The partition of one of those units may name the very branch that runs
/// there, for a record that has yet to reach the unit. The branch goes on for that record.
#[nervix_primitives::test]
async fn a_forget_leaves_the_branch_its_own_partition_keeps_before_a_record_of_it_arrives() {
    let before = PartitionEpochNumber::FIRST;
    let epoch = before.next();
    let unit = Unit::partition(1);
    let restored = inherited_tenant_key("kept", 1, before);
    let kept = inherited_tenant_key("kept", 1, epoch);
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(
        Some(restored),
        just_now(),
        1,
        ProcessorBranchSlot::Live(held_branch().task),
    ));
    let holder = Holder::of(unit, ResolvedParametrizerPartitions::Inherited);
    let partition = holder
        .context
        .runtime_handle
        .install_test_branch_partition_of_epoch(
            &holder.context.domain,
            &named("by_tenant"),
            unit,
            epoch,
            named("node-1"),
        );
    partition.replace(1, [(kept.clone(), 1)]);
    let mut moves = holder.moves_of(&mut instances);

    let kept = Some(kept);
    let (request, answer) = holder.forget(&kept);
    let forgotten = holder.answer_at_once(
        &mut instances,
        &mut UnitSteps::new(),
        Some(&mut moves),
        request,
        answer,
    );
    assert!(
        forgotten.is_ok(),
        "a unit in the claimant's epoch takes the forget"
    );
    let slot = instances.get(&kept).assured("the key stays in the unit");
    assert!(
        slot.live().is_some(),
        "the unit's own partition names the branch that runs here"
    );
}

/// The external partition a key left can still hold older records of it. When the key's former
/// partition placed one of them first, the key stays there, and the new partition begins it as
/// another branch. The new partition's unit may ask for the key before the older record has reached
/// this unit. It gets nothing, because the branch that runs here goes on for that record. It still
/// gets every branch its partition took over, and one whose place no record has shown yet.
#[nervix_primitives::test]
async fn a_branch_its_own_partition_keeps_is_released_to_no_claimant() {
    let before = PartitionEpochNumber::FIRST;
    let epoch = before.next();
    let unit = Unit::partition(1);
    let key = |name: &str| inherited_tenant_key(name, 1, epoch);
    let mut instances = ProcessorBranches::new();
    let mut kept_branch = None;
    for name in ["kept", "given_away", "renewed", "unplaced"] {
        let branch = held_branch();
        drop(instances.insert_restored(
            Some(inherited_tenant_key(name, 1, before)),
            just_now(),
            1,
            ProcessorBranchSlot::Live(branch.task),
        ));
        if name == "kept" {
            kept_branch = Some(branch.told_to_stop);
        }
    }
    let holder = Holder::of(unit, ResolvedParametrizerPartitions::Inherited);
    let partition = holder
        .context
        .runtime_handle
        .install_test_branch_partition_of_epoch(
            &holder.context.domain,
            &named("by_tenant"),
            unit,
            epoch,
            named("node-1"),
        );
    partition.replace(
        1,
        [
            (key("kept"), 1),
            (key("given_away"), 1),
            (key("renewed"), 2),
            (inherited_tenant_key("unplaced", 1, before), 1),
        ],
    );
    partition.publish(2, [(key("given_away"), 1, BranchDecisionKind::Release)]);

    let mut moves = holder.moves_of(&mut instances);
    let kept = Some(key("kept"));
    for time in [
        PartitionReleaseTime::WorkFinished,
        PartitionReleaseTime::AtRest,
    ] {
        let (request, mut answer) = holder.release_at(&kept, time);
        let started = holder.take(
            &mut instances,
            &mut UnitSteps::new(),
            Some(&mut moves),
            request,
        );
        assert!(
            matches!(started, HolderStepStart::Answered),
            "the branch goes on here, so nothing stops it"
        );
        let answer = answer
            .try_recv()
            .assured("an answered step has sent its answer");
        assert!(
            matches!(answer, Ok(PartitionClaimOutcome::NotHeld)),
            "the claimant's key is another branch, found {answer:?}"
        );
    }
    let slot = instances.get(&kept).assured("the key stays in the unit");
    assert!(slot.live().is_some(), "the branch goes on running");
    assert!(
        kept_branch
            .assured("the test holds the kept branch")
            .try_recv()
            .is_err(),
        "nobody tells the branch to stop"
    );

    for (name, why) in [
        ("given_away", "its partition gave this branch away"),
        (
            "renewed",
            "its partition names a later branch, so this one belongs elsewhere",
        ),
        ("unplaced", "no record has shown yet where the key belongs"),
    ] {
        let (request, _answer) = holder.release(&Some(key(name)));
        let started = holder.take(
            &mut instances,
            &mut UnitSteps::new(),
            Some(&mut moves),
            request,
        );
        assert!(
            matches!(started, HolderStepStart::Started),
            "the claimant gets the branch: {why}"
        );
    }
}

/// A claimant asks for a branch that stays with this unit while input of its key waits here until
/// the unit has looked the key up. The claimant gets nothing, and what waits runs before any input
/// that comes later.
#[nervix_primitives::test]
async fn input_that_waits_runs_first_in_a_branch_a_claimant_did_not_get() {
    let before = PartitionEpochNumber::FIRST;
    let epoch = before.next();
    let unit = Unit::partition(1);
    let restored = inherited_tenant_key("kept", 1, before);
    let kept = inherited_tenant_key("kept", 1, epoch);
    let mut instances = ProcessorBranches::new();
    drop(instances.insert_restored(
        Some(restored),
        just_now(),
        1,
        ProcessorBranchSlot::Live(held_branch().task),
    ));
    let holder = Holder::of(unit, ResolvedParametrizerPartitions::Inherited);
    let runtime = &holder.context.runtime_handle;
    let domain = &holder.context.domain;
    let partition = runtime.install_test_branch_partition_of_epoch(
        domain,
        &named("by_tenant"),
        unit,
        epoch,
        named("node-1"),
    );
    partition.replace(1, [(kept.clone(), 1)]);
    let mut moves = holder.moves_of(&mut instances);
    let branch = Some(kept.clone());
    let runs = |moves: &mut ProcessorPartitionMoves, instances: &ProcessorBranches| {
        let input = batch_for(runtime, domain, &branch);
        moves
            .admit(runtime, domain, &holder.template, instances, input)
            .is_some()
    };

    assert!(
        !runs(&mut moves, &instances),
        "the first input waits until the unit knows where its key lies"
    );
    let (request, answer) = holder.release(&branch);
    let released = holder.answer_at_once(
        &mut instances,
        &mut UnitSteps::new(),
        Some(&mut moves),
        request,
        answer,
    );
    assert!(
        matches!(released, Ok(PartitionClaimOutcome::NotHeld)),
        "the claimant's key is another branch, found {released:?}"
    );
    assert!(
        !runs(&mut moves, &instances),
        "a further input waits behind the first one"
    );

    let located = moves.progress(
        &holder.context,
        &holder.template,
        &mut instances,
        &ListConfirmation::without_restored_branches(),
        ClaimProgress::Located {
            key: kept,
            result: Ok(Some(LocatedKey::only_in(unit))),
            offer: None,
        },
    );
    assert_eq!(located.released.len(), 2);
    assert!(
        runs(&mut moves, &instances),
        "input runs at once in a branch that has settled here"
    );
    assert!(!moves.is_full(), "nothing waits in the unit any more");
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use super::*;
    use crate::runtime_ack::AckOutcome;

    /// The loop hands a branch an expiry stops to the expiry's step and goes on dispatching input
    /// while the step stops that branch. Whenever the branch ends relative to that input, it takes
    /// nothing once the step began, its sibling takes its own batch, the batch for the stopping
    /// branch is handed back to wait for the step, and the step's outcome removes the branch once
    /// it has ended.
    #[test]
    fn shuttle_a_branch_handed_to_a_step_takes_no_input_while_its_sibling_does() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                let runtime = Runtime::default();
                let domain = domain("default");
                install_unpaced_test_domain(&runtime, &domain);
                let domain_clock = runtime
                    .bind_domain_clock(&domain)
                    .assured("the fixture installs a running unpaced clock");
                let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
                let template = tenant_junction(None);
                let alpha = string_branch_key("tenant", "alpha");
                let beta = string_branch_key("tenant", "beta");
                let HeldBranch {
                    task: alpha_task,
                    took: mut alpha_took,
                    told_to_stop: _alpha_told_to_stop,
                    may_end: alpha_may_end,
                } = held_branch();
                let HeldBranch {
                    task: beta_task,
                    took: mut beta_took,
                    told_to_stop: _beta_told_to_stop,
                    may_end: _beta_may_end,
                } = held_branch();
                let mut instances = ProcessorBranches::new();
                drop(instances.insert_restored(
                    alpha.clone(),
                    long_ago(),
                    1,
                    ProcessorBranchSlot::Live(alpha_task),
                ));
                drop(instances.insert_restored(
                    beta.clone(),
                    just_now(),
                    2,
                    ProcessorBranchSlot::Live(beta_task),
                ));
                let mut steps = UnitSteps::new();
                begin_expiry(
                    &context,
                    &template,
                    scan_time(),
                    Duration::from_secs(60),
                    &mut instances,
                    &mut steps,
                );
                // Alpha may end at any point relative to the loop's dispatches.
                let ending = nervix_primitives::task::spawn(async move {
                    alpha_may_end
                        .send(())
                        .means_peer_left("a stopped test branch that already ended");
                });

                let (_domain, stop) = watch::channel(false);
                let dispatch = ProcessorNodeDispatchContext {
                    runtime_handle: &runtime,
                    domain: &domain,
                    template: &template,
                    domain_clock: &domain_clock,
                    course: &course_that_runs_on(),
                    saves: &UnitSaves::default(),
                    stop: &stop,
                    tenure: &staying_unit(),
                };
                let input = batch_for(&runtime, &domain, &beta);
                let dispatched = dispatch_processor_node_input_beside_builds(
                    &dispatch,
                    &mut instances,
                    input.relay,
                    input.batch,
                    input.work,
                )
                .await;
                assert!(
                    matches!(dispatched, DispatchedInput::Done),
                    "beta's batch reaches beta while alpha stops"
                );
                let input = batch_for(&runtime, &domain, &alpha);
                let DispatchedInput::Held(HeldInput::Changing(held)) =
                    dispatch_processor_node_input_beside_builds(
                        &dispatch,
                        &mut instances,
                        input.relay,
                        input.batch,
                        input.work,
                    )
                    .await
                else {
                    panic!("alpha's batch waits for the step stopping alpha");
                };
                let took = beta_took
                    .recv()
                    .await
                    .assured("beta keeps running and takes its batch");
                assert_eq!(took.key, beta, "beta takes its own batch");

                ending
                    .await
                    .assured("a panicking check task fails its Shuttle execution");
                let Some(StepDone::Stopped(stopped)) = steps.next_done().await else {
                    panic!("an expiry reports the branches it stopped");
                };
                assert_eq!(stopped.branches.len(), 1, "the expiry stopped alpha alone");
                finish_branch_stops(&context, &template, &mut instances, stopped);
                assert!(
                    !instances.contains_key(&alpha),
                    "alpha leaves once it has stopped"
                );
                assert!(
                    alpha_took.recv().await.is_none(),
                    "alpha ended without taking the batch held for it"
                );
                assert_eq!(held.batch.key, alpha, "the held batch is alpha's own");
            });
        });
    }

    /// A teardown takes the domain's plan from the node and then tells the unit to stop, while the
    /// unit asks who owns the branch of a batch. Every question fails in this model, which has no
    /// owner to ask, and the pause before the next one ends at once, so a unit that missed the stop
    /// would ask without end, which the check's step limit reports. Wherever the stop finds the
    /// question, the unit runs a batch whose branch its node's table names and refuses one whose
    /// branch it does not name.
    #[test]
    fn shuttle_a_stop_ends_a_units_question_about_a_branch_wherever_it_waits() {
        use nervix_model_harness::shuttle::{check_pct, check_random};

        const PCT_DEPTH: usize = 3;
        const PCT_ITERATIONS: usize = 1_000;
        const RANDOM_ITERATIONS: usize = 1_000;

        for tenant in ["acme", "globex"] {
            // The raced teardown starts after a random number of turns, which a depth-first search
            // refuses, so random and PCT schedules explore the race.
            let race =
                move || shuttle::future::block_on(a_teardown_racing_a_units_question(tenant));
            check_random(race, RANDOM_ITERATIONS);
            check_pct(race, PCT_ITERATIONS, PCT_DEPTH);
        }
    }

    async fn a_teardown_racing_a_units_question(tenant: &str) {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        schedule_parametrizer(&runtime, &domain);
        let domain_clock = runtime
            .bind_domain_clock(&domain)
            .assured("the fixture installs a running unpaced clock");
        let acme = string_branch_key("tenant", "acme");
        let _partition = runtime.install_test_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            named("node-1"),
            acme.clone().map(|key| (key, 1)),
        );
        let template = Arc::new(BranchTemplate {
            parametrizer: Some(named("by_tenant")),
            ..junction_branch_template("route_orders", "orders")
        });
        let HeldBranch {
            task,
            mut took,
            told_to_stop: _told_to_stop,
            may_end: _may_end,
        } = held_branch();
        let mut instances = ProcessorBranches::new();
        drop(instances.insert_restored(
            acme.clone(),
            just_now(),
            1,
            ProcessorBranchSlot::Live(task),
        ));

        let (stopping, stop) = watch::channel(false);
        let teardown = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            let domain = domain.clone();
            async move {
                crate::runtime::test_fixtures::let_the_raced_work_go_on().await;
                drop(runtime.inner.executions.remove(&domain));
                stopping.send_replace(true);
                // A teardown keeps its signal until the units it waits for have ended.
                stopping
            }
        });
        let key = string_branch_key("tenant", tenant);
        let (acks, completion) = AckSet::root();
        let input = acknowledged_batch_for(&runtime, &domain, &key, acks);
        let dispatched = dispatch_processor_node_input_beside_builds(
            &ProcessorNodeDispatchContext {
                runtime_handle: &runtime,
                domain: &domain,
                template: &template,
                domain_clock: &domain_clock,
                course: &course_that_runs_on(),
                saves: &UnitSaves::default(),
                stop: &stop,
                tenure: &staying_unit(),
            },
            &mut instances,
            input.relay,
            input.batch,
            input.work,
        )
        .await;

        assert!(
            matches!(dispatched, DispatchedInput::Done),
            "the unit is done with the batch once it was told to stop"
        );
        let _stopping = teardown
            .await
            .assured("a panicking check task fails its Shuttle execution");
        if key == acme {
            let batch = took
                .recv()
                .await
                .assured("the branch the node's table names takes its batch");
            assert_eq!(batch.key, key, "the branch takes its own batch");
        } else {
            assert!(
                matches!(completion.wait().await, AckOutcome::NoAck(_)),
                "the source of a batch whose branch the table does not name sends it again"
            );
        }
    }

    /// The supervisor waits for its steps in a select beside its other events, and drops that wait
    /// whenever another event wins. Whenever each step ends relative to those events, every step a
    /// unit started is reported exactly once, by the lane it ran in, and the unit is idle only once
    /// both have reported.
    #[test]
    fn shuttle_a_steps_outcome_survives_every_dropped_wait_and_is_reported_once() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                let mut steps = UnitSteps::new();
                let (response, _checkpoint_answer) = oneshot::channel();
                steps.start_unit_step(StepReach::WholeUnit, async move {
                    nervix_primitives::task::consume_budget().await;
                    StepDone::Checkpointed(Checkpointed {
                        response,
                        visited: Ok(()),
                    })
                });
                steps.start_branch_step(StepReach::Branches, async {
                    StepDone::Stopped(Stopped {
                        cause: LeaveCause::Expired,
                        branches: Vec::new(),
                    })
                });
                let (events, mut event_rx) = mpsc::channel::<()>(1);
                let sender = nervix_primitives::task::spawn(async move {
                    for _ in 0..3 {
                        if events.send(()).await.is_err() {
                            return;
                        }
                    }
                });
                let mut checkpointed = 0_u32;
                let mut stopped = 0_u32;
                // The loop stops waiting for events once their sender has gone, so it never spins
                // on a closed channel while a step still has to run.
                let mut events_open = true;
                while !steps.is_idle() {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::select! {
                        biased;
                        done = steps.next_done() => match done {
                            Some(StepDone::Checkpointed(_)) => {
                                assert!(
                                    !steps.unit_step_runs(),
                                    "the checkpoint's lane frees as it reports"
                                );
                                checkpointed += 1;
                            }
                            Some(StepDone::Stopped(_)) => {
                                assert!(
                                    !steps.branch_step_runs(),
                                    "the expiry's lane frees as it reports"
                                );
                                stopped += 1;
                            }
                            Some(_) | None => panic!("only the two started steps end"),
                        },
                        event = event_rx.recv(), if events_open => events_open = event.is_some(),
                    }
                }
                assert_eq!(
                    (checkpointed, stopped),
                    (1, 1),
                    "each step is reported exactly once"
                );
                drop(event_rx);
                sender
                    .await
                    .assured("a panicking check task fails its Shuttle execution");
            });
        });
    }
}
