//! Layer: test harness.
//! Owns: processor branch reset, dispatch and handoff lifecycle regressions.
//! Depends on: the production branch supervisor and bounded test fixtures.
//! Must not know: external connectors, sessions or product configuration policy.

use std::time::Duration;

use ahash::HashMap;
use nervix_interconnect::BranchTableEntryWire;
use nervix_models::{
    CommandExecutionReference, CreateSchema, ModelKind, ModelName, NodeRef, ParseAsType,
    PartitionEpochNumber, RelayName, SchemaField,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc, watch,
    },
    time::timeout,
};
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime::{
        correlator_state::cases::{Correlator, SETTLE_ORDERS},
        parametrizer_partition::{BranchTableView, tenant_order},
        partition_claims::UnitPartitionTransition,
        processor_wasm_state_reset::processor_reset_targets,
        scheduled_node::ScheduledNodeHandoffError,
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, compile_schema, test_runtime_row},
};

fn reset_target_template(entity_kind: ModelKind, parametrized: bool) -> BranchTemplate {
    BranchTemplate {
        revision: ProcessorPlanRevision::new(),
        owner: NodeUnitRef::new(
            NodeRef::new(entity_kind, named::<ModelName>("counting_guest")),
            Unit::SINGLE,
        ),
        root_relay: named("counted_input_events"),
        parametrizer: parametrized.then(|| named("by_tenant")),
        branch_ttl: None,
        branch_max_branches: None,
        relays: HashMap::default(),
        processors: HashMap::default(),
        wasm_state_reset: None,
        partition_transition: None,
    }
}

/// The keys of the branches a reset of `scope` reaches in the unit that holds `instances`.
fn reset_target_keys(
    processor: &ModelName,
    template: &BranchTemplate,
    instances: &ProcessorBranches,
    scope: WasmStateResetScope,
    branch_key: Option<BranchKey>,
    published_view: Option<&BranchTableView>,
) -> error_stack::Result<Vec<Option<BranchKey>>, WasmStateResetRuntimeError> {
    let targets = processor_reset_targets(
        processor,
        template,
        instances,
        scope,
        branch_key,
        published_view,
    )?;
    Ok(targets.into_iter().map(|target| target.key).collect())
}

#[test]
fn reset_target_keys_enforce_processor_kind_parametrization_and_fingerprint() {
    let processor = named::<ModelName>("counting_guest");
    let instances = BranchRegistry::new();
    let alpha =
        string_branch_key("tenant", "alpha").expect("the fixture branch key must be present");
    let alpha_scope = WasmStateResetScope::Branch(alpha.fingerprint());

    let not_wasm = reset_target_template(ModelKind::Deduplicator, false);
    let error = reset_target_keys(
        &processor,
        &not_wasm,
        &instances,
        WasmStateResetScope::Unparametrized,
        None,
        None,
    )
    .expect_err("a non-WASM processor cannot accept a WASM state reset");
    assert!(matches!(
        error.current_context(),
        WasmStateResetRuntimeError::NotWasmProcessor { .. }
    ));

    let unparametrized = reset_target_template(ModelKind::WasmProcessor, false);
    let targets = reset_target_keys(
        &processor,
        &unparametrized,
        &instances,
        WasmStateResetScope::Unparametrized,
        None,
        None,
    )
    .expect("an unparametrized reset must select the singleton instance");
    assert_eq!(targets, vec![None]);

    let parametrized = reset_target_template(ModelKind::WasmProcessor, true);
    let targets = reset_target_keys(
        &processor,
        &parametrized,
        &instances,
        alpha_scope,
        None,
        None,
    )
    .expect("an unpublished reset selects only the processor's active branches");
    assert!(targets.is_empty());

    let beta = string_branch_key("tenant", "beta").expect("the fixture branch key must be present");
    let owner_view = BranchTableView::replace_from_wire(
        tenant_order(),
        named("node-1"),
        1,
        vec![
            BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(alpha.clone())),
                incarnation: 1,
                draining: false,
            },
            BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(beta.clone())),
                incarnation: 2,
                draining: true,
            },
        ],
    )
    .expect("the owner view must decode its two branch keys");
    let targets = reset_target_keys(
        &processor,
        &parametrized,
        &instances,
        alpha_scope,
        None,
        Some(&owner_view),
    )
    .expect("a published reset recovers its key from the owner when the local branch is absent");
    assert_eq!(targets, vec![Some(alpha.clone())]);
    let targets = reset_target_keys(
        &processor,
        &parametrized,
        &instances,
        WasmStateResetScope::AllBranches,
        None,
        Some(&owner_view),
    )
    .expect("a published all-branches reset follows the owner's live branches");
    assert_eq!(targets, vec![Some(alpha.clone())]);

    let error = reset_target_keys(
        &processor,
        &parametrized,
        &instances,
        alpha_scope,
        Some(beta),
        Some(&owner_view),
    )
    .expect_err("branch key fields must match the selected branch fingerprint");
    assert!(matches!(
        error.current_context(),
        WasmStateResetRuntimeError::InvalidScope { .. }
    ));
}

/// The names of the branches a reset selected.
fn selected(targets: Vec<Option<BranchKey>>) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for key in targets {
        let key = key.expect("the fixture's branches have keys");
        names.insert(key.as_str().to_string());
    }
    names
}

/// While `by_tenant` goes from four partitions to eight, `beta` and `zeta` move from partition 1 to
/// partition 5, and `gamma` stays in partition 1. A reset reaches each key where it is held: in the
/// unit that still holds a moving key, and in the unit it moves to only once that unit claimed it.
/// The reset that claims it later would otherwise begin a lifetime beside the one that moves.
#[test]
fn a_reset_reaches_a_moving_key_in_the_unit_that_holds_it() {
    let processor = named::<ModelName>("counting_guest");
    let [beta, gamma, zeta] = ["beta", "gamma", "zeta"].map(|name| {
        string_branch_key("tenant", name).expect("the fixture branch key must be present")
    });
    let names = |keys: &[&BranchKey]| {
        keys.iter()
            .map(|key| key.as_str().to_string())
            .collect::<BTreeSet<_>>()
    };
    let unit_template = |unit| {
        let mut template = reset_target_template(ModelKind::WasmProcessor, true);
        template.owner = NodeUnitRef::new(template.owner.node.clone(), unit);
        let partitions =
            |count| RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(count));
        template.partition_transition = Some(UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: partitions(nonzero!(8u16)),
            previous: partitions(nonzero!(4u16)),
            holding: Default::default(),
            unit,
        });
        template
    };
    let holding = |keys: &[&BranchKey]| {
        let mut instances = ProcessorBranches::new();
        for key in keys {
            instances.insert_restored(
                Some((*key).clone()),
                Timestamp::from_unix_nanos(1_000),
                1,
                ProcessorBranchSlot::Changing { claimed_copy: None },
            );
        }
        instances
    };
    let naming = |keys: &[&BranchKey]| {
        let mut entries = Vec::new();
        for key in keys {
            entries.push(BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some((*key).clone())),
                incarnation: 1,
                draining: false,
            });
        }
        BranchTableView::replace_from_wire(tenant_order(), named("node-1"), 1, entries)
            .expect("the owner view must decode its branch keys")
    };
    let select =
        |template: &BranchTemplate, held: &[&BranchKey], view: Option<&BranchTableView>| {
            let targets = reset_target_keys(
                &processor,
                template,
                &holding(held),
                WasmStateResetScope::AllBranches,
                None,
                view,
            )
            .expect("a reset of every branch selects the unit's branches");
            selected(targets)
        };

    let holder = unit_template(Unit::partition(1));
    let holders_table = naming(&[&gamma]);
    for view in [None, Some(&holders_table)] {
        assert_eq!(
            select(&holder, &[&beta, &gamma], view),
            names(&[&beta, &gamma]),
            "the holder resets the key it still holds for partition 5"
        );
    }
    assert_eq!(
        select(&holder, &[], Some(&holders_table)),
        names(&[&gamma]),
        "a key both counts place in the unit begins there"
    );

    let mut claimant = unit_template(Unit::partition(5));
    let claimants_table = naming(&[&beta, &zeta]);
    assert_eq!(
        select(&claimant, &[&zeta], Some(&claimants_table)),
        names(&[&zeta]),
        "the claimant leaves out the key that may still lie in partition 1"
    );
    claimant.partition_transition = None;
    assert_eq!(
        select(&claimant, &[], Some(&claimants_table)),
        names(&[&beta, &zeta]),
        "after the transition every key of the table begins here"
    );
}

#[test]
fn reset_completion_rejects_a_different_fence_or_preparation() {
    let processor = named::<ModelName>("counting_guest");
    let request = CommandExecutionReference::parse("reset-alpha")
        .expect("the fixture reset reference must be valid");
    let other = CommandExecutionReference::parse("reset-beta")
        .expect("the fixture reset reference must be valid");
    let mut ready = nervix_models::WasmStateReset::publishing(
        request.clone(),
        WasmStateResetScope::Unparametrized,
        nervix_models::WasmStateResetReason::Operator,
    );
    ready.mark_ready();

    let mut fence = Some(nervix_models::WasmStateReset::publishing(
        other.clone(),
        WasmStateResetScope::Unparametrized,
        nervix_models::WasmStateResetReason::Operator,
    ));
    let mut prepared = None;
    let mut instances = ProcessorBranches::new();
    let error = complete_processor_wasm_state_reset(
        &processor,
        &mut instances,
        &ready,
        &mut fence,
        &mut prepared,
    )
    .expect_err("a ready revision cannot clear another request's fence");
    assert!(matches!(
        error.current_context(),
        WasmStateResetRuntimeError::RequestConflict { .. }
    ));

    fence = Some(nervix_models::WasmStateReset::publishing(
        request.clone(),
        WasmStateResetScope::Unparametrized,
        nervix_models::WasmStateResetReason::Operator,
    ));
    prepared = Some(PreparedWasmStateReset {
        request: other,
        scope: WasmStateResetScope::Unparametrized,
        published: true,
        unstarted: VecDeque::new(),
        committed: true,
    });
    let error = complete_processor_wasm_state_reset(
        &processor,
        &mut instances,
        &ready,
        &mut fence,
        &mut prepared,
    )
    .expect_err("a ready revision cannot clear another request's preparation");
    assert!(matches!(
        error.current_context(),
        WasmStateResetRuntimeError::RequestConflict { .. }
    ));
}

/// A processor task ended before it stopped its branches, as an enforced stop ends one, drops
/// the handles of every branch it still holds. Each of those branches ends with its handle, so
/// none keeps running, holding the node's state store or settling acknowledgements, after the
/// processor that owned it is gone.
#[nervix_primitives::test]
async fn a_branch_task_ends_with_the_handle_its_processor_task_holds() {
    let (ended_tx, ended_rx) = nervix_primitives::sync::oneshot::channel::<()>();
    let (input, _input_rx) = mpsc::channel(1);
    let (commands, _command_rx) = mpsc::channel(1);
    let task = nervix_primitives::task::spawn(async move {
        let _ended = ended_tx;
        std::future::pending::<()>().await;
    });
    let entry = ProcessorBranchTask {
        input,
        commands,
        delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
        task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
        continued_copy: None,
        claimed: None,
        claimed_copy: None,
    };

    drop(entry);

    let ended = timeout(Duration::from_secs(5), ended_rx).await;
    assert!(
        ended.is_ok(),
        "a branch task kept running after the handle its processor task held was dropped"
    );
}

/// Start at the execution boundary of an accepted batch. The real branch task handle owns
/// the real accepted CPU future; graph evaluation before that boundary is outside this check.
async fn waiting_branch_task_for_test(
    executor: &Executor,
) -> (ProcessorBranchTask, oneshot::Receiver<()>) {
    let (input, input_rx) = mpsc::channel(1);
    let (commands, command_rx) = mpsc::channel(1);
    let (ready, is_ready) = oneshot::channel();
    let (ended, has_ended) = oneshot::channel::<()>();
    let executor = executor.clone();
    let task = nervix_primitives::task::spawn(async move {
        let _input_rx = input_rx;
        let _command_rx = command_rx;
        let _ended = ended;
        let charge = executor
            .try_reserve(nervix_execution::DataKind::Completion, 1)
            .assured("the test's accepted job has one byte of working memory");
        let mut run = Box::pin(executor.run_behind(
            nervix_execution::CpuSemaphore::DataPath,
            charge,
            |_, _| (),
        ));
        assert!(futures_util::poll!(run.as_mut()).is_pending());
        ready
            .send(())
            .assured("the check waits for the full-queue admission");
        run.await.assured("a released accepted job runs");
    });
    is_ready
        .await
        .assured("the real CPU future reaches its full-queue wait");
    (
        ProcessorBranchTask {
            input,
            commands,
            delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            continued_copy: None,
            claimed: None,
            claimed_copy: None,
        },
        has_ended,
    )
}

/// A planned stop, an eviction here, waits for the accepted work its branch holds, however long the
/// branch waits for a worker: it costs the stop latency and never cuts the work.
#[nervix_primitives::test]
async fn a_planned_stop_waits_for_the_accepted_work_its_branch_holds() {
    let executor = single_worker_executor();
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    let (entry, ended) = waiting_branch_task_for_test(&executor).await;
    let (response, _answer) = oneshot::channel();
    entry
        .commands
        .try_send(ProcessorBranchCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::BackupCut,
            response,
        })
        .assured("one pending checkpoint fills the branch's command queue");
    let accepted = domain("accepted");
    let stopping = stop_processor_branch_task(
        &accepted,
        named::<ModelName>("node"),
        &None,
        &entry,
        ProcessorBranchStopMode::Evict,
        TaskStopWait::Finish {
            report_after: Duration::from_millis(50),
        },
    );
    tokio::pin!(stopping);
    assert!(
        timeout(Duration::from_millis(500), &mut stopping)
            .await
            .is_err(),
        "a planned stop waits past its report threshold for the work its branch holds"
    );
    filled.release().await;
    timeout(Duration::from_secs(5), stopping)
        .await
        .expect("the stop ends once its branch finished the accepted work");
    ended
        .await
        .expect_err("the branch ended on its own, dropping its completion guard");
    assert_eq!(executor.snapshot().data_path.waiting, 0);
}

/// An enforced stop ends a branch at once, also a branch that waits for a worker with its command
/// queue full: it sends the branch no command and takes nothing from it, and nothing the branch
/// held stays charged.
#[nervix_primitives::test]
async fn an_enforced_stop_ends_a_waiting_branch_with_a_full_command_queue_at_once() {
    let executor = single_worker_executor();
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuSemaphore::DataPath).await;
    let (entry, ended) = waiting_branch_task_for_test(&executor).await;
    let (response, _answer) = oneshot::channel();
    entry
        .commands
        .try_send(ProcessorBranchCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::BackupCut,
            response,
        })
        .assured("one pending checkpoint fills the branch's command queue");
    timeout(
        Duration::from_secs(5),
        stop_processor_branch_task(
            &domain("accepted"),
            named::<ModelName>("node"),
            &None,
            &entry,
            ProcessorBranchStopMode::Evict,
            TaskStopWait::Now,
        ),
    )
    .await
    .expect("an enforced stop ends the branch without waiting for its full command queue");
    assert!(
        entry.task.lock().is_none(),
        "the stop took the branch's task"
    );
    ended
        .await
        .expect_err("ending the task drops its unsent completion guard");
    assert_eq!(executor.snapshot().data.total_bytes, 0);
    filled.release().await;
    assert_eq!(executor.snapshot().data_path.waiting, 0);
}

#[cfg(feature = "shuttle")]
mod accepted_work_shuttle {
    use super::*;

    #[derive(Clone, Copy)]
    enum End {
        EnforcedStop,
        TtlEviction,
        MaxBranchesEviction,
    }

    /// The CPU future and branch task handle are production owners. Ending the registry
    /// races the worker-place wake, including transfer to an already admitted job. The
    /// ordinary stop test separately proves an enforced stop ends the branch without its command
    /// queue; here an enforced stop ends the owner, which drops the registry, as a parent task's
    /// abort does.
    #[test]
    fn shuttle_accepted_branch_wait_cancellation_races_worker_room_and_eviction() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            shuttle::future::block_on(async {
                for end in [
                    End::EnforcedStop,
                    End::TtlEviction,
                    End::MaxBranchesEviction,
                ] {
                    nervix_primitives::task::consume_budget().await;
                    let executor = single_worker_executor();
                    let filled = FilledCpuPlace::fill_with_bulk_charge(
                        &executor,
                        nervix_execution::CpuSemaphore::DataPath,
                    )
                    .await;
                    let (entry, ended) = waiting_branch_task_for_test(&executor).await;
                    assert_eq!(executor.snapshot().data.total_bytes, 1);
                    let mut instances = ProcessorBranches::new();
                    let at = Timestamp::from_unix_nanos(0);
                    drop(instances.insert_restored(None, at, 1, ProcessorBranchSlot::Live(entry)));
                    let ending = nervix_primitives::task::spawn(async move {
                        match end {
                            End::EnforcedStop => drop(instances),
                            End::TtlEviction => {
                                let expired = instances.expire(
                                    Timestamp::from_unix_nanos(1_000_000_000),
                                    Duration::from_secs(1),
                                );
                                assert_eq!(expired.len(), 1);
                                drop(expired);
                            }
                            End::MaxBranchesEviction => {
                                let successor = string_branch_key("tenant", "successor");
                                drop(instances.insert_restored(successor, at, 2,
                                    ProcessorBranchSlot::Released(crate::runtime::processor_partition_moves::ReleasedProcessorBranch {
                                        last_activity: at, incarnation: 2, checkpoints: Vec::new(),
                                        claimed_copy: None,
                                        start: holder_start(1),
                                    })));
                                let evicted =
                                    instances.evict_lru_to_capacity(std::num::NonZeroUsize::MIN);
                                assert_eq!(evicted.len(), 1);
                                assert!(evicted[0].0.is_none(), "the oldest branch is evicted");
                                drop(evicted);
                            }
                        }
                    });
                    let releasing = nervix_primitives::task::spawn(filled.release());
                    ending
                        .await
                        .assured("the real registry ends or evicts its branch");
                    releasing.await.assured("the held permit is released");
                    ended
                        .await
                        .expect_err("the branch body ends and drops its completion guard");
                    // A later requester must obtain the returned place; a counter alone
                    // would miss a semaphore permit stranded by a cancelled queue waiter.
                    let probe = executor
                        .try_reserve(nervix_execution::DataKind::Completion, 1)
                        .assured("the probe's one-byte charge fits");
                    executor
                        .run_behind(nervix_execution::CpuSemaphore::DataPath, probe, |_, _| ())
                        .await
                        .assured("ending the branch withdraws its actual waiting job");
                    let snapshot = executor.snapshot();
                    assert_eq!(snapshot.data.total_bytes, 0);
                    assert_eq!(snapshot.bulk_memory.reserved_bytes, 0);
                    assert_eq!(snapshot.data_path.running, 0);
                    assert_eq!(snapshot.data_path.waiting, 0);
                    // The branch may be withdrawn after it was granted a permit but before it ran.
                    assert!((3..=4).contains(&snapshot.data_path.admitted));
                    assert!((3..=4).contains(&snapshot.data_path.completed));
                    assert!(snapshot.data_path.completed <= snapshot.data_path.admitted);
                    assert!(snapshot.data_path.admitted - snapshot.data_path.completed <= 1);
                }
            });
        });
    }
}

#[cfg(feature = "shuttle")]
mod set_aside_input_shuttle {
    use nervix_interconnect::{RemoteOperationFailure, RemoteOperationSubject};

    use super::*;
    use crate::runtime::parametrizer_partition::{BranchOwnershipError, PartitionMove};

    #[derive(Clone, Copy)]
    enum End {
        StopWithTheDomain,
        HandoverOrDrop,
    }

    /// A unit sets a batch aside while a planned move keeps the owner of its partition from
    /// deciding, and it ends only once it is done with that batch. The operation that ends the unit
    /// can be what keeps the move from ending on this node. So the unit takes the batch back once
    /// it is told to stop, to hand over or to end with its processor, wherever that finds the wait,
    /// and not before. No move ends in this model, so a wait that missed the signal would last for
    /// good, which Shuttle reports as a deadlock. The check runs the wait alone. That a unit waits
    /// this way, and what becomes of its batch, is what the owner tests of a planned move show.
    #[test]
    fn shuttle_a_units_end_takes_back_a_batch_that_waits_for_a_move() {
        for end in [End::StopWithTheDomain, End::HandoverOrDrop] {
            nervix_model_harness::shuttle::check_interleavings(move || {
                shuttle::future::block_on(an_end_racing_a_wait_for_a_move(end));
            });
        }
    }

    async fn an_end_racing_a_wait_for_a_move(end: End) {
        let runtime = Runtime::default();
        let refused_by_a_resting_owner = || {
            Report::new(BranchOwnershipError::Refused(
                RemoteOperationFailure::not_ready(RemoteOperationSubject::moving_unit(
                    &domain("default"),
                    NodeUnitRef::new(
                        NodeRef::new(ModelKind::Parametrizer, named::<ModelName>("by_tenant")),
                        Unit::SINGLE,
                    ),
                    &named("node-1"),
                )),
            ))
        };
        let mut watched = None;
        let partition_move = loop {
            nervix_primitives::task::consume_budget().await;
            let refusal = refused_by_a_resting_owner();
            match runtime.partition_move(watched, refusal).await {
                Ok(PartitionMove::Found(found)) => watched = found,
                Ok(PartitionMove::Underway(partition_move)) => break partition_move,
                Err(refusal) => panic!("the unit can watch the move that refused it: {refusal:#}"),
            }
        };

        let (unit, tenure) = watch::channel(UnitTenure::Stays);
        let (domain_ends, stop) = watch::channel(false);
        let ending = nervix_primitives::task::spawn(async move {
            match end {
                End::StopWithTheDomain => {
                    domain_ends.send_replace(true);
                }
                End::HandoverOrDrop => UnitTenure::leave(&unit),
            }
            // A domain keeps its signal, and a handle its unit, until the units have ended.
            (domain_ends, unit)
        });
        until_input_asks_again(&mut Some(partition_move), &tenure, &stop).await;

        assert!(
            *stop.borrow() || UnitTenure::ends(&tenure),
            "a batch waits for its move until the unit is told to end"
        );
        let _signals = ending
            .await
            .assured("a panicking check task fails its Shuttle execution");
    }
}

/// The schema of the records the unparametrized deduplicator `dedup_users` reads from `orders`,
/// and the template of that deduplicator, which writes what it forwards to `projected_orders`.
fn dedup_users_fixture() -> (Arc<CompiledSchema>, Arc<BranchTemplate>) {
    let schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named("notification"),
        fields: vec![SchemaField {
            name: named("user_id"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    }));
    let template = Arc::new(BranchTemplate {
        revision: ProcessorPlanRevision::new(),
        owner: NodeUnitRef::new(
            NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("dedup_users")),
            Unit::SINGLE,
        ),
        root_relay: named("orders"),
        parametrizer: None,
        branch_ttl: None,
        branch_max_branches: None,
        relays: [(
            named("projected_orders"),
            RelayProcessorRelayTemplate {
                services: test_relay_boundary_services(),
            },
        )]
        .into_iter()
        .collect(),
        processors: [(
            named("dedup_users"),
            RelayProcessorTemplate {
                kind: ModelKind::Deduplicator,
                processor: named("dedup_users"),
                input_relays: vec![named("orders")],
                input_collect_policies: HashMap::default(),
                from_where: HashMap::default(),
                compiled_from_where: HashMap::default(),
                filter_where: None,
                compiled_filter_where: HashMap::default(),
                materialized_state: Vec::new(),
                operation: RelayProcessorOperationTemplate::Deduplicator {
                    output_routes: RelayProcessorOutputsTemplate {
                        routes: vec![RelayProcessorOutputTemplate {
                            output_relay: named("projected_orders"),
                            construction: nervix_models::RouteConstruction {
                                inherit: Some(nervix_models::Inheritance::All),
                                ..nervix_models::RouteConstruction::default()
                            },
                            flush_policy: Some(RuntimeFlushPolicy::Immediate {
                                minimum: nervix_models::DataPlaneSettings::default()
                                    .immediate_flush_minimum(),
                            }),
                            compiled_program: None,
                        }],
                    },
                    deduplicate_on: test_inherited_key_plan("user_id", ParseAsType::I64),
                    max_time: Duration::from_secs(600),
                    compiled_key_program: None,
                },
            },
        )]
        .into_iter()
        .collect(),
        wasm_state_reset: None,
        partition_transition: None,
    });
    (schema, template)
}

/// A branch the unit builds for a key's first batch follows the unit's course, as a restored branch
/// does, so a change that ends what the branch keeps reaches it.
#[nervix_primitives::test]
async fn a_branch_built_for_a_first_batch_follows_its_units_course() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::Deduplicator,
        named::<ModelName>("dedup_users"),
    );
    let (schema, template) = dedup_users_fixture();
    let mut instances = ProcessorBranches::new();
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    let (unit, course) = watch::channel(UnitCourse::RunsOn);
    let (_domain, stop) = watch::channel(false);
    let batch = RelayRecordBatch::from_messages(
        schema,
        vec![RelayMessage {
            key: string_branch_key("tenant", "acme"),
            record: test_runtime_row([("user_id".to_string(), RuntimeValue::I64(42))]),
            acks: AckSet::empty(),
        }],
    )
    .expect("branch batch should build");

    dispatch_processor_node_input(
        ProcessorNodeDispatchContext {
            runtime_handle: &runtime,
            domain: &domain,
            template: &template,
            domain_clock: &domain_clock,
            course: &course,
            saves: &UnitSaves::default(),
            stop: &stop,
            tenure: &staying_unit(),
        },
        &mut instances,
        named("orders"),
        batch,
        NodeQuiesceWorkGuard::begin(runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("dedup_users")),
        )),
    )
    .await;

    assert_eq!(
        instances.states().len(),
        1,
        "the first batch built its branch"
    );
    assert!(
        unit.receiver_count() > 1,
        "the new branch watches the unit's own publication of its course"
    );
}

#[nervix_primitives::test]
async fn processor_branch_tasks_are_created_and_reused_per_branch_key() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::Deduplicator,
        named::<ModelName>("dedup_users"),
    );
    let (schema, template) = dedup_users_fixture();
    let mut instances = ProcessorBranches::new();
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    let (_domain, stop) = watch::channel(false);
    let dequeued_work = || {
        NodeQuiesceWorkGuard::begin(runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("dedup_users")),
        ))
    };
    let branch_batch = |user_id: i64, tenant: &str| {
        RelayRecordBatch::from_messages(
            schema.clone(),
            vec![RelayMessage {
                key: string_branch_key("tenant", tenant),
                record: test_runtime_row([("user_id".to_string(), RuntimeValue::I64(user_id))]),
                acks: AckSet::empty(),
            }],
        )
        .expect("branch batch should build")
    };

    dispatch_processor_node_input(
        ProcessorNodeDispatchContext {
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
        named("orders"),
        branch_batch(42, "acme"),
        dequeued_work(),
    )
    .await;
    let mut states = instances.states();
    assert_eq!(states.len(), 1);
    let first = states.pop().expect("first branch task must exist");

    dispatch_processor_node_input(
        ProcessorNodeDispatchContext {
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
        named("orders"),
        branch_batch(43, "acme"),
        dequeued_work(),
    )
    .await;
    let states = instances.states();
    assert_eq!(states.len(), 1);
    assert!(
        Arc::ptr_eq(&first, &states[0]),
        "same branch key must reuse the existing processor branch task"
    );

    dispatch_processor_node_input(
        ProcessorNodeDispatchContext {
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
        named("orders"),
        branch_batch(7, "beta"),
        dequeued_work(),
    )
    .await;
    assert_eq!(instances.states().len(), 2);

    shutdown_all_processor_branches(
        &runtime,
        &domain,
        &named::<ModelName>("dedup_users"),
        None,
        &mut instances,
    )
    .await;
    assert!(instances.states().is_empty());
}

/// An unparametrized processor's one branch is all of its work, and its replicas copy that
/// branch's state before they hold any lifecycle. A forced recovery continues only the branches a
/// surviving lifecycle names, so the processor offers its lifecycle, naming the branch under the
/// lifetime it began, as the branch appears rather than on its next lifecycle snapshot.
#[nervix_primitives::test]
async fn an_unparametrized_processor_offers_its_lifecycle_as_its_branch_appears() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::Deduplicator,
        named::<ModelName>("dedup_users"),
    );
    let (schema, template) = dedup_users_fixture();
    let lifecycle = branch_lru_placement(&runtime, &domain, &template)
        .expect("the published identity places the processor's branch lifecycle");
    let offered_lifecycle = || {
        runtime
            .restorable_branch_lru_snapshot(&lifecycle)
            .expect("a runtime without a state store reads no storage")
    };
    assert!(
        offered_lifecycle().is_none(),
        "the processor holds no lifecycle before its work begins"
    );
    let mut instances = ProcessorBranches::new();
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    let (_domain, stop) = watch::channel(false);
    let first_record = RelayRecordBatch::from_messages(
        schema,
        vec![RelayMessage {
            key: None,
            record: test_runtime_row([("user_id".to_string(), RuntimeValue::I64(42))]),
            acks: AckSet::empty(),
        }],
    )
    .expect("the unparametrized batch should build");

    dispatch_processor_node_input(
        ProcessorNodeDispatchContext {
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
        named("orders"),
        first_record,
        NodeQuiesceWorkGuard::begin(runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("dedup_users")),
        )),
    )
    .await;

    let incarnation = instances
        .incarnation_of(&None)
        .expect("the first record began the unparametrized branch");
    let offered =
        offered_lifecycle().expect("the processor offered its lifecycle as its branch appeared");
    assert_eq!(
        offered.lsm(),
        instances.version(),
        "the offered lifecycle is the revision that began the branch"
    );
    let lifetimes = offered.branches().expect("the offered lifecycle decodes");
    assert_eq!(
        lifetimes.len(),
        1,
        "the lifecycle names the processor's one branch"
    );
    let lifetime = lifetimes
        .first()
        .expect("the lifecycle names exactly one branch, as asserted above");
    assert!(lifetime.key.is_none(), "the branch is unparametrized work");
    assert_eq!(
        lifetime.incarnation, incarnation,
        "a recovery resumes the branch under the lifetime it began"
    );

    shutdown_all_processor_branches(
        &runtime,
        &domain,
        &named::<ModelName>("dedup_users"),
        None,
        &mut instances,
    )
    .await;
}

#[nervix_primitives::test]
async fn processor_dispatch_hands_dequeued_work_into_branch_mailbox() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>("route_orders");
    let input_relay = named::<RelayName>("orders");
    let template = Arc::new(junction_branch_template(
        processor.as_str(),
        input_relay.as_str(),
    ));
    let counters =
        runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Junction, &processor));
    let (_domain, stop) = watch::channel(false);
    let (input_tx, mut input_rx) = mpsc::channel(1);
    let (commands, _command_rx) = mpsc::channel(1);
    let task = nervix_primitives::task::spawn(std::future::pending::<()>());
    let mut instances = ProcessorBranches::new();
    instances.insert_restored(
        None,
        Timestamp::from_unix_nanos(1),
        1,
        ProcessorBranchSlot::Live(ProcessorBranchTask {
            input: input_tx,
            commands,
            delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            continued_copy: None,
            claimed: None,
            claimed_copy: None,
        }),
    );

    dispatch_processor_node_input(
        ProcessorNodeDispatchContext {
            runtime_handle: &runtime,
            domain: &domain,
            template: &template,
            domain_clock: &runtime
                .bind_domain_clock(&domain)
                .expect("the fixture installs a running unpaced clock"),
            course: &course_that_runs_on(),
            saves: &UnitSaves::default(),
            stop: &stop,
            tenure: &staying_unit(),
        },
        &mut instances,
        input_relay.clone(),
        quiesce_test_batch(),
        NodeQuiesceWorkGuard::begin(counters.clone()),
    )
    .await;

    assert_eq!(counters.admitted_work(), 1);
    let queued = input_rx
        .recv()
        .await
        .expect("processor input should remain in the branch mailbox");
    assert_eq!(queued.input.relay, input_relay);
    assert_eq!(counters.admitted_work(), 1);
    drop(queued);
    assert_eq!(counters.admitted_work(), 0);

    let entry = instances
        .remove(&None)
        .expect("test branch task should remain registered");
    let task = entry
        .live()
        .expect("test branch task should still be live")
        .task
        .lock()
        .take()
        .expect("test branch task should still be running");
    task.abort();
    let _ = task.await;
}

#[nervix_primitives::test]
async fn accepted_processor_input_records_branch_activity_at_its_own_domain_time() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>("route_orders");
    let input_relay = named::<RelayName>("orders");
    let template = Arc::new(junction_branch_template(
        processor.as_str(),
        input_relay.as_str(),
    ));
    let counters =
        runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Junction, &processor));
    let (_domain, stop) = watch::channel(false);
    let (input_tx, mut input_rx) = mpsc::channel(1);
    let (commands, _command_rx) = mpsc::channel(1);
    let task = nervix_primitives::task::spawn(std::future::pending::<()>());
    let mut instances = ProcessorBranches::new();
    // A supervisor that started waiting long before this batch arrived would hold a sample
    // this old. Accepting the input must replace it with the domain time of the acceptance.
    let stale = Timestamp::from_unix_nanos(1_000_000_000);
    instances.insert_restored(
        None,
        stale,
        1,
        ProcessorBranchSlot::Live(ProcessorBranchTask {
            input: input_tx,
            commands,
            delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            continued_copy: None,
            claimed: None,
            claimed_copy: None,
        }),
    );
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    let before = domain_clock
        .snapshot()
        .expect("the fixture installs a running unpaced clock")
        .now();

    dispatch_processor_node_input(
        ProcessorNodeDispatchContext {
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
        input_relay.clone(),
        quiesce_test_batch(),
        NodeQuiesceWorkGuard::begin(counters.clone()),
    )
    .await;

    let mut recorded = None;
    for entry in instances.snapshot_entries() {
        if entry.key.is_none() {
            recorded = Some(entry.last_ingestion);
        }
    }
    let recorded = recorded.expect("the unparametrized instance stays registered");
    assert!(
        recorded >= before,
        "accepted input must record activity at or after the acceptance, got {recorded:?}"
    );

    let queued = input_rx
        .recv()
        .await
        .expect("processor input should remain in the branch mailbox");
    drop(queued);
    let entry = instances
        .remove(&None)
        .expect("test branch task should remain registered");
    let task = entry
        .live()
        .expect("test branch task should still be live")
        .task
        .lock()
        .take()
        .expect("test branch task should still be running");
    task.abort();
    task.await
        .discarded("an aborted fixture task reports only its own cancellation");
}

#[nervix_primitives::test]
async fn detached_branch_publishes_buffered_route_output_before_it_stops() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>("route_orders");
    let output = named::<RelayName>("routed_orders");
    let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(2));
    let mut downstream =
        RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
    let services = Arc::new(RelayBoundaryServices::new(
        fanout,
        1,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let owner = runtime
        .spawn_relay_owner_task(&domain, &output, Unit::SINGLE, services.clone(), None)
        .expect("a whole relay schedules its single unit");
    let mut template = junction_branch_template(processor.as_str(), "orders");
    template
        .relays
        .insert(output.clone(), RelayProcessorRelayTemplate { services });
    let junction = template
        .processors
        .get_mut(&processor)
        .expect("the fixture declares its junction");
    let RelayProcessorOperationTemplate::Junction { output_routes } = &mut junction.operation
    else {
        panic!("the fixture must declare a junction");
    };
    output_routes.routes.push(RelayProcessorOutputTemplate {
        output_relay: output.clone(),
        construction: nervix_models::RouteConstruction::default(),
        flush_policy: Some(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3600),
            max_batch_size: 1024 * 1024,
        }),
        compiled_program: None,
    });
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    let mut branch = template
        .instantiate(
            &runtime,
            &domain,
            None,
            1,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("the junction fixture instantiates")
        .into_inner();
    let node = branch
        .processors
        .get_mut(&processor)
        .expect("the fixture instantiates its junction");
    let RelayProcessorOperationNode::Junction { output_routes } = &mut node.operation else {
        panic!("the fixture must instantiate a junction");
    };
    let route = output_routes
        .routes
        .first_mut()
        .expect("the junction instantiates the route its template declares");
    let flush_due = route
        .enqueue(
            quiesce_test_batch(),
            &domain_clock,
            &domain_clock
                .snapshot()
                .expect("the fixture installs a running unpaced clock"),
        )
        .expect("an hour-long cadence arms its route deadline");
    assert!(
        !flush_due,
        "an hour-long cadence must hold the accepted output"
    );

    let (_input_sender, input) = mpsc::channel(1);
    let (commands, command_rx) = mpsc::channel(1);
    commands
        .send(ProcessorBranchCommand::Stop(
            ProcessorBranchStopMode::Detach,
        ))
        .await
        .expect("the stop command queues before the branch task runs");
    timeout(
        Duration::from_secs(2),
        run_junction_branch(runtime.clone(), domain.clone(), branch, input, command_rx),
    )
    .await
    .expect("a detached branch task stops");

    let published = timeout(Duration::from_millis(500), downstream.recv())
        .await
        .expect("detaching a branch must publish the output its route still buffers")
        .expect("the live relay owner keeps the output relay open");
    assert_eq!(published.message_count(), 1);
    owner
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("the fixture relay owner stops");
}

/// A junction branch with one route to `routed_orders` on an hour-long cadence, holding `buffered`
/// batches in that route, and the relay owner of its output.
async fn junction_branch_holding(
    runtime: &Runtime,
    domain: &DomainName,
    buffered: usize,
) -> (BranchRuntime, RelayOwnerTask) {
    let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(2));
    junction_branch_into(runtime, domain, fanout, buffered).await
}

/// The branch [`junction_branch_holding`] builds, publishing through `fanout`.
async fn junction_branch_into(
    runtime: &Runtime,
    domain: &DomainName,
    fanout: RelayBoundaryFanout,
    buffered: usize,
) -> (BranchRuntime, RelayOwnerTask) {
    let processor = named::<ModelName>("route_orders");
    let output = named::<RelayName>("routed_orders");
    let services = Arc::new(RelayBoundaryServices::new(
        fanout,
        1,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let owner = runtime
        .spawn_relay_owner_task(domain, &output, Unit::SINGLE, services.clone(), None)
        .expect("a whole relay schedules its single unit");
    let mut template = junction_branch_template(processor.as_str(), "orders");
    template
        .relays
        .insert(output.clone(), RelayProcessorRelayTemplate { services });
    let junction = template
        .processors
        .get_mut(&processor)
        .expect("the fixture declares its junction");
    let RelayProcessorOperationTemplate::Junction { output_routes } = &mut junction.operation
    else {
        panic!("the fixture must declare a junction");
    };
    output_routes.routes.push(RelayProcessorOutputTemplate {
        output_relay: output,
        construction: nervix_models::RouteConstruction::default(),
        flush_policy: Some(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3600),
            max_batch_size: 1024 * 1024,
        }),
        compiled_program: None,
    });
    let domain_clock = runtime
        .bind_domain_clock(domain)
        .expect("the fixture installs a running unpaced clock");
    let mut branch = template
        .instantiate(
            runtime,
            domain,
            None,
            1,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("the junction fixture instantiates")
        .into_inner();
    let node = branch
        .processors
        .get_mut(&processor)
        .expect("the fixture instantiates its junction");
    let RelayProcessorOperationNode::Junction { output_routes } = &mut node.operation else {
        panic!("the fixture must instantiate a junction");
    };
    let route = output_routes
        .routes
        .first_mut()
        .expect("the junction instantiates the route its template declares");
    for _ in 0..buffered {
        route
            .enqueue(
                quiesce_test_batch(),
                &domain_clock,
                &domain_clock
                    .snapshot()
                    .expect("the fixture installs a running unpaced clock"),
            )
            .expect("an hour-long cadence arms its route deadline");
    }
    (branch, owner)
}

/// A planned move freezes a unit once it holds nothing, and keeps it frozen while later steps of the
/// same move drain. A frozen branch that still holds output owes a force flush until it thaws, since
/// it publishes nothing while its state may be captured. One that holds nothing answers each force
/// flush at once, so the domain can start the next one, which a later step can need.
#[nervix_primitives::test]
async fn a_frozen_branch_answers_a_force_flush_at_once_only_once_it_holds_nothing() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(2));
    let mut downstream =
        RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
    let (branch, owner) = junction_branch_into(&runtime, &domain, fanout, 1).await;
    let processor = named::<ModelName>("route_orders");
    let junction = NodeRef::new(ModelKind::Junction, &processor);
    let counters = runtime.node_quiesce_counters(&domain, junction.clone());
    let freeze = runtime
        .inner
        .frozen_ownership_handoff_entities
        .entry(DomainNodeUnitRef::single(junction.in_domain(&domain)))
        .or_default()
        .clone();
    let gate = nervix_models::CoordinationIdentity::new(named("coordinator"), 1, 1);
    freeze.insert(gate.clone());
    let (_input_sender, input) = mpsc::channel(1);
    let (commands, command_rx) = mpsc::channel(1);
    let task = nervix_primitives::task::spawn(run_junction_branch(
        runtime.clone(),
        domain.clone(),
        branch,
        input,
        command_rx,
    ));
    inspect(&commands).await;

    runtime.force_flush_domain(&domain);
    assert_eq!(counters.force_flush_obligations(), 1);
    assert!(
        timeout(Duration::from_millis(50), downstream.recv())
            .await
            .is_err(),
        "a frozen branch publishes nothing"
    );
    assert_eq!(
        counters.force_flush_obligations(),
        1,
        "a frozen branch that holds output owes the flush"
    );

    freeze.remove(&gate);
    let published = timeout(Duration::from_secs(1), downstream.recv())
        .await
        .expect("the thawed branch flushes the output it held")
        .expect("the relay owner keeps the output relay open");
    assert_eq!(published.message_count(), 1);
    timeout(Duration::from_secs(1), async {
        while counters.force_flush_obligations() != 0 {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the thawed branch answers the flush it owed");

    freeze.insert(gate.clone());
    inspect(&commands).await;
    runtime.force_flush_domain(&domain);
    assert_eq!(counters.force_flush_obligations(), 1);
    timeout(Duration::from_secs(1), async {
        while counters.force_flush_obligations() != 0 {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("a frozen branch that holds nothing answers the flush at once");
    assert!(freeze.is_frozen(), "answering leaves the branch frozen");

    freeze.remove(&gate);
    commands
        .send(ProcessorBranchCommand::Stop(
            ProcessorBranchStopMode::Detach,
        ))
        .await
        .assured("the running branch takes commands");
    timeout(Duration::from_secs(2), task)
        .await
        .expect("a detached branch task stops")
        .expect("the branch task does not panic");
    owner
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("the fixture relay owner stops");
}

/// A planned move captures what each branch published last. So a correlator branch that handed over
/// for one publishes nothing, although an order waits in it. Once it thaws, it publishes the order.
#[nervix_primitives::test]
async fn a_frozen_correlator_branch_publishes_a_waiting_order_only_once_it_thaws() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>(SETTLE_ORDERS);
    publish_state_identity(&runtime, &domain, ModelKind::Correlator, processor.clone());
    let correlator = Correlator::orders_and_payments();
    let template = correlator.template(Duration::from_secs(3600), test_relay_boundary_services());
    let node = template.owner.node.clone();
    let branch = template
        .instantiate(
            &runtime,
            &domain,
            correlator.branch.clone(),
            1,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("the correlator fixture instantiates")
        .into_inner();
    let correlating = branch
        .processors
        .get(&processor)
        .expect("the fixture instantiates its correlator");
    let RelayProcessorOperationNode::Correlator { publisher, .. } = &correlating.operation else {
        panic!("the fixture must instantiate a correlator");
    };
    let publication = publisher.publication().clone();
    let without_orders = publication.published_revision();
    let now = branch
        .domain_clock
        .snapshot()
        .expect("the clock of an unpaced domain reads")
        .now()
        .unix_nanos();

    let counters = runtime.node_quiesce_counters(&domain, node.clone());
    let unit = DomainNodeUnitRef::single(node.in_domain(&domain));
    let freeze_watch = OwnershipHandoffFreezeWatch::for_unit(&runtime, unit.clone());
    let freeze = runtime
        .inner
        .frozen_ownership_handoff_entities
        .entry(unit)
        .or_default()
        .clone();
    let gate = nervix_models::CoordinationIdentity::new(named("coordinator"), 1, 1);
    let (inputs, input) = mpsc::channel(1);
    let (commands, command_rx) = mpsc::channel(1);
    let (requests, request_rx) = mpsc::channel(1);
    let (snapshot_shutdown, _) = watch::channel(false);
    let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
    let identity = ProcessorBranchRunIdentity {
        processor,
        incarnation: 1,
        claimed_copy: None,
    };
    let branch_commands = BranchCommands::new(
        &context,
        &identity,
        &branch,
        command_rx,
        CancellationToken::new(),
    );
    let task = nervix_primitives::task::spawn(run_processor_branch_task(
        context,
        identity,
        branch,
        input,
        branch_commands,
        counters.clone(),
        ProcessorSnapshotTask {
            shutdown_tx: snapshot_shutdown,
            task: None,
            requests: Some(request_rx),
        },
    ));

    inputs
        .send(Box::new(BranchTaskInput {
            input: ProcessorBranchInput {
                relay: named("orders"),
                batch: correlator.delivered(nervix_models::CorrelatorSide::Left, now, &["A-1"]),
                work: NodeQuiesceWorkGuard::begin(counters),
            },
            report: None,
        }))
        .await
        .expect("the running branch takes its input");
    timeout(Duration::from_secs(2), async {
        while !publication.generations.is_live_dirty() {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the order waits in the branch");

    freeze.insert(gate.clone());
    let hand_over = freeze_watch
        .begin_hand_over(&gate)
        .assured("the move freezes the unit");
    let (response, handed_over) = oneshot::channel();
    commands
        .send(ProcessorBranchCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::OwnershipHandoff(hand_over),
            response,
        })
        .await
        .assured("the running branch takes commands");
    handed_over
        .await
        .assured("the running branch answers a checkpoint")
        .expect("a correlator hands its records over");
    publication
        .request_publication(&requests)
        .await
        .expect("a frozen branch answers its snapshot task");
    assert_eq!(
        publication.published_revision(),
        without_orders,
        "a branch publishes nothing once it handed over"
    );
    assert!(
        publication.generations.is_live_dirty(),
        "the order is still to be published"
    );

    freeze.remove(&gate);
    inspect(&commands).await;
    publication
        .request_publication(&requests)
        .await
        .expect("a thawed branch answers its snapshot task");
    assert!(publication.published_revision() > without_orders);
    assert!(publication.generations.load().value.is_some());
    assert!(!publication.generations.is_live_dirty());

    commands
        .send(ProcessorBranchCommand::Stop(
            ProcessorBranchStopMode::Detach,
        ))
        .await
        .assured("the running branch takes commands");
    timeout(Duration::from_secs(2), task)
        .await
        .expect("a detached branch task stops")
        .expect("the branch task does not panic");
    assert!(
        publication.generations.load().value.is_none(),
        "a branch that ends in order takes its copy back"
    );
}

/// Inspects a running branch. The answer comes from the branch's loop, which has taken part in force
/// flushes and seen its freeze by then.
async fn inspect(commands: &mpsc::Sender<ProcessorBranchCommand>) {
    let (response, answer) = oneshot::channel();
    commands
        .send(ProcessorBranchCommand::Inspect { response })
        .await
        .assured("the running branch takes commands");
    answer
        .await
        .assured("the running branch answers an inspection");
}

/// Runs the loop of `branch`, a branch of the junction `route_orders`, as the branch's own task
/// does, but saves no state beside it.
async fn run_junction_branch(
    runtime: Runtime,
    domain: DomainName,
    branch: BranchRuntime,
    input: mpsc::Receiver<Box<BranchTaskInput>>,
    commands: mpsc::Receiver<ProcessorBranchCommand>,
) {
    let processor = named::<ModelName>("route_orders");
    let counters =
        runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Junction, &processor));
    let context = ProcessorRuntimeContext::new(runtime, domain);
    let identity = ProcessorBranchRunIdentity {
        processor,
        incarnation: 1,
        claimed_copy: None,
    };
    let commands = BranchCommands::new(
        &context,
        &identity,
        &branch,
        commands,
        CancellationToken::new(),
    );
    let (shutdown_tx, _) = watch::channel(false);
    let snapshot = ProcessorSnapshotTask {
        shutdown_tx,
        task: None,
        requests: None,
    };
    run_processor_branch_task(
        context, identity, branch, input, commands, counters, snapshot,
    )
    .await;
}

/// Runs `branch` until a detach stop ends it, as a domain's teardown ends each branch.
async fn detach_branch(runtime: &Runtime, domain: &DomainName, branch: BranchRuntime) {
    let (_input_sender, input) = mpsc::channel(1);
    let (commands, command_rx) = mpsc::channel(1);
    commands
        .send(ProcessorBranchCommand::Stop(
            ProcessorBranchStopMode::Detach,
        ))
        .await
        .expect("the stop command queues before the branch task runs");
    timeout(
        Duration::from_secs(2),
        run_junction_branch(runtime.clone(), domain.clone(), branch, input, command_rx),
    )
    .await
    .expect("a detached branch task stops");
}

/// A stopped domain's clock stops before its teardown ends each branch. A branch the stop's drain
/// emptied loses nothing without that clock, so its end reports no error.
#[nervix_primitives::test]
async fn a_drained_branch_ends_without_its_clock_and_reports_nothing() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let (branch, owner) = junction_branch_holding(&runtime, &domain, 0).await;
    let mut events = runtime.events().subscribe();
    runtime
        .domain_clock_lifecycle(&domain)
        .expect("the fixture installs the domain's clock")
        .stop(0);

    detach_branch(&runtime, &domain, branch).await;

    let mut received = std::pin::pin!(events.recv());
    assert!(
        futures_util::poll!(received.as_mut()).is_pending(),
        "a drained branch reported an error as it ended"
    );
    owner
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("the fixture relay owner stops");
}

/// A branch that still holds accepted output when its clock stops cannot publish it, and says so.
#[nervix_primitives::test]
async fn a_branch_holding_output_reports_what_it_cannot_publish_without_its_clock() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let (branch, owner) = junction_branch_holding(&runtime, &domain, 1).await;
    let mut events = runtime.events().subscribe();
    runtime
        .domain_clock_lifecycle(&domain)
        .expect("the fixture installs the domain's clock")
        .stop(0);

    detach_branch(&runtime, &domain, branch).await;

    let RuntimeEvent::Error(message) = timeout(Duration::from_secs(1), events.recv())
        .await
        .expect("a branch reports the output it loses as it ends")
        .expect("the runtime keeps its event bus open");
    let message = message.message;
    assert!(
        message.contains("stopped without its clock and cannot publish its accepted output"),
        "unexpected report: {message}"
    );
    owner
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("the fixture relay owner stops");
}

#[nervix_primitives::test]
async fn processor_handoff_drains_ready_batches_from_every_input() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>("route_orders");
    publish_state_identity(&runtime, &domain, ModelKind::Junction, processor.clone());
    let orders = named::<RelayName>("orders");
    let returns = named::<RelayName>("returns");
    let mut template = junction_branch_template(processor.as_str(), orders.as_str());
    template
        .processors
        .get_mut(&processor)
        .expect("junction processor should exist")
        .input_relays
        .push(returns.clone());
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let orders_broadcast = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let returns_broadcast = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let orders_input = RelayRuntimeFanIn::new(orders_broadcast.new_receiver());
    let returns_input = RelayRuntimeFanIn::new(returns_broadcast.new_receiver());
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let batch = |key, value| {
        RelayRecordBatch::single(
            schema.clone(),
            key,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            AckSet::empty(),
        )
        .expect("processor input batch should build")
    };
    orders_broadcast
        .broadcast(batch(acme.clone(), 1))
        .await
        .expect("orders batch should queue");
    returns_broadcast
        .broadcast(batch(beta.clone(), 2))
        .await
        .expect("returns batch should queue");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (commands, command_rx) = mpsc::channel(1);
    let (_reads, read_rx) = mpsc::channel(PROCESSOR_UNIT_READ_CAPACITY);
    let (restore, _restored) = watch::channel(UnitRestore::Pending);
    let (response, handoffs) = nervix_primitives::sync::oneshot::channel();
    commands
        .send(ProcessorNodeCommand::Handoff { response })
        .await
        .expect("handoff command should queue before the processor starts");
    let task = nervix_primitives::task::spawn(run_processor_node_runtime(
        ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
        template,
        vec![(orders, orders_input), (returns, returns_input)],
        shutdown_rx,
        ProcessorNodeChannels {
            commands: command_rx,
            reads: read_rx,
            claim_reports: None,
            restore,
        },
        Vec::new(),
        Duration::from_secs(60),
    ));

    let handoffs = timeout(Duration::from_secs(2), handoffs)
        .await
        .expect("processor handoff should finish")
        .expect("processor should return handoff state");
    timeout(Duration::from_secs(2), task)
        .await
        .expect("processor supervisor should stop")
        .expect("processor supervisor should join");
    assert_eq!(handoffs.len(), 2);
    assert!(handoffs.iter().any(|handoff| handoff.key == acme));
    assert!(handoffs.iter().any(|handoff| handoff.key == beta));
    assert_eq!(
        runtime
            .node_quiesce_counters(&domain, NodeRef::new(ModelKind::Junction, &processor))
            .outstanding_work(),
        0
    );
    drop(shutdown_tx);
}

#[nervix_primitives::test(start_paused = true)]
async fn scheduled_processor_handoff_waits_for_a_handover_however_long_it_takes() {
    // A processor holding many branches stops them one at a time, each waited for until it has
    // handed its state over, so its handover as a whole may take as long as its branches need. The
    // swap waits for it; here it takes ten minutes.
    let handover = Duration::from_secs(600);
    let (commands, mut command_rx) = mpsc::channel(1);
    let task = nervix_primitives::task::spawn(async move {
        let Some(ProcessorNodeCommand::Handoff { response }) = command_rx.recv().await else {
            panic!("scheduled processor must receive its handoff command")
        };
        nervix_primitives::time::sleep(handover).await;
        response
            .send(Vec::new())
            .expect("handoff receiver must remain while the task responds");
    });
    let scheduled = scheduled_unit_without_reads(commands, task);
    let started = nervix_primitives::time::Instant::now();

    let handoffs = scheduled
        .handoff()
        .await
        .expect("a slow handover must complete");

    assert!(handoffs.is_empty());
    assert!(started.elapsed() >= handover);
}

#[nervix_primitives::test]
async fn scheduled_processor_handoff_aborts_a_task_that_drops_its_response() {
    struct Dropped(Arc<AtomicBool>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let (commands, mut command_rx) = mpsc::channel(1);
    let dropped = Arc::new(AtomicBool::new(false));
    let task_dropped = dropped.clone();
    let task = nervix_primitives::task::spawn(async move {
        let _dropped = Dropped(task_dropped);
        let Some(ProcessorNodeCommand::Handoff { response }) = command_rx.recv().await else {
            panic!("scheduled processor must receive its handoff command")
        };
        drop(response);
        std::future::pending::<()>().await;
    });
    let scheduled = scheduled_unit_without_reads(commands, task);

    let error = scheduled
        .handoff()
        .await
        .expect_err("a dropped handoff response must fail");

    assert!(matches!(
        error.current_context(),
        ScheduledNodeHandoffError::ResponseDropped
    ));
    assert!(dropped.load(Ordering::Acquire));
}

#[nervix_primitives::test]
async fn scheduled_processor_handoff_reports_an_unavailable_command_receiver() {
    let (commands, command_rx) = mpsc::channel(1);
    drop(command_rx);
    let task = nervix_primitives::task::spawn(std::future::pending::<()>());
    let scheduled = scheduled_unit_without_reads(commands, task);

    let error = scheduled
        .handoff()
        .await
        .expect_err("a closed processor mailbox must fail handoff");

    assert!(matches!(
        error.current_context(),
        ScheduledNodeHandoffError::CommandUnavailable
    ));
}

mod beside_a_waiting_batch {
    //! A real processor branch answering its commands while one of its batches waits for a
    //! data-path permit: the semaphore the batch's program runs behind is held full, so the batch
    //! waits for as long as the test keeps it full.

    use nervix_models::DiscardedWorkKind;

    use super::*;
    use crate::{
        runtime::{
            processor_branch_benchmark::{
                FixtureExecution, FixtureFlush, FixtureProcessor, ProcessorBranchFixture,
            },
            test_fixtures::TestUnitFreeze,
        },
        runtime_ack::{AckCompletion, AckOutcome},
    };

    /// How long a test waits for something the branch must do now.
    const PROMPTLY: Duration = Duration::from_secs(10);
    /// How long a test watches something that must not happen.
    const MEANWHILE: Duration = Duration::from_millis(300);

    /// A branch of `processor` whose every program runs behind the one data-path permit of its
    /// executor.
    async fn branch_on_one_permit(
        processor: FixtureProcessor,
    ) -> (ProcessorBranchFixture, nervix_execution::Executor) {
        let executor = single_worker_executor();
        let fixture = ProcessorBranchFixture::start(
            processor,
            FixtureExecution {
                executor: executor.clone(),
                behind_data_path: true,
            },
        )
        .await;
        (fixture, executor)
    }

    /// Holds the data-path semaphore full, hands `batch` to the branch, and returns once the batch's
    /// program waits behind the fill for the semaphore's one permit.
    async fn hand_a_batch_that_waits(
        fixture: &ProcessorBranchFixture,
        executor: &nervix_execution::Executor,
        batch: RelayRecordBatch,
    ) -> FilledCpuPlace {
        let filled = FilledCpuPlace::fill(executor, nervix_execution::CpuSemaphore::DataPath).await;
        let waiting_before = executor.snapshot().data_path.waiting;
        fixture.hand(0, batch).await;
        timeout(PROMPTLY, async {
            while executor.snapshot().data_path.waiting <= waiting_before {
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the batch's program waits for the data-path permit");
        assert!(fixture.holds_accepted_work());
        filled
    }

    /// Rows whose acknowledgements the test observes, and their completions.
    fn observed_batch(
        fixture: &ProcessorBranchFixture,
        first: i64,
    ) -> (RelayRecordBatch, Vec<AckCompletion>) {
        let mut completions = Vec::new();
        let batch = fixture.batch(
            first,
            2,
            |row| 10 - row,
            || {
                let (acks, completion) = AckSet::root();
                completions.push(completion);
                acks
            },
        );
        (batch, completions)
    }

    /// Freezes the unit of the fixture's branch, whose processor is of kind `kind`, as a planned move
    /// does.
    fn freeze(fixture: &ProcessorBranchFixture, kind: ModelKind) -> TestUnitFreeze {
        let processor = NodeRef::new(kind, &fixture.processor);
        let unit = DomainNodeUnitRef::single(processor.in_domain(&fixture.domain));
        TestUnitFreeze::of(&fixture.runtime, unit)
    }

    async fn checkpoint(
        fixture: &ProcessorBranchFixture,
        purpose: ProcessorCheckpointPurpose,
    ) -> oneshot::Receiver<OwnershipHandoffResult<()>> {
        let (response, answer) = oneshot::channel();
        fixture
            .task
            .commands
            .send(ProcessorBranchCommand::Checkpoint { purpose, response })
            .await
            .expect("the branch takes commands while its batch waits");
        answer
    }

    /// A reorderer branch whose batch waits for a data-path permit still answers an inspection, with the
    /// whole batches it held before that batch, and a backup's checkpoint, which publishes nothing
    /// for a reorderer. A planned stop sent meanwhile waits for the batch, and the branch keeps
    /// answering inspections until the batch has finished.
    #[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reorderer_answers_inspections_and_a_backup_while_its_batch_waits_for_a_permit() {
        let (fixture, executor) = branch_on_one_permit(FixtureProcessor::Reorderer {
            max_time: "1h",
            flush: FixtureFlush::Hourly,
        })
        .await;
        fixture
            .hand(0, fixture.batch(0, 2, |row| 10 - row, AckSet::empty))
            .await;
        fixture.settled().await;
        let filled = hand_a_batch_that_waits(
            &fixture,
            &executor,
            fixture.batch(2, 2, |row| 20 - row, AckSet::empty),
        )
        .await;

        let held = timeout(PROMPTLY, fixture.task.inspected())
            .await
            .expect("an inspection does not wait for the batch's permit")
            .expect("a reorderer branch answers an inspection");
        assert_eq!(
            held.rows(),
            2,
            "the branch shows the first batch whole, and nothing of the waiting one"
        );
        let answer = checkpoint(&fixture, ProcessorCheckpointPurpose::BackupCut).await;
        timeout(PROMPTLY, answer)
            .await
            .expect("a backup's checkpoint does not wait for the batch's permit")
            .expect("the branch answers its checkpoint")
            .expect("a backup's checkpoint publishes nothing of a reorderer and succeeds");

        timeout(
            PROMPTLY,
            fixture
                .task
                .commands
                .send(ProcessorBranchCommand::Stop(ProcessorBranchStopMode::Evict)),
        )
        .await
        .expect("the branch takes a stop while its batch waits")
        .expect("the branch takes commands until it stops");
        let held = timeout(PROMPTLY, fixture.task.inspected())
            .await
            .expect("a branch keeping a stop for its batch's end still answers inspections")
            .expect("a reorderer branch answers an inspection");
        assert_eq!(held.rows(), 2, "the waiting batch still shows no row");
        timeout(MEANWHILE, fixture.settled())
            .await
            .expect_err("a planned stop waits for the batch in hand");

        filled.release().await;
        timeout(PROMPTLY, fixture.settled())
            .await
            .expect("the batch finishes once its permit is free");
        let ended = fixture
            .task
            .task
            .lock()
            .take()
            .expect("the branch's task handle is still held");
        timeout(PROMPTLY, ended)
            .await
            .expect("the stop ends the branch once its batch finished")
            .expect("the branch ends without a panic");
        fixture.end().await;
    }

    /// The checkpoint of a planned move publishes that a reorderer hands over no row. It is
    /// answered once the waiting batch has finished, and the branch keeps the rows it holds, which
    /// it cuts only when the move is committed.
    #[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reorderer_hands_over_no_row_once_its_batch_finished() {
        let (fixture, executor) = branch_on_one_permit(FixtureProcessor::Reorderer {
            max_time: "1h",
            flush: FixtureFlush::Hourly,
        })
        .await;
        let filled = hand_a_batch_that_waits(
            &fixture,
            &executor,
            fixture.batch(0, 2, |row| 10 - row, AckSet::empty),
        )
        .await;
        let freeze = freeze(&fixture, ModelKind::Reorderer);
        let handed_over = ProcessorCheckpointPurpose::OwnershipHandoff(freeze.begin_hand_over());
        let mut answer = checkpoint(&fixture, handed_over).await;
        timeout(MEANWHILE, &mut answer)
            .await
            .expect_err("a move's checkpoint waits for the batch in hand");
        filled.release().await;
        timeout(PROMPTLY, answer)
            .await
            .expect("the checkpoint is answered once the batch finished")
            .expect("the branch answers its checkpoint")
            .expect("a reorderer hands over without an effect that can fail");

        let held = timeout(PROMPTLY, fixture.task.inspected())
            .await
            .expect("an idle branch answers an inspection")
            .expect("a reorderer branch answers an inspection");
        assert_eq!(held.rows(), 2, "the branch still holds the batch");
        let placement = fixture
            .runtime
            .state_placement(
                &fixture.domain,
                RuntimeStateKind::Reorderer,
                ModelKind::Reorderer,
                fixture.processor.clone(),
                None,
            )
            .expect("the fixture publishes its reorderer's state identity");
        let published = fixture
            .runtime
            .inner
            .state_replication_routing
            .reorderer(&placement)
            .expect("a running branch routes its held rows")
            .generations
            .load();
        assert_ne!(published.revision, 0, "the checkpoint publishes");
        assert!(published.value.is_none(), "the move carries no row");
        freeze.lift();
        fixture
            .stop(
                ProcessorBranchStopMode::Evict,
                TaskStopWait::Finish {
                    report_after: PROMPTLY,
                },
            )
            .await;
    }

    /// A deduplicator's checkpoint publishes its keyspace, which holds part of a batch while one
    /// runs: it is answered once the waiting batch has finished, while an inspection is answered at
    /// once, with nothing to show, since a deduplicator publishes what it keeps.
    #[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deduplicator_checkpoint_waits_for_its_batch_while_inspections_are_answered() {
        let (fixture, executor) =
            branch_on_one_permit(FixtureProcessor::Deduplicator { max_time: "1h" }).await;
        let filled = hand_a_batch_that_waits(
            &fixture,
            &executor,
            fixture.batch(0, 2, |row| row, AckSet::empty),
        )
        .await;
        let mut answer = checkpoint(&fixture, ProcessorCheckpointPurpose::BackupCut).await;
        let held = timeout(PROMPTLY, fixture.task.inspected())
            .await
            .expect("an inspection does not wait for the batch's permit")
            .expect("a deduplicator branch answers an inspection");
        assert!(
            matches!(held, HeldRowsView::Unsupported),
            "a deduplicator holds no rows an inspection reads, found {held:?}"
        );
        timeout(MEANWHILE, &mut answer)
            .await
            .expect_err("the checkpoint waits for the batch whose keys it publishes");
        filled.release().await;
        timeout(PROMPTLY, answer)
            .await
            .expect("the checkpoint is answered once the batch finished")
            .expect("the branch answers its checkpoint")
            .expect("the deduplicator publishes its keyspace");
        fixture
            .stop(
                ProcessorBranchStopMode::Evict,
                TaskStopWait::Finish {
                    report_after: PROMPTLY,
                },
            )
            .await;
    }

    /// The drop that destroys the processor ends a branch whose batch waits for a data-path permit at
    /// once: the rows the branch held are released as done and counted, while the waiting batch is
    /// thrown away and its messages refused, so their source can send them again.
    #[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_drop_ends_a_branch_whose_batch_waits_for_a_permit_at_once() {
        let (fixture, executor) = branch_on_one_permit(FixtureProcessor::Reorderer {
            max_time: "1h",
            flush: FixtureFlush::Hourly,
        })
        .await;
        let (held, held_completions) = observed_batch(&fixture, 0);
        fixture.hand(0, held).await;
        fixture.settled().await;
        let (waiting, waiting_completions) = observed_batch(&fixture, 2);
        let filled = hand_a_batch_that_waits(&fixture, &executor, waiting).await;

        let (response, answer) = oneshot::channel();
        timeout(
            PROMPTLY,
            stop_processor_branch_task(
                &fixture.domain,
                fixture.processor.clone(),
                &None,
                &fixture.task,
                ProcessorBranchStopMode::Discard(response),
                TaskStopWait::Finish {
                    report_after: PROMPTLY,
                },
            ),
        )
        .await
        .expect("a drop does not wait for the batch's permit");
        let released = answer
            .await
            .expect("the dropped branch reports what it released");
        assert_eq!(
            released
                .into_discarded(&NodeRef::new(ModelKind::Reorderer, &fixture.processor))
                .into_iter()
                .map(|work| (work.kind, work.items))
                .collect::<Vec<_>>(),
            vec![(DiscardedWorkKind::HeldRows, 2)],
            "the drop counts the rows the branch held, not the batch it threw away"
        );
        for completion in held_completions {
            assert_eq!(
                completion.wait().await,
                AckOutcome::Ack,
                "held rows are released as done"
            );
        }
        for completion in waiting_completions {
            assert!(
                matches!(completion.wait().await, AckOutcome::NoAck(_)),
                "the thrown-away batch's messages are refused"
            );
        }
        assert!(
            !fixture.holds_accepted_work(),
            "the thrown-away batch is no longer held"
        );
        filled.release().await;
        fixture.end().await;
    }
}

#[cfg(feature = "testing")]
mod waiting_for_required_state {
    //! A real junction branch whose messages wait on a `REQUIRED WAIT` dependency that no node
    //! holds, with every read of that state slowed by the test. The seam that slows the reads
    //! exists in the testing build.

    use nervix_models::{
        DiscardedWorkKind, DomainNodeRef, MaterializedStateDependency, MaterializedStatePolicy,
    };

    use super::*;
    use crate::runtime_ack::{AckCompletion, AckOutcome};

    /// How long a test waits for something the branch must do now.
    const PROMPTLY: Duration = Duration::from_secs(10);
    /// A read that does not return before the test ends.
    const NEVER: Duration = Duration::from_secs(3600);

    struct WaitingBranch {
        runtime: Runtime,
        domain: DomainName,
        junction: ModelName,
        input: RelayName,
        task: ProcessorBranchTask,
    }

    impl WaitingBranch {
        async fn start() -> Self {
            let runtime = Runtime::default();
            let domain = domain("default");
            install_unpaced_test_domain(&runtime, &domain);
            let junction = named::<ModelName>("resolve");
            let input = named::<RelayName>("incoming");
            let settings = named::<RelayName>("settings");
            publish_state_identity(&runtime, &domain, ModelKind::Relay, &settings);
            let mut template = junction_branch_template(junction.as_str(), input.as_str());
            template
                .processors
                .get_mut(&junction)
                .expect("the junction fixture declares its processor")
                .materialized_state = vec![MaterializedStateDependency {
                relay: settings.clone(),
                policy: MaterializedStatePolicy::RequiredWait,
            }];
            let setting = test_schema(&[("limit_value", ParseAsType::I64)]);
            let routing = runtime
                .inner
                .domain_routings
                .get(&domain)
                .expect("the test domain publishes its routing")
                .clone();
            routing.store(StdArc::new(DomainRoutingSnapshot {
                materialized_stream_specs: [(
                    settings,
                    RuntimeMaterializedRelaySpec::new(
                        setting.arrow_schema(),
                        VmSchemaSensitivity::default(),
                        ResolvedParametrization::unparametrized(),
                    ),
                )]
                .into_iter()
                .collect(),
                ..DomainRoutingSnapshot::default()
            }));
            let branch = Self {
                task: PreparedProcessorBranch::prepare(
                    ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
                    &template,
                    None,
                    ProcessorBranchLifetime::Appeared,
                    1,
                    &RetainedStateOpening::OnNodeExecutor,
                )
                .await
                .expect("the junction branch builds")
                .start(VecDeque::new()),
                runtime,
                domain,
                junction,
                input,
            };
            branch.slow_reads(Duration::ZERO);
            branch
        }

        fn node(&self) -> DomainNodeRef {
            DomainNodeRef::node_in(
                self.domain.clone(),
                ModelKind::Junction,
                self.junction.clone(),
            )
        }

        fn slow_reads(&self, delay: Duration) {
            self.runtime
                .inner
                .fault_injection
                .delay_materialized_dependency_reads(self.node(), delay);
        }

        /// Hands the branch one message and returns what its source hears about it.
        async fn hand(&self, value: i64) -> AckCompletion {
            let (acks, completion) = AckSet::root();
            let batch = RelayRecordBatch::single(
                test_schema(&[("value", ParseAsType::I64)]),
                None,
                test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
                acks,
            )
            .expect("the single-row fixture batch matches its schema");
            let counters = self.runtime.node_quiesce_counters(
                &self.domain,
                NodeRef::new(ModelKind::Junction, &self.junction),
            );
            self.task
                .input
                .send(Box::new(BranchTaskInput {
                    input: ProcessorBranchInput {
                        relay: self.input.clone(),
                        batch,
                        work: NodeQuiesceWorkGuard::begin(counters),
                    },
                    report: None,
                }))
                .await
                .expect("the branch takes input until it is stopped");
            completion
        }
    }

    /// A branch reads the state its parked messages wait for again as what it waits on changes, one
    /// message at a time, and a read can wait for the node that holds the state. The message still waits while
    /// it is read for, so a drop that arrives then releases it as done and counts it, exactly as it
    /// does the message behind it.
    #[nervix_primitives::test]
    async fn a_drop_releases_the_message_whose_state_the_branch_is_reading_again() {
        let branch = WaitingBranch::start().await;
        let read_for = branch.hand(1).await;
        let behind = branch.hand(2).await;
        let faults = &branch.runtime.inner.fault_injection;
        timeout(
            PROMPTLY,
            faults.wait_for_materialized_waits(&branch.node(), 2),
        )
        .await
        .expect("both messages park on the absent setting");
        branch.slow_reads(NEVER);
        // A revision the domain installs can move the state the messages wait for.
        branch.runtime.announce_installed_revision(&branch.domain);
        timeout(
            PROMPTLY,
            faults.wait_for_materialized_reads(&branch.node(), 1),
        )
        .await
        .expect("an installed revision makes the branch read for its first message again");

        let (response, answer) = oneshot::channel();
        timeout(
            PROMPTLY,
            stop_processor_branch_task(
                &branch.domain,
                branch.junction.clone(),
                &None,
                &branch.task,
                ProcessorBranchStopMode::Discard(response),
                TaskStopWait::Finish {
                    report_after: PROMPTLY,
                },
            ),
        )
        .await
        .expect("a drop does not wait for the read");

        let released = answer
            .await
            .expect("the dropped branch reports what it released");
        assert_eq!(
            released
                .into_discarded(&NodeRef::new(ModelKind::Junction, &branch.junction))
                .into_iter()
                .map(|work| (work.kind, work.items))
                .collect::<Vec<_>>(),
            vec![(DiscardedWorkKind::WaitingMessages, 2)],
            "the drop counts every message that waits, the one being read for included"
        );
        for completion in [read_for, behind] {
            assert_eq!(
                completion.wait().await,
                AckOutcome::Ack,
                "a message discarded while it waits is released as done"
            );
        }
    }
}

mod owed_activity_reports {
    //! A real junction branch whose batches arrive while the activity report each owes its
    //! partition owner still travels, and whose owner's answers the test gives.

    use nervix_models::DiscardedWorkKind;

    use super::*;
    use crate::runtime_ack::{AckCompletion, AckOutcome};

    /// How long a test waits for something the branch must do now.
    const PROMPTLY: Duration = Duration::from_secs(10);
    /// How long a test lets the branch go on to show that it leaves a batch waiting. The clock is
    /// paused, so it moves only once the branch has nothing left to do.
    const SETTLE: Duration = Duration::from_secs(60);

    struct ReportingBranch {
        runtime: Runtime,
        domain: DomainName,
        junction: ModelName,
        input: RelayName,
        task: ProcessorBranchTask,
    }

    impl ReportingBranch {
        async fn start() -> Self {
            let runtime = Runtime::default();
            let domain = domain("default");
            install_unpaced_test_domain(&runtime, &domain);
            let junction = named::<ModelName>("resolve");
            let input = named::<RelayName>("incoming");
            let template = junction_branch_template(junction.as_str(), input.as_str());
            let task = PreparedProcessorBranch::prepare(
                ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
                &template,
                None,
                ProcessorBranchLifetime::Appeared,
                1,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .expect("the junction branch builds")
            .start(VecDeque::new());
            Self {
                runtime,
                domain,
                junction,
                input,
                task,
            }
        }

        /// Hands the branch one batch of one row, which owes `report`, and returns what its source
        /// hears about it.
        async fn hand(&self, report: Option<OwedActivityReport>) -> AckCompletion {
            let (acks, completion) = AckSet::root();
            let batch = RelayRecordBatch::single(
                test_schema(&[("value", ParseAsType::I64)]),
                None,
                test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
                acks,
            )
            .expect("the single-row fixture batch matches its schema");
            let counters = self.runtime.node_quiesce_counters(
                &self.domain,
                NodeRef::new(ModelKind::Junction, &self.junction),
            );
            self.task
                .input
                .send(Box::new(BranchTaskInput {
                    input: ProcessorBranchInput {
                        relay: self.input.clone(),
                        batch,
                        work: NodeQuiesceWorkGuard::begin(counters),
                    },
                    report,
                }))
                .await
                .expect("the branch takes input until it is stopped");
            completion
        }

        /// Hands the branch one batch whose activity report the test answers, and returns the
        /// answer's sender and what the batch's source hears.
        async fn hand_owing_report(
            &self,
        ) -> (oneshot::Sender<BranchActivityRecord>, AckCompletion) {
            let (answer, answered) = oneshot::channel();
            let report = OwedActivityReport(AbortOnDropHandle::new(
                nervix_primitives::task::spawn(async move {
                    match answered.await {
                        Ok(record) => record,
                        // A report the test never answers travels until the branch ends it.
                        Err(_) => std::future::pending().await,
                    }
                }),
            ));
            let completion = self.hand(Some(report)).await;
            (answer, completion)
        }

        /// Asks the branch to inspect what it holds, and returns once it answered.
        async fn inspect(&self) {
            let (response, answer) = oneshot::channel();
            self.task
                .commands
                .send(ProcessorBranchCommand::Inspect { response })
                .await
                .expect("the branch takes commands until it is stopped");
            timeout(PROMPTLY, answer)
                .await
                .expect("the branch answers an inspection while a batch's report travels")
                .expect("the branch answers each inspection it takes");
        }

        async fn stop(&self, mode: ProcessorBranchStopMode) {
            stop_processor_branch_task(
                &self.domain,
                self.junction.clone(),
                &None,
                &self.task,
                mode,
                TaskStopWait::Finish {
                    report_after: PROMPTLY,
                },
            )
            .await;
        }
    }

    /// A batch whose activity report still travels to its partition owner waits in its branch,
    /// which answers its commands meanwhile, and the branch's next batch waits behind it. Both run
    /// once the owner recorded the report.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_batch_waits_in_its_branch_for_its_report_while_the_branch_answers_commands() {
        let branch = ReportingBranch::start().await;
        let (answer, first) = branch.hand_owing_report().await;
        let second = branch.hand(None).await;
        branch.inspect().await;
        let mut first = std::pin::pin!(first.wait());
        let mut second = std::pin::pin!(second.wait());
        assert!(
            timeout(SETTLE, first.as_mut()).await.is_err(),
            "a batch ran before its partition owner recorded its report"
        );
        assert!(
            timeout(SETTLE, second.as_mut()).await.is_err(),
            "a batch of the branch ran before the one ahead of it, whose report still travels"
        );

        assert!(
            answer.send(BranchActivityRecord::Recorded).is_ok(),
            "the branch waits for the report it owes"
        );

        assert_eq!(
            timeout(PROMPTLY, first)
                .await
                .expect("the batch runs once its report is recorded"),
            AckOutcome::Ack
        );
        assert_eq!(
            timeout(PROMPTLY, second)
                .await
                .expect("the batch behind it runs next"),
            AckOutcome::Ack
        );
        branch.stop(ProcessorBranchStopMode::Detach).await;
    }

    /// A batch whose partition owner removed or replaced its branch while its report travelled is
    /// refused rather than run, and the branch goes on with its next batch.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_batch_whose_owner_replaced_its_branch_is_refused_and_the_branch_goes_on() {
        let branch = ReportingBranch::start().await;
        let (answer, refused) = branch.hand_owing_report().await;
        let next = branch.hand(None).await;

        assert!(
            answer
                .send(BranchActivityRecord::Refused(Report::new(
                    ProcessorBranchTaskError::OwnerDecision {
                        branch: BranchScope::from(&None),
                    }
                )))
                .is_ok(),
            "the branch waits for the report it owes"
        );

        let expected = "junction 'resolve' internal error in domain 'default': could not follow \
                        the parametrizer partition's branch decision (unparametrized)";
        assert_eq!(
            timeout(PROMPTLY, refused.wait())
                .await
                .expect("a refused batch is answered at once"),
            AckOutcome::NoAck(expected.to_string())
        );
        assert_eq!(
            timeout(PROMPTLY, next.wait())
                .await
                .expect("the branch runs its next batch"),
            AckOutcome::Ack
        );
        branch.stop(ProcessorBranchStopMode::Detach).await;
    }

    /// A branch its partition evicts while it holds a batch whose report travels runs that batch
    /// once the owner recorded the report, and ends only then.
    #[nervix_primitives::test(start_paused = true)]
    async fn an_evicted_branch_runs_its_held_batch_once_the_owner_recorded_its_report() {
        let branch = ReportingBranch::start().await;
        let (answer, held) = branch.hand_owing_report().await;
        let mut stopping = std::pin::pin!(branch.stop(ProcessorBranchStopMode::Evict));
        assert!(
            timeout(SETTLE, stopping.as_mut()).await.is_err(),
            "the branch ended before its owner answered the report of the batch it holds"
        );

        assert!(
            answer.send(BranchActivityRecord::Recorded).is_ok(),
            "the stopping branch waits for the report it owes"
        );

        timeout(PROMPTLY, stopping)
            .await
            .expect("the branch ends once it ran the batch it held");
        assert_eq!(held.wait().await, AckOutcome::Ack);
    }

    /// A branch a WASM state reset stops while it holds a batch whose report travels runs that batch
    /// in the lifetime the reset ends, once the owner recorded the report, and hands over only then.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_branch_stopped_for_a_reset_runs_its_held_batch_before_it_hands_over() {
        let branch = ReportingBranch::start().await;
        let (answer, held) = branch.hand_owing_report().await;
        let (response, mut handed_over) = oneshot::channel();
        let mut stopping = std::pin::pin!(branch.stop(ProcessorBranchStopMode::Reset(response)));
        assert!(
            timeout(SETTLE, stopping.as_mut()).await.is_err(),
            "the branch ended before its owner answered the report of the batch it holds"
        );
        assert!(
            handed_over.try_recv().is_err(),
            "the branch handed over while it still held a batch of the lifetime it ends"
        );

        assert!(
            answer.send(BranchActivityRecord::Recorded).is_ok(),
            "the stopping branch waits for the report it owes"
        );

        timeout(PROMPTLY, stopping)
            .await
            .expect("the branch ends once it ran the batch it held");
        assert_eq!(held.wait().await, AckOutcome::Ack);
        assert!(
            handed_over.await.is_ok(),
            "the branch hands the lifetime it ended over to the reset"
        );
    }

    /// A branch that ends with its unit runs a batch whose report travels without waiting for the
    /// owner, as the unit's own end asks the owner nothing: a domain's teardown takes the owner's
    /// execution off the node first, so the report could never be answered.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_branch_ending_with_its_unit_runs_its_held_batch_without_waiting_for_its_report() {
        let branch = ReportingBranch::start().await;
        let (_unanswered, held) = branch.hand_owing_report().await;

        timeout(PROMPTLY, branch.stop(ProcessorBranchStopMode::Detach))
            .await
            .expect("a branch ending with its unit does not wait for the owner's answer");

        assert_eq!(held.wait().await, AckOutcome::Ack);
    }

    /// A drop releases a batch whose report still travels as done, without waiting for the owner.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_drop_releases_a_held_batch_without_waiting_for_its_report() {
        let branch = ReportingBranch::start().await;
        let (_unanswered, held) = branch.hand_owing_report().await;
        let (response, released) = oneshot::channel();

        timeout(
            PROMPTLY,
            branch.stop(ProcessorBranchStopMode::Discard(response)),
        )
        .await
        .expect("a drop does not wait for the owner's answer");

        let released = released
            .await
            .expect("the dropped branch reports what it released");
        assert_eq!(
            released
                .into_discarded(&NodeRef::new(ModelKind::Junction, &branch.junction))
                .into_iter()
                .map(|work| (work.kind, work.items))
                .collect::<Vec<_>>(),
            vec![(DiscardedWorkKind::UnprocessedMessages, 1)]
        );
        assert_eq!(held.wait().await, AckOutcome::Ack);
    }
}
