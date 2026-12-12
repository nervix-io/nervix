//! Materialized relay unit state task tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of one materialized relay unit's state task in a partition
//!   transition: what it parks and what a retired transition does with it.
//! - **Depends on.** The relay state task, its partition moves and the runtime test fixtures.
//! - **Must not know.** Production control-plane orchestration, how the leader retires a
//!   transition, or how a claim crosses nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_execution::{CapacityWaits, MemoryClass};
use nervix_interconnect::{
    PartitionClaimOutcome, PartitionClaimStep, PartitionClaimSubject, ReleasedKey,
    RemoteOperationFailure, RuntimeState,
};
use nervix_models::{ModelKind, ModelName, NodeRef, ParseAsType, SchemaFingerprint, Timestamp};
use nervix_primitives::{
    task::spawn,
    time::{sleep, timeout},
};

use super::{materialized_read::MaterializedStateWait, *};
use crate::{
    runtime::single_worker_executor,
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

fn partitioning(count: u16) -> RelayPartitioning {
    RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(
        std::num::NonZeroU16::new(count).assured("the fixture uses positive partition counts"),
    ))
}

/// A materialized relay unit whose branch's keys move between units parks a batch of a key whose
/// row may lie in another unit. When the transition retires, every row lies in its partition, so
/// the unit applies the batch where it waits and withdraws its published holdings.
#[nervix_primitives::test]
async fn a_retired_transition_applies_the_batch_its_materialized_unit_parked() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("profiles");
    let unit = Unit::partition(5);
    // Unit 5 of a parametrizer growing from four partitions to eight: four placed `beta` in unit 1.
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: nervix_models::PartitionEpochNumber::FIRST.next(),
        current: partitioning(8),
        previous: partitioning(4),
        unit,
    };
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let state = assignment
        .originator
        .take()
        .expect("branch-local state should grant authoritative access");
    let read = state.read().clone();
    let broadcast = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let task = runtime.spawn_relay_state_task(
        &domain,
        RelayStateTaskSpec {
            relay: relay.clone(),
            unit,
            partitioning: partitioning(8),
            state,
            retention: RelayRetention::default(),
            receiver: RelayRuntimeFanIn::new(broadcast.new_receiver()),
            transition: Some(transition.clone()),
            parked_capacity: 2,
        },
    );
    let held = || {
        runtime.partition_transition_holdings(&domain, &transition.parametrizer, transition.epoch)
    };
    timeout(Duration::from_secs(30), async {
        while held().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unit publishes its holdings once it starts in the transition");

    let beta = string_branch_key("tenant", "beta");
    broadcast
        .broadcast(
            RelayRecordBatch::single(
                schema.clone(),
                beta.clone(),
                test_runtime_row([("value".to_string(), RuntimeValue::I64(1))])
                    .with_ingested_at_watermarks(Timestamp::from_unix_nanos(1)),
                AckSet::empty(),
            )
            .expect("materialized batch should build"),
        )
        .await
        .expect("materialized batch should queue");
    // No unit of the previous count answers in this runtime, so the batch waits for the catalog
    // of the rows they hold, holding its work.
    let counters = runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Relay, &relay));
    timeout(Duration::from_secs(30), async {
        while counters.outstanding_work() == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unit takes the batch");
    assert!(
        read.record(&beta).is_none(),
        "a batch whose key may lie in another unit waits for its row"
    );

    task.commands
        .send(RelayStateCommand::TransitionRetired)
        .await
        .expect("the unit takes its retirement");
    timeout(Duration::from_secs(30), async {
        while read.record(&beta).is_none() || counters.outstanding_work() != 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a retired unit applies the batch it parked");
    assert!(
        held().is_empty(),
        "a retired unit withdraws the holdings it published"
    );
    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .expect("relay state task should stop");
}

struct HolderFixture {
    task: RelayStateTask,
    input: RelayBroadcast<RelayRecordBatch>,
    read: MaterializedRelayStateRead,
    subject: PartitionClaimSubject,
    schema: Arc<CompiledSchema>,
}

fn relay_row(value: i64, nanos: i64) -> RuntimeRow {
    test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(nanos))
}

fn request_beta_release(
    runtime: &Runtime,
    commands: &mpsc::Sender<RelayStateCommand>,
    subject: &PartitionClaimSubject,
) -> JoinHandle<Result<PartitionClaimOutcome, RemoteOperationFailure>> {
    let runtime = runtime.clone();
    let commands = commands.clone();
    let subject = subject.clone();
    let beta = string_branch_key("tenant", "beta");
    spawn(async move {
        runtime
            .answer_materialized_holder_step(&commands, &subject, beta, PartitionClaimStep::Release)
            .await
    })
}

fn gamma_batch(schema: &Arc<CompiledSchema>) -> RelayRecordBatch {
    RelayRecordBatch::single(
        schema.clone(),
        string_branch_key("tenant", "gamma"),
        relay_row(73, 2),
        AckSet::empty(),
    )
    .assured("the sibling row builds")
}

impl HolderFixture {
    async fn submit_gamma(&self) {
        self.input
            .broadcast(gamma_batch(&self.schema))
            .await
            .assured("the state task accepts the sibling row");
    }
}

struct PreparedHolder {
    domain: DomainName,
    spec: RelayStateTaskSpec,
    input: RelayBroadcast<RelayRecordBatch>,
    read: MaterializedRelayStateRead,
    subject: PartitionClaimSubject,
    schema: Arc<CompiledSchema>,
}

/// Unit 1 holds beta from before a change from four to eight partitions. Beta belongs in unit 5
/// after the change. Gamma stays in unit 1.
async fn prepare_holder(
    runtime: &Runtime,
    sibling_value: Option<i64>,
    max_branches: NonZeroU64,
) -> PreparedHolder {
    let domain = domain("default");
    install_unpaced_test_domain(runtime, &domain);
    let relay = named::<RelayName>("profiles");
    let unit = Unit::partition(1);
    let epoch = nervix_models::PartitionEpochNumber::FIRST.next();
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch,
        current: partitioning(8),
        previous: partitioning(4),
        unit,
    };
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let mut state = assignment
        .originator
        .take()
        .assured("the holder can update the relay rows");
    let read = state.read().clone();
    let beta = string_branch_key("tenant", "beta");
    runtime
        .apply_materialized_stream_records(&mut state, &beta, [relay_row(41, 1)])
        .await
        .assured("the holder retains the row that will move");
    if let Some(value) = sibling_value {
        let gamma = string_branch_key("tenant", "gamma");
        runtime
            .apply_materialized_stream_records(&mut state, &gamma, [relay_row(value, 1)])
            .await
            .assured("the holder retains its sibling's starting row");
    }
    let input = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let subject = PartitionClaimSubject {
        domain: domain.clone(),
        entity: NodeRef::new(ModelKind::Relay, &relay),
        epoch,
        holder: unit,
        claimant: Unit::partition(5),
    };
    let spec = RelayStateTaskSpec {
        relay,
        unit,
        partitioning: transition.current,
        state,
        retention: Some(crate::registry::PlannedRelayRetention {
            ttl: Duration::from_secs(300),
            max_branches,
        }),
        receiver: RelayRuntimeFanIn::new(input.new_receiver()),
        transition: Some(transition),
        parked_capacity: 2,
    };
    PreparedHolder {
        domain,
        spec,
        input,
        read,
        subject,
        schema,
    }
}

async fn start_holder(
    runtime: &Runtime,
    sibling_value: Option<i64>,
    max_branches: NonZeroU64,
) -> HolderFixture {
    let PreparedHolder {
        domain,
        spec,
        input,
        read,
        subject,
        schema,
    } = prepare_holder(runtime, sibling_value, max_branches).await;
    HolderFixture {
        task: runtime.spawn_relay_state_task(&domain, spec),
        input,
        read,
        subject,
        schema,
    }
}

#[nervix_primitives::test]
async fn a_materialized_row_release_waits_for_bulk_room_beside_other_input_and_commands() {
    let budget = Duration::from_secs(30);
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let holder = start_holder(&runtime, Some(7), nonzero_ext::nonzero!(1024u64)).await;

    let memory = executor
        .reserve(
            MemoryClass::Bulk,
            executor.snapshot().bulk_memory.capacity_bytes,
        )
        .await
        .assured("the fixture holds all bulk memory");
    let release = request_beta_release(&runtime, &holder.task.commands, &holder.subject);
    timeout(budget, waits.began())
        .await
        .assured("the holder's release waits for bulk room");

    let mut changed = MaterializedStateWait::new(&runtime.inner.materialized_state_changed);
    holder.submit_gamma().await;
    let missing = string_branch_key("tenant", "lambda");
    let other = timeout(
        budget,
        runtime.answer_materialized_holder_step(
            &holder.task.commands,
            &holder.subject,
            missing,
            PartitionClaimStep::Release,
        ),
    )
    .await
    .assured("the holder still answers another request while encoding waits")
    .assured("the holder answers about an absent moved row");
    assert_eq!(other, PartitionClaimOutcome::NotHeld);
    let gamma = string_branch_key("tenant", "gamma");
    timeout(budget, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(current) = holder.read.record(&gamma)
                && current.row.value("value").assured("the row has its schema")
                    == Some(RuntimeValue::I64(73))
            {
                break;
            }
            changed.changed().await;
            changed.register_again();
        }
    })
    .await
    .assured("the holder updates the sibling row while encoding waits");

    drop(memory);
    let released = timeout(budget, release)
        .await
        .assured("the release completes once bulk room is available")
        .assured("the request task completes")
        .assured("the holder releases the row");
    assert!(matches!(
        released,
        PartitionClaimOutcome::Released(ReleasedKey::Row(_))
    ));
    holder
        .task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .assured("the state task stops");
}

/// While the requester waits for memory, the holder can apply a sibling key and enforce its
/// own limit. The reply must reflect that eviction even if encoding the captured row succeeds.
async fn apply_a_sibling_key_that_evicts_a_row_awaiting_release() {
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let holder = start_holder(&runtime, None, NonZeroU64::MIN).await;

    let memory = executor
        .reserve(
            MemoryClass::Bulk,
            executor.snapshot().bulk_memory.capacity_bytes,
        )
        .await
        .assured("the fixture holds all bulk memory");
    let release = request_beta_release(&runtime, &holder.task.commands, &holder.subject);
    waits.began().await;

    let gamma = string_branch_key("tenant", "gamma");
    let beta = string_branch_key("tenant", "beta");
    let mut changed = MaterializedStateWait::new(&runtime.inner.materialized_state_changed);
    holder.submit_gamma().await;
    while holder.read.record(&gamma).is_none() {
        nervix_primitives::task::consume_budget().await;
        changed.changed().await;
        changed.register_again();
    }
    assert!(
        holder.read.record(&beta).is_none(),
        "the holder enforces its local branch limit"
    );

    drop(memory);
    let answer = release
        .await
        .assured("the request task joins")
        .assured("the holder answers the release");
    assert_eq!(answer, PartitionClaimOutcome::NotHeld);
    holder.task.shutdown.send_replace(true);
    holder.task.task.await.assured("the state task stops");
}

#[nervix_primitives::test]
async fn a_materialized_row_release_obeys_partition_eviction() {
    timeout(
        Duration::from_secs(30),
        apply_a_sibling_key_that_evicts_a_row_awaiting_release(),
    )
    .await
    .assured("eviction and release finish in order");
}

#[cfg(feature = "shuttle")]
async fn model_a_materialized_release_during_partition_eviction() {
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let PreparedHolder {
        domain,
        spec,
        read,
        subject,
        schema,
        ..
    } = prepare_holder(&runtime, None, NonZeroU64::MIN).await;
    let RelayStateTaskSpec {
        relay,
        unit,
        partitioning,
        state,
        retention,
        transition,
        parked_capacity,
        ..
    } = spec;
    let clock = runtime
        .bind_domain_clock(&domain)
        .assured("the test clock is installed");
    let activated_at = clock.snapshot().assured("the test clock is running").now();
    let branches = state.read().restored_branches(activated_at);
    let held = branches.snapshot_entries();
    // The fixture has no catalog peers. Drive the owner events for a key that stays in this unit
    // and let the unrelated catalog result queue without scheduling its retry timer.
    let (reports, _catalog) = mpsc::channel(1);
    // The holder keeps the share of the count that schedules it, as the task it stands for does.
    let branch_capacity = match retention {
        None => None,
        Some(policy) => partitioning.unit_branch_share(
            transition.as_ref().map(|transition| transition.previous),
            policy.max_branches,
            unit,
        ),
    };
    let moves = MaterializedPartitionMoves::begin(
        &runtime,
        MovingRelayUnit {
            domain: domain.clone(),
            entity: subject.entity.clone(),
            schema: state.read().schema().clone(),
            transition: transition.assured("the unit is moving"),
        },
        held.iter().map(|entry| &entry.key),
        reports,
        parked_capacity,
    );
    let mut holder = RelayStateRun {
        runtime: runtime.clone(),
        domain,
        relay,
        unit,
        partitioning,
        state,
        branches,
        branch_capacity,
        clock,
        moves: Some(moves),
    };
    let (commands, mut requests) = mpsc::channel(1);
    let memory = executor
        .reserve(
            MemoryClass::Bulk,
            executor.snapshot().bulk_memory.capacity_bytes,
        )
        .await
        .assured("the fixture holds all bulk memory");
    let release = request_beta_release(&runtime, &commands, &subject);
    let capture = requests.recv().await.assured("the requester asks for beta");
    assert!(holder.command(capture).await.is_continue());
    waits.began().await;

    assert!(
        holder
            .receive(gamma_batch(&schema), None)
            .await
            .is_continue()
    );
    assert!(read.record(&string_branch_key("tenant", "gamma")).is_some());
    assert!(read.record(&string_branch_key("tenant", "beta")).is_none());

    drop(memory);
    let confirm = requests.recv().await.assured("the requester confirms beta");
    assert!(holder.command(confirm).await.is_continue());
    let answer = release
        .await
        .assured("the request task joins")
        .assured("the holder answers the release");
    assert_eq!(answer, PartitionClaimOutcome::NotHeld);
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_materialized_release_does_not_bring_back_a_row_evicted_during_encoding() {
    nervix_model_harness::shuttle::check_dfs(
        || {
            shuttle::future::block_on(model_a_materialized_release_during_partition_eviction());
        },
        Some(128),
    );
}

#[nervix_primitives::test]
async fn a_retired_materialized_transition_ends_its_waiting_release() {
    let budget = Duration::from_secs(30);
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let holder = start_holder(&runtime, None, nonzero_ext::nonzero!(1024u64)).await;
    let memory = executor
        .reserve(
            MemoryClass::Bulk,
            executor.snapshot().bulk_memory.capacity_bytes,
        )
        .await
        .assured("the fixture holds all bulk memory");
    let release = request_beta_release(&runtime, &holder.task.commands, &holder.subject);
    timeout(budget, waits.began())
        .await
        .assured("encoding waits for memory");

    assert!(
        holder
            .task
            .commands
            .send(RelayStateCommand::TransitionRetired)
            .await
            .is_ok()
    );
    let answer = timeout(budget, release)
        .await
        .assured("retirement ends the wait while the pool is still full")
        .assured("the request task joins");
    assert!(matches!(
        answer,
        Err(RemoteOperationFailure::NotReady { .. })
    ));
    drop(memory);
    holder.task.shutdown.send_replace(true);
    timeout(budget, holder.task.task)
        .await
        .assured("the retired state task stops")
        .assured("the state task joins");
}
