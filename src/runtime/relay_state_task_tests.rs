//! Materialized relay unit state task tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of one materialized relay unit's state task in a partition
//!   transition: what it parks and what a retired transition does with it; the holding unit that
//!   the tests of its forgets share.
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
    PartitionClaimOutcome, PartitionClaimSubject, ReleasedKey, RemoteOperationFailure, RuntimeState,
};
use nervix_models::{
    ModelKind, ModelName, NodeRef, NodeUnitRef, ParseAsType, SchemaFingerprint, Timestamp,
};
use nervix_primitives::{
    task::spawn,
    time::{sleep, timeout},
};

use super::{materialized_state::MaterializedRelayStateRead, *};
use crate::{
    runtime::single_worker_executor,
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

#[cfg(feature = "testing")]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_forget_confirmation_tests.rs"]
mod forget_confirmation;
#[cfg(feature = "shuttle")]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_forget_shuttle_tests.rs"]
mod forget_shuttle_tests;

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "relay_claim_offer_tests.rs"]
mod claim_offers;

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
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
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
            parametrizer: None,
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
    // of the rows they hold, holding its work. It is the work of this unit, whose move waits for it.
    let counters = runtime.unit_quiesce_counters(
        &domain,
        NodeUnitRef::new(NodeRef::new(ModelKind::Relay, &relay), unit),
    );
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
            .release_materialized_row(&commands, &subject, &beta)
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
    persistence: MaterializedRelayStatePersistence,
    subject: PartitionClaimSubject,
    schema: Arc<CompiledSchema>,
}

/// Unit 1 holds beta from before a change from four to eight partitions. Beta belongs in unit 5
/// after the change. Gamma stays in unit 1.
async fn prepare_holder(runtime: &Runtime, sibling_value: Option<i64>) -> PreparedHolder {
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
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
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
        parametrizer: Some(named("by_tenant")),
        receiver: RelayRuntimeFanIn::new(input.new_receiver()),
        transition: Some(transition),
        parked_capacity: 2,
    };
    PreparedHolder {
        domain,
        spec,
        input,
        read,
        persistence: assignment.persistence,
        subject,
        schema,
    }
}

async fn start_holder(runtime: &Runtime, sibling_value: Option<i64>) -> HolderFixture {
    let PreparedHolder {
        domain,
        spec,
        input,
        read,
        persistence,
        subject,
        schema,
    } = prepare_holder(runtime, sibling_value).await;
    // The unit's node has no state store, so nothing saves its rows.
    drop(persistence);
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
    let holder = start_holder(&runtime, Some(7)).await;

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

    holder.submit_gamma().await;
    let missing = string_branch_key("tenant", "lambda");
    let other = timeout(
        budget,
        runtime.release_materialized_row(&holder.task.commands, &holder.subject, &missing),
    )
    .await
    .assured("the holder still answers another request while encoding waits")
    .assured("the holder answers about an absent moved row");
    assert_eq!(other, PartitionClaimOutcome::NotHeld);
    let gamma = string_branch_key("tenant", "gamma");
    // A newer row of a branch that already holds one announces nothing, so the test reads the row
    // until it shows the update.
    timeout(budget, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(current) = holder.read.record(&gamma)
                && current.row.value("value").assured("the row has its schema")
                    == Some(RuntimeValue::I64(73))
            {
                break;
            }
            nervix_primitives::time::sleep(Duration::from_millis(1)).await;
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

#[nervix_primitives::test]
async fn a_retired_materialized_transition_ends_its_waiting_release() {
    let budget = Duration::from_secs(30);
    let executor = single_worker_executor();
    let waits = CapacityWaits::new();
    let runtime = Runtime::with_executor(executor.reporting_waits_to(&waits));
    let holder = start_holder(&runtime, None).await;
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

/// Waits until `done` holds, reading the unit's rows again whenever a branch's row appears in or
/// leaves `read`.
async fn until_rows(read: &MaterializedRelayStateRead, done: impl Fn() -> bool) {
    timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let seen = read.held_branch_changes();
            if done() {
                break;
            }
            read.held_branches_changed_since(seen).await;
        }
    })
    .await
    .assured("the unit's rows reach the expected state");
}

/// A materialized relay unit deletes the row of a branch its parametrizer partition removes, and
/// only that row; it keeps no list, TTL or limit of its own.
#[nervix_primitives::test]
async fn a_materialized_unit_deletes_the_row_of_the_branch_its_partition_removes() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("profiles");
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [
            (acme.clone().assured("a concrete key"), 1),
            (beta.clone().assured("a concrete key"), 2),
        ],
    );
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit: Unit::SINGLE,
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
        .assured("the unit can update the relay rows");
    let read = state.read().clone();
    let input = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let task = runtime.spawn_relay_state_task(
        &domain,
        RelayStateTaskSpec {
            relay,
            unit: Unit::SINGLE,
            partitioning: RelayPartitioning::Whole,
            state,
            parametrizer: Some(named("by_tenant")),
            receiver: RelayRuntimeFanIn::new(input.new_receiver()),
            transition: None,
            parked_capacity: 2,
        },
    );
    for (key, value) in [(&acme, 1), (&beta, 2)] {
        input
            .broadcast(
                RelayRecordBatch::single(
                    schema.clone(),
                    key.clone(),
                    relay_row(value, value),
                    AckSet::empty(),
                )
                .assured("the row builds"),
            )
            .await
            .assured("the state task takes the row");
    }
    until_rows(&read, || {
        read.record(&acme).is_some() && read.record(&beta).is_some()
    })
    .await;

    partition.publish(
        2,
        [(
            acme.clone().assured("a concrete key"),
            1,
            nervix_interconnect::BranchDecisionKind::Remove,
        )],
    );

    until_rows(&read, || read.record(&acme).is_none()).await;
    assert!(
        read.record(&beta).is_some(),
        "the partition's other branch keeps its row"
    );
    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .assured("the state task stops");
}

/// The partition removes acme while a batch of acme reaches its materialized relay unit, which
/// already holds acme's row. Whichever comes first, once the unit has followed the removal it holds
/// no row of acme: a write taken before the removal is deleted with the branch, and a write taken
/// after it changes a row the unit then deletes.
#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_materialized_relay_keeps_no_row_of_a_branch_its_partition_removed() {
    nervix_model_harness::shuttle::check_dfs(
        || {
            shuttle::future::block_on(async {
                let runtime = Runtime::default();
                let domain = domain("default");
                install_unpaced_test_domain(&runtime, &domain);
                let relay = named::<RelayName>("profiles");
                let acme = string_branch_key("tenant", "acme");
                let concrete = acme.clone().assured("a concrete key");
                let partition = runtime.install_test_branch_partition(
                    &domain,
                    &named("by_tenant"),
                    Unit::SINGLE,
                    named("node-1"),
                    [(concrete.clone(), 1)],
                );
                let schema = test_schema(&[("value", ParseAsType::I64)]);
                let mut assignment = runtime.replicated_materialized_stream_state(
                    RuntimeStatePlacement {
                        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                        domain: domain.clone(),
                        state: RuntimeState::MaterializedRelay {
                            schema: SchemaFingerprint::from_digest([7; 32]),
                        },
                        kind: ModelKind::Relay,
                        identifier: ModelName::from(&relay),
                        unit: Unit::SINGLE,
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
                    .assured("the unit can update the relay rows");
                runtime
                    .apply_materialized_stream_records(&mut state, &acme, [relay_row(1, 1)])
                    .await
                    .assured("the unit holds acme's row");
                let read = state.read().clone();
                let mut changes = runtime
                    .branch_partition_changes(&domain, &named("by_tenant"), Unit::SINGLE)
                    .assured("the test partition is installed");
                let mut run = RelayStateRun {
                    runtime: runtime.clone(),
                    domain: domain.clone(),
                    relay,
                    unit: Unit::SINGLE,
                    partitioning: RelayPartitioning::Whole,
                    state,
                    parametrizer: Some(named("by_tenant")),
                    moves: None,
                };
                let remover = nervix_primitives::task::spawn(async move {
                    partition.publish(
                        2,
                        [(concrete, 1, nervix_interconnect::BranchDecisionKind::Remove)],
                    );
                });
                let batch = RelayRecordBatch::single(
                    schema.clone(),
                    acme.clone(),
                    relay_row(2, 2),
                    AckSet::empty(),
                )
                .assured("the row builds");
                assert!(run.apply(batch).await.is_continue());
                remover
                    .await
                    .assured("Shuttle fails the execution when a model task panics");
                changes
                    .changed()
                    .await
                    .assured("the partition publishes the removal");
                assert!(run.follow_partition().is_continue());
                assert!(
                    read.record(&acme).is_none(),
                    "the unit holds no row of a branch its partition removed"
                );
            });
        },
        Some(256),
    );
}

/// A materialized relay unit that cannot read its partition's table keeps every row and takes every
/// write: only the table can remove a branch, so an unreadable table authorizes no deletion, and a
/// partition owner nobody can reach never costs a value.
#[nervix_primitives::test]
async fn a_materialized_relay_keeps_its_rows_while_its_partition_table_cannot_be_read() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("profiles");
    let acme = string_branch_key("tenant", "acme");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay),
            unit: Unit::SINGLE,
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
        .expect("the unit can update the relay rows");
    let read = state.read().clone();
    let mut run = RelayStateRun {
        runtime: runtime.clone(),
        domain: domain.clone(),
        relay,
        unit: Unit::SINGLE,
        partitioning: RelayPartitioning::Whole,
        state,
        parametrizer: Some(named("by_tenant")),
        moves: None,
    };
    let batch = RelayRecordBatch::single(schema, acme.clone(), relay_row(1, 1), AckSet::empty())
        .expect("the row builds");

    assert!(run.apply(batch).await.is_continue());
    assert!(
        read.record(&acme).is_some(),
        "a write the partition's table cannot confirm or deny is kept"
    );
    assert!(run.follow_partition().is_continue());
    assert!(
        read.record(&acme).is_some(),
        "an unreadable table authorizes no deletion"
    );
}
