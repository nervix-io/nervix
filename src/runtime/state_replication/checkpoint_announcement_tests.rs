//! Layer: test harness.
//! Owns: the routing of replica acknowledgements and owner announcements to the replication of the
//! state they name, the handover of an announcement, the Kafka replica quorum wait through the
//! runtime, and the branch lifecycle a replica holds.
//! May depend on: runtime internals and test-only storage fixtures.
//! Must not know: production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use fjall::Database;
use futures_util::FutureExt as _;
use nervix_models::{ClusterNodeName, ModelKind, ModelName, SchemaFingerprint};
use nervix_primitives::{sync::StdArc, time::Instant};
use tempfile::tempdir;

use super::*;
use crate::runtime::test_fixtures::attach_loopback_cluster_over;

const REVISION: u64 = 3;

fn rev(lsm: u64) -> nervix_models::CheckpointRevision {
    nervix_models::CheckpointRevision::new(nervix_models::CheckpointLineage::new(0), lsm)
}

fn placement(
    state: RuntimeState,
    kind: ModelKind,
    identifier: &str,
    branch_key: Option<BranchKey>,
) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state,
        kind,
        identifier: named(identifier),
        unit: nervix_models::Unit::SINGLE,
        branch_key,
    }
}

fn schema() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([7; 32])
}

#[nervix_primitives::test]
async fn runtime_report_chain_checkpoint_notification_log() {
    use crate::runtime::report_observer::ReportLogObserver;

    let runtime = Runtime::default();
    let mut remote = placement(
        RuntimeState::BranchLru { schema: schema() },
        ModelKind::Deduplicator,
        "dedup_orders",
        None,
    )
    .to_remote();
    remote.branch_key = nervix_models::RemoteBranchKey::Direct((Vec::new()).into());
    let mut logs = ReportLogObserver::new();
    logs.observe(async {
        runtime.handle_state_checkpoint_available(
            &named("node-1"),
            nervix_interconnect::StateCheckpointAvailable {
                placement: remote,
                checkpoint: nervix_interconnect::OfferedCheckpoint::Revision(rev(REVISION)),
            },
        );
    })
    .await;
    assert_eq!(
        logs.next("ignored invalid runtime state checkpoint notification")
            .fields["error"],
        "runtime state placement for branch_lru state of deduplicator 'dedup_orders' in domain \
         'default' carries an invalid branch key: a branch key names at least one field"
    );
}

fn held_by(replication: &CheckpointReplication, replica: &ClusterNodeName) -> Option<u64> {
    replication.with_progress(|progress| progress.held(replica))
}

fn acknowledge(runtime: &Runtime, replica: &ClusterNodeName, placement: &RuntimeStatePlacement) {
    runtime.handle_state_replication_ack(
        replica,
        StateSyncAck {
            placement: placement.clone(),
            revision: rev(REVISION),
        },
    );
}

fn publish_current_assignment(runtime: &Runtime, placement: &RuntimeStatePlacement) {
    runtime.publish_state_assignment(
        placement.entity(),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: schema(),
                wasm_state_generations: match placement.state {
                    RuntimeState::WasmProcessor { .. } => {
                        Some(nervix_models::WasmStateGenerations::first())
                    }
                    _ => None,
                },
            },
            checkpoint_owners: None,
        },
    );
}

#[test]
fn a_replaced_assignment_fences_acknowledgements_for_the_retained_state() {
    let runtime = Runtime::new();
    let replica = named::<ClusterNodeName>("node-2");
    let entity = DomainNodeRef::node_in(
        domain("default"),
        ModelKind::Deduplicator,
        named::<ModelName>("dedup_orders"),
    );
    runtime.publish_state_assignment(
        entity.clone(),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: schema(),
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    let placed = placement(
        RuntimeState::Deduplicator { schema: schema() },
        ModelKind::Deduplicator,
        "dedup_orders",
        string_branch_key("tenant", "acme"),
    );
    let state = runtime
        .replicated_deduplicator_state(placed.clone())
        .assured("a current deduplicator state initializes");
    runtime.publish_state_assignment(
        entity,
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: SchemaFingerprint::from_digest([8; 32]),
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );

    acknowledge(&runtime, &replica, &placed);
    assert_eq!(held_by(state.replication(), &replica), None);
}

#[test]
fn every_acknowledgement_reaches_the_replication_of_the_state_it_names() {
    let runtime = Runtime::default();
    let replica = named::<ClusterNodeName>("node-2");
    let branch = string_branch_key("tenant", "acme");

    let kafka = placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        None,
    );
    publish_current_assignment(&runtime, &kafka);
    let kafka_state = runtime
        .replicated_kafka_offset_state(kafka.clone(), None, Vec::new(), 0, None)
        .expect("Kafka offset state initializes");
    acknowledge(&runtime, &replica, &kafka);
    assert_eq!(
        held_by(kafka_state.persistence.read().replication(), &replica),
        Some(REVISION)
    );
    publish_current_assignment(&runtime, &kafka);

    let deduplicator = placement(
        RuntimeState::Deduplicator { schema: schema() },
        ModelKind::Deduplicator,
        "dedup_orders",
        branch.clone(),
    );
    publish_current_assignment(&runtime, &deduplicator);
    let deduplicator_state = runtime
        .replicated_deduplicator_state(deduplicator.clone())
        .expect("deduplicator state initializes");
    acknowledge(&runtime, &replica, &deduplicator);
    assert_eq!(
        held_by(deduplicator_state.replication(), &replica),
        Some(REVISION)
    );

    let window = placement(
        RuntimeState::WindowProcessor { schema: schema() },
        ModelKind::WindowProcessor,
        "window_orders",
        branch.clone(),
    );
    publish_current_assignment(&runtime, &window);
    let window_state = runtime
        .replicated_window_processor_state(window.clone())
        .expect("window state initializes");
    acknowledge(&runtime, &replica, &window);
    assert_eq!(
        held_by(window_state.replication(), &replica),
        Some(REVISION)
    );

    let wasm = placement(
        RuntimeState::WasmProcessor {
            schema: schema(),
            generation: nervix_models::WasmStateGeneration::FIRST,
        },
        ModelKind::WasmProcessor,
        "guest",
        branch.clone(),
    );
    publish_current_assignment(&runtime, &wasm);
    let wasm_state = runtime
        .replicated_wasm_processor_state(wasm.clone())
        .expect("WASM state initializes");
    acknowledge(&runtime, &replica, &wasm);
    assert_eq!(held_by(wasm_state.replication(), &replica), Some(REVISION));

    let materialized = placement(
        RuntimeState::MaterializedRelay { schema: schema() },
        ModelKind::Relay,
        "latest_orders",
        None,
    );
    publish_current_assignment(&runtime, &materialized);
    let materialized_state = runtime.replicated_materialized_stream_state(
        materialized.clone(),
        StdArc::new(arrow_schema::Schema::empty()),
        None,
        Vec::new(),
        None,
    );
    acknowledge(&runtime, &replica, &materialized);
    assert_eq!(
        held_by(
            materialized_state.persistence.read().replication(),
            &replica
        ),
        Some(REVISION)
    );

    let aggregated = placement(
        RuntimeState::BranchAggregated,
        ModelKind::Deduplicator,
        "dedup_orders",
        None,
    );
    publish_current_assignment(&runtime, &aggregated);
    let aggregated_state = runtime
        .replicated_branch_aggregated_state(aggregated.clone(), None, false)
        .expect("branch-aggregated state initializes");
    acknowledge(&runtime, &replica, &aggregated);
    assert_eq!(
        held_by(aggregated_state.replication(), &replica),
        Some(REVISION)
    );

    let lifecycle = placement(
        RuntimeState::BranchLru { schema: schema() },
        ModelKind::Deduplicator,
        "dedup_orders",
        None,
    );
    publish_current_assignment(&runtime, &lifecycle);
    let lifecycle_state = runtime.replicated_branch_lifecycle(&lifecycle);
    acknowledge(&runtime, &replica, &lifecycle);
    assert_eq!(
        held_by(lifecycle_state.replication(), &replica),
        Some(REVISION)
    );

    for placement in [
        &kafka,
        &deduplicator,
        &window,
        &wasm,
        &materialized,
        &aggregated,
        &lifecycle,
    ] {
        let route = runtime
            .inner
            .state_replication_routing
            .resolve(placement)
            .assured("every installed replicated state has a resolved frame route");
        let admitted = route
            .state()
            .assured("a frame can borrow the current state");
        // Installing the first owner history wakes a replica once so it can read that history.
        // Consume that wake before checking whether a retired route receives a later one.
        let _ = admitted.replication().next_announcement().now_or_never();
        runtime.inner.state_replication_routing.retire(placement);
        runtime.handle_state_replication_ack(
            &replica,
            StateSyncAck {
                placement: placement.clone(),
                revision: rev(REVISION + 1),
            },
        );
        runtime.with_placement_replication(placement, CheckpointReplication::announced);
        assert!(route.state().is_none());
        assert_eq!(held_by(admitted.replication(), &replica), Some(REVISION));
        assert!(
            admitted
                .replication()
                .next_announcement()
                .now_or_never()
                .is_none()
        );
    }
}

#[test]
fn an_acknowledgement_or_announcement_of_a_placement_without_state_creates_nothing() {
    let runtime = Runtime::default();
    let replica = named::<ClusterNodeName>("node-2");
    let placements = [
        placement(
            RuntimeState::Correlator { schema: schema() },
            ModelKind::Correlator,
            "joined",
            None,
        ),
        placement(
            RuntimeState::Deduplicator { schema: schema() },
            ModelKind::Deduplicator,
            "dedup_orders",
            string_branch_key("tenant", "unknown"),
        ),
        placement(
            RuntimeState::BranchLru { schema: schema() },
            ModelKind::Deduplicator,
            "dedup_orders",
            None,
        ),
    ];
    for placement in &placements {
        acknowledge(&runtime, &replica, placement);
        runtime.with_placement_replication(placement, |_| {
            panic!("a placement this node holds no state for has no replication");
        });
    }
    assert!(runtime.inner.replicated_deduplicator_states.is_empty());
    assert!(runtime.inner.replicated_branch_lifecycles.is_empty());
}

#[test]
fn an_owners_announcement_wakes_the_replica_task_of_the_state_it_names() {
    let runtime = Runtime::default();
    let kafka = placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        None,
    );
    publish_current_assignment(&runtime, &kafka);
    let kafka_state = runtime
        .replicated_kafka_offset_state(kafka.clone(), None, Vec::new(), 0, None)
        .expect("Kafka offset state initializes");
    let replication = kafka_state.persistence.read().replication();
    assert!(
        replication.next_announcement().now_or_never().is_some(),
        "the initial owner history wakes the replica once"
    );
    assert!(
        replication.next_announcement().now_or_never().is_none(),
        "nothing was announced yet"
    );
    runtime.with_placement_replication(&kafka, CheckpointReplication::announced);
    assert!(
        replication.next_announcement().now_or_never().is_some(),
        "an announcement that arrived while nothing waited wakes the next wait"
    );
}

#[nervix_primitives::test]
async fn an_announcer_without_replicas_hands_its_announcement_back() {
    let runtime = Runtime::default();
    let kafka = placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        None,
    );
    publish_current_assignment(&runtime, &kafka);
    let assignment = runtime
        .replicated_kafka_offset_state(kafka.clone(), None, Vec::new(), 0, None)
        .assured("an installed offset state owns the announcer");
    let replication = assignment.persistence.read().replication();
    runtime.announce_checkpoint(&kafka, replication, 1);
    // A runtime that has not joined a cluster has no replicas, so its announcer ends at its first
    // step and hands the announcement back.
    nervix_primitives::task::yield_now().await;
    runtime.inner.state_replication_tasks.close();
    runtime.inner.state_replication_tasks.wait().await;
    assert!(
        !replication
            .offer(2, || BTreeSet::from([named("node-2")]))
            .is_empty(),
        "the next offer starts another announcer"
    );
}

#[nervix_primitives::test]
async fn an_announcer_of_a_stopping_runtime_ends() {
    let runtime = Runtime::default();
    let kafka = placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        None,
    );
    publish_current_assignment(&runtime, &kafka);
    let assignment = runtime
        .replicated_kafka_offset_state(kafka.clone(), None, Vec::new(), 0, None)
        .assured("an installed offset state owns the announcer");
    let replication = assignment.persistence.read().replication();
    runtime.inner.state_replication_tasks.close();
    runtime.announce_checkpoint(&kafka, replication, 1);
    runtime.inner.state_replication_tasks.wait().await;
    assert!(
        !replication
            .offer(2, || BTreeSet::from([named("node-2")]))
            .is_empty(),
        "an announcer that ended with its runtime hands its announcement back"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn runtime_shutdown_cancels_an_in_flight_checkpoint_announcement() {
    let runtime = Runtime::new();
    let local = named::<ClusterNodeName>("node-1");
    let replica = named::<ClusterNodeName>("node-2");
    attach_loopback_cluster(&runtime, &local).await;
    let kafka = placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        None,
    );
    runtime.publish_state_assignment(
        kafka.entity(),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: schema(),
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(local.clone()),
                executors: BTreeSet::from([local.clone()]),
                replicas: BTreeSet::from([replica.clone()]),
            }),
        },
    );
    let state = runtime
        .replicated_kafka_offset_state(kafka.clone(), Some(local), vec![replica.clone()], 0, None)
        .assured("the current offset state installs");
    let replication = state.persistence.read().replication();
    let route = runtime
        .inner
        .state_replication_routing
        .resolve(&kafka)
        .assured("the installed state publishes its announcement route");
    let announcer = route
        .offer(replication, 1, || BTreeSet::from([replica.clone()]))
        .pop()
        .assured("the first checkpoint starts an announcer");
    let announcing_runtime = runtime.clone();
    let mut announcing = Box::pin(async move {
        announcing_runtime.offer_to_replica(route, announcer).await;
    });
    assert!(
        announcing.as_mut().now_or_never().is_none(),
        "dispatch to a replica outside the loopback cluster is pending"
    );
    let announcing = runtime.inner.state_replication_tasks.spawn(announcing);
    let started = Instant::now();
    let (_, joined) = futures_util::join!(runtime.shutdown(), announcing);
    joined.assured("the cancelled announcement exits without a task failure");
    assert_eq!(
        Instant::now(),
        started,
        "terminal teardown cancels the pending offer without waiting for its dispatch deadline"
    );
    assert!(
        !replication
            .offer(2, || BTreeSet::from([replica]))
            .is_empty(),
        "cancelling the task returns its announcement to the retained state"
    );
}

/// The quorum wait registers before it reads, so the acknowledgement that satisfies it wakes it at
/// once: on a paused clock, no time passes between the commit and its completion. A lost wake-up
/// would leave the commit waiting.
#[nervix_primitives::test(start_paused = true)]
async fn a_committed_offset_completes_when_its_replica_acknowledges_it() {
    committed_offset_after_replica_delay(Duration::ZERO).await;
}

/// A native checkpoint may finish after a small command response deadline while still making
/// progress within its bulk operation. Its replica acknowledgement must complete the commit.
#[nervix_primitives::test(start_paused = true)]
async fn a_committed_offset_accepts_a_replica_finishing_a_native_bulk_transfer() {
    committed_offset_after_replica_delay(Duration::from_secs(6)).await;
}

/// A replica that is slow to report, while it lives, costs the commit latency and never fails it:
/// the commit still waits half an hour later and completes once the replica reports.
#[nervix_primitives::test(start_paused = true)]
async fn a_committed_offset_waits_for_a_replica_that_reports_late() {
    committed_offset_after_replica_delay(Duration::from_secs(30 * 60)).await;
}

async fn committed_offset_after_replica_delay(delay: Duration) {
    let runtime = Runtime::default();
    let owner = named::<ClusterNodeName>("node-1");
    let replica = named::<ClusterNodeName>("node-2");
    let kafka = placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        None,
    );
    publish_current_assignment(&runtime, &kafka);
    let mut assignment = runtime
        .replicated_kafka_offset_state(
            kafka.clone(),
            Some(owner.clone()),
            vec![replica.clone()],
            1,
            Some(&owner),
        )
        .expect("Kafka offset state initializes");
    let originator = assignment
        .originator
        .take()
        .expect("the primary originates the offsets");
    let started = Instant::now();
    let committing = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        async move {
            runtime
                .commit_domain_kafka_offset(
                    &UnitOffsetOriginator::new(originator),
                    DomainOffsetPosition {
                        topic: "orders".to_string(),
                        partition: 0,
                        offset: 43,
                    },
                )
                .await
        }
    });
    nervix_primitives::task::yield_now().await;
    runtime.handle_state_replication_ack(
        &replica,
        StateSyncAck {
            placement: kafka.clone(),
            revision: rev(0),
        },
    );
    nervix_primitives::task::yield_now().await;
    assert!(
        !committing.is_finished(),
        "an acknowledgement of an older revision does not complete the commit"
    );
    nervix_primitives::time::advance(delay).await;
    nervix_primitives::task::yield_now().await;
    assert!(
        !committing.is_finished(),
        "the commit must wait for the native checkpoint's replica acknowledgement"
    );
    runtime.handle_state_replication_ack(
        &replica,
        StateSyncAck {
            placement: kafka,
            revision: rev(1),
        },
    );
    committing
        .await
        .expect("the commit task does not panic")
        .expect("the replica's acknowledgement completes the commit");
    assert_eq!(
        Instant::now(),
        started + delay,
        "the acknowledgement, not the deadline, completed the commit"
    );
}

#[test]
fn an_older_acknowledgement_never_lowers_what_a_replica_holds() {
    let runtime = Runtime::default();
    let owner = named::<ClusterNodeName>("node-1");
    let replica = named::<ClusterNodeName>("node-2");
    let kafka = placement(
        RuntimeState::KafkaOffset,
        ModelKind::Ingestor,
        "orders",
        None,
    );
    publish_current_assignment(&runtime, &kafka);
    let assignment = runtime
        .replicated_kafka_offset_state(
            kafka.clone(),
            Some(owner.clone()),
            vec![replica.clone()],
            1,
            Some(&owner),
        )
        .expect("Kafka offset state initializes");
    for lsm in [5, 2] {
        runtime.handle_state_replication_ack(
            &replica,
            StateSyncAck {
                placement: kafka.clone(),
                revision: rev(lsm),
            },
        );
    }
    let offsets = assignment.persistence.read();
    assert!(
        offsets.wait_for_replica_quorum(5).now_or_never().is_some(),
        "a replica that reported revision 5 completes the quorum of revision 5"
    );
    assert!(
        offsets.wait_for_replica_quorum(6).now_or_never().is_none(),
        "no replica reported revision 6"
    );
}

#[test]
fn holding_a_replica_copy_keeps_the_newer_revision_and_moves_its_payload() {
    let runtime = Runtime::default();
    let deduplicator = placement(
        RuntimeState::Deduplicator { schema: schema() },
        ModelKind::Deduplicator,
        "dedup_orders",
        string_branch_key("tenant", "acme"),
    );
    let lifecycle = runtime.replicated_branch_lifecycle(
        &deduplicator
            .branch_lifecycle()
            .assured("a branch state has a lifecycle"),
    );
    lifecycle.hold_passive_checkpoint(&deduplicator, rev(2));
    lifecycle.hold_passive_checkpoint(&deduplicator, rev(1));
    let held = lifecycle
        .passive_checkpoint(&deduplicator)
        .expect("the replica holds a copy");
    assert_eq!(held, rev(2), "an older copy never replaces a newer one");
}

#[test]
fn a_replica_decodes_each_branch_lifecycle_once_and_prunes_the_branches_it_drops() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let deduplicator = named::<ModelName>("dedup_orders");
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::Deduplicator,
        deduplicator.clone(),
    );
    let branch_lru = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::BranchLru,
            ModelKind::Deduplicator,
            deduplicator.clone(),
            None,
        )
        .expect("the published identity places the branch lifecycle");
    let lifecycle = runtime.replicated_branch_lifecycle(&branch_lru);
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let branch_placement = |branch: &Option<BranchKey>| {
        runtime
            .state_placement(
                &domain,
                RuntimeStateKind::Deduplicator,
                ModelKind::Deduplicator,
                deduplicator.clone(),
                branch.clone(),
            )
            .expect("the published identity places the branch state")
    };
    let acme_placement = branch_placement(&acme);
    let beta_placement = branch_placement(&beta);
    for placement in [&acme_placement, &beta_placement] {
        lifecycle.hold_passive_checkpoint(placement, rev(1));
    }

    runtime
        .install_replica_branch_lru_snapshot(
            &branch_lru,
            &lifecycle,
            branch_lifecycle_snapshot(1, &[acme.clone(), beta.clone()]),
        )
        .expect("a lifecycle naming both branches installs");
    assert!(
        lifecycle
            .latest()
            .expect("a lifecycle is held")
            .branches()
            .expect("the lifecycle decodes")
            .names(acme.as_ref())
    );
    assert!(
        lifecycle
            .latest()
            .expect("a lifecycle is held")
            .branches()
            .expect("the lifecycle decodes")
            .names(beta.as_ref())
    );
    let held = lifecycle
        .latest()
        .expect("the replica holds the lifecycle it installed");
    let first = held.branches().expect("the lifecycle decodes");
    let again = held.branches().expect("the lifecycle decodes");
    assert!(
        std::ptr::eq(first, again),
        "a lifecycle checkpoint decodes its branches once"
    );

    runtime
        .install_replica_branch_lru_snapshot(
            &branch_lru,
            &lifecycle,
            branch_lifecycle_snapshot(2, std::slice::from_ref(&acme)),
        )
        .expect("a newer lifecycle without beta installs");
    assert!(
        !lifecycle
            .latest()
            .expect("a lifecycle is held")
            .branches()
            .expect("the lifecycle decodes")
            .names(beta.as_ref())
    );
    assert!(lifecycle.passive_checkpoint(&acme_placement).is_some());
    assert!(
        !lifecycle.passive_checkpoint(&beta_placement).is_some(),
        "the checkpoint of a branch the lifecycle dropped is dropped with it"
    );

    runtime
        .install_replica_branch_lru_snapshot(
            &branch_lru,
            &lifecycle,
            branch_lifecycle_snapshot(1, &[acme, beta.clone()]),
        )
        .expect("an older lifecycle arriving late decodes");
    let held = lifecycle.latest().expect("the replica holds a lifecycle");
    assert_eq!(
        held.lsm(),
        2,
        "a late older lifecycle never replaces a newer one"
    );
    assert!(
        !lifecycle
            .latest()
            .expect("a lifecycle is held")
            .branches()
            .expect("the lifecycle decodes")
            .names(beta.as_ref())
    );
}

#[test]
fn assignment_replacement_purges_superseded_passive_guest_generations() {
    use nervix_models::{WasmStateGeneration, WasmStateGenerations};

    let runtime = Runtime::new();
    let branch = string_branch_key("tenant", "acme");
    let guest = placement(
        RuntimeState::WasmProcessor {
            schema: schema(),
            generation: WasmStateGeneration::FIRST,
        },
        ModelKind::WasmProcessor,
        "guest",
        branch.clone(),
    );
    let publish = |generations| {
        runtime.publish_state_assignment(
            guest.entity(),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: schema(),
                    wasm_state_generations: Some(generations),
                },
                checkpoint_owners: None,
            },
        );
    };
    let mut generations = WasmStateGenerations::first();
    publish(generations.clone());
    let lifecycle = runtime.replicated_branch_lifecycle(
        &guest
            .branch_lifecycle()
            .assured("a guest branch has an entity lifecycle"),
    );
    lifecycle.hold_passive_checkpoint(&guest, rev(9));
    let retained = lifecycle
        .passive_checkpoint(&guest)
        .assured("the current generation is held");
    let mut current = guest.clone();
    current.state = RuntimeState::WasmProcessor {
        schema: schema(),
        generation: generations.begin_every_branch(),
    };
    publish(generations);
    lifecycle.hold_passive_checkpoint(&current, rev(1));
    runtime
        .purge_stale_runtime_state(&guest.domain)
        .assured("assignment cleanup succeeds");
    assert!(lifecycle.passive_checkpoint(&guest).is_none());
    let held = lifecycle
        .passive_checkpoint(&current)
        .assured("the current generation remains held");
    assert_eq!(held, rev(1));
    assert_eq!(
        retained,
        rev(9),
        "the revision read before cleanup stays what it was"
    );
}

#[nervix_primitives::test]
async fn a_replica_task_restores_the_stored_branch_lifecycle_only_while_it_holds_none() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let domain = domain("default");
    let deduplicator = named::<ModelName>("dedup_orders");
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::Deduplicator,
        deduplicator.clone(),
    );
    let branch_lru = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::BranchLru,
            ModelKind::Deduplicator,
            deduplicator,
            None,
        )
        .expect("the published identity places the branch lifecycle");
    let acme = string_branch_key("tenant", "acme");
    let stored = branch_lifecycle_snapshot(4, std::slice::from_ref(&acme));
    runtime
        .inner
        .state_store
        .as_ref()
        .expect("the runtime has a state store")
        .persist_latest_snapshot(&branch_lru, stored.lsm, &stored.payload)
        .expect("the lifecycle persists");
    let lifecycle = runtime.replicated_branch_lifecycle(&branch_lru);
    assert!(lifecycle.latest().is_none());

    runtime
        .restore_replica_branch_lifecycle(&branch_lru, &lifecycle)
        .expect("the stored lifecycle reads");

    assert_eq!(lifecycle.latest().map(|held| held.lsm()), Some(4));
    assert!(
        lifecycle
            .latest()
            .expect("a lifecycle is held")
            .branches()
            .expect("the lifecycle decodes")
            .names(acme.as_ref())
    );

    lifecycle.install(StdArc::new(BranchLifecycleCheckpoint::new(
        branch_lifecycle_snapshot(6, &[]),
    )));
    runtime
        .restore_replica_branch_lifecycle(&branch_lru, &lifecycle)
        .expect("a held lifecycle needs no read");
    assert_eq!(
        lifecycle.latest().map(|held| held.lsm()),
        Some(6),
        "the stored lifecycle never replaces one the replica already holds"
    );
}

/// Two replicas are assigned: `node-2` is on the member list with no listener at its endpoint, and
/// `node-3` is healthy and connected over a real loopback transport. Offers to `node-3` must arrive
/// without waiting for `node-2`.
#[nervix_primitives::test]
async fn a_healthy_replica_hears_every_new_copy_while_another_replica_has_no_listener() {
    use crate::application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling};

    let authority = TestCertificateAuthority::generate();
    let owner = named::<ClusterNodeName>("node-1");
    let blocked = named::<ClusterNodeName>("node-2");
    let healthy = named::<ClusterNodeName>("node-3");

    let owner_transport = authority.interconnect("test", &owner).await;
    let (healthy_transport, mut received) =
        authority.receiving_interconnect("test", &healthy).await;
    // Claim an ephemeral port and immediately drop the listener so `blocked` has a registered
    // endpoint that never answers while membership still lists it as live.
    let dead_listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("ephemeral port binds");
    let dead_addr = dead_listener.local_addr().expect("local addr reads");
    drop(dead_listener);

    owner_transport.register_outbound_target(blocked.clone(), dead_addr.into());
    owner_transport
        .register_outbound_target(healthy.clone(), healthy_transport.local_addr().into());
    owner_transport.replace_live_nodes(&BTreeSet::from([
        owner.clone(),
        blocked.clone(),
        healthy.clone(),
    ]));

    let runtime = Runtime::default();
    attach_loopback_cluster_over(&runtime, &owner, owner_transport.clone()).await;

    let relay = placement(
        RuntimeState::MaterializedRelay { schema: schema() },
        ModelKind::Relay,
        "latest_orders",
        None,
    );
    runtime.publish_state_assignment(
        relay.entity(),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: schema(),
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(owner.clone()),
                executors: BTreeSet::from([owner.clone()]),
                replicas: BTreeSet::from([blocked.clone(), healthy.clone()]),
            }),
        },
    );
    let state = runtime.replicated_materialized_stream_state(
        relay.clone(),
        StdArc::new(arrow_schema::Schema::empty()),
        None,
        Vec::new(),
        None,
    );
    let replication = state.persistence.read().replication();

    for expected_lsm in [1_u64, 2_u64] {
        runtime.announce_checkpoint(&relay, replication, expected_lsm);
        let frame = nervix_primitives::time::timeout(Duration::from_secs(5), received.recv())
            .await
            .expect("the healthy replica hears each new copy without waiting on the blocked one")
            .expect("the healthy transport stays open");
        let Envelope::Control(nervix_interconnect::ControlEnvelope::StateCheckpointAvailable(
            offered,
        )) = frame.envelope
        else {
            panic!("expected a checkpoint offer, got {:?}", frame.envelope);
        };
        assert_eq!(offered.checkpoint.lsm(), expected_lsm);
    }

    runtime.shutdown().await;
    healthy_transport.shutdown(test_teardown_ceiling()).await;
    owner_transport.shutdown(test_teardown_ceiling()).await;
}

/// Offering many revisions while a replica is absent from membership must keep at most one task
/// waiting for its return, and that task must end as soon as the schedule stops naming the replica.
#[nervix_primitives::test]
async fn many_copies_for_an_absent_replica_leave_one_waiting_task_that_ends_when_unassigned() {
    use crate::application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling};

    let authority = TestCertificateAuthority::generate();
    let owner = named::<ClusterNodeName>("node-1");
    let absent = named::<ClusterNodeName>("node-2");
    let owner_transport = authority.interconnect("test", &owner).await;
    owner_transport.replace_live_nodes(&BTreeSet::from([owner.clone()]));

    let runtime = Runtime::default();
    attach_loopback_cluster_over(&runtime, &owner, owner_transport.clone()).await;
    let baseline_tasks = runtime.inner.state_replication_tasks.tracker.len();

    let relay = placement(
        RuntimeState::MaterializedRelay { schema: schema() },
        ModelKind::Relay,
        "latest_orders",
        None,
    );
    let publish_replicas = |replicas: BTreeSet<ClusterNodeName>| {
        runtime.publish_state_assignment(
            relay.entity(),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: schema(),
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner.clone()]),
                    replicas,
                }),
            },
        );
    };
    publish_replicas(BTreeSet::from([absent.clone()]));
    let state = runtime.replicated_materialized_stream_state(
        relay.clone(),
        StdArc::new(arrow_schema::Schema::empty()),
        None,
        Vec::new(),
        None,
    );
    let replication = state.persistence.read().replication();

    for lsm in 1..=20_u64 {
        runtime.announce_checkpoint(&relay, replication, lsm);
        nervix_primitives::task::yield_now().await;
    }
    nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        runtime.inner.state_replication_tasks.tracker.len(),
        baseline_tasks + 1,
        "twenty missed copies for an absent replica must leave exactly one return-wait task"
    );

    // Dropping the absent replica from the schedule ends its wait without waiting for shutdown.
    publish_replicas(BTreeSet::new());
    nervix_primitives::time::timeout(Duration::from_secs(5), async {
        while runtime.inner.state_replication_tasks.tracker.len() != baseline_tasks {
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the return-wait task ends once the schedule stops naming the replica");

    runtime.shutdown().await;
    owner_transport.shutdown(test_teardown_ceiling()).await;
}

/// Many changed-branch publications while a replica is absent must leave at most one return-wait
/// task, which ends when the schedule drops the replica.
#[nervix_primitives::test]
async fn many_changed_branch_offers_for_an_absent_replica_leave_one_waiting_task_that_ends_when_unassigned()
 {
    use crate::application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling};

    let authority = TestCertificateAuthority::generate();
    let owner = named::<ClusterNodeName>("node-1");
    let absent = named::<ClusterNodeName>("node-2");
    let owner_transport = authority.interconnect("test", &owner).await;
    owner_transport.replace_live_nodes(&BTreeSet::from([owner.clone()]));

    let runtime = Runtime::default();
    attach_loopback_cluster_over(&runtime, &owner, owner_transport.clone()).await;
    let baseline_tasks = runtime.inner.state_replication_tasks.tracker.len();

    let branch_lru = placement(
        RuntimeState::BranchLru { schema: schema() },
        ModelKind::Deduplicator,
        "dedup_orders",
        None,
    );
    let publish_replicas = |replicas: BTreeSet<ClusterNodeName>| {
        runtime.publish_state_assignment(
            branch_lru.entity(),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: schema(),
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner.clone()]),
                    replicas,
                }),
            },
        );
    };
    publish_replicas(BTreeSet::from([absent.clone()]));
    let lifecycle = runtime.replicated_branch_lifecycle(&branch_lru);

    for _ in 0..20 {
        runtime.offer_changed_branches_to(&absent, &branch_lru, &lifecycle);
        nervix_primitives::task::yield_now().await;
    }
    nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        runtime.inner.state_replication_tasks.tracker.len(),
        baseline_tasks + 1,
        "twenty changed-branch publications for an absent replica must leave one return-wait task"
    );

    publish_replicas(BTreeSet::new());
    nervix_primitives::time::timeout(Duration::from_secs(5), async {
        while runtime.inner.state_replication_tasks.tracker.len() != baseline_tasks {
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the changed-branch return-wait task ends once the schedule stops naming the replica");

    runtime.shutdown().await;
    owner_transport.shutdown(test_teardown_ceiling()).await;
}
