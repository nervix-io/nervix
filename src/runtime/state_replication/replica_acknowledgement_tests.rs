//! Layer: test harness.
//! Owns: what an owner learns of its replica's copies when membership drops it before it takes an
//! acknowledgement, how long the replica waits to tell it, and what it learns of a relay's rows its
//! replica had before, over a real loopback connection.
//! May depend on: the runtime's replica acknowledgements, its Kafka position and relay replica
//! tasks and the remote owner of a branch-keyed entity, the replica acknowledgement hold and
//! runtime test fixtures.
//! Must not know: production scheduling or control-plane orchestration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_interconnect::{
    ControlEnvelope, DescribeKafkaOffsets, IncomingEnvelopes, KafkaOffsetRevision,
    StateReplicationAck, Transport, TransportOptions,
};
use nervix_models::NodeEndpoint;
use nervix_primitives::time::{sleep, timeout};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        kafka_offset_state::KafkaOffsetStateRead,
        state_snapshot_transfer::DescribedStateSnapshot,
        test_fixtures::{
            attach_loopback_cluster_over, domain, named, publish_state_identity, string_branch_key,
        },
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for something that has to happen.
const PATIENCE: Duration = Duration::from_secs(30);

fn rev(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(nervix_models::CheckpointLineage::new(0), lsm)
}

/// A replica, and the owner of the state it copies on another node, joined by a real connection.
struct ReplicaAndOwner {
    runtime: Runtime,
    replica: ClusterNodeName,
    owner: ClusterNodeName,
    replica_transport: Transport,
    owner_transport: Transport,
    /// What the owner's node receives.
    received: IncomingEnvelopes,
}

impl ReplicaAndOwner {
    /// Both nodes, each a member to the other. The owner answers every question about a Kafka
    /// position with: this replica holds the newest one.
    async fn connected() -> Self {
        let authority = TestCertificateAuthority::generate();
        let replica = named::<ClusterNodeName>("node-2");
        let owner = named::<ClusterNodeName>("node-1");
        let (owner_transport, received) = authority
            .interconnect_at(
                "test",
                &owner,
                "127.0.0.1:0"
                    .parse()
                    .assured("a loopback address with no port of its own parses"),
                TransportOptions::default(),
                nervix_execution::Executor::default(),
            )
            .await;
        owner_transport
            .register_handler::<DescribeKafkaOffsets, _, _>(|_context, _request| async {
                Ok(KafkaOffsetRevision::Current)
            })
            .assured("the owner registers its handler once");
        let replica_transport = authority.interconnect("test", &replica).await;
        let runtime = Runtime::default();
        attach_loopback_cluster_over(&runtime, &replica, replica_transport.clone()).await;
        let nodes = Self {
            runtime,
            replica,
            owner,
            replica_transport,
            owner_transport,
            received,
        };
        nodes.name_the_owner();
        nodes
    }

    /// Takes the owner out of the replica's membership, as a node that answers no more is.
    fn drop_the_owner(&self) {
        self.replica_transport
            .replace_live_nodes(&BTreeSet::from([self.replica.clone()]));
    }

    /// Names the owner a member to the replica, at the address it serves.
    fn name_the_owner(&self) {
        self.replica_transport.register_outbound_target(
            self.owner.clone(),
            NodeEndpoint::from(self.owner_transport.local_addr()),
        );
        self.replica_transport
            .replace_live_nodes(&BTreeSet::from([self.replica.clone(), self.owner.clone()]));
    }

    fn hold_acknowledgements(&self) {
        self.runtime
            .inner
            .fault_injection
            .hold_replica_acknowledgements(self.replica.clone(), self.owner.clone());
    }

    fn release_acknowledgements(&self) {
        self.runtime
            .inner
            .fault_injection
            .release_replica_acknowledgements(&self.replica, &self.owner);
    }

    /// Waits until an acknowledgement is about to set out for the owner.
    async fn until_an_acknowledgement_sets_out(&self) {
        let held = self
            .runtime
            .inner
            .fault_injection
            .wait_for_held_replica_acknowledgement(&self.replica, &self.owner);
        timeout(PATIENCE, held)
            .await
            .expect("the replica acknowledges the copy it holds");
    }

    /// Waits until an acknowledgement ended because the owner was no member.
    async fn until_the_owner_missed_an_acknowledgement(&self) {
        let missed = self
            .runtime
            .inner
            .fault_injection
            .wait_for_undelivered_replica_acknowledgement(&self.replica, &self.owner);
        timeout(PATIENCE, missed)
            .await
            .expect("an acknowledgement ends once its owner is no member");
    }

    /// The next acknowledgement the owner's node receives, or nothing when none arrives in time.
    async fn next_acknowledgement(&mut self) -> Option<StateReplicationAck> {
        let received = timeout(PATIENCE, self.received.recv()).await.ok()?;
        let envelope = received
            .expect("the owner's transport runs for as long as the test")
            .envelope;
        let Envelope::Control(ControlEnvelope::StateReplicationAck(acknowledgement)) = envelope
        else {
            panic!("the owner receives nothing but acknowledgements: {envelope:?}");
        };
        Some(acknowledgement)
    }

    async fn shut_down(self) {
        self.replica_transport
            .shutdown(test_teardown_ceiling())
            .await;
        self.owner_transport.shutdown(test_teardown_ceiling()).await;
    }
}

/// The state of one branch of a deduplicator, placed on `runtime`.
fn branch_placement(runtime: &Runtime) -> RuntimeStatePlacement {
    let domain = domain("default");
    let identifier = named::<ModelName>("dedup_orders");
    publish_state_identity(
        runtime,
        &domain,
        ModelKind::Deduplicator,
        identifier.clone(),
    );
    runtime
        .state_placement(
            &domain,
            RuntimeStateKind::Deduplicator,
            ModelKind::Deduplicator,
            identifier,
            string_branch_key("tenant", "a"),
        )
        .expect("the published identity places the state of a branch")
}

/// The position of one Kafka ingestor: the owner that committed it, and the replica that holds the
/// same position.
struct ReplicatedPosition {
    committed: u64,
    owner: KafkaOffsetStateRead,
    replica: KafkaOffsetSnapshotInstaller,
    /// What the replica holds, whichever assignment it holds it under.
    copy: Arc<ReplicatedKafkaOffsetState>,
    roles: StateReplicationRoles,
}

impl ReplicatedPosition {
    /// The owner commits a position that both nodes hold and that the owner does not know its
    /// replica to hold.
    fn held_by_both(nodes: &ReplicaAndOwner) -> Self {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::KafkaOffset,
            kind: ModelKind::Ingestor,
            identifier: named("source"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let roles =
            StateReplicationRoles::new(Some(nodes.owner.clone()), vec![nodes.replica.clone()], 1);
        let owned = Arc::new(
            ReplicatedKafkaOffsetState::new(placement.clone(), None)
                .assured("a position nobody committed yet is valid"),
        );
        let originator =
            ReplicatedKafkaOffsetState::bind(&owned, roles.clone(), Some(&nodes.owner), 2)
                .originator
                .assured("the owner commits positions");
        let committed = originator
            .apply_committed_offset(&DomainOffsetPosition {
                topic: "events".to_string(),
                partition: 0,
                offset: 9,
            })
            .assured("the owner's assignment is current");
        let owner = originator.read().clone();
        // The owner's ledger counts only the reports of the history it publishes the position in.
        owner
            .replication()
            .set_lineage(nervix_models::CheckpointLineage::new(0));
        let captured = owner
            .latest_snapshot()
            .assured("a committed position captures");
        let copy = Arc::new(
            ReplicatedKafkaOffsetState::new(placement, Some(captured))
                .assured("the replica reads the copy its owner captured"),
        );
        let replica = Self::assign_replica(&copy, &roles, nodes);
        Self {
            committed,
            owner,
            replica,
            copy,
            roles,
        }
    }

    /// Makes the replica's node a replica of the position, in place of what it was before.
    fn assign_replica(
        copy: &Arc<ReplicatedKafkaOffsetState>,
        roles: &StateReplicationRoles,
        nodes: &ReplicaAndOwner,
    ) -> KafkaOffsetSnapshotInstaller {
        ReplicatedKafkaOffsetState::bind(copy, roles.clone(), Some(&nodes.replica), 2)
            .installer
            .assured("the replica installs copies")
    }
}

/// Membership drops the owner of an ingestor's position before it takes the replica's
/// acknowledgement. The owner's commit waits for that acknowledgement, and nothing makes the
/// replica look at the position again meanwhile, as the ingestor reads nothing while it waits. The
/// owner learns of the replica's copy once it is back, and the commit goes on.
#[nervix_primitives::test]
async fn a_commit_goes_on_once_the_owner_that_missed_its_acknowledgement_is_back() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let position = ReplicatedPosition::held_by_both(&nodes);
    let (shutdown, _) = watch::channel(false);
    nodes.hold_acknowledgements();
    let replicating = nodes
        .runtime
        .spawn_kafka_offset_replica_poll_task(&shutdown, position.replica)
        .assured("the replica's assignment names an owner");
    nodes.until_an_acknowledgement_sets_out().await;
    nodes.drop_the_owner();
    nodes.release_acknowledgements();
    nodes.until_the_owner_missed_an_acknowledgement().await;
    assert!(
        position
            .owner
            .wait_for_replica_quorum(position.committed)
            .now_or_never()
            .is_none(),
        "the commit waits for the acknowledgement the owner missed"
    );
    nodes.name_the_owner();

    let acknowledged = nodes.next_acknowledgement().await.expect(
        "the owner is back and still does not know which position its replica holds, so its \
         commit waits forever",
    );
    let revision = CheckpointRevision::new(acknowledged.lineage, acknowledged.lsm);
    assert_eq!(revision, rev(position.committed));
    position
        .owner
        .replication()
        .record_in_line(&nodes.replica, revision);
    timeout(
        PATIENCE,
        position.owner.wait_for_replica_quorum(position.committed),
    )
    .await
    .expect("the commit goes on once the owner knows of the copy");

    shutdown.send_replace(true);
    timeout(PATIENCE, replicating)
        .await
        .expect("the replica task ends when it is told to stop")
        .assured("the replica task never panics");
    nodes.shut_down().await;
}

/// The owner that missed an acknowledgement never comes back. The replica's task, which waits for
/// it, still ends when it is told to stop, as a stopping domain and a new schedule tell it to.
#[nervix_primitives::test]
async fn a_replica_that_waits_for_an_owner_that_never_returns_ends_when_told_to_stop() {
    let nodes = ReplicaAndOwner::connected().await;
    let position = ReplicatedPosition::held_by_both(&nodes);
    let (shutdown, _) = watch::channel(false);
    nodes.hold_acknowledgements();
    let mut replicating = nodes
        .runtime
        .spawn_kafka_offset_replica_poll_task(&shutdown, position.replica)
        .assured("the replica's assignment names an owner");
    nodes.until_an_acknowledgement_sets_out().await;
    nodes.drop_the_owner();
    nodes.release_acknowledgements();
    nodes.until_the_owner_missed_an_acknowledgement().await;
    assert!(
        timeout(Duration::from_millis(200), &mut replicating)
            .await
            .is_err(),
        "the replica task runs on until it is told to stop"
    );

    shutdown.send_replace(true);
    timeout(PATIENCE, replicating)
        .await
        .expect("the replica task ends when it is told to stop, though its owner is still away")
        .assured("the replica task never panics");
    nodes.shut_down().await;
}

/// A new schedule replaces the replica's assignment while its acknowledgement waits for the owner.
/// The copy is not that assignment's to report any more, so it tells the owner nothing once the
/// owner is back. The new assignment synchronizes and acknowledges on its own.
#[nervix_primitives::test]
async fn a_replaced_replica_assignment_acknowledges_nothing_once_the_owner_is_back() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let position = ReplicatedPosition::held_by_both(&nodes);
    nodes.hold_acknowledgements();
    nodes.release_acknowledgements();
    nodes.drop_the_owner();
    let acknowledging = nervix_primitives::task::spawn({
        let runtime = nodes.runtime.clone();
        let owner = nodes.owner.clone();
        let replica = position.replica.clone();
        let held = rev(position.committed);
        async move {
            runtime
                .acknowledge_replica_copy(
                    &owner,
                    replica.read().placement(),
                    held,
                    || replica.acknowledged_revision().ok(),
                    std::future::pending(),
                )
                .await;
        }
    });
    nodes.until_the_owner_missed_an_acknowledgement().await;
    let successor = ReplicatedPosition::assign_replica(&position.copy, &position.roles, &nodes);
    nodes.name_the_owner();
    timeout(PATIENCE, acknowledging)
        .await
        .expect("a replaced assignment has nothing left to acknowledge")
        .assured("the acknowledgement never panics");
    assert!(
        nodes.received.try_recv().is_err(),
        "the owner learns nothing through an assignment that was replaced"
    );
    assert_eq!(
        successor
            .acknowledged_revision()
            .assured("the new assignment is current"),
        rev(position.committed)
    );
    nodes.shut_down().await;
}

/// Membership drops the owner before it takes the acknowledgement of a branch's copy, and the
/// replica holds a newer copy by the time the owner is back. The owner learns of the newer one.
#[nervix_primitives::test]
async fn an_owner_that_is_back_learns_of_the_newest_copy_its_replica_holds() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let placement = branch_placement(&nodes.runtime);
    let lifecycle = Arc::new(ReplicatedBranchLifecycle::default());
    let (_stop, stopping) = watch::channel(false);
    let owner = RemoteStateOwner::new(
        nodes.runtime.clone(),
        nodes.owner.clone(),
        lifecycle.clone(),
        stopping,
    );
    nodes.hold_acknowledgements();
    nodes.release_acknowledgements();
    lifecycle.hold_passive_checkpoint(&placement, rev(7));
    owner.acknowledge(&placement, rev(7));
    let first = nodes
        .next_acknowledgement()
        .await
        .expect("an acknowledgement reaches an owner that is a member");
    assert_eq!(first.lsm, 7);

    nodes.drop_the_owner();
    lifecycle.hold_passive_checkpoint(&placement, rev(8));
    owner.acknowledge(&placement, rev(8));
    nodes.until_the_owner_missed_an_acknowledgement().await;
    lifecycle.hold_passive_checkpoint(&placement, rev(9));
    nodes.name_the_owner();
    let second = nodes
        .next_acknowledgement()
        .await
        .expect("the owner is back and still does not know which copy its replica holds");
    assert_eq!(
        second.lsm, 9,
        "the replica acknowledges the newest copy it holds, not the one its owner missed"
    );
    nodes.shut_down().await;
}

/// The replica task of a branch-keyed entity goes on while the acknowledgements of its branches are
/// on their way. One that waits for an owner that is away ends with the task, however the task
/// ends.
#[nervix_primitives::test]
async fn an_acknowledgement_waiting_for_its_owner_ends_with_the_replica_task() {
    let nodes = ReplicaAndOwner::connected().await;
    let placement = branch_placement(&nodes.runtime);
    let lifecycle = Arc::new(ReplicatedBranchLifecycle::default());
    let (_stop, stopping) = watch::channel(false);
    let owner = RemoteStateOwner::new(
        nodes.runtime.clone(),
        nodes.owner.clone(),
        lifecycle.clone(),
        stopping,
    );
    nodes.hold_acknowledgements();
    nodes.release_acknowledgements();
    nodes.drop_the_owner();
    lifecycle.hold_passive_checkpoint(&placement, rev(7));
    owner.acknowledge(&placement, rev(7));
    nodes.until_the_owner_missed_an_acknowledgement().await;
    assert!(
        Arc::strong_count(&lifecycle) > 2,
        "the acknowledgement waits beside the task, and reads what the replica holds once its \
         owner is back"
    );

    drop(owner);
    timeout(PATIENCE, async {
        while Arc::strong_count(&lifecycle) > 1 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the acknowledgement ends with the replica task it belongs to");
    nodes.shut_down().await;
}

/// A materialized relay the replica copies from an owner that has nothing newer than the replica.
struct ReplicatedRelay {
    copy: MaterializedRelaySnapshotInstaller,
    /// Whether the replica asked its owner for newer rows.
    asked: watch::Receiver<bool>,
}

impl ReplicatedRelay {
    /// The relay without a row on either node.
    fn of(nodes: &ReplicaAndOwner) -> Self {
        let (asking, asked) = watch::channel(false);
        nodes
            .owner_transport
            .register_handler::<DescribeStateSnapshot, _, _>(move |_context, _request| {
                asking.send_replace(true);
                async { Ok(DescribedStateSnapshot::Current) }
            })
            .assured("the owner registers its handler once");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("default"),
            state: RuntimeState::MaterializedRelay {
                schema: nervix_models::SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: named("last_orders"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement,
            Self::row().arrow_schema(),
        ));
        let roles =
            StateReplicationRoles::new(Some(nodes.owner.clone()), vec![nodes.replica.clone()], 0);
        let copy = ReplicatedMaterializedRelayState::bind(&state, roles, Some(&nodes.replica), 2)
            .installer
            .assured("the replica installs copies");
        Self { copy, asked }
    }

    fn row() -> crate::runtime_schema::RuntimeRow {
        test_runtime_row([("value".to_string(), RuntimeValue::I64(1))])
    }

    /// The replica took the relay's row from its owner at revision `lsm`.
    fn copied_at(&self, lsm: u64) {
        let row = Self::row();
        let generation = MaterializedGeneration::new(
            lsm,
            lsm,
            1,
            row.arrow_schema(),
            vec![MaterializedGenerationRecord {
                _identity: None,
                branch: None,
                row,
            }],
        );
        self.copy
            .install(RestoredMaterializedSnapshot::from_captured_generation(
                &nervix_execution::Executor::default(),
                generation,
            ))
            .assured("the first copy of a relay installs");
    }

    /// Runs the relay's replica task until it has asked its owner and is through with the answer.
    async fn follow_once(mut self, nodes: &ReplicaAndOwner) {
        let (shutdown, _) = watch::channel(false);
        let replicating = nodes
            .runtime
            .spawn_materialized_stream_replica_poll_task(&shutdown, self.copy)
            .assured("the replica's assignment names an owner");
        timeout(PATIENCE, self.asked.wait_for(|asked| *asked))
            .await
            .expect("a replica task that starts asks its owner for newer rows")
            .assured("the owner's handler lives as long as its transport");
        shutdown.send_replace(true);
        timeout(PATIENCE, replicating)
            .await
            .expect("the replica task ends when it is told to stop")
            .assured("the replica task never panics");
    }
}

/// The owner of a materialized relay does not know that its replica has its rows: the replica task
/// that took them ended before it could tell, or the owner opened the relay again. A quiet relay
/// gives the replica nothing newer to take, and an owner that claimed a row waits for exactly this
/// report before the row's former unit drops it. So a replica task that starts tells the owner what
/// the replica has.
#[nervix_primitives::test]
async fn a_relay_replica_that_starts_again_tells_its_owner_of_the_rows_it_has() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let relay = ReplicatedRelay::of(&nodes);
    relay.copied_at(5);
    let placement = relay.copy.read().placement().clone();

    relay.follow_once(&nodes).await;

    let acknowledged = nodes
        .next_acknowledgement()
        .await
        .expect("the owner has nothing newer and still learns which rows its replica has");
    assert_eq!(acknowledged.placement, placement.to_remote());
    assert_eq!(
        CheckpointRevision::new(acknowledged.lineage, acknowledged.lsm),
        rev(5)
    );
    assert!(
        nodes.received.try_recv().is_err(),
        "the replica tells its owner once"
    );
    nodes.shut_down().await;
}

/// A relay that never had a row has no revision a replica could report, and its owner waits for
/// none.
#[nervix_primitives::test]
async fn a_relay_replica_without_a_row_tells_its_owner_nothing() {
    let mut nodes = ReplicaAndOwner::connected().await;

    ReplicatedRelay::of(&nodes).follow_once(&nodes).await;

    assert!(
        nodes.received.try_recv().is_err(),
        "there is no copy to report"
    );
    nodes.shut_down().await;
}
