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
        Self::with_runtime(Runtime::default()).await
    }

    async fn with_runtime(runtime: Runtime) -> Self {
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

    async fn with_persistence() -> (Self, tempfile::TempDir) {
        let directory = tempfile::tempdir().expect("the replica storage directory opens");
        let db = fjall::Database::builder(directory.path())
            .open()
            .expect("the replica state database opens");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("the replica opens persisted state");
        (Self::with_runtime(runtime).await, directory)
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

fn recovery_request(
    nodes: &ReplicaAndOwner,
    placement: &RuntimeStatePlacement,
    round_sequence: u64,
) -> nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
    nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
        round: nervix_interconnect::ForcedOwnershipRecoveryRound {
            leader_term: 1,
            coordination: CoordinationIdentity::new(nodes.owner.clone(), 1, round_sequence),
        },
        recovery_budget: nervix_models::ClusterParameterDuration::try_from(
            nervix_models::ClusterParameterValues::default().forced_recovery_budget(),
        )
        .assured("the default recovery budget fits the request"),
        operation_id: format!("prepared-recovery-{round_sequence}"),
        source: nodes.owner.clone(),
        destination: nodes.replica.clone(),
        destination_incarnation: ClusterNodeIncarnation::new(1),
        domain: placement.domain.clone(),
        unit: placement.unit,
        entity: placement.entity().node,
        base_schedule_fingerprint: [3; 32],
        target_schedule_fingerprint: [4; 32],
    }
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

/// The leader may prepare a replica's takeover while the former owner can still reach it.
/// A copy saved after preparation must not be confirmed until that takeover is rejected.
#[nervix_primitives::test]
async fn a_prepared_recovery_holds_a_newer_replica_confirmation_until_discard() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let placement = branch_placement(&nodes.runtime);
    let entity = DomainNodeRef::node_in(
        placement.domain.clone(),
        placement.kind,
        placement.identifier.clone(),
    );
    let request = recovery_request(&nodes, &placement, 1);
    let transition = ForcedRuntimeStateRecoveryTransition::from_request(&request, &entity);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &request,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            rev(7).lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("the replica fences confirmations before selecting copies");
    nodes
        .runtime
        .stage_forced_recovery_preparation(&request.round, &transition, Vec::new())
        .assured("the replica stages the older selection");

    let runtime = nodes.runtime.clone();
    let owner = nodes.owner.clone();
    let acknowledging = nervix_primitives::task::spawn(async move {
        runtime
            .acknowledge_replica_copy(
                &owner,
                &placement,
                rev(7),
                || Some(rev(8)),
                std::future::pending(),
            )
            .await;
    });
    assert!(
        timeout(Duration::from_secs(1), nodes.received.recv())
            .await
            .is_err(),
        "the former owner must not hear that a later copy is safe during preparation"
    );
    nodes
        .runtime
        .discard_forced_recovery_unit(&request)
        .assured("discard removes the rejected preparation");
    let resumed = nodes
        .next_acknowledgement()
        .await
        .expect("discard sends the latest durable confirmation");
    assert_eq!(resumed.lsm, 8);
    timeout(PATIENCE, acknowledging)
        .await
        .expect("the resumed confirmation completes")
        .expect("the acknowledgement task succeeds");
    nodes.shut_down().await;
}

/// A failed preparation may still be followed by a reset publication. Only its exact discard or
/// installation may reopen confirmations; returning an error alone must not do it.
#[nervix_primitives::test]
async fn a_preparation_error_keeps_confirmations_held_until_the_decision_is_discarded() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let placement = branch_placement(&nodes.runtime);
    let request = recovery_request(&nodes, &placement, 1);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &request,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            rev(1).lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("preparation closes the confirmation path before its first read");
    let gate = nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .gate(placement.unit_ref());
    let mut another_owner = nervix_primitives::task::spawn({
        let gate = gate.clone();
        async move {
            let later_owner = named::<ClusterNodeName>("node-3");
            gate.permit_for(&later_owner, rev(2).lineage, 0).await
        }
    });
    // The preparation returns an error before it staged any selected copy. The leader has not
    // chosen whether to discard this attempt or publish a reset yet.
    let runtime = nodes.runtime.clone();
    let owner = nodes.owner.clone();
    let confirming = nervix_primitives::task::spawn(async move {
        runtime
            .acknowledge_replica_copy(
                &owner,
                &placement,
                rev(2),
                || Some(rev(3)),
                std::future::pending(),
            )
            .await;
    });
    assert!(
        timeout(Duration::from_millis(100), nodes.received.recv())
            .await
            .is_err(),
        "an error before staging cannot release a newer confirmation"
    );
    assert!(
        timeout(Duration::from_millis(100), &mut another_owner)
            .await
            .is_err(),
        "a changing placement cannot confirm a different owner while selection is pending"
    );
    nodes
        .runtime
        .discard_forced_recovery_unit(&request)
        .assured("the leader's discard resolves the failed preparation");
    assert!(
        timeout(PATIENCE, another_owner)
            .await
            .expect("the other owner's confirmation resumes")
            .expect("the gate task succeeds")
            .is_some()
    );
    assert_eq!(
        nodes
            .next_acknowledgement()
            .await
            .expect("discard sends the newest stored revision")
            .lsm,
        3
    );
    timeout(PATIENCE, confirming)
        .await
        .expect("the confirmation resumes")
        .expect("the acknowledgement task succeeds");
    nodes.shut_down().await;
}

/// Once installation has replaced the selected copies, a late task for the former owner's
/// checkpoint history cannot confirm state that installation discarded. A later history for the
/// same node name still sends its own confirmations.
#[nervix_primitives::test]
async fn an_installed_recovery_suppresses_only_the_former_owner_history() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let placement = branch_placement(&nodes.runtime);
    let entity = placement.entity();
    let request = recovery_request(&nodes, &placement, 1);
    let transition = ForcedRuntimeStateRecoveryTransition::from_request(&request, &entity);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &request,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            rev(7).lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("the old source history is fenced before selection");
    nodes
        .runtime
        .stage_forced_recovery_preparation(&request.round, &transition, Vec::new())
        .assured("the prepared selection is staged");

    let runtime = nodes.runtime.clone();
    let owner = nodes.owner.clone();
    let old_placement = placement.clone();
    let late = nervix_primitives::task::spawn(async move {
        runtime
            .acknowledge_replica_copy(
                &owner,
                &old_placement,
                rev(8),
                || Some(rev(8)),
                std::future::pending(),
            )
            .await;
    });
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .installed(&transition);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .discard(&request);
    timeout(PATIENCE, late)
        .await
        .expect("an installed recovery ends the old confirmation")
        .expect("the acknowledgement task succeeds");
    assert!(
        timeout(Duration::from_millis(100), nodes.received.recv())
            .await
            .is_err(),
        "even a stale discard cannot send an old confirmation after installation"
    );

    let new_lineage = nervix_models::CheckpointLineage::new(1);
    let new_revision = CheckpointRevision::new(new_lineage, 1);
    let next_request = recovery_request(&nodes, &placement, 2);
    let next_transition =
        ForcedRuntimeStateRecoveryTransition::from_request(&next_request, &entity);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &next_request,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            new_lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("a later placement of the same unit can prepare another recovery");
    nodes
        .runtime
        .stage_forced_recovery_preparation(&next_request.round, &next_transition, Vec::new())
        .assured("the later placement stages its own selection");
    nodes
        .runtime
        .discard_forced_recovery_unit(&request)
        .assured("a late discard of the first placement does not remove the next one");
    let new_placement = RuntimeStatePlacement {
        checkpoint_lineage: new_lineage.into(),
        ..placement
    };
    let runtime = nodes.runtime.clone();
    let owner = nodes.owner.clone();
    let later = nervix_primitives::task::spawn(async move {
        runtime
            .acknowledge_replica_copy(
                &owner,
                &new_placement,
                new_revision,
                || Some(new_revision),
                std::future::pending(),
            )
            .await;
    });
    assert!(
        timeout(Duration::from_millis(100), nodes.received.recv())
            .await
            .is_err(),
        "a stale discard cannot release a newer placement's confirmation"
    );
    nodes
        .runtime
        .discard_forced_recovery_unit(&next_request)
        .assured("discard releases the exact later preparation");
    let accepted = nodes
        .next_acknowledgement()
        .await
        .expect("a later owner history can still be confirmed");
    assert_eq!(accepted.lineage, new_lineage);
    timeout(PATIENCE, later)
        .await
        .expect("the later confirmation is sent")
        .expect("the acknowledgement task succeeds");
    nodes.shut_down().await;
}

/// A crashed leader cannot send its discard. A later leader term must be able to select the unit
/// again, while an old discard or cancelled preparation cannot release the new term's hold.
#[nervix_primitives::test]
async fn a_new_leader_term_supersedes_an_orphaned_recovery_hold() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let placement = branch_placement(&nodes.runtime);
    let entity = placement.entity();
    let first = recovery_request(&nodes, &placement, 1);
    let transition = ForcedRuntimeStateRecoveryTransition::from_request(&first, &entity);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &first,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            rev(1).lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("the first leader closes the confirmation path");
    nodes
        .runtime
        .stage_forced_recovery_preparation(&first.round, &transition, Vec::new())
        .assured("the first leader stages its selection");

    let next = nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
        round: nervix_interconnect::ForcedOwnershipRecoveryRound {
            leader_term: 2,
            coordination: CoordinationIdentity::new(nodes.owner.clone(), 1, 2),
        },
        ..recovery_request(&nodes, &placement, 2)
    };
    let next_transition = ForcedRuntimeStateRecoveryTransition::from_request(&next, &entity);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &next,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            rev(1).lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("a later leader term fences the orphaned preparation");
    nodes
        .runtime
        .stage_forced_recovery_preparation(&next.round, &next_transition, Vec::new())
        .assured("the later leader selects the unit under its round");
    assert!(
        *nodes.runtime.inner.rejected_forced_recovery_round.borrow()
            >= (first.round.leader_term, first.round.coordination.sequence())
    );
    nodes
        .runtime
        .discard_forced_recovery_unit(&first)
        .assured("a delayed old discard is idempotent");
    let runtime = nodes.runtime.clone();
    let owner = nodes.owner.clone();
    let confirming = nervix_primitives::task::spawn(async move {
        runtime
            .acknowledge_replica_copy(
                &owner,
                &placement,
                rev(2),
                || Some(rev(2)),
                std::future::pending(),
            )
            .await;
    });
    assert!(
        timeout(Duration::from_millis(100), nodes.received.recv())
            .await
            .is_err(),
        "the old round cannot release the later leader's confirmation hold"
    );
    nodes
        .runtime
        .discard_forced_recovery_unit(&next)
        .assured("the later leader's exact discard releases its hold");
    assert_eq!(
        nodes
            .next_acknowledgement()
            .await
            .expect("the latest confirmation resumes")
            .lsm,
        2
    );
    timeout(PATIENCE, confirming)
        .await
        .expect("the resumed confirmation completes")
        .expect("the acknowledgement task succeeds");
    nodes.shut_down().await;
}

/// A moved branch may arrive after the destination selected the older branch list. Its newer list
/// and state stay unconfirmed until that selection is discarded. Once the former owner can use
/// both confirmations to retire its copy, the next takeover keeps both copies together.
#[nervix_primitives::test]
async fn a_prepared_branch_list_and_its_states_remain_one_confirmed_selection() {
    let (mut nodes, _directory) = ReplicaAndOwner::with_persistence().await;
    let alpha = branch_placement(&nodes.runtime);
    let beta = RuntimeStatePlacement {
        branch_key: string_branch_key("tenant", "b"),
        ..alpha.clone()
    };
    let lifecycle = nodes
        .runtime
        .state_placement(
            &alpha.domain,
            RuntimeStateKind::BranchLru,
            alpha.kind,
            alpha.identifier.clone(),
            None,
        )
        .expect("the same unit has a branch list placement");
    let store = nodes
        .runtime
        .inner
        .state_store
        .as_ref()
        .expect("the replica has stable storage")
        .clone();
    let entries = |include_beta| {
        let mut entries = vec![BranchSnapshotEntry {
            key: alpha.branch_key.clone(),
            last_ingestion: Timestamp::from_unix_nanos(1),
            incarnation: 1,
        }];
        if include_beta {
            entries.push(BranchSnapshotEntry {
                key: beta.branch_key.clone(),
                last_ingestion: Timestamp::from_unix_nanos(2),
                incarnation: 1,
            });
        }
        encode_branch_lru_snapshot(&entries).expect("the branch list encodes")
    };
    let initial = [
        (lifecycle.clone(), entries(false)),
        (alpha.clone(), b"alpha state".to_vec()),
    ];
    let mut prepared = Vec::new();
    for (placement, payload) in &initial {
        store
            .persist_latest_snapshot(placement, 1, payload)
            .expect("the first copy is durable");
        let snapshot = PersistedRuntimeStateEntry {
            lineage: rev(1).lineage,
            lsm: 1,
            payload: payload.clone(),
        };
        prepared.push((
            placement.clone(),
            store
                .held_copy_of(placement, &snapshot)
                .expect("the first copy is held for recovery"),
        ));
    }
    let entity = alpha.entity();
    let request = recovery_request(&nodes, &alpha, 1);
    let transition = ForcedRuntimeStateRecoveryTransition::from_request(&request, &entity);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &request,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            rev(1).lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("confirmation stops before selecting the list and state");
    nodes
        .runtime
        .stage_forced_recovery_preparation(&request.round, &transition, prepared)
        .assured("the earlier list and its state are staged together");

    for (placement, payload) in [
        (&lifecycle, entries(true)),
        (&beta, b"moved beta state".to_vec()),
    ] {
        store
            .persist_latest_snapshot(placement, 2, &payload)
            .expect("the later copy is durable on the replica");
    }
    let mut waiting = Vec::new();
    for placement in [lifecycle.clone(), beta.clone()] {
        let runtime = nodes.runtime.clone();
        let owner = nodes.owner.clone();
        waiting.push(nervix_primitives::task::spawn(async move {
            runtime
                .acknowledge_replica_copy(
                    &owner,
                    &placement,
                    rev(2),
                    || Some(rev(2)),
                    std::future::pending(),
                )
                .await;
        }));
    }
    assert!(
        timeout(Duration::from_millis(100), nodes.received.recv())
            .await
            .is_err(),
        "neither the newer list nor the moved branch's state is confirmed"
    );
    nodes
        .runtime
        .discard_forced_recovery_unit(&request)
        .assured("the stale selection is discarded before confirming the move");
    for _ in 0..2 {
        assert_eq!(
            nodes
                .next_acknowledgement()
                .await
                .expect("the former owner learns both later copies are safe")
                .lsm,
            2
        );
    }
    for task in waiting {
        timeout(PATIENCE, task)
            .await
            .expect("the confirmation resumes")
            .expect("the acknowledgement task succeeds");
    }

    let next_request = recovery_request(&nodes, &alpha, 2);
    let next_transition =
        ForcedRuntimeStateRecoveryTransition::from_request(&next_request, &entity);
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &next_request,
            &nodes.runtime.inner.rejected_forced_recovery_round,
            rev(2).lineage,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .assured("the next takeover selects only confirmed copies");
    let mut selected = Vec::new();
    for placement in [&lifecycle, &alpha, &beta] {
        let snapshot = store
            .latest_snapshot(placement)
            .expect("the replica can read its saved copy")
            .expect("the confirmed copy remains stored");
        let copy = store
            .held_copy_of(placement, &snapshot)
            .expect("the confirmed copy can be held for takeover");
        selected.push(((*placement).clone(), copy));
    }
    nodes
        .runtime
        .stage_forced_recovery_preparation(&next_request.round, &next_transition, selected)
        .assured("the next takeover stages the branch list and both branch states");
    store
        .activate_forced_recovery(
            &next_transition,
            ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
            None,
        )
        .expect("installation selects the newer confirmed copies")
        .expect("this recovery was not installed before");
    nodes
        .runtime
        .inner
        .replica_acknowledgement_gates
        .installed(&next_transition);
    let restored_list = store
        .latest_snapshot(&lifecycle)
        .expect("the branch list is readable")
        .expect("the prepared branch list remains");
    assert_eq!(restored_list.lsm, 2);
    assert_eq!(
        decode_branch_lru_snapshot(&restored_list.payload)
            .expect("the restored list decodes")
            .len(),
        2
    );
    assert_eq!(
        store
            .latest_snapshot(&alpha)
            .expect("the old branch is readable")
            .expect("the old branch survives")
            .lsm,
        1
    );
    assert_eq!(
        store
            .latest_snapshot(&beta)
            .expect("the moved branch is readable")
            .expect("the confirmed moved branch survives")
            .lsm,
        2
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
