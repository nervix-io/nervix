//! Layer: test harness.
//! Owns: what a replica tells the owner it goes on copying from, and what an owner offers a replica
//! that runs anew or that its schedule names again, over real loopback connections.
//! May depend on: the runtime's handlers of offers and of replica readiness, a replica's catch-up
//! rounds, the states whose copies the tests follow and runtime test fixtures.
//! Must not know: production scheduling or control-plane orchestration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    ControlEnvelope, IncomingEnvelopes, OfferedCheckpoint, ReplicaReadiness,
    StateCheckpointAvailable, StateReplicaReadiness, Transport,
};
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation, Model, ModelKind,
    ScheduledDomain, SchemaFingerprint, Statement, WasmStateGeneration, WasmStateGenerations,
};
use nervix_primitives::time::{sleep, timeout};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    cluster::ClusterHandle,
    runtime::{
        kafka_offset_state::KafkaOffsetStateOriginator,
        state_checkpoint_transfer::CheckpointTransferError,
        state_replication::replica_and_owner_fixtures::ReplicaAndOwner,
        test_fixtures::{
            branch_lifecycle_snapshot, domain, named, scheduled_model, start_loopback_member,
            string_branch_key, tenant_parametrizer_schedule, test_execution_revision,
        },
    },
};

/// How long a test waits for something that has to happen.
const PATIENCE: Duration = Duration::from_secs(30);

fn rev(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(0), lsm)
}

/// The position of the Kafka ingestor whose copies the tests follow. It runs as one instance.
fn position() -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::KafkaOffset,
        kind: ModelKind::Ingestor,
        identifier: named("source"),
        unit: nervix_models::Unit::FIRST_INSTANCE,
        branch_key: None,
    }
}

/// The ingestor, whose position its domain keeps.
fn ingestor() -> Model {
    let source = "CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'events' OFFSET BY DOMAIN \
                  INSTANCES 1 MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec TO events \
                  INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE";
    let Statement::Create(statement) = nervix_plexus::statement::parse_statement(source)
        .assured("the fixture uses a complete current statement")
    else {
        panic!("the fixture creates an ingestor");
    };
    (*statement.body)
        .try_map_resource_versions(|_, _| -> Result<u64, std::convert::Infallible> {
            unreachable!("the statement binds no resources")
        })
        .assured("a model without resource references needs no resolution")
}

/// Installs a schedule that has `owner` run the ingestor and `replicas` keep a copy of its position.
fn install_schedule(runtime: &Runtime, owner: &ClusterNodeName, replicas: &[&ClusterNodeName]) {
    let mut assigned = vec![owner.clone()];
    assigned.extend(replicas.iter().map(|replica| (*replica).clone()));
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain("default"),
        vec![scheduled_model(ingestor()).placed_on(Some(owner.clone()), assigned)],
        Vec::new(),
    ));
}

/// What the node `local` holds of the position by a schedule that has `owner` run the ingestor and
/// `replica` keep a copy.
fn held_position(
    runtime: &Runtime,
    owner: &ClusterNodeName,
    replica: &ClusterNodeName,
    local: &ClusterNodeName,
) -> KafkaOffsetStateAssignment {
    runtime
        .replicated_kafka_offset_state(
            position(),
            Some(owner.clone()),
            vec![replica.clone()],
            1,
            Some(local),
        )
        .assured("a position nobody committed yet is valid")
}

/// The state `state` of the `kind` graph node `name`, which runs as a whole and outside any branch.
fn placement(state: RuntimeState, kind: ModelKind, name: &str) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state,
        kind,
        identifier: named(name),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    }
}

/// The identity a schedule gives a state whose schema is `schema`.
fn identity_of(schema: SchemaFingerprint) -> ScheduledStateIdentity {
    ScheduledStateIdentity {
        inferencer_model: None,
        schema_fingerprint: schema,
        wasm_state_generations: None,
    }
}

/// Publishes on `runtime` what a schedule says of the state `placement` names: it is the one
/// `identity` describes, `owner` runs its graph node, and `replica` keeps the copies.
fn publish_assignment(
    runtime: &Runtime,
    placement: &RuntimeStatePlacement,
    identity: ScheduledStateIdentity,
    owner: &ClusterNodeName,
    replica: &ClusterNodeName,
) {
    runtime.publish_state_assignment(
        placement.entity(),
        ScheduledStateAssignment {
            checkpoint_lineage: CheckpointLineage::new(0),
            identity,
            checkpoint_owners: Some(CheckpointOwners {
                primary: Some(owner.clone()),
                executors: BTreeSet::from([owner.clone()]),
                replicas: BTreeSet::from([replica.clone()]),
            }),
        },
    );
}

/// An owner of which every copy arrives damaged.
struct DamagingOwner {
    owner: ClusterNodeName,
    replica: ClusterNodeName,
}

impl StateOwner for DamagingOwner {
    fn node(&self) -> &ClusterNodeName {
        &self.owner
    }

    fn replica(&self) -> &ClusterNodeName {
        &self.replica
    }

    async fn checkpoint_after(
        &self,
        placement: &RuntimeStatePlacement,
        _after: Option<CheckpointRevision>,
    ) -> error_stack::Result<Option<ReceivedCopy>, StateReplicationError> {
        Err(
            Report::new(CheckpointTransferError::DigestMismatch { lsm: 1 }).change_context(
                StateReplicationError::Request {
                    target: self.owner.clone(),
                    placement: placement.clone(),
                },
            ),
        )
    }

    async fn lifecycle_after(
        &self,
        _placement: &RuntimeStatePlacement,
        _after: Option<CheckpointRevision>,
    ) -> error_stack::Result<
        Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
        StateReplicationError,
    > {
        Ok(None)
    }

    async fn checkpoint_listing(
        &self,
        _lifecycle: &RuntimeStatePlacement,
        _after: Option<BranchCheckpointCursor>,
    ) -> error_stack::Result<OwnerCheckpointListing, StateReplicationError> {
        Ok(OwnerCheckpointListing::Absent)
    }

    /// The replica holds no copy it could acknowledge.
    fn acknowledge(&self, _placement: &RuntimeStatePlacement, _revision: CheckpointRevision) {}
}

impl ReplicaAndOwner {
    /// The replica hears from `source`, which owns the state `placement` names or did so once, of
    /// its first copy.
    fn replica_hears_of_a_copy(&self, source: &ClusterNodeName, placement: &RuntimeStatePlacement) {
        self.runtime.handle_state_checkpoint_available(
            source,
            StateCheckpointAvailable {
                placement: placement.to_remote(),
                checkpoint: OfferedCheckpoint::Revision(rev(1)),
            },
        );
    }

    /// The replica installs the schedule that has it keep the owner's copies. As a node does, it
    /// keeps a copy first, and says that it takes offers once the task that copies starts.
    fn replica_installs_its_schedule(&self) {
        install_schedule(&self.runtime, &self.owner, &[&self.replica]);
        let _copy = held_position(&self.runtime, &self.owner, &self.replica, &self.replica);
        self.runtime.say_ready_if_declined(&self.owner, &position());
    }

    /// The replica fetches the copies of three branches of a deduplicator, which all arrive
    /// damaged, and tells the owner once that it takes no more of them. The placement is that of
    /// the deduplicator's list of branches, for which the replica answers.
    async fn replica_receives_damaged_copies(&mut self) -> RuntimeStatePlacement {
        let schema = SchemaFingerprint::from_digest([7; 32]);
        let branches = placement(
            RuntimeState::BranchLru { schema },
            ModelKind::Deduplicator,
            "dedup_orders",
        );
        publish_assignment(
            &self.runtime,
            &branches,
            identity_of(schema),
            &self.owner,
            &self.replica,
        );
        let lifecycle = self.runtime.replicated_branch_lifecycle(&branches);
        let tenants = ["acme", "beta", "gamma"].map(|tenant| string_branch_key("tenant", tenant));
        self.runtime
            .install_replica_branch_lru_snapshot(
                &branches,
                &lifecycle,
                branch_lifecycle_snapshot(1, &tenants),
            )
            .assured("the list of the deduplicator's branches installs");
        for tenant in tenants {
            lifecycle.announce_branch(
                tenant,
                AnnouncedCheckpoint {
                    state: RuntimeState::Deduplicator { schema },
                    revision: rev(1),
                },
            );
        }
        self.runtime
            .catch_up_replica_branches(
                &DamagingOwner {
                    owner: self.owner.clone(),
                    replica: self.replica.clone(),
                },
                &branches,
                &lifecycle,
                &mut ReplicaBranchCheckpoints::default(),
                Some(RuntimeStateKind::Deduplicator),
                CatchUpRound::Offered,
            )
            .await;
        let refused = self
            .next_answer()
            .await
            .expect("a replica that received a damaged copy refuses the next ones");
        assert_eq!(refused.placement, branches.to_remote());
        assert_eq!(refused.readiness, ReplicaReadiness::NotReady);
        assert_eq!(
            refused.counter, 1,
            "one refusal covers every copy of a round"
        );
        branches
    }

    /// The replica installs a schedule in which nothing changed for it but the history of the owner
    /// of `placement`'s unit, which is `history` now.
    fn replica_installs_a_later_history(
        &self,
        placement: &RuntimeStatePlacement,
        history: CheckpointLineage,
    ) {
        let runs_nothing_here = PlannedClusterRevision::of(&ClusterSchedule::default())
            .assured("an empty schedule has a complete revision plan");
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(placement.unit_ref(), history)]),
            &runs_nothing_here,
            &self.replica,
        );
    }

    /// What the owner hears next of whether its replica takes the offers of some state.
    async fn next_answer(&mut self) -> Option<StateReplicaReadiness> {
        let heard = self.owner_hears(PATIENCE).await?;
        let ControlEnvelope::StateReplicaReadiness(said) = heard else {
            panic!("the replica says nothing but whether it takes offers: {heard:?}");
        };
        Some(said)
    }

    /// What the owner hears next of whether its replica takes offers.
    async fn next_readiness(&mut self) -> Option<ReplicaReadiness> {
        self.next_answer().await.map(|said| said.readiness)
    }
}

/// A replica hears of a copy before it has installed the schedule that has it keep one, and answers
/// that it is not ready. By the time it installs the schedule, membership has dropped the owner, so
/// there is nobody to tell that it takes copies now. Its owner offers it nothing until it hears so,
/// and only the replica can tell it.
#[nervix_primitives::test]
async fn a_replica_that_became_ready_while_its_owner_was_away_tells_it_once_it_is_back() {
    let mut nodes = ReplicaAndOwner::connected().await;
    nodes.replica_hears_of_a_copy(&nodes.owner, &position());
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::NotReady),
        "a replica that has not installed its schedule yet takes no copy"
    );

    nodes.drop_the_owner();
    nodes.replica_installs_its_schedule();
    // Whatever the replica does about it has time to fail while the owner is away.
    sleep(Duration::from_millis(200)).await;
    nodes.name_the_owner();
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::Ready),
        "the owner is back and still takes its replica for one that is not ready"
    );
    nodes.shut_down().await;
}

/// The ingestor moves to another node, and the replica hears of a copy of its new owner before it
/// has installed the schedule that says so. An offer the former owner made before it stopped
/// arrives after that. The replica can take neither. Once it has installed the schedule, it tells
/// the new owner that it takes copies now, whatever it told the former one.
#[nervix_primitives::test]
async fn a_former_owners_late_offer_does_not_make_a_replica_forget_whom_it_refused() {
    let mut nodes = ReplicaAndOwner::connected().await;
    nodes.replica_hears_of_a_copy(&nodes.owner, &position());
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::NotReady)
    );

    nodes.replica_hears_of_a_copy(&named("node-3"), &position());
    nodes.replica_installs_its_schedule();
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::Ready),
        "the new owner still takes its replica for one that is not ready"
    );
    nodes.shut_down().await;
}

/// A change of the domain's graph does not go through, so the replica puts the unit whose copies it
/// keeps back as it was. It refused a copy meanwhile, and once the unit is back it tells its owner
/// that it takes copies again.
#[nervix_primitives::test]
async fn a_replica_whose_unit_was_put_back_tells_the_owner_it_refused_meanwhile() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let mut scheduled = Vec::new();
    for node in tenant_parametrizer_schedule() {
        scheduled.push(node.placed_on(
            Some(nodes.owner.clone()),
            vec![nodes.owner.clone(), nodes.replica.clone()],
        ));
    }
    let revision = test_execution_revision(&domain("default"), scheduled);
    let partition = DomainNodeRef::node_in(
        domain("default"),
        ModelKind::Parametrizer,
        named::<ModelName>("test_branch"),
    );
    // The owner has the unit all the time, so it names the unit's list of branches.
    let owner = Runtime::default();
    owner.install_state_identity_for_unit(&revision, &partition.node, nervix_models::Unit::SINGLE);
    let branches = owner
        .state_placement(
            &partition.domain,
            RuntimeStateKind::BranchLru,
            partition.kind(),
            partition.identifier().clone(),
            None,
        )
        .expect("the revision schedules the parametrizer's partition");
    let _copy = nodes.runtime.replicated_branch_lifecycle(&branches);
    nodes.replica_hears_of_a_copy(&nodes.owner, &branches);
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::NotReady)
    );

    nodes.runtime.install_state_identity_for_unit(
        &revision,
        &partition.node,
        nervix_models::Unit::SINGLE,
    );
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::Ready),
        "the unit is back, and the owner still takes its replica for one that is not ready"
    );
    nodes.shut_down().await;
}

/// The ingestor moves to another node, but the replica can't install what the move needs, so it puts
/// the assignment back that it had. It refused a copy of the owner it follows again, and tells that
/// owner that it takes copies.
#[nervix_primitives::test]
async fn a_replica_that_puts_an_assignment_back_tells_the_owner_it_refused_meanwhile() {
    let mut nodes = ReplicaAndOwner::connected().await;
    nodes.replica_installs_its_schedule();
    let unit = position().unit_ref();
    let previous = nodes.runtime.state_assignment_for_unit(&unit).load_full();

    install_schedule(&nodes.runtime, &named("node-3"), &[&nodes.replica]);
    nodes.replica_hears_of_a_copy(&nodes.owner, &position());
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::NotReady),
        "the replica follows another owner now"
    );

    nodes.runtime.restore_unit_state_assignment(&unit, previous);
    assert_eq!(
        nodes.next_readiness().await,
        Some(ReplicaReadiness::Ready),
        "the assignment is back, and the owner still takes its replica for one that is not ready"
    );
    nodes.shut_down().await;
}

/// A copy arrives damaged, so its replica refuses every later one for as long as its node runs. A
/// schedule it installs after that and a copying task that starts anew change nothing about it: the
/// next copy could arrive damaged too, and the two nodes would go on asking and refusing.
#[nervix_primitives::test]
async fn a_replica_that_received_a_damaged_copy_refuses_offers_for_the_rest_of_its_run() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let branches = nodes.replica_receives_damaged_copies().await;

    nodes.runtime.say_ready_where_declined();
    nodes.runtime.say_ready_if_declined(&nodes.owner, &branches);
    // Whatever the replica says of these copies has time to arrive before its next answer.
    sleep(Duration::from_millis(200)).await;
    nodes.replica_hears_of_a_copy(&nodes.owner, &position());
    let next = nodes
        .next_answer()
        .await
        .expect("the replica refuses a copy of a state it was never told to keep");
    assert_eq!(
        next.placement,
        position().to_remote(),
        "the replica takes back that it refuses the copies of which one arrived damaged"
    );
    nodes.shut_down().await;
}

/// Copies arrive damaged, so their replica refuses every later one. Then the owner goes on into a
/// later history without a new run, as it does when its node applies only the last of several
/// schedules that took the graph node away and gave it back. The owner keeps on record what its
/// replica said, and it makes every offer anew. For the replica nothing but that history changes,
/// so it tells the owner that it takes offers again.
#[nervix_primitives::test]
async fn a_replica_that_received_a_damaged_copy_takes_those_of_its_owners_later_history() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let branches = nodes.replica_receives_damaged_copies().await;

    nodes.replica_installs_a_later_history(&branches, CheckpointLineage::new(1));
    let next = nodes.next_answer().await.expect(
        "the owner is in a later history and still takes its replica for one that is not ready",
    );
    assert_eq!(next.placement, branches.to_remote());
    assert_eq!(next.readiness, ReplicaReadiness::Ready);
    nodes.shut_down().await;
}

/// Every branch of a WASM processor starts over with a fresh state, and the processor's replica
/// installs that schedule before its owner does. The owner still offers a copy of a state that has
/// ended. Nobody needs that copy any more, so the replica lets it go without a word. If it refused,
/// the refusal would count for every branch of the processor, and the owner would tell it about none
/// of the fresh states.
#[nervix_primitives::test]
async fn a_replica_refuses_no_offers_over_a_copy_of_a_state_that_ended() {
    let mut nodes = ReplicaAndOwner::connected().await;
    let schema = SchemaFingerprint::from_digest([7; 32]);
    let branches = placement(
        RuntimeState::BranchLru { schema },
        ModelKind::WasmProcessor,
        "guest",
    );
    let mut generations = WasmStateGenerations::first();
    generations.begin_every_branch();
    publish_assignment(
        &nodes.runtime,
        &branches,
        ScheduledStateIdentity {
            wasm_state_generations: Some(generations),
            ..identity_of(schema)
        },
        &nodes.owner,
        &nodes.replica,
    );
    let _lifecycle = nodes.runtime.replicated_branch_lifecycle(&branches);

    let ended = placement(
        RuntimeState::WasmProcessor {
            schema,
            generation: WasmStateGeneration::FIRST,
        },
        ModelKind::WasmProcessor,
        "guest",
    );
    nodes.replica_hears_of_a_copy(&nodes.owner, &ended);
    // Whatever the replica says of the processor has time to arrive before its next answer.
    sleep(Duration::from_millis(200)).await;
    nodes.replica_hears_of_a_copy(&nodes.owner, &position());
    let next = nodes
        .next_answer()
        .await
        .expect("the replica refuses a copy of a state it was never told to keep");
    assert_eq!(
        next.placement,
        position().to_remote(),
        "the replica refuses every copy of the processor because one state of it has ended"
    );
    nodes.shut_down().await;
}

/// One run of the node that keeps the copies.
struct ReplicaRun {
    transport: Transport,
    member: ClusterHandle,
    /// What the run receives.
    received: IncomingEnvelopes,
}

impl ReplicaRun {
    /// Starts the node `replica`, which joins its cluster through `owner`.
    async fn start(
        authority: &TestCertificateAuthority,
        replica: &ClusterNodeName,
        owner: &Transport,
    ) -> Self {
        let (transport, received) = authority.receiving_interconnect("test", replica).await;
        let member = start_loopback_member(replica, &transport, Some(owner.local_addr())).await;
        Self {
            transport,
            member,
            received,
        }
    }

    async fn stop(self) {
        self.member
            .shutdown()
            .await
            .assured("the replica's gossip stops");
        self.transport.shutdown(test_teardown_ceiling()).await;
    }
}

/// The owner of the ingestor's position, and the node that keeps a copy of it. The two are members
/// of one cluster, so the owner learns of a new run of the replica's node as it does in a cluster.
struct OwnerAndReplica {
    runtime: Runtime,
    owner: ClusterNodeName,
    replica: ClusterNodeName,
    authority: TestCertificateAuthority,
    cluster: Arc<ClusterHandle>,
    owner_transport: Transport,
    run: ReplicaRun,
    position: KafkaOffsetStateOriginator,
    committed: i64,
}

impl OwnerAndReplica {
    async fn connected() -> Self {
        let authority = TestCertificateAuthority::generate();
        let owner = named::<ClusterNodeName>("node-1");
        let replica = named::<ClusterNodeName>("node-2");
        let owner_transport = authority.interconnect("test", &owner).await;
        let cluster = Arc::new(start_loopback_member(&owner, &owner_transport, None).await);
        let runtime = Runtime::default();
        runtime.attach_remote_dispatcher(cluster.clone(), owner_transport.clone());
        let run = ReplicaRun::start(&authority, &replica, &owner_transport).await;
        owner_transport.replace_live_nodes(&BTreeSet::from([owner.clone(), replica.clone()]));
        install_schedule(&runtime, &owner, &[&replica]);
        let position = held_position(&runtime, &owner, &replica, &owner)
            .originator
            .assured("the owner commits positions");
        let nodes = Self {
            runtime,
            owner,
            replica,
            authority,
            cluster,
            owner_transport,
            run,
            position,
            committed: 0,
        };
        nodes.until_the_owner_knows_the_run().await;
        nodes
    }

    /// Waits until the owner's node learned, from gossip, which run the replica's node is in.
    async fn until_the_owner_knows_the_run(&self) {
        let run = self.run.member.local_incarnation();
        let learned = timeout(PATIENCE, async {
            while self.cluster.live_node_incarnation(&self.replica) != Some(run) {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(20)).await;
            }
        });
        learned
            .await
            .expect("gossip tells the owner's node of the replica's run");
    }

    /// The owner installs a schedule in which `replicas` keep the copies.
    fn owner_installs_replicas(&self, replicas: &[&ClusterNodeName]) {
        install_schedule(&self.runtime, &self.owner, replicas);
    }

    /// Ends the replica's node and starts it anew. Membership goes on listing it, as it does when a
    /// node is back before anybody missed it.
    async fn restart_the_replica(&mut self) {
        let started =
            ReplicaRun::start(&self.authority, &self.replica, &self.owner_transport).await;
        std::mem::replace(&mut self.run, started).stop().await;
        self.until_the_owner_knows_the_run().await;
    }

    /// The owner commits the ingestor's next position and tells its replica about it.
    fn commit(&mut self) -> CheckpointRevision {
        self.committed = self
            .committed
            .checked_add(1)
            .assured("a test commits a handful of positions");
        let lsm = self
            .position
            .apply_committed_offset(&DomainOffsetPosition {
                topic: "events".to_string(),
                partition: 0,
                offset: self.committed,
            })
            .assured("the owner's assignment is current");
        let read = self.position.read();
        self.runtime
            .announce_checkpoint(read.placement(), read.replication(), lsm);
        rev(lsm)
    }

    /// The owner hears that the run `run` of its replica's node takes no copy of the state
    /// `placement` names, which that run says as its `counter`th word.
    fn owner_hears_a_refusal(
        &self,
        placement: &RuntimeStatePlacement,
        run: ClusterNodeIncarnation,
        counter: u64,
    ) {
        self.owner_hears(placement, ReplicaReadiness::NotReady, run, counter);
    }

    /// The owner hears whether the run `run` of its replica's node takes the copies of the state
    /// `placement` names, which that run says as its `counter`th word.
    fn owner_hears(
        &self,
        placement: &RuntimeStatePlacement,
        readiness: ReplicaReadiness,
        run: ClusterNodeIncarnation,
        counter: u64,
    ) {
        self.runtime.handle_state_replica_readiness(
            &self.replica,
            StateReplicaReadiness {
                placement: placement.to_remote(),
                readiness,
                incarnation: run,
                counter,
            },
        );
    }

    /// The next copy the replica's present run hears of, or nothing when it hears of none in time.
    async fn next_offer(&mut self) -> Option<CheckpointRevision> {
        let received = timeout(PATIENCE, self.run.received.recv()).await.ok()?;
        let envelope = received
            .expect("the replica's transport runs for as long as its run")
            .envelope;
        let Envelope::Control(ControlEnvelope::StateCheckpointAvailable(offer)) = envelope else {
            panic!("the owner sends nothing but offers: {envelope:?}");
        };
        Some(offer.checkpoint.revision())
    }

    async fn shut_down(self) {
        self.run.stop().await;
        self.cluster
            .shutdown()
            .await
            .assured("the owner's gossip stops");
        self.owner_transport.shutdown(test_teardown_ceiling()).await;
    }
}

/// A replica answers that it can't take a copy, and then its node runs anew. The new run knows
/// nothing of that answer, so it has nothing to take back. The answer ended with the run that gave
/// it: the owner tells the new run about its newest copy, and about every later one.
#[nervix_primitives::test]
async fn an_owner_offers_its_newest_copy_to_a_replica_that_restarted_after_it_refused_one() {
    let mut nodes = OwnerAndReplica::connected().await;
    let first = nodes.commit();
    assert_eq!(nodes.next_offer().await, Some(first));
    let refusing = nodes.run.member.local_incarnation();
    nodes.owner_hears_a_refusal(&position(), refusing, 1);
    let missed = nodes.commit();

    nodes.restart_the_replica().await;
    assert_eq!(
        nodes.next_offer().await,
        Some(missed),
        "the replica's node runs anew, and the owner still takes it for one that is not ready"
    );
    let next = nodes.commit();
    assert_eq!(nodes.next_offer().await, Some(next));
    nodes.shut_down().await;
}

/// What a replica's former run said arrives only once the owner knows the run after it. It says
/// nothing about that run, so the owner goes on offering.
#[nervix_primitives::test]
async fn a_late_refusal_of_a_replicas_former_run_does_not_silence_its_owner() {
    let mut nodes = OwnerAndReplica::connected().await;
    let former = nodes.run.member.local_incarnation();
    nodes.restart_the_replica().await;
    nodes.owner_hears_a_refusal(&position(), former, 1);
    let next = nodes.commit();
    assert_eq!(
        nodes.next_offer().await,
        Some(next),
        "the owner takes the replica's new run for one that is not ready"
    );
    nodes.shut_down().await;
}

/// A replica answers for a while no more, so a schedule leaves it out, and a later one names it
/// again. It saw neither, so for the replica nothing changed, and it asks its owner for nothing.
/// The owner tells it about the copy it missed, though nothing changed the position since.
#[nervix_primitives::test]
async fn an_owner_offers_its_newest_copy_to_a_replica_that_its_schedule_names_again() {
    let mut nodes = OwnerAndReplica::connected().await;
    let first = nodes.commit();
    assert_eq!(nodes.next_offer().await, Some(first));
    nodes.owner_installs_replicas(&[]);
    let missed = nodes.commit();
    // The owner has time to find that nobody keeps a copy of this one.
    sleep(Duration::from_millis(200)).await;

    nodes.owner_installs_replicas(&[&nodes.replica]);
    assert_eq!(
        nodes.next_offer().await,
        Some(missed),
        "the replica keeps an old copy, and its owner does not tell it about the newer one"
    );
    nodes.shut_down().await;
}

/// A materialized relay gets another schema, so its rows and the copies of them begin anew. What its
/// replica said of the copies of the former schema arrives only after that. It says nothing about
/// the present ones, so the owner goes on offering them.
#[nervix_primitives::test]
async fn a_refusal_of_a_relays_former_copies_does_not_stop_the_offers_of_its_present_ones() {
    let nodes = OwnerAndReplica::connected().await;
    let copies_of = |digest: [u8; 32]| {
        placement(
            RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest(digest),
            },
            ModelKind::Relay,
            "latest_orders",
        )
    };
    let former = copies_of([1; 32]);
    let present = copies_of([2; 32]);
    publish_assignment(
        &nodes.runtime,
        &present,
        identity_of(SchemaFingerprint::from_digest([2; 32])),
        &nodes.owner,
        &nodes.replica,
    );
    let relay = nodes.runtime.replicated_materialized_stream_state(
        present.clone(),
        StdArc::new(arrow_schema::Schema::empty()),
        Some(nodes.owner.clone()),
        vec![nodes.replica.clone()],
        Some(&nodes.owner),
    );
    let rows = relay.persistence.read();
    let replicas = BTreeSet::from([nodes.replica.clone()]);
    let run = nodes.run.member.local_incarnation();

    nodes.owner_hears_a_refusal(&former, run, 1);
    assert_eq!(
        rows.replication().ready_replicas(&replicas),
        replicas,
        "the owner stops offering the present copies because the former ones were refused"
    );
    nodes.owner_hears_a_refusal(&present, run, 2);
    assert_eq!(
        rows.replication().ready_replicas(&replicas),
        BTreeSet::new()
    );
    nodes.shut_down().await;
}

/// One replica keeps the rows of all branches of a relay, so it answers once for all of them. When
/// it takes their copies again, the owner offers it the newest copy of every branch's rows.
#[nervix_primitives::test]
async fn an_owner_offers_the_rows_of_every_branch_once_the_relays_replica_takes_them_again() {
    let mut nodes = OwnerAndReplica::connected().await;
    let schema = SchemaFingerprint::from_digest([1; 32]);
    let relay = placement(
        RuntimeState::MaterializedRelay { schema },
        ModelKind::Relay,
        "latest_orders",
    );
    publish_assignment(
        &nodes.runtime,
        &relay,
        identity_of(schema),
        &nodes.owner,
        &nodes.replica,
    );
    let branches = ["acme", "beta"].map(|tenant| {
        let rows = RuntimeStatePlacement {
            branch_key: string_branch_key("tenant", tenant),
            ..relay.clone()
        };
        nodes.runtime.replicated_materialized_stream_state(
            rows,
            StdArc::new(arrow_schema::Schema::empty()),
            Some(nodes.owner.clone()),
            vec![nodes.replica.clone()],
            Some(&nodes.owner),
        )
    });
    let run = nodes.run.member.local_incarnation();
    nodes.owner_hears_a_refusal(&relay, run, 1);
    let mut missed = Vec::new();
    for (lsm, branch) in (1..).zip(&branches) {
        let rows = branch.persistence.read();
        nodes
            .runtime
            .announce_checkpoint(rows.placement(), rows.replication(), lsm);
        missed.push(Some(rev(lsm)));
    }
    // The owner has time to find that nobody takes these copies now.
    sleep(Duration::from_millis(200)).await;

    nodes.owner_hears(&relay, ReplicaReadiness::Ready, run, 2);
    let mut offered = vec![nodes.next_offer().await, nodes.next_offer().await];
    offered.sort_unstable();
    assert_eq!(
        offered, missed,
        "the replica takes the relay's copies again, and its owner does not offer it all of them"
    );
    nodes.shut_down().await;
}
